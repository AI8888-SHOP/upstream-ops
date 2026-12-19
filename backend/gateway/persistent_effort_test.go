package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestExtractMetaFromBody_PersistentRecognizesGPT63WireValues(t *testing.T) {
	cases := []struct {
		name, body, want string
	}{
		{"nested disabled", `{"model":"gpt-6.3-astra","reasoning":{"effort":"disabled"}}`, "persistent"},
		{"prefixed uppercase", `{"model":"openai/GPT-6.3-ASTRA","reasoning":{"effort":" DISABLED "}}`, "persistent"},
		{"dated snapshot", `{"model":"gpt-6.3-astra-2026-12-01","reasoning":{"effort":"disabled"}}`, "persistent"},
		{"experimental persistent", `{"model":"gpt-6.3-astra","reasoning":{"summary":"auto","experimental":{"persistent":{"deadline":"24h"}}}}`, "persistent"},
		{"top-level persistent flag", `{"model":"gpt-6.3-astra","reasoning":{"experimental":{"persistent":true}}}`, "persistent"},
		{"configuration update disabled", `{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`, "persistent"},
		{"escaped update type", `{"model":"gpt-6.3-astra","input":[{"type":"configuration\u005fupdate","reasoning":{"effort":"disabled"}}]}`, "persistent"},
		{"latest update wins", `{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"type":"configuration_update","reasoning":{"effort":"high"}}]}`, "high"},
		{"disabled again wins", `{"model":"gpt-6.3-astra","input":[{"type":"configuration_update","reasoning":{"effort":"high"}},{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}`, "persistent"},
		{"non-gpt63 disabled ignored", `{"model":"gpt-6.2-sol","reasoning":{"effort":"disabled"}}`, ""},
		{"other model experimental ignored", `{"model":"gpt-6.3","reasoning":{"experimental":{"persistent":true}}}`, ""},
		{"nested update ignored", `{"model":"gpt-6.3-astra","reasoning":{"effort":"low"},"input":[{"role":"user","content":[{"type":"configuration_update","reasoning":{"effort":"disabled"}}]}]}`, "low"},
		{"malformed update doesn't hide earlier", `{"model":"gpt-6.3-astra","input":[{"type":"configuration_update","reasoning":{"effort":"disabled"}},{"type":"configuration_update","reasoning":{"effort":123}}]}`, "persistent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, got := ExtractMetaFromBody([]byte(tc.body))
			if got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestApplyModelReasoningEffort_AliasResolvedToGPT63(t *testing.T) {
	if got := ApplyModelReasoningEffort("", true, false, "gpt-6.3-astra"); got != "persistent" {
		t.Fatalf("alias disabled got %q", got)
	}
	if got := ApplyModelReasoningEffort("", false, true, "custom-alias", "gpt-6.3-astra"); got != "persistent" {
		t.Fatalf("experimental got %q", got)
	}
	if got := ApplyModelReasoningEffort("high", true, false, "gpt-6.3-astra"); got != "persistent" {
		t.Fatalf("explicit disabled signal should win: %q", got)
	}
	if got := ApplyModelReasoningEffort("", true, false, "gpt-6.2-astra"); got != "" {
		t.Fatalf("non GPT63 changed: %q", got)
	}
}

func TestPersistentRequestAnalysisPreservesRawBodyForRewrite(t *testing.T) {
	body := []byte(`{"model":"my-alias","reasoning":{"effort":"low"},"input":[{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"stream":true}`)
	analysis := analyzeRequestBody(body)
	if analysis.Model != "my-alias" || !analysis.ReasoningDisabled || analysis.ReasoningEffort != "" {
		t.Fatalf("analysis=%+v", analysis)
	}
	rewritten := RewriteModelInBody(body, "gpt-6.3-astra")
	if ExtractModelFromBody(rewritten) != "gpt-6.3-astra" || !strings.Contains(string(rewritten), `"effort":"disabled"`) || !strings.Contains(string(rewritten), `"type":"configuration_update"`) {
		t.Fatalf("rewrite changed persistent payload: %s", rewritten)
	}
	var original, got map[string]any
	if err := json.Unmarshal(body, &original); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rewritten, &got); err != nil {
		t.Fatal(err)
	}
	delete(original, "model")
	delete(got, "model")
	a, _ := json.Marshal(original)
	b, _ := json.Marshal(got)
	if string(a) != string(b) {
		t.Fatalf("non-model payload changed: %s != %s", a, b)
	}
}

func TestPersistentForwardUsageAndSchedulerBucket(t *testing.T) {
	for _, coordinated := range []bool{false, true} {
		t.Run(map[bool]string{false: "standard", true: "coordinated"}[coordinated], func(t *testing.T) {
			db := openGatewayTestDB(t)
			cipher, err := crypto.NewCipher("persistent-integration")
			if err != nil {
				t.Fatal(err)
			}
			ciphertext, err := cipher.Encrypt("provider-secret")
			if err != nil {
				t.Fatal(err)
			}
			var receivedBody []byte
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var err error
				receivedBody, err = io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read upstream body: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"resp-1","object":"response","model":"gpt-6.3-astra","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":10,"output_tokens":2}}`)
			}))
			t.Cleanup(upstream.Close)
			groups, keys, routes := storage.NewGatewayGroups(db), storage.NewGatewayKeys(db), storage.NewGatewayRoutes(db)
			providers := storage.NewGatewayProviders(db)
			group := &storage.GatewayGroup{
				Name: "persistent-forward", Status: storage.GatewayGroupStatusActive, RateSortDirection: "asc",
				ModelMappingJSON:       `{"public-alias":"gpt-6.3-astra"}`,
				GatewaySchedulerPolicy: storage.GatewaySchedulerPolicy{SchedulingMode: "balanced", SchedulingWindowMinutes: 5, SchedulingMinSamples: 1, SchedulingTargetTTFTSec: 10},
				HedgeEnabled:           coordinated, ResponseValidationEnabled: coordinated, RetryEnabled: true, RequestFirstTokenTimeoutSec: 5,
			}
			if err := groups.Create(group); err != nil {
				t.Fatal(err)
			}
			if err := keys.Create(&storage.GatewayKey{GroupID: group.ID, Name: "client", KeyHash: HashAPIKey("persistent-client"), KeyCipher: ciphertext, Status: storage.GatewayKeyStatusActive}); err != nil {
				t.Fatal(err)
			}
			provider := &storage.GatewayProvider{Name: "source", BaseURL: upstream.URL, APIKeyCipher: ciphertext, Enabled: true, ModelPolicy: storage.GatewayProviderModelPolicyAll, ConcurrencyLimit: 2}
			if err := providers.Create(provider); err != nil {
				t.Fatal(err)
			}
			if err := routes.SaveForGroup(group.ID, []storage.GatewayRoute{{GatewayGroupID: group.ID, Position: 0, SourceKind: storage.GatewayRouteSourceProvider, GatewayProviderID: provider.ID, Enabled: true, RateConvertMode: "custom", RateConvertValue: 1, BillingRateMultiplier: 1}}); err != nil {
				t.Fatal(err)
			}
			svc := NewService(groups, keys, routes, storage.NewGatewayUsageLogs(db), storage.NewModelPriceOverrides(db), storage.NewChannels(db), nil, cipher, nil)
			svc.SetProviders(providers)
			if coordinated {
				rules := storage.NewGatewayResponseRules(db)
				if err := rules.Create(&storage.GatewayResponseRule{GatewayGroupID: group.ID, Name: "persistent-sentinel", Enabled: true, Target: "error_message", Pattern: "never-match-persistent"}); err != nil {
					t.Fatal(err)
				}
				svc.SetResponseRules(rules)
			}
			body := `{"model":"public-alias","input":[{"role":"user","content":"continue"},{"type":"configuration_update","reasoning":{"effort":"disabled"}}],"reasoning":{"effort":"low"},"stream":false}`
			response := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(response)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
			c.Request.Header.Set("Authorization", "Bearer persistent-client")
			svc.runtime().HandleForward(c, "/v1/responses", protocol.KindOpenAIResponses)
			if response.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
			}
			var requestBody map[string]any
			if err := json.Unmarshal(receivedBody, &requestBody); err != nil {
				t.Fatalf("upstream body: %v (%s)", err, receivedBody)
			}
			reasoning, _ := requestBody["reasoning"].(map[string]any)
			if requestBody["model"] != "gpt-6.3-astra" || reasoning["effort"] != "low" {
				t.Fatalf("mapped request body changed persistent payload: %s", receivedBody)
			}
			input, _ := requestBody["input"].([]any)
			if len(input) != 2 || !strings.Contains(string(receivedBody), `"effort":"disabled"`) || !strings.Contains(string(receivedBody), `"configuration_update"`) {
				t.Fatalf("configuration_update was not preserved: %s", receivedBody)
			}
			var logs []storage.GatewayUsageLog
			if err := db.Find(&logs).Error; err != nil || len(logs) != 1 {
				t.Fatalf("usage logs=%d err=%v", len(logs), err)
			}
			if logs[0].ReasoningEffort != "persistent" || logs[0].RequestedModel != "public-alias" || logs[0].UpstreamModel != "gpt-6.3-astra" {
				t.Fatalf("persistent usage fields=%+v", logs[0])
			}
			configured, err := routes.ListByGroupID(group.ID)
			if err != nil || len(configured) != 1 {
				t.Fatalf("routes=%d err=%v", len(configured), err)
			}
			req := newAdaptiveRequest(group, "public-alias", "", "/v1/responses", "", false, len(body), true)
			req.effortDisabled = true
			key := req.key(configured[0])
			if key.Model != "gpt-6.3-astra" || key.Effort != "persistent" {
				t.Fatalf("scheduler key=%+v", key)
			}
			defaultReq := newAdaptiveRequest(group, "public-alias", "", "/v1/responses", "", false, len(body), true)
			if key == defaultReq.key(configured[0]) {
				t.Fatal("persistent scheduler bucket must be isolated from unset effort")
			}
		})
	}
}
