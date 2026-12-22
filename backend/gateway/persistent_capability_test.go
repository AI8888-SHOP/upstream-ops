package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

func persistentProbeServer(t *testing.T, handler func(w http.ResponseWriter, r *http.Request)) (*httptest.Server, *Service, *storage.GatewayGroup, []storage.GatewayRoute) {
	t.Helper()
	db := openGatewayTestDB(t)
	cipher, err := crypto.NewCipher("persistent-capability-test")
	if err != nil {
		t.Fatal(err)
	}
	secret, err := cipher.Encrypt("upstream-key")
	if err != nil {
		t.Fatal(err)
	}
	groups, routes := storage.NewGatewayGroups(db), storage.NewGatewayRoutes(db)
	providers := storage.NewGatewayProviders(db)
	upstream := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(upstream.Close)
	provider := &storage.GatewayProvider{Name: "persistent-source", BaseURL: upstream.URL, APIKeyCipher: secret, Enabled: true, ModelPolicy: storage.GatewayProviderModelPolicyAll, ConcurrencyLimit: 4}
	if err := providers.Create(provider); err != nil {
		t.Fatal(err)
	}
	svc := NewService(groups, nil, routes, storage.NewGatewayUsageLogs(db), nil, nil, nil, cipher, nil)
	svc.SetProviders(providers)
	group := &storage.GatewayGroup{Name: "persistent-probe", Status: storage.GatewayGroupStatusActive, RateSortDirection: "asc", GatewayPersistentCapabilityPolicy: storage.GatewayPersistentCapabilityPolicy{PersistentProbeEnabled: true, PersistentProbeIntervalMinutes: 10}}
	if err := groups.Create(group); err != nil {
		t.Fatal(err)
	}
	if err := routes.SaveForGroup(group.ID, []storage.GatewayRoute{{GatewayGroupID: group.ID, Position: 0, SourceKind: storage.GatewayRouteSourceProvider, GatewayProviderID: provider.ID, Enabled: true, ModelPolicy: storage.GatewayProviderModelPolicyAll, RateConvertMode: "custom", RateConvertValue: 1, BillingRateMultiplier: 1}}); err != nil {
		t.Fatal(err)
	}
	list, err := routes.ListByGroupID(group.ID)
	if err != nil {
		t.Fatal(err)
	}
	return upstream, svc, group, list
}

func TestPersistentCapabilityProbeModelAndStreamingStatus(t *testing.T) {
	var calls atomic.Int32
	var received map[string]any
	_, svc, group, routes := persistentProbeServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/responses" || r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("probe path=%s accept=%s", r.URL.Path, r.Header.Get("Accept"))
		}
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"status\":\"in_progress\"}}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
	})
	result, err := svc.ProbeRoutePersistentCapability(context.Background(), routes[0].ID, true, "")
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || !result.Supported || result.Status != "supported" || result.ProbeModel != "gpt-6.3-astra" {
		t.Fatalf("result=%+v calls=%d", result, calls.Load())
	}
	reasoning, _ := received["reasoning"].(map[string]any)
	if received["model"] != "gpt-6.3-astra" || received["stream"] != true || reasoning["effort"] != "disabled" {
		t.Fatalf("upstream payload=%v", received)
	}
	if result.NextProbeAt == nil || !result.NextProbeAt.After(time.Now()) {
		t.Fatalf("next_probe_at=%v", result.NextProbeAt)
	}
	list, err := svc.Routes.ListByGroupID(group.ID)
	if err != nil || len(list) != 1 || list[0].PersistentCapability == nil || !list[0].PersistentCapability.Supported {
		t.Fatalf("list=%+v err=%v", list, err)
	}
	// A non-forced probe within the interval must be served from persisted state.
	cached, err := svc.ProbeRoutePersistentCapability(context.Background(), routes[0].ID, false, "")
	if err != nil || calls.Load() != 1 || !cached.FromCache {
		t.Fatalf("cached=%+v calls=%d err=%v", cached, calls.Load(), err)
	}
}

func TestPersistentCapabilityDistinguishesRejectedAndTransient(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantStatus string
		supported  bool
	}{
		{"reasoning rejected", 400, `{"error":{"type":"invalid_request_error","code":"unsupported_value","message":"The requested reasoning effort is not supported"}}`, "unsupported", false},
		{"persistent wire rejected", 400, `{"error":{"message":"persistent is not supported for this model"}}`, "unsupported", false},
		{"http 200 stream rejected", 200, "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"unsupported_value\",\"message\":\"requested reasoning effort is not supported\"}}}\n\n", "unsupported", false},
		{"auth is transient", 401, `{"error":{"message":"invalid api key"}}`, "unknown", false},
		{"server outage is transient", 503, `{"error":{"message":"upstream unavailable"}}`, "unknown", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, svc, _, routes := persistentProbeServer(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 200 {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			result, err := svc.ProbeRoutePersistentCapability(context.Background(), routes[0].ID, true, "")
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != tc.wantStatus || result.Supported != tc.supported {
				t.Fatalf("result=%+v want status=%s supported=%v", result, tc.wantStatus, tc.supported)
			}
			if !tc.supported && result.Status == "unsupported" && result.Reason == "" {
				t.Fatal("missing rejection reason")
			}
		})
	}
}

func TestPersistentCapabilityWorkerRespectsGroupSwitchAndInterval(t *testing.T) {
	var calls atomic.Int32
	_, svc, group, _ := persistentProbeServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
	})
	group.PersistentProbeEnabled = false
	if err := svc.Groups.Update(group); err != nil {
		t.Fatal(err)
	}
	svc.RunPersistentCapabilityProbes(context.Background())
	if calls.Load() != 0 {
		t.Fatalf("disabled group probed: %d", calls.Load())
	}
	group.PersistentProbeEnabled = true
	if err := svc.Groups.Update(group); err != nil {
		t.Fatal(err)
	}
	svc.RunPersistentCapabilityProbes(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("enabled group calls=%d", calls.Load())
	}
	svc.RunPersistentCapabilityProbes(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("interval ignored: calls=%d", calls.Load())
	}
}

func TestPersistentCapabilityPrioritizesSupportedRoute(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{ID: 3, GatewaySchedulerPolicy: storage.GatewaySchedulerPolicy{SchedulingMode: "cost"}}
	now := time.Now()
	routes := make([]ScoredRoute, 3)
	for i := range routes {
		routes[i] = ScoredRoute{Route: storage.GatewayRoute{ID: uint(i + 1), Weight: 1, Position: i + 1, Enabled: true}, EffectiveRate: .05 + float64(i)*.01, BillingRate: .05 + float64(i)*.01}
	}
	routes[2].Route.PersistentCapability = &storage.GatewayRoutePersistentCapability{RouteID: 3, Status: "supported", Supported: true}
	routes[1].Route.PersistentCapability = &storage.GatewayRoutePersistentCapability{RouteID: 2, Status: "unsupported", Supported: false}
	persistent := newAdaptiveRequest(group, "gpt-6.3-astra", "", "/v1/responses", "p", false, 100, false)
	persistent.effortDisabled = true
	ordered := rt.orderDispatchCandidates(routes, persistent, nil, true, now)
	if len(ordered) != 3 || ordered[0].Route.ID != 3 {
		t.Fatalf("persistent order=%v, want supported route 3 first", routeIDs(ordered))
	}
	normal := newAdaptiveRequest(group, "gpt-6.3-astra", "high", "/v1/responses", "n", false, 100, false)
	ordered = rt.orderDispatchCandidates(routes, normal, nil, true, now)
	if ordered[0].Route.ID != 1 {
		t.Fatalf("normal order=%v changed", routeIDs(ordered))
	}
}

func TestPersistentCapabilityAliasAndUnsupportedFallback(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{ID: 9, GatewaySchedulerPolicy: storage.GatewaySchedulerPolicy{SchedulingMode: "cost"}, ModelMappingJSON: `{"astra":"gpt-6.3-astra"}`}
	routes := []ScoredRoute{
		{Route: storage.GatewayRoute{ID: 1, Enabled: true, PersistentCapability: &storage.GatewayRoutePersistentCapability{Status: "unsupported"}}, EffectiveRate: .01, BillingRate: .01},
		{Route: storage.GatewayRoute{ID: 2, Enabled: true, PersistentCapability: &storage.GatewayRoutePersistentCapability{Status: "supported", Supported: true}}, EffectiveRate: .02, BillingRate: .02},
	}
	req := newAdaptiveRequest(group, "astra", "", "/v1/responses", "alias", false, 100, false)
	req.effortDisabled = true
	ordered := rt.orderDispatchCandidates(routes, req, nil, true, time.Now())
	if len(ordered) != 2 || ordered[0].Route.ID != 2 || ordered[1].Route.ID != 1 {
		t.Fatalf("order=%v", routeIDs(ordered))
	}
	if !strings.Contains(fmt.Sprint(ordered), "") {
		t.Fatal()
	}
}
