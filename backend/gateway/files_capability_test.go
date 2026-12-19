package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestFilesCapabilityProbeDistinguishesSub2APIAndOldEndpoint(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		supported bool
	}{
		{"current_sub2api_invalid_mp4", 400, `{"error":{"type":"invalid_request_error","code":"invalid_file_format","message":"file must be an MP4 video: missing ftyp box"}}`, true},
		{"current_sub2api_disabled", 404, `{"error":{"type":"not_found_error","code":"files_disabled","message":"Files API is not enabled"}}`, false},
		{"old_endpoint_not_found", 404, `404 page not found`, false},
		{"method_not_allowed", 405, `{"error":{"message":"method not allowed"}}`, false},
		{"success", 200, `{"id":"file-1","object":"file"}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := filesProbeSupported(tc.status, []byte(tc.body)); got != tc.supported {
				t.Fatalf("supported=%v want %v", got, tc.supported)
			}
		})
	}
}

func TestFileUploadSkipsOldRouteAndUsesSupportedRoute(t *testing.T) {
	var oldUploads, supportedUploads, supportedDeletes atomic.Int32
	f := newVideoTestFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/files" {
			oldUploads.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "404 page not found")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/files" {
			supportedUploads.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			// A valid multipart request for this endpoint receives the sub2api
			// invalid_file_format response when MP4 validation runs.
			body := `{"error":{"type":"invalid_request_error","code":"invalid_file_format","message":"file must be an MP4 video: missing ftyp box"}}`
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	// Make the first route (old) cheaper than the supported one. The capability
	// filter must consider compatibility before ordinary price ordering.
	routes, err := f.svc.Routes.ListByGroupID(f.group.ID)
	if err != nil || len(routes) != 2 {
		t.Fatalf("routes=%d err=%v", len(routes), err)
	}
	for i := range routes {
		if routes[i].ID == 1 {
			routes[i].Priority = 0
		}
	}
	if err := f.svc.Routes.SaveForGroup(f.group.ID, routes); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	routes, _ = f.svc.Routes.ListByGroupID(f.group.ID)
	for i := range routes {
		if routes[i].GatewayProviderID == 1 {
			f.svc.runtime().recordFilesCapability(&routes[i], nil, false, 404, "Not Found", now)
		}
	}
	body := "--b\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nuser_data\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"v.mp4\"\r\nContent-Type: video/mp4\r\n\r\nabc\r\n--b--\r\n"
	req := httptest.NewRequest(http.MethodPost, "/v1/files", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer video-client")
	req.Header.Set("Content-Type", "multipart/form-data; boundary=b")
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = req
	f.svc.runtime().HandleForward(c, "/v1/files", protocol.KindOpenAIChat)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_file_format") {
		t.Fatalf("upload status=%d body=%q", rec.Code, rec.Body.String())
	}
	if oldUploads.Load() != 0 {
		t.Fatalf("old incompatible route received %d upload(s)", oldUploads.Load())
	}
	if supportedUploads.Load() != 2 {
		// One capability probe and one actual upload; the old route receives no
		// probe because its incompatible result was cached before the request.
		t.Fatalf("supported route received %d upload(s)", supportedUploads.Load())
	}
	_ = supportedDeletes.Load()
}

func TestFilesCapabilityResultMarksOldRouteUnsupported(t *testing.T) {
	db := openGatewayTestDB(t)
	cipher, err := crypto.NewCipher("files-capability-test")
	if err != nil {
		t.Fatal(err)
	}
	secret, err := cipher.Encrypt("key")
	if err != nil {
		t.Fatal(err)
	}
	groups := storage.NewGatewayGroups(db)
	keys := storage.NewGatewayKeys(db)
	routes := storage.NewGatewayRoutes(db)
	group := &storage.GatewayGroup{Name: "files-probe", Status: storage.GatewayGroupStatusActive, RateSortDirection: "asc"}
	if err := groups.Create(group); err != nil {
		t.Fatal(err)
	}
	if err := keys.Create(&storage.GatewayKey{GroupID: group.ID, Name: "files-probe", KeyHash: HashAPIKey("files-probe"), KeyPrefix: "sk-p", KeyCipher: secret, Status: storage.GatewayKeyStatusActive}); err != nil {
		t.Fatal(err)
	}
	svc := NewService(groups, keys, routes, storage.NewGatewayUsageLogs(db), storage.NewModelPriceOverrides(db), storage.NewChannels(db), nil, cipher, nil)
	svc.SetProviders(storage.NewGatewayProviders(db))
	oldServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "404 page not found")
	}))
	defer oldServer.Close()
	newServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/files" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_file_format","message":"bad mp4"}}`)
	}))
	defer newServer.Close()
	var inputs []storage.GatewayRoute
	for i, base := range []string{oldServer.URL, newServer.URL} {
		p := &storage.GatewayProvider{Name: "probe-" + string(rune('a'+i)), BaseURL: base, APIKeyCipher: secret, Enabled: true, ModelPolicy: storage.GatewayProviderModelPolicyAll}
		if err := svc.Providers.Create(p); err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, storage.GatewayRoute{GatewayGroupID: group.ID, Position: i, SourceKind: storage.GatewayRouteSourceProvider, GatewayProviderID: p.ID, Enabled: true, UpstreamProtocol: storage.GatewayUpstreamProtocolOpenAIChat, RateConvertMode: "custom", RateConvertValue: float64(i + 1), BillingRateMultiplier: float64(i + 1)})
	}
	if err := routes.SaveForGroup(group.ID, inputs); err != nil {
		t.Fatal(err)
	}
	results, err := svc.Admin.ProbeGroupFilesCapabilities(context.Background(), group.ID, true)
	if err != nil || len(results) != 2 {
		t.Fatalf("results=%v err=%v", results, err)
	}
	if results[0].Supported || results[0].StatusCode != 404 {
		t.Fatalf("old route=%+v", results[0])
	}
	if !results[1].Supported || results[1].StatusCode != 400 {
		t.Fatalf("new route=%+v", results[1])
	}
	// Subsequent default probe uses cached results instead of hitting servers.
	cached, err := svc.Admin.ProbeGroupFilesCapabilities(context.Background(), group.ID, false)
	if err != nil || len(cached) != 2 || !cached[0].FromCache || !cached[1].FromCache {
		t.Fatalf("cached=%v err=%v", cached, err)
	}
}

func TestFileUploadFailsClosedWhenOnlyRouteDoesNotSupportFiles(t *testing.T) {
	var calls atomic.Int32
	f := newVideoTestFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "404 page not found")
	})
	routes, err := f.svc.Routes.ListByGroupID(f.group.ID)
	if err != nil || len(routes) == 0 {
		t.Fatalf("routes=%d err=%v", len(routes), err)
	}
	now := time.Now()
	route := routes[0]
	f.svc.runtime().recordFilesCapability(&route, nil, false, 404, "Not Found", now)
	for i := range routes {
		if routes[i].ID != route.ID && routes[i].Enabled {
			routes[i].Enabled = false
		}
	}
	if err := f.svc.Routes.SaveForGroup(f.group.ID, routes); err != nil {
		t.Fatal(err)
	}
	rec := videoTestRequestWithPath(f.svc, http.MethodPost, "/v1/files", "--b\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nuser_data\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"v.mp4\"\r\nContent-Type: video/mp4\r\n\r\nabc\r\n--b--\r\n", "video-client", "multipart/form-data; boundary=b")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "no upstream route supports temporary files") {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	_ = calls.Load()
}

func videoTestRequestWithPath(svc *Service, method, path, body, key, contentType string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, path, strings.NewReader(body))
	c.Request.Header.Set("Authorization", "Bearer "+key)
	c.Request.Header.Set("Content-Type", contentType)
	svc.HandleForward(c, path, protocol.KindOpenAIChat)
	return w
}
