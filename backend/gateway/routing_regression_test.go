package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func TestUnifiedLaunchCount(t *testing.T) {
	s := &forwardRequestTiming{}
	ctx := context.WithValue(context.Background(), requestTimingKey{}, s)
	for i := 0; i < 4; i++ {
		if (claimRequestAttempt(ctx, 2) == nil) != (i < 2) {
			t.Fatal(i)
		}
	}
	if s.attempts.Load() != 2 {
		t.Fatal(s.attempts.Load())
	}
}

func TestUnsupportedBeforePricing(t *testing.T) {
	rt, _, _, c := adaptiveFixture()
	routes := []storage.GatewayRoute{c[0].Route, c[1].Route}
	now := time.Now()
	rt.unsupported.observe(&routes[0], "a", 404, false, `{"error":{"code":"model_not_found"}}`, now)
	for model, want := range map[string]int{"a": 1, "b": 2} {
		got, err := rt.filterRoutesForRequestedModel(routes, model, nil)
		if err != nil || len(got) != want {
			t.Fatal(model, got, err)
		}
	}
	if rt.unsupported.blocked(exclusionFor(&routes[0], "a"), now.Add(5*time.Minute)) {
		t.Fatal("expiry")
	}
}

func TestLongResponsesHeartbeatPrefix(t *testing.T) {
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	v := mustResponseValidator(t, 128, time.Hour, responseRuleSpec{ID: 6, Name: "blocked", Enabled: true, Pattern: "blocked", Target: "raw_body"})
	g := newStreamPrefixGateWriter(ctx.Writer, v.NewStreamValidator("openai_responses", "gpt-test"))
	data := []byte(strings.Repeat(": ping\n\n", maxResponsesPreCommitBytes/8+1))
	if n, err := g.Write(data); err != nil || n != len(data) || len(g.buffer) > maxResponsesPreCommitBytes {
		t.Fatal(n, err)
	}
	g.Lose()
}

func TestBalancedBufferedRequestsUseCacheScheduler(t *testing.T) {
	rt, group, _, routes := adaptiveFixture()
	now := time.Now()
	group.CacheHitRatePriorityEnabled = true
	_, _, eligible := rt.shouldUseCoordinatedForward(group, nil, hedgeRequest{Path: "/v1/chat/completions", Model: "m", Stream: false})
	adaptive := newAdaptiveRequest(group, "m", "high", "/v1/chat/completions", "buffered", false, 1024, eligible)
	for i := range routes {
		hit := []int{70, 90, 80}[i]
		seedAdaptive(rt, adaptive, routes[i], now, 1000, 20, 0)
		o := &schedulerObservation{stats: rt.schedulingStatistics(), key: adaptive.key(routes[i].Route)}
		o.markUpstreamStarted()
		o.recordCache(UsageTokens{CacheReadTokens: hit, InputTokens: 100 - hit}, now)
	}
	got := rt.orderDispatchCandidates(routes, adaptive, nil, true, now)
	if len(got) != 2 || got[0].Route.ID != 2 || got[0].Decision == nil || got[0].Decision.CacheHit != .9 {
		t.Fatalf("buffered candidates: %v", routeIDs(got))
	}
}

func TestSchedulerUsesExactBufferedFirstByteTTFT(t *testing.T) {
	rt, _, r, cs := adaptiveFixture()
	now := time.Now()
	o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(cs[0].Route), started: now}
	o.markUpstreamStarted()
	o.firstAt(37)
	e := rt.schedulingStatistics().estimate(r.key(cs[0].Route), now, 5, 1)
	if e.FirstSamples != 1 || e.MeanMS != 37 {
		t.Fatalf("buffered TTFT samples=%d mean=%v want 1/37", e.FirstSamples, e.MeanMS)
	}
}

func TestSparseRecentWindowFallsBackToHistoricalCacheSamples(t *testing.T) {
	rt, _, r, cs := adaptiveFixture()
	now := time.Now()
	past := now.Add(-10 * time.Minute)
	seedAdaptive(rt, r, cs[0], past, 1000, 20, 0)
	for i := 0; i < 20; i++ {
		o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(cs[0].Route)}
		o.markUpstreamStarted()
		o.recordCache(UsageTokens{CacheReadTokens: 90, InputTokens: 10}, past)
	}
	e := rt.schedulingStatistics().estimate(r.key(cs[0].Route), now, 5, 10)
	if e.CacheTotal != 2000 || e.CacheRead != 1800 {
		t.Fatalf("cache history fallback=%g/%g want 1800/2000", e.CacheRead, e.CacheTotal)
	}
}

func TestCacheHistoryAbsenceAndMeasuredZero(t *testing.T) {
	for _, tc := range []struct {
		name                string
		recent              int
		wantRead, wantTotal float64
	}{
		{"no_token_observation", 0, 1800, 2000}, {"recent_two_zero_hits", 2, 0, 200}, {"single_zero_hit", 1, 0, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt, _, r, cs := adaptiveFixture()
			now := time.Unix(1800000000, 0)
			past := now.Add(-10 * time.Minute)
			key := r.key(cs[0].Route)
			sample := func(at time.Time, v UsageTokens) {
				o := &schedulerObservation{stats: rt.schedulingStatistics(), key: key}
				o.markUpstreamStarted()
				o.recordCache(v, at)
			}
			seedAdaptive(rt, r, cs[0], past, 1000, 20, 0)
			for i := 0; i < 20; i++ {
				sample(past, UsageTokens{InputTokens: 10, CacheReadTokens: 90})
			}
			seedAdaptive(rt, r, cs[0], now, 500, 20, 0)
			for i := 0; i < 20; i++ {
				if i < tc.recent {
					sample(now, UsageTokens{InputTokens: 100, CacheReadTokens: 0})
				} else {
					sample(now, UsageTokens{})
				}
			}
			e := rt.schedulingStatistics().estimate(key, now, 5, 10)
			if e.CacheRead != tc.wantRead || e.CacheTotal != tc.wantTotal || e.MeanMS != 500 || e.Samples != 20 {
				t.Fatalf("got cache=%g/%g TTFT=%g samples=%d", e.CacheRead, e.CacheTotal, e.MeanMS, e.Samples)
			}
		})
	}
}

func TestResponseFileReferenceRecognizesServerVideoRead(t *testing.T) {
	body := []byte(`{"tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"server","file_id":"file-abc"},{"type":"input_text","text":"inspect"}]}]}`)
	if got := responseFileReference(body); got != "file-abc" {
		t.Fatalf("file reference=%q", got)
	}
	for _, body := range []string{
		`{"tools":[{"type":"function","name":"video_read"}],"input":[]}`,
		`{"tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"assistant","content":[]}]}`,
	} {
		if got := responseFileReference([]byte(body)); got != "" {
			t.Fatalf("unexpected reference %q", got)
		}
	}
}

func TestPathForKeepsFilesEndpoint(t *testing.T) {
	for _, path := range []string{"/v1/files", "/v1/files/file-abc"} {
		if got := protocol.PathFor(protocol.KindOpenAIChat, path); got != path {
			t.Fatalf("PathFor(%q)=%q", path, got)
		}
	}
}

func TestFileBindingPinsRouteAndExpires(t *testing.T) {
	s := &Service{fileRouteBindings: map[fileRouteBindingKey]fileRouteBindingEntry{}}
	now := time.Now()
	s.rememberFileRouteBinding(7, 11, 9, "file-abc", now)
	if got := s.lookupFileRouteBinding(7, 11, "file-abc", now.Add(time.Minute)); got != 9 {
		t.Fatalf("route=%d", got)
	}
	if got := s.lookupFileRouteBinding(7, 12, "file-abc", now); got != 0 {
		t.Fatalf("cross-key lookup=%d", got)
	}
	if got := s.lookupFileRouteBinding(7, 11, "file-abc", now.Add(fileRouteBindingTTL+time.Second)); got != 0 {
		t.Fatalf("expired lookup=%d", got)
	}
}

func TestFileBindingDisplacesCachePriorityForVideoRead(t *testing.T) {
	rt, _, r, candidates := adaptiveFixture()
	r.group.SchedulingMode = "balanced"
	r.group.CacheHitRatePriorityEnabled = true
	now := time.Now()
	for i := range candidates {
		seedAdaptive(rt, r, candidates[i], now, 1000, 20, 0)
		o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(candidates[i].Route)}
		hit := 10 + 80*i
		o.recordCache(UsageTokens{CacheReadTokens: hit, InputTokens: 100 - hit}, now)
	}
	affinity := &routeAffinityContext{FileRouteID: 1}
	ordered := rt.orderDispatchCandidates(candidates, r, affinity, true, now)
	if len(ordered) != 2 || ordered[0].Route.ID != 1 {
		t.Fatalf("file-pinned route not first: %v", routeIDs(ordered))
	}
}

func TestFilesRouterRegistersTemporaryEndpoint(t *testing.T) {
	r := gin.New()
	RegisterPublic(r, &Service{})
	routes := r.Routes()
	want := map[string]bool{"POST /v1/files": false, "DELETE /v1/files/:file_id": false}
	for _, route := range routes {
		key := route.Method + " " + route.Path
		if _, ok := want[key]; ok {
			want[key] = true
		}
	}
	for key, found := range want {
		if !found {
			t.Fatalf("missing route %s", key)
		}
	}
}

func TestFileUploadAndDeleteUseBoundRouteAndNoRetry(t *testing.T) {
	f := newVideoTestFixture(t, true, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("route 1 called for %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "wrong route")
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/files" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"file-route-2","object":"file","status":"processed"}`)
			return
		}
		if r.URL.Path == "/v1/files/file-route-2" && r.Method == http.MethodDelete {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"file-route-2","deleted":true}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	// Make route 2 the first route for the upload, then verify later Responses
	// and DELETE calls stay on route 2 even if route 1 becomes cheaper.
	routes, err := f.svc.Routes.ListByGroupID(f.group.ID)
	if err != nil || len(routes) != 2 {
		t.Fatalf("routes=%d err=%v", len(routes), err)
	}
	routes[0].RateLimitAutoDisabled = false
	routes[0].Priority = 0
	routes[1].Priority = 1
	if err := f.svc.Routes.SaveForGroup(f.group.ID, []storage.GatewayRoute{routes[1], routes[0]}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := range routes {
		n := routes[i]
		f.svc.runtime().recordFilesCapability(&n, nil, n.ID == routes[1].ID, 200, "fixture", now)
	}
	body := "--b\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nuser_data\r\n--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"v.mp4\"\r\nContent-Type: video/mp4\r\n\r\nabc\r\n--b--\r\n"
	req := httptest.NewRequest(http.MethodPost, "/v1/files", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer video-client")
	req.Header.Set("Content-Type", "multipart/form-data; boundary=b")
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = req
	f.svc.runtime().HandleForward(c, "/v1/files", protocol.KindOpenAIChat)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "file-route-2") {
		t.Fatalf("upload status=%d body=%q", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodDelete, "/v1/files/file-route-2", nil)
	c.Request.Header.Set("Authorization", "Bearer video-client")
	f.svc.runtime().HandleForward(c, "/v1/files/file-route-2", protocol.KindOpenAIChat)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "deleted") {
		t.Fatalf("delete status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestVideoReadResponsesStaysOnFileRouteAfterCheaperRouteAvailable(t *testing.T) {
	rt, _, r, candidates := adaptiveFixture()
	r.group.SchedulingMode = "balanced"
	r.group.CacheHitRatePriorityEnabled = true
	now := time.Now()
	for i := range candidates {
		seedAdaptive(rt, r, candidates[i], now, 1000, 20, 0)
		o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(candidates[i].Route)}
		hit := 90 - 25*i
		o.recordCache(UsageTokens{CacheReadTokens: hit, InputTokens: 100 - hit}, now)
	}
	body := `{"model":"m","tools":[{"type":"video_read","execution":"server"}],"input":[{"role":"user","content":[{"type":"input_video_reference","execution":"server","file_id":"file-route-from-upload"}]}]}`
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	rt.rememberFileRouteBinding(r.group.ID, 1, 1, "file-route-from-upload", now)
	affinity := rt.routeAffinityForAnalyzedRequest(c, 1, r.group.ID, string(protocol.KindOpenAIResponses), "m", []byte(body), "")
	if affinity.FileRouteID != 1 {
		t.Fatalf("file route pin=%d affinity=%+v", affinity.FileRouteID, affinity)
	}
	ordered := rt.orderDispatchCandidates(candidates, r, &affinity, true, now)
	if len(ordered) != 2 || ordered[0].Route.ID != 1 {
		t.Fatalf("video_read did not use file route: %v", routeIDs(ordered))
	}
}
