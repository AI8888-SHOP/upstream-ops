package gateway

import (
	"context"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
