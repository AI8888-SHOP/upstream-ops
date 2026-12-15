package gateway

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func cachePriorityCandidates(rates ...float64) []ScoredRoute {
	out := make([]ScoredRoute, 0, len(rates))
	for i, rate := range rates {
		out = append(out, ScoredRoute{Route: storage.GatewayRoute{
			ID: uint(i + 1), Position: i, Enabled: true,
			SourceKind: storage.GatewayRouteSourceMonitor, SourceChannelID: uint(i + 1),
			CacheHealthHitRate: rate, CacheHealthRequestCount: 200,
		}})
	}
	return out
}

func routeIDs(candidates []ScoredRoute) []uint {
	ids := make([]uint, 0, len(candidates))
	for _, candidate := range candidates {
		ids = append(ids, candidate.Route.ID)
	}
	return ids
}

func assertRouteOrder(t *testing.T, got []ScoredRoute, want []uint) {
	t.Helper()
	ids := routeIDs(got)
	if len(ids) != len(want) {
		t.Fatalf("order=%v want=%v", ids, want)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("order=%v want=%v", ids, want)
		}
	}
}

// 开启后按缓存命中率从高到低排序；关闭时保持原顺序。
func TestCacheHitRatePriorityOrdersCandidates(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{Name: "cache-priority", CacheHitRatePriorityEnabled: true}
	assertRouteOrder(t, rt.applyCacheHitRatePriority(cachePriorityCandidates(10, 90, 50), group, 0), []uint{2, 3, 1})

	off := &storage.GatewayGroup{Name: "cache-priority-off"}
	assertRouteOrder(t, rt.applyCacheHitRatePriority(cachePriorityCandidates(10, 90, 50), off, 0), []uint{1, 2, 3})
}

// 样本不足的渠道使用中性分：既不抢已验证的高命中渠道，也不被排到已知低命中之后。
func TestCacheHitRatePriorityKeepsColdRoutesNeutral(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{Name: "cache-priority", CacheHitRatePriorityEnabled: true}
	candidates := cachePriorityCandidates(10, 90)
	candidates[0].Route.CacheHealthRequestCount = 2 // 样本不足 → 中性 50
	assertRouteOrder(t, rt.applyCacheHitRatePriority(candidates, group, 0), []uint{2, 1})
}

// 兜底分区不受影响：命中率再高也不会排到普通渠道前面。
func TestCacheHitRatePriorityKeepsReserveLast(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{Name: "cache-priority", CacheHitRatePriorityEnabled: true}
	candidates := cachePriorityCandidates(10, 90, 20, 99)
	candidates[2].Route.FallbackOnly = true
	candidates[3].Route.FallbackOnly = true
	assertRouteOrder(t, rt.applyCacheHitRatePriority(candidates, group, 0), []uint{2, 1, 4, 3})
}

// 会话亲和锁定的路由保持普通分区首位。
func TestCacheHitRatePriorityKeepsAffinityFirst(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{Name: "cache-priority", CacheHitRatePriorityEnabled: true}
	assertRouteOrder(t, rt.applyCacheHitRatePriority(cachePriorityCandidates(10, 90, 60), group, 1), []uint{1, 2, 3})
}

// 并发打满的渠道即使命中率最高也要让位。
func TestCacheHitRatePriorityYieldsWhenSaturated(t *testing.T) {
	rt := (&Service{}).runtime()
	group := &storage.GatewayGroup{Name: "cache-priority", CacheHitRatePriorityEnabled: true}
	candidates := cachePriorityCandidates(95, 40)
	registry := rt.upstreamConcurrencyRegistry()
	identity := loadBalanceIdentity(&candidates[0].Route)
	release, err := registry.acquire(context.Background(), upstreamConcurrencyKey{Kind: identity.Kind, ID: identity.ID}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	assertRouteOrder(t, rt.applyCacheHitRatePriority(candidates, group, 0), []uint{2, 1})
}

// 占比上限：优先渠道不会被独占，超出部分轮转到后面的渠道。
func TestCacheHitRatePriorityShareCapRotates(t *testing.T) {
	rt := (&Service{}).runtime()
	share := 60
	group := &storage.GatewayGroup{ID: 7, Name: "cache-priority", CacheHitRatePriorityEnabled: true, CacheHitRatePrioritySharePercent: &share}
	lead := map[uint]int{}
	for i := 0; i < 100; i++ {
		ordered := rt.applyCacheHitRatePriority(cachePriorityCandidates(90, 30), group, 0)
		lead[ordered[0].Route.ID]++
	}
	if lead[1] != 60 || lead[2] != 40 {
		t.Fatalf("lead distribution=%v want route1=60 route2=40", lead)
	}
}

// Balanced preserves request-specific cache→TTFT→rate order while enforcing
// the configured traffic share at the final dispatch boundary.
func TestBalancedFinalDispatchHonorsCacheShareRotation(t *testing.T) {
	rt, g, req, _ := adaptiveFixture()
	share := 60
	g.CacheHitRatePriorityEnabled = true
	g.CacheHitRatePrioritySharePercent = &share
	g.MaxBillingRateMultiplier = .05
	now := time.Unix(1800000000, 0)
	cs := cachePriorityCandidates(10, 10, 10)
	for i := range cs {
		cs[i].EffectiveRate = .02
		cs[i].BillingRate = .02
		seedAdaptive(rt, req, cs[i], now, 1000, 20, 0)
		hit := []int{99, 90, 70}[i]
		o := &schedulerObservation{stats: rt.schedulingStatistics(), key: req.key(cs[i].Route)}
		o.markUpstreamStarted()
		o.recordCache(UsageTokens{CacheReadTokens: hit, InputTokens: 100 - hit}, now)
	}
	got := map[uint]int{}
	for i := 0; i < 100; i++ {
		req.requestID = fmt.Sprintf("cache-share-%d", i)
		ordered := rt.orderDispatchCandidates(cs, req, nil, true, now)
		got[ordered[0].Route.ID]++
	}
	t.Logf("balanced share distribution=%v", got)
	if got[1] != 60 || got[2] != 20 || got[3] != 20 {
		t.Fatalf("balanced ignored cache share: got=%v want route1=60 route2=20 route3=20", got)
	}
}

// The share limit may select only an available primary. Keep other routes
// for failover, even if they cannot lead a share slot.
func TestBalancedShareEligibility(t *testing.T) {
	for _, tc := range []string{"outage", "saturated", "previous_failure", "reserve", "only_one_healthy", "recovery", "retry"} {
		t.Run(tc, func(t *testing.T) {
			rt, g, r, _ := adaptiveFixture()
			share := 60
			g.CacheHitRatePriorityEnabled = true
			g.CacheHitRatePrioritySharePercent = &share
			now := time.Now()
			cs := cachePriorityCandidates(10, 20, 30)
			a := &routeAffinityContext{}
			for i := range cs {
				cs[i].EffectiveRate = .02
				cs[i].BillingRate = .02
				failures := 0
				if (tc == "outage" && i == 2) || (tc == "only_one_healthy" && i > 0) {
					failures = 20
				}
				seedAdaptive(rt, r, cs[i], now, 1000, 20, failures)
				if failures == 0 {
					hit := []int{99, 90, 70}[i]
					o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(cs[i].Route)}
					o.markUpstreamStarted()
					o.recordCache(UsageTokens{InputTokens: 100 - hit, CacheReadTokens: hit}, now)
				}
			}
			want := [3]int{60, 40, 0}
			switch tc {
			case "saturated":
				k := loadBalanceIdentity(&cs[2].Route)
				release, err := rt.upstreamConcurrencyRegistry().acquire(context.Background(), upstreamConcurrencyKey{Kind: k.Kind, ID: k.ID}, 1)
				if err != nil {
					t.Fatal(err)
				}
				defer release()
			case "previous_failure", "retry":
				a.RetryKeys = []routeAffinityKey{{GatewayKeyID: 1, GroupID: g.ID, Protocol: "openai_chat", Model: "m", Fingerprint: "share"}}
				rt.rememberRequestRouteFailure(a, 3)
			case "reserve":
				cs[2].Route.FallbackOnly = true
			case "only_one_healthy":
				want = [3]int{100, 0, 0}
			case "recovery":
				a.Recovery = true
				a.RecoveryRouteID = 2
				want = [3]int{0, 100, 0}
			}
			var leads [3]int
			for i := 0; i < 100; i++ {
				r.requestID = fmt.Sprintf("share-guard-%d", i)
				got := rt.orderDispatchCandidates(cs, r, a, tc != "retry", now)
				if len(got) != 3 {
					t.Fatalf("lost failover candidates %v", routeIDs(got))
				}
				leads[got[0].Route.ID-1]++
				for j, c := range got {
					if c.Decision == nil || c.Decision.Rank != j+1 {
						t.Fatalf("rank at %d: %+v", j, c.Decision)
					}
				}
			}
			t.Logf("first choices %v", leads)
			if leads != want {
				t.Fatalf("got %v, want %v", leads, want)
			}
		})
	}
}

func TestBalancedFinalDispatch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		legacy   bool
		pref     uint
		priority bool
		recovery bool
		want     []uint
	}{
		{"cache_ttft_rate", true, 0, false, false, []uint{4, 3, 2, 1, 5}},
		{"affinity", true, 1, false, false, []uint{4, 3, 2, 1, 5}},
		{"manual_priority", false, 0, true, false, []uint{4, 3, 2, 1, 5}},
		{"recovery", true, 2, false, true, []uint{2, 4, 3, 1, 5}},
		{"reserve_rank", false, 0, false, false, []uint{4, 3, 2, 1, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt, g, r, _ := adaptiveFixture()
			g.SchedulingPremiumPercent = 200
			g.MaxBillingRateMultiplier = .05
			g.CacheHitRatePriorityEnabled = tc.legacy
			now := time.Now()
			cs := cachePriorityCandidates(99, 10, 10, 10, 99, 100)
			for i := range cs {
				cs[i].EffectiveRate = []float64{.02, .02, .03, .01, .04, .07}[i]
				cs[i].BillingRate = cs[i].EffectiveRate
				cs[i].Route.FallbackOnly = i == 4
				hit := []int{70, 90, 90, 90, 99, 100}[i]
				ms := []float64{1000, 5000, 2000, 2000, 100, 50}[i]
				seedAdaptive(rt, r, cs[i], now, ms, 20, 0)
				o := &schedulerObservation{stats: rt.schedulingStatistics(), key: r.key(cs[i].Route)}
				o.markUpstreamStarted()
				o.recordCache(UsageTokens{CacheReadTokens: hit, InputTokens: 100 - hit}, now)
			}
			if tc.priority {
				cs[0].Route.Priority = 1
			}
			a := &routeAffinityContext{PreferredRouteID: tc.pref, Recovery: tc.recovery}
			if tc.recovery {
				a.RecoveryRouteID = tc.pref
			}
			got := rt.orderDispatchCandidates(cs, r, a, true, now)
			assertRouteOrder(t, got, tc.want)
			for i, c := range got {
				if c.Decision == nil || c.Decision.Rank != i+1 {
					t.Errorf("route %d has wrong rank at %d: %+v", c.Route.ID, i+1, c.Decision)
				}
			}
		})
	}
}
func TestFilteredModelNotRevivedByRecovery(t *testing.T) {
	rt, _, _, cs := adaptiveFixture()
	now := time.Now()
	routes := []storage.GatewayRoute{cs[0].Route, cs[1].Route}
	for i := range routes {
		rt.unsupported.observe(&routes[i], "m", 404, false, "{\"error\":{\"code\":\"model_not_found\"}}", now)
	}
	filtered, err := rt.filterRoutesForRequestedModel(routes, "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := rt.recoverWhenAllRoutesRestricted(filtered, "m", nil, now); len(got) != 0 {
		t.Fatal("unsupported routes re-entered candidates")
	}
}
