package gateway

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"sort"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

type schedulingDecision struct {
	CacheSamples   int     `json:"cache_samples"`
	CacheWindow    int     `json:"cache_window_minutes"`
	AttemptLimit   int     `json:"attempt_limit,omitempty"`
	Remaining      *int    `json:"remaining_at_log,omitempty"`
	Successes      int     `json:"successes"`
	CacheHit       float64 `json:"cache_hit_ratio"`
	CacheInput     float64 `json:"cache_input_tokens"`
	Rank           int     `json:"rank"`
	OverLimit      []uint  `json:"over_limit,omitempty"`
	Mode           string  `json:"mode"`
	Reason         string  `json:"reason"`
	Rate           float64 `json:"rate"`
	Ceiling        float64 `json:"ceiling"`
	Samples        int     `json:"samples"`
	FirstSamples   int     `json:"first_samples"`
	Window         int     `json:"window_minutes"`
	EstimatedMS    float64 `json:"estimated_ms"`
	MeanMS         float64 `json:"mean_ms"`
	P90MS          float64 `json:"p90_ms"`
	FailurePercent float64 `json:"failure_percent"`
	FailureWindow  int     `json:"failure_window_minutes"`
	FailureWaitMS  float64 `json:"failure_wait_ms"`
	Active         int     `json:"active"`
	Limit          int     `json:"limit"`
	Queued         int     `json:"queued"`
}

func (d *schedulingDecision) json() string {
	if d == nil {
		return ""
	}
	data, _ := json.Marshal(d)
	return string(data)
}

type adaptiveRequest struct {
	group                          *storage.GatewayGroup
	model, effort, path, requestID string
	effortDisabled                 bool
	effortExperimentalPersistent   bool
	thinking                       bool
	size                           uint8
	enabled, priced                bool
	ceiling                        float64
}

func newAdaptiveRequest(group *storage.GatewayGroup, model, effort, path, requestID string, thinking bool, size int, eligible bool) *adaptiveRequest {
	bucket := uint8(0)
	if size > 16*1024 {
		bucket = 1
	}
	if size > 64*1024 {
		bucket = 2
	}
	if size > 256*1024 {
		bucket = 3
	}
	return &adaptiveRequest{group: group, model: model, effort: effort, path: path, requestID: requestID, thinking: thinking, size: bucket,
		enabled: eligible && group != nil && (group.SchedulingMode == "balanced" || group.SchedulingMode == "latency")}
}

func (r *adaptiveRequest) key(route storage.GatewayRoute) schedulerStatsKey {
	model, _ := ResolveModel(r.model, ParseModelMapping(route.ModelMappingJSON), ParseModelMapping(r.group.ModelMappingJSON))
	if model == "" {
		model = r.model
	}
	credential := schedulerCredential(route.SourceAPIKeyCipher, "")
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		if decoded, err := hex.DecodeString(route.SchedulerCredential); err == nil {
			copy(credential[:], decoded)
		}
	}
	effort := ApplyModelReasoningEffort(r.effort, r.effortDisabled, r.effortExperimentalPersistent, model, r.model)
	return schedulerStatsKey{GroupID: r.group.ID, Source: loadBalanceIdentity(&route), Credential: credential,
		Model: model, Effort: ApplyThinkingEnabledEffortFallback(effort, r.thinking, model, r.model), Endpoint: r.path, Size: r.size}
}

func schedulerPositive(value, fallback, maximum int) int {
	if value <= 0 {
		return fallback
	}
	if value > maximum {
		return maximum
	}
	return value
}

// The first eligible pool establishes the ceiling for the entire request.
// Excluding a cheap route after a failure must never silently raise its budget.
func (r *adaptiveRequest) filter(candidates []ScoredRoute, affinity *routeAffinityContext) []ScoredRoute {
	if !r.enabled {
		return candidates
	}
	if !r.priced {
		baseline := math.Inf(1)
		for _, candidate := range candidates {
			if affinity != nil && affinity.Recovery && candidate.Route.ID == affinity.RecoveryRouteID && len(candidates) > 1 {
				continue
			}
			if validSchedulingRate(candidate.EffectiveRate) {
				baseline = math.Min(baseline, candidate.EffectiveRate)
			}
		}
		if math.IsInf(baseline, 1) {
			for _, candidate := range candidates {
				if validSchedulingRate(candidate.EffectiveRate) {
					baseline = math.Min(baseline, candidate.EffectiveRate)
				}
			}
		}
		premium := r.group.SchedulingPremiumPercent
		if math.IsNaN(premium) || math.IsInf(premium, 0) || premium < 0 {
			premium = 0
		}
		r.ceiling = baseline * (1 + math.Min(premium, 1000)/100)
		if math.IsInf(r.ceiling, 0) || math.IsNaN(r.ceiling) {
			r.ceiling = -1
		}
		if absolute := normalizeMaxBillingRateMultiplier(r.group.MaxBillingRateMultiplier); absolute > 0 {
			r.ceiling = math.Min(r.ceiling, absolute)
		}
		r.priced = true
	}
	out := make([]ScoredRoute, 0, len(candidates))
	for _, candidate := range candidates {
		if validSchedulingRate(candidate.EffectiveRate) && candidate.EffectiveRate <= r.ceiling+math.Abs(r.ceiling)*1e-12 {
			out = append(out, candidate)
		}
	}
	return out
}

func validSchedulingRate(rate float64) bool {
	return rate >= 0 && !math.IsNaN(rate) && !math.IsInf(rate, 0)
}

type adaptiveCandidate struct {
	candidate   ScoredRoute
	score       float64
	meets, full bool
	trained     bool
}

// orderDispatchCandidates is shared by the sequential and coordinated paths.
// Balanced already compares request-specific cache, TTFT and price. Replaying
// the legacy channel summary here would undo that order. Rank denotes position
// in this candidate list, not an attempt number (retries may reuse a route).
func (rt *Runtime) orderDispatchCandidates(candidates []ScoredRoute, r *adaptiveRequest, affinity *routeAffinityContext, initial bool, now time.Time) []ScoredRoute {
	var preferred, recovery uint
	if affinity != nil {
		preferred, recovery = affinity.PreferredRouteID, affinity.RecoveryRouteID
	}
	ordered := rt.orderAdaptiveCandidates(candidates, r, affinity, initial, now)
	if r.enabled && r.group.SchedulingMode == "balanced" {
		ordered = rt.filterPreviouslyFailedRequestRoutes(ordered, affinity)
		ordered = rt.rotateCachePriorityShare(ordered, r.group, recovery, affinity)
	} else {
		ordered = rt.applyCacheHitRatePriority(ordered, r.group, preferred)
		ordered = rt.orderExplicitRoutePriorities(ordered, recovery)
		ordered = rt.filterPreviouslyFailedRequestRoutes(ordered, affinity)
	}
	ordered = rt.persistentPreferenceCandidates(ordered, r, now)
	// File-backed video_read must stay on the route that accepted the upload.
	if filePin := fileRoutePin(affinity); filePin != 0 {
		for i := range ordered {
			if ordered[i].Route.ID == filePin {
				pin := ordered[i]
				ordered = append(ordered[:i], ordered[i+1:]...)
				ordered = append([]ScoredRoute{pin}, ordered...)
				break
			}
		}
	}
	for i := range ordered {
		if ordered[i].Decision != nil {
			ordered[i].Decision.Rank = i + 1
		}
	}
	return ordered
}

func fileRoutePin(affinity *routeAffinityContext) uint {
	if affinity == nil {
		return 0
	}
	return affinity.FileRouteID
}

func (rt *Runtime) orderAdaptiveCandidates(candidates []ScoredRoute, r *adaptiveRequest, affinity *routeAffinityContext, initial bool, now time.Time) []ScoredRoute {
	hasReserve := false
	for _, candidate := range candidates {
		if candidate.Route.FallbackOnly {
			hasReserve = true
			break
		}
	}
	if !hasReserve {
		return rt.orderCandidateTier(candidates, r, affinity, initial, now)
	}
	var normal, reserve []ScoredRoute
	for _, candidate := range candidates {
		if candidate.Route.FallbackOnly {
			reserve = append(reserve, candidate)
		} else {
			normal = append(normal, candidate)
		}
	}
	if len(normal) > 0 {
		normal = rt.orderCandidateTier(normal, r, affinity, initial, now)
	}
	if len(reserve) == 0 {
		return normal
	}
	// Explicit reserves may exceed the normal pool's relative price premium,
	// but never the group's absolute ceiling. Rank speed/load within each tier.
	backup := *r
	backup.priced = true
	backup.ceiling = math.MaxFloat64
	if r.group != nil && r.group.MaxBillingRateMultiplier > 0 {
		backup.ceiling = normalizeMaxBillingRateMultiplier(r.group.MaxBillingRateMultiplier)
	}
	filtered := reserve[:0]
	for _, candidate := range reserve {
		if validSchedulingRate(candidate.EffectiveRate) && candidate.EffectiveRate <= backup.ceiling {
			filtered = append(filtered, candidate)
		}
	}
	reserve = rt.orderCandidateTier(filtered, &backup, affinity, initial && len(normal) == 0, now)
	return append(normal, reserve...)
}

func (rt *Runtime) orderCandidateTier(candidates []ScoredRoute, r *adaptiveRequest, affinity *routeAffinityContext, initial bool, now time.Time) []ScoredRoute {
	if !r.enabled {
		if initial {
			return rt.orderLoadBalancedCandidates(candidates, r.group, affinity)
		}
		return candidates
	}
	beforeFilter := candidates
	candidates = r.filter(candidates, affinity)
	var over []uint
	for _, c := range beforeFilter {
		if !validSchedulingRate(c.EffectiveRate) || c.EffectiveRate > r.ceiling+math.Abs(r.ceiling)*1e-12 {
			over = append(over, c.Route.ID)
		}
	}
	if initial && affinity != nil && affinity.Recovery {
		allowed := false
		for _, candidate := range candidates {
			if candidate.Route.ID == affinity.RecoveryRouteID {
				allowed = true
				break
			}
		}
		if !allowed {
			// sortRoutesWithAffinity claimed a probe before price filtering.
			// Release that claim when the hard budget forbids sending it.
			rt.finishRouteAffinityProbe(affinity, affinity.RecoveryRouteID, false, nil, now)
			affinity.Recovery = false
			affinity.RecoveryRouteID = 0
			affinity.PreferredRouteID = 0
			affinity.PreservePreferred = false
		}
	}
	if len(candidates) == 0 {
		return candidates
	}
	window := schedulerPositive(r.group.SchedulingWindowMinutes, 5, 60)
	minimum := schedulerPositive(r.group.SchedulingMinSamples, 10, 1000)
	targetMS := float64(schedulerPositive(r.group.SchedulingTargetTTFTSec, 10, 300)) * 1000
	stats := rt.schedulingStatistics()
	registry := rt.upstreamConcurrencyRegistry()
	ranked := make([]adaptiveCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		key := r.key(candidate.Route)
		estimate := stats.estimate(key, now, window, minimum)
		confidence := math.Min(1, float64(estimate.FirstSamples)/float64(minimum))
		prediction := confidence*(estimate.MeanMS*0.7+estimate.P90MS*0.3) + (1-confidence)*targetMS*1.25
		failure := estimate.FailureRate
		if estimate.Samples == 0 {
			failure = 0.05
		}
		active, limit, queued := registry.snapshot(upstreamConcurrencyKey{Kind: key.Source.Kind, ID: key.Source.ID})
		if candidate.Route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
			limit = candidate.Route.SchedulerConcurrencyLimit
		}
		load := 1.0
		if limit > 0 {
			load += 0.5 * float64(active+queued) / float64(limit)
		} else {
			load += math.Min(1, float64(active)*0.03)
		}
		// Failed attempts have a cost even when they produced no token at all.
		failureCost := math.Max(estimate.FailureWaitMS, math.Max(30000, targetMS*2))
		score := (prediction + failure*failureCost) / math.Max(0.05, 1-failure) * load
		decision := &schedulingDecision{Mode: r.group.SchedulingMode, Reason: "latency", Rate: candidate.EffectiveRate, Ceiling: r.ceiling,
			Samples: estimate.Samples, FirstSamples: estimate.FirstSamples, Window: estimate.Window, EstimatedMS: score, MeanMS: estimate.MeanMS,
			P90MS: estimate.P90MS, FailurePercent: failure * 100, FailureWindow: estimate.FailureWindow, FailureWaitMS: estimate.FailureWaitMS,
			Active: active, Limit: limit, Queued: queued}
		decision.Successes = estimate.Successes
		decision.OverLimit = over
		decision.CacheInput = estimate.CacheTotal
		decision.CacheSamples, decision.CacheWindow = estimate.CacheSamples, estimate.CacheWindow
		if estimate.CacheTotal > 0 {
			decision.CacheHit = estimate.CacheRead / estimate.CacheTotal
		}
		candidate.Decision = decision
		candidate.StatisticsKey = key
		meets := estimate.FirstSamples >= minimum && prediction*load <= targetMS && failure <= 0.1
		if r.group.SchedulingMode == "balanced" {
			decision.Reason = "cache_ttft_rate"
		}
		if estimate.FirstSamples < minimum && (r.group.SchedulingMode != "balanced" || estimate.CacheTotal == 0) {
			decision.Reason = "cold_start"
		}
		ranked = append(ranked, adaptiveCandidate{candidate: candidate, score: score, meets: meets, full: queued > 0 || (limit > 0 && active >= limit)})
		ranked[len(ranked)-1].trained = estimate.FirstSamples >= minimum && failure <= 0.1
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		if a.full != b.full {
			return !a.full
		}
		// Unknown speed is not evidence that a source beats a measured,
		// reliable one. Limited exploration supplies those missing samples.
		if r.group.SchedulingMode == "balanced" {
			x, y := a.candidate.Decision, b.candidate.Decision
			// An outage must not borrow old latency samples to win over a live route.
			outageX, outageY := x.Samples >= minimum && x.Successes == 0, y.Samples >= minimum && y.Successes == 0
			if outageX != outageY {
				return !outageX
			}
			if x.CacheHit != y.CacheHit {
				return x.CacheHit > y.CacheHit
			}
			if (x.FirstSamples > 0) != (y.FirstSamples > 0) {
				return x.FirstSamples > 0
			}
			if x.MeanMS != y.MeanMS {
				return x.MeanMS < y.MeanMS
			}
			if a.candidate.EffectiveRate != b.candidate.EffectiveRate {
				return a.candidate.EffectiveRate < b.candidate.EffectiveRate
			}
			return routePriorityLess(a.candidate.Route.Priority, b.candidate.Route.Priority)
		}
		if a.trained != b.trained {
			return a.trained
		}
		if a.score != b.score {
			return a.score < b.score
		}
		return routeRateLess(a.candidate.Route, b.candidate.Route, a.candidate.EffectiveRate, b.candidate.EffectiveRate, false)
	})
	chosen := 0
	preferred := false
	if affinity != nil {
		for i, candidate := range ranked {
			if initial && affinity.Recovery && candidate.candidate.Route.ID == affinity.RecoveryRouteID {
				chosen = i
				preferred = true
				ranked[i].candidate.Decision.Reason = "recovery"
				break
			}
			if r.group.SchedulingMode != "balanced" && candidate.candidate.Route.ID == affinity.PreferredRouteID && !candidate.full && candidate.meets == ranked[0].meets && candidate.score <= ranked[0].score*1.15 {
				chosen = i
				preferred = true
				ranked[i].candidate.Decision.Reason = "affinity"
				break
			}
		}
	}
	// About 5% of new primaries sample a healthy, unsaturated under-observed
	// source within the same hard price envelope. Never multiply exploration
	// across retries or displace a competitive conversation binding.
	digest := sha256.Sum256([]byte(r.requestID))
	seed := binary.LittleEndian.Uint64(digest[:8])
	if initial && !preferred && seed%20 == 0 {
		cold := make([]int, 0, len(ranked))
		for i, candidate := range ranked {
			if !candidate.full && !candidate.candidate.Route.FallbackOnly && candidate.candidate.Decision.FirstSamples < minimum && candidate.candidate.Decision.FailurePercent <= 10 {
				cold = append(cold, i)
			}
		}
		if len(cold) > 0 {
			chosen = cold[(seed/20)%uint64(len(cold))]
			ranked[chosen].candidate.Decision.Reason = "exploration"
		}
	}
	out := make([]ScoredRoute, 0, len(ranked))
	out = append(out, ranked[chosen].candidate)
	for i := range ranked {
		if i != chosen {
			out = append(out, ranked[i].candidate)
		}
	}
	// Tier-local rank for adaptive diagnostics. Dispatch recomputes it after merging tiers.
	for i := range out {
		if out[i].Decision != nil {
			out[i].Decision.Rank = i + 1
		}
	}
	return out
}
