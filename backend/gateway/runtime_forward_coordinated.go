package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

var errSkippedRejectedRoute = errors.New("route skipped after response validation rejection")
var errSkippedNonRetryableRoute = errors.New("route retry skipped after deterministic upstream failure")

type coordinatedForwardRequest struct {
	c                               *gin.Context
	path                            string
	kind                            protocolKind
	key                             *storage.GatewayKey
	group                           *storage.GatewayGroup
	body                            []byte
	requestedModel                  string
	stream                          bool
	serviceTier                     string
	reasoningEffort                 string
	reasoningDisabled               bool
	reasoningExperimentalPersistent bool
	thinkingEnabled                 bool
	routes                          []storage.GatewayRoute
	diagnosticRoutes                []storage.GatewayRoute
	validator                       *responseValidator
	requestID                       string
	firstToken                      time.Duration
	hedgeActive                     bool
	hedgeEligibilityKnown           bool
	virtualCacheEligible            bool
	// hedgeTriggered is true only when the coordinator actually started an
	// auxiliary hedge attempt. A hedge-enabled group that completed on its
	// primary before the delay must not receive a virtual cache credit.
	hedgeTriggered     bool
	virtualCacheReason string
	affinity           routeAffinityContext
	prepareCache       *upstreamRequestPrepareCache
	targetCache        *upstreamTargetRequestCache
}

type coordinatedRoutePlan struct {
	Candidate              ScoredRoute
	TryOnRoute             int
	MaxTries               int
	ResponseMaxTries       int
	RetryMaxTries          int // retry budget captured when the scheduler reserves this entry
	ResponseRetry          bool
	ResponseRetryOriginTry int
}

func (p coordinatedRoutePlan) responseMaxTries() int {
	if p.ResponseMaxTries > 0 {
		return p.ResponseMaxTries
	}
	// Plans built before response_validation_retry_count was introduced only
	// carry MaxTries. Treat those in-memory plans as inheriting the transport
	// retry ladder, which preserves existing unit-test and caller behavior.
	return p.MaxTries
}

// coordinatedPlanScheduler keeps the configured hedge order while allowing a
// response-rule rejection to promote the same route's next retry into the
// next not-yet-started slot. Attempts that already started remain untouched;
// this preserves hedge concurrency without letting a new launch skip the
// current route's retry ladder.
type coordinatedPlanScheduler struct {
	mu                 sync.Mutex
	entries            []coordinatedRoutePlan
	maxAttempts        int
	started            int
	retryBudgetByRoute map[uint]coordinatedRouteRetryBudget
}

type coordinatedRouteRetryBudget struct {
	latestTry        int
	originTry        int
	maxTries         int
	responseRejected bool
}

func newCoordinatedPlanScheduler(plan []coordinatedRoutePlan, maxAttempts int) *coordinatedPlanScheduler {
	entries := append([]coordinatedRoutePlan(nil), plan...)
	if maxAttempts <= 0 || maxAttempts > len(entries) {
		maxAttempts = len(entries)
	}
	return &coordinatedPlanScheduler{
		entries: entries, maxAttempts: maxAttempts,
		retryBudgetByRoute: make(map[uint]coordinatedRouteRetryBudget),
	}
}

func (s *coordinatedPlanScheduler) reserve(number int) coordinatedRoutePlan {
	if s == nil || number <= 0 {
		return coordinatedRoutePlan{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if number > s.started {
		s.started = number
	}
	if number > len(s.entries) {
		return coordinatedRoutePlan{}
	}
	entry := s.entries[number-1]
	entry.RetryMaxTries = entry.MaxTries
	if budget, ok := s.retryBudgetByRoute[entry.Candidate.Route.ID]; ok && entry.TryOnRoute > budget.latestTry && budget.responseRejected {
		entry.RetryMaxTries = budget.maxTries
		entry.ResponseRetry = true
		entry.ResponseRetryOriginTry = budget.originTry
	}
	return entry
}

// recordRetryOutcome serializes route retry-budget changes in the coordinator.
// Only a response rejection opens its configured retry ladder. A transport
// failure consumes that expansion only if it belongs to an attempt launched
// under the same rejection; unrelated concurrent transport failures cannot
// revoke it. Newer response rejections supersede older retry generations.
func (s *coordinatedPlanScheduler) recordRetryOutcome(attempt *coordinatedForwardAttempt, responseRejected bool) {
	if s == nil || attempt == nil || attempt.Skipped {
		return
	}
	if responseRejected {
		maxTries := attempt.Plan.responseMaxTries()
		if maxTries < 1 {
			maxTries = 1
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		routeID := attempt.Route.ID
		current, ok := s.retryBudgetByRoute[routeID]
		if ok && attempt.Plan.TryOnRoute < current.latestTry {
			return
		}
		s.retryBudgetByRoute[routeID] = coordinatedRouteRetryBudget{
			latestTry: attempt.Plan.TryOnRoute, originTry: attempt.Plan.TryOnRoute,
			maxTries: maxTries, responseRejected: true,
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	routeID := attempt.Route.ID
	current, ok := s.retryBudgetByRoute[routeID]
	if !ok || !current.responseRejected || !attempt.Plan.ResponseRetry ||
		current.originTry != attempt.Plan.ResponseRetryOriginTry || attempt.Plan.TryOnRoute <= current.latestTry {
		return
	}
	s.retryBudgetByRoute[routeID] = coordinatedRouteRetryBudget{
		latestTry: attempt.Plan.TryOnRoute, originTry: current.originTry,
		maxTries: attempt.Plan.MaxTries, responseRejected: false,
	}
}

func (s *coordinatedPlanScheduler) prioritizeRetry(attempt *coordinatedForwardAttempt) {
	if attempt == nil {
		return
	}
	s.prioritizeRouteRetry(attempt, attempt.Plan.responseMaxTries())
}

func (s *coordinatedPlanScheduler) prioritizeTransportRetry(attempt *coordinatedForwardAttempt) {
	if attempt == nil {
		return
	}
	s.prioritizeRouteRetry(attempt, attempt.Plan.MaxTries)
}

func (s *coordinatedPlanScheduler) prioritizeRouteRetry(attempt *coordinatedForwardAttempt, maxTries int) {
	if s == nil || attempt == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started >= s.maxAttempts {
		return
	}
	wantTry := attempt.Plan.TryOnRoute + 1
	if maxTries <= wantTry {
		return
	}
	for index := s.started; index < len(s.entries); index++ {
		entry := s.entries[index]
		if entry.Candidate.Route.ID != attempt.Route.ID || entry.TryOnRoute != wantTry {
			continue
		}
		s.entries[s.started], s.entries[index] = s.entries[index], s.entries[s.started]
		return
	}
}

func (s *coordinatedPlanScheduler) snapshot() []coordinatedRoutePlan {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	count := s.maxAttempts
	if count > len(s.entries) {
		count = len(s.entries)
	}
	return append([]coordinatedRoutePlan(nil), s.entries[:count]...)
}

type coordinatedForwardAttempt struct {
	Info       hedgeAttemptInfo
	Plan       coordinatedRoutePlan
	Route      storage.GatewayRoute
	Target     *upstreamTarget
	StartedAt  time.Time
	DurationMS int64

	UpstreamModel string
	MappingChain  string
	UpstreamKind  protocolKind
	UpstreamPath  string
	UpstreamURL   string
	Converted     bool
	VideoAdapted  bool
	ForwardBody   []byte
	UsageMeta     usageRecordMeta

	Status       int
	Headers      http.Header
	UpstreamBody []byte
	ClientBody   []byte
	Tokens       UsageTokens
	FirstTokenMS *int64
	Err          error
	ErrInfo      usageErrorInfo
	Terminal     bool
	Skipped      bool
	Validation   validationResult
	Recovery     bool

	Gate             *streamPrefixGateWriter
	Cancel           context.CancelFunc
	runnerDone       chan struct{}
	streamDone       chan streamAttemptResult
	streamMu         sync.Mutex
	streamResult     streamAttemptResult
	streamReady      bool
	gateCommitErr    error
	upstreamStarted  atomic.Bool
	healthRecorded   bool                               // coordinator-owned; independent of deferred usage audit
	cooldownSnapshot *storage.GatewayRouteModelCooldown // generation written by this request
}

func (a *coordinatedForwardAttempt) markUpstreamStarted() {
	if a != nil {
		a.upstreamStarted.Store(true)
		a.UsageMeta.SchedulerObservation.markUpstreamStarted()
	}
}

func (a *coordinatedForwardAttempt) didStartUpstream() bool {
	return a != nil && a.upstreamStarted.Load()
}

func (a *coordinatedForwardAttempt) streamControlSnapshot() (*streamPrefixGateWriter, context.CancelFunc, chan streamAttemptResult, bool) {
	if a == nil {
		return nil, nil, nil, false
	}
	a.streamMu.Lock()
	defer a.streamMu.Unlock()
	return a.Gate, a.Cancel, a.streamDone, a.streamReady
}

func (a *coordinatedForwardAttempt) cancelStreamLoser() {
	gate, cancel, _, _ := a.streamControlSnapshot()
	if gate != nil {
		gate.Lose()
	}
	if cancel != nil {
		cancel()
	}
}

func (a *coordinatedForwardAttempt) setGateCommitError(err error) {
	a.streamMu.Lock()
	a.gateCommitErr = err
	a.streamMu.Unlock()
}

func (a *coordinatedForwardAttempt) gateCommitError() error {
	a.streamMu.Lock()
	defer a.streamMu.Unlock()
	return a.gateCommitErr
}

func (a *coordinatedForwardAttempt) setTerminal(value bool) {
	a.streamMu.Lock()
	a.Terminal = value
	a.streamMu.Unlock()
}

func (a *coordinatedForwardAttempt) setStreamResult(result streamAttemptResult) {
	a.streamMu.Lock()
	a.streamResult = result
	a.streamReady = true
	a.streamMu.Unlock()
}

func (a *coordinatedForwardAttempt) awaitStreamResult() streamAttemptResult {
	_, _, streamDone, ready := a.streamControlSnapshot()
	if ready {
		a.streamMu.Lock()
		result := a.streamResult
		a.streamMu.Unlock()
		return result
	}
	if streamDone == nil {
		return streamAttemptResult{Err: context.Canceled}
	}
	result := <-streamDone
	a.setStreamResult(result)
	return result
}

func (rt *Runtime) shouldUseCoordinatedForward(group *storage.GatewayGroup, validator *responseValidator, request hedgeRequest) (bool, bool, bool) {
	validationEnabled := validator != nil && validator.Enabled()
	virtualCacheEligible := hedgeEligible(request)
	hedgeActive := group != nil && group.HedgeEnabled && virtualCacheEligible
	return validationEnabled || hedgeActive, hedgeActive, virtualCacheEligible
}

func (rt *Runtime) handleForwardCoordinated(req coordinatedForwardRequest) {
	if requestTiming(req.c.Request.Context()) == nil {
		finish := beginForwardRequest(req.c, time.Now(), req.group, req.kind, req.stream, rt.gatewayRuntime().ForwardTimeout())
		defer finish()
	}
	if req.prepareCache == nil {
		req.prepareCache = &upstreamRequestPrepareCache{}
	}
	if req.targetCache == nil {
		req.targetCache = &upstreamTargetRequestCache{}
	}
	groupsByChannel := rt.loadGroupsByChannel(req.c.Request.Context(), req.routes)
	candidates := rt.sortRoutesWithAffinity(req.routes, groupsByChannel, req.group.RateSortDirection, time.Now(), nil, &req.affinity, req.requestedModel)
	adaptive := newAdaptiveRequest(req.group, req.requestedModel, req.reasoningEffort, req.path, req.requestID, req.thinkingEnabled, len(req.body), req.virtualCacheEligible)
	adaptive.effortDisabled = req.reasoningDisabled
	adaptive.effortExperimentalPersistent = req.reasoningExperimentalPersistent
	candidates = rt.orderDispatchCandidates(candidates, adaptive, &req.affinity, true, time.Now())
	if req.affinity.FileRouteID != 0 {
		// The staged video exists only on this upstream instance; never hedge or
		// fail over to a route that would report Video file not found.
		req.hedgeActive = false
		if req.validator != nil {
			req.validator = nil
		}
		if len(candidates) > 0 {
			candidates = candidates[:1]
		}
	}
	if req.affinity.Recovery && req.hedgeActive {
		// A cooled route must complete its single recovery probe before any
		// concurrent hedge is launched; fallback resumes after that probe fails.
		req.hedgeActive = false
	}
	if len(candidates) == 0 {
		snapshot := req.diagnosticRoutes
		if snapshot == nil {
			snapshot = req.routes
		}
		rt.failNoRoutes(req.c, req.key, req.group, snapshot, req.requestedModel, req.path, req.kind, req.stream, "no schedulable routes", adaptive)
		return
	}
	plan := buildCoordinatedRoutePlan(candidates, req.group, req.hedgeActive, req.validator != nil && req.validator.Enabled())
	if req.affinity.Recovery {
		plan = removeRecoveryRouteRetries(plan, req.affinity.RecoveryRouteID)
	}
	if len(plan) == 0 {
		rt.finalizeUsageFailure(req.requestID, req.key)
		rt.writeGatewayError(req.c, req.kind, http.StatusServiceUnavailable, "api_error", "no attempts available")
		return
	}

	maxAttempts := len(plan)
	if req.hedgeActive {
		maxAttempts = minInt(maxAttempts, hedgePolicy{MaxAttempts: req.group.HedgeMaxAttempts}.normalized().MaxAttempts)
	}
	planScheduler := newCoordinatedPlanScheduler(plan, maxAttempts)
	policy := hedgePolicy{
		Enabled:     req.hedgeActive,
		Delay:       time.Duration(req.group.HedgeDelaySeconds * float64(time.Second)),
		MaxParallel: req.group.HedgeMaxParallel,
		MaxAttempts: planScheduler.maxAttempts,
	}
	if policy.MaxParallel <= 0 {
		policy.MaxParallel = defaultHedgeMaxParallel
	}
	if policy.MaxParallel > policy.MaxAttempts {
		policy.MaxParallel = policy.MaxAttempts
	}

	var states sync.Map
	var excludedRoutes sync.Map
	var retrySuppressedRoutes sync.Map
	run := func(ctx context.Context, info hedgeAttemptInfo) (*coordinatedForwardAttempt, error) {
		entry := planScheduler.reserve(info.Number)
		attempt := &coordinatedForwardAttempt{
			Info: info, Plan: entry, Route: entry.Candidate.Route, StartedAt: time.Now(),
			runnerDone: make(chan struct{}),
		}
		if info.Number == 1 && req.affinity.Recovery && req.affinity.RecoveryRouteID == attempt.Route.ID {
			attempt.Recovery = true
		}
		states.Store(info.Number, attempt)
		defer close(attempt.runnerDone)
		if coordinatedRetrySuppressed(&retrySuppressedRoutes, attempt.Plan) {
			attempt.Skipped = true
			attempt.Err = errSkippedNonRetryableRoute
			return attempt, attempt.Err
		}
		if _, excluded := excludedRoutes.Load(attempt.Route.ID); excluded {
			// Preparation/configuration failures are hard route exclusions. They
			// must not be repeated through the same-route retry ladder.
			attempt.Skipped = true
			attempt.Err = errSkippedNonRetryableRoute
			return attempt, attempt.Err
		}
		if attempt.Plan.TryOnRoute > 0 {
			maxTries := attempt.Plan.RetryMaxTries
			if maxTries <= 0 {
				maxTries = attempt.Plan.MaxTries
			}
			if attempt.Plan.TryOnRoute >= maxTries {
				// Response-validation and transport retries have independent
				// budgets. A plain transport failure must never borrow
				// response-only slots.
				attempt.Skipped = true
				attempt.Err = errSkippedNonRetryableRoute
				return attempt, attempt.Err
			}
		}
		if err := claimRequestAttempt(ctx, req.group.RequestMaxAttempts); err != nil {
			attempt.Skipped = true
			// A hedge already in flight may still succeed. Exhausting the launch
			// budget must not cancel it when an unstarted plan slot is skipped.
			if errors.Is(err, errRequestAttemptLimit) {
				return attempt, err
			}
			return attempt, stopHedgeAttempts(err)
		}
		if err := rt.prepareCoordinatedAttempt(&req, attempt); err != nil {
			attempt.Err = err
			attempt.ErrInfo = usageErrorInfo{
				Type: "config", Summary: err.Error(),
				Detail: fmt.Sprintf("config error\nroute_id: %d\nsource_kind: %s\nerror: %s\n", attempt.Route.ID, attempt.Route.NormalizeSourceKind(), err.Error()),
			}
			attempt.DurationMS = time.Since(attempt.StartedAt).Milliseconds()
			// Preparation errors are route-local and are not useful to retry on the
			// same route. They may move to another route only when the legacy
			// transport failover policy allows it; response validation alone must
			// not turn a configuration error into a route switch.
			excludedRoutes.Store(attempt.Route.ID, struct{}{})
			if !req.hedgeActive && !coordinatedTransportFailoverEnabled(req.group) {
				return attempt, stopHedgeAttempts(err)
			}
			return attempt, err
		}
		// Final candidates and exhausted launch budgets retain the same deadline.
		attemptTimeout := req.firstToken
		var runErr error
		if req.stream {
			_, runErr = rt.runCoordinatedStreamAttempt(ctx, &req, attempt, attemptTimeout)
		} else {
			_, runErr = rt.runCoordinatedNonStreamAttempt(ctx, &req, attempt, attemptTimeout)
		}
		suppressSameRouteRetry := coordinatedShouldSuppressSameRouteRetry(attempt, planScheduler.snapshot())
		validation, status, _, terminal := attempt.validationSnapshot()
		// The round-robin plan already tries fresh sources before retrying a
		// source. Only deterministic failures permanently remove retry slots;
		// transient failures retain their configured last-resort retries even
		// when concurrent attempts finish out of order.
		if suppressSameRouteRetry {
			retrySuppressedRoutes.Store(attempt.Route.ID, struct{}{})
		}
		// A caller error is a terminal failure, never a successful stream gate.
		// HTTP errors carry ClientBody without writing to the gate; selecting
		// that empty gate would commit its default 200 and lose the real error.
		if terminal && runErr == nil && !validation.IsRejected() && status >= 400 {
			return attempt, stopHedgeAttempts(fmt.Errorf("upstream status %d", status))
		}
		// Response validation is allowed to switch routes even when the legacy
		// transport failover toggle is off. Ordinary transport/status failures
		// must retain the original retry/failover semantics, however; make the
		// first such result terminal so the coordinator does not accidentally
		// treat the validation route budget as a transport failover budget.
		if !req.hedgeActive && !coordinatedTransportFailoverEnabled(req.group) {
			validation, status, _, terminal := attempt.validationSnapshot()
			if !validation.IsRejected() {
				failed := runErr != nil || terminal || status < 200 || status >= 300
				if failed && (suppressSameRouteRetry || !coordinatedSameRouteRetryAllowed(req.group, attempt)) {
					attempt.setTerminal(true)
					if runErr == nil {
						runErr = fmt.Errorf("upstream status %d", status)
					}
					return attempt, stopHedgeAttempts(runErr)
				}
				if failed {
					// The validation plan also contains other routes, but ordinary
					// transport failures may only consume this source's retry ladder
					// when transport failover is disabled.
					planScheduler.prioritizeTransportRetry(attempt)
				}
			}
		}
		return attempt, runErr
	}
	validate := func(attempt *coordinatedForwardAttempt) (bool, error) {
		accepted, err := validateCoordinatedAttempt(attempt, &excludedRoutes)
		if !accepted && attempt != nil {
			validation, _, _, _ := attempt.validationSnapshot()
			if validation.IsRejected() && !validation.PostCommit {
				planScheduler.recordRetryOutcome(attempt, true)
				policySwitch := coordinatedPolicyPrefersAlternative(validation) &&
					coordinatedPlanHasLaterAlternative(planScheduler.snapshot(), attempt.Info.Number, attempt.Route.ID) &&
					requestAttemptsRemaining(req.c.Request.Context(), req.group.RequestMaxAttempts) != 0
				if !coordinatedTransportFailoverEnabled(req.group) && !coordinatedAttemptSuppressesSameRouteRetries(attempt) && !policySwitch {
					planScheduler.prioritizeRetry(attempt)
				}
			}
		}
		return accepted, err
	}
	hooks := hedgeHooks[*coordinatedForwardAttempt]{
		OnComplete: func(result hedgeAttemptResult[*coordinatedForwardAttempt]) {
			if !result.Accepted && result.Outcome != hedgeOutcomeCanceled && result.Outcome != hedgeOutcomeLost {
				if attempt := result.Value; attempt != nil {
					validation, status, attemptErr, terminal, errInfo := attempt.retryFailureSnapshot()
					if !validation.IsRejected() || validation.PostCommit {
						failed := attemptErr != nil || terminal || status < 200 || status >= 300
						if failed && !errors.Is(attemptErr, context.Canceled) && !errors.Is(attemptErr, errUpstreamQueueTimeout) && !errors.Is(attemptErr, errRequestFirstTokenBudget) {
							planScheduler.recordRetryOutcome(attempt, false)
						}
					}
					if coordinatedRequestFailureIsSourceSpecific(attempt, validation, status, attemptErr, terminal) {
						rt.rememberRequestRouteFailure(&req.affinity, attempt.Route.ID)
					}
					if !errors.Is(attemptErr, context.Canceled) && !errors.Is(attemptErr, errUpstreamQueueTimeout) && !errors.Is(attemptErr, errRequestFirstTokenBudget) {
						attempt.UsageMeta.SchedulerObservation.finish(req.c.Request.Context(), false, errInfo.Type, "", status)
					}
				}
				rt.publishCoordinatedFailure(&req, result.Value, planScheduler.snapshot(), result.Info.Number)
			}
		},
		OnWinner: func(result hedgeAttemptResult[*coordinatedForwardAttempt]) {
			if result.Value != nil {
				requestTiming(req.c.Request.Context()).setFirstObserver(result.Value.UsageMeta.SchedulerObservation.first)
				req.virtualCacheReason = rt.virtualCacheReasonForWinner(&req, result.Value, &states)
				gate, _, _, _ := result.Value.streamControlSnapshot()
				if gate != nil {
					if req.virtualCacheReason != "" {
						percent := effectiveGatewayVirtualCachePercent(req.group, 0)
						if req.virtualCacheReason == storage.GatewayVirtualCacheReasonProviderGlobal && result.Value.Target != nil {
							percent = providerVirtualCachePercentForGroup(result.Value.Target.Provider, result.Value.UpstreamModel, req.group)
						}
						if percent > 0 {
							gate.EnableVirtualCachePercent(req.kind, percent)
						}
					}
					result.Value.setGateCommitError(gate.Win())
				}
			}
		},
		OnCanceled: func(info hedgeAttemptInfo) {
			value, ok := states.Load(info.Number)
			if !ok {
				return
			}
			attempt, ok := value.(*coordinatedForwardAttempt)
			if !ok || attempt == nil {
				return
			}
			// Cancellation is deliberately issued even while the runner is still
			// unwinding. The attempt owns an independent context for stream work;
			// waiting for runnerDone here would leave cancellation-resistant losers
			// running past the hedge coordinator's cleanup window.
			attempt.cancelStreamLoser()
		},
	}

	result, runErr := runHedge(req.c.Request.Context(), req.hedgeActive, policy, run, validate, hooks)
	req.hedgeTriggered = req.virtualCacheReason == storage.GatewayVirtualCacheReasonHedge
	if result.Winner != nil && result.Winner.Value != nil && req.stream {
		winner := result.Winner.Value
		streamResult := winner.awaitStreamResult()
		finalizeStreamPreconnect(req.c, &streamResult)
		winner.setStreamResult(streamResult)
		winner.applyStreamResult(streamResult)
	}
	if req.stream {
		rt.cleanupCoordinatedStreamLosers(result, &states)
	}
	winnerUsageID := rt.auditCoordinatedAttempts(&req, planScheduler.snapshot(), result, &states)
	if result.Winner == nil || result.Winner.Value == nil {
		rt.finalizeUsageFailure(req.requestID, req.key)
		rt.writeCoordinatedFailure(&req, result, runErr)
		return
	}
	winner := result.Winner.Value
	if req.stream {
		rt.finishCoordinatedStream(&req, winner, winnerUsageID)
		return
	}
	rt.finishCoordinatedNonStream(&req, winner, winnerUsageID)
}

func buildCoordinatedRoutePlan(candidates []ScoredRoute, group *storage.GatewayGroup, hedgeActive, validationEnabled bool) []coordinatedRoutePlan {
	if len(candidates) == 0 || group == nil {
		return nil
	}
	routeLimit := 1
	if hedgeActive {
		maxAttempts := hedgePolicy{MaxAttempts: group.HedgeMaxAttempts}.normalized().MaxAttempts
		routeLimit = minInt(len(candidates), maxAttempts)
	} else if validationEnabled {
		// A pre-commit response-rule match is an explicit route-switch signal.
		// It must not be gated by the ordinary transport failover toggle. With
		// transport failover disabled, keep the configured same-route ladder;
		// otherwise give fresh candidates priority within the shared budget.
		// A positive failover_max is
		// still honored as the operator's route budget; zero means all available
		// routes for validation so enabling a rule cannot silently become a
		// no-op on groups that disabled transport failover.
		if group.FailoverMax > 0 {
			routeLimit = minInt(len(candidates), 1+group.FailoverMax)
		} else {
			routeLimit = len(candidates)
		}
	} else if group.RetryEnabled && group.FailoverEnabled {
		failoverMax := group.FailoverMax
		if failoverMax < 0 {
			failoverMax = 0
		}
		routeLimit = minInt(len(candidates), 1+failoverMax)
	}
	transportRetries := 0
	if group.RetryEnabled {
		transportRetries = maxInt(group.RetryCount, 0)
	}
	responseRetries := transportRetries
	if validationEnabled {
		responseRetries = effectiveResponseValidationRetryCount(group)
	}
	planRetries := maxInt(transportRetries, responseRetries)
	plan := make([]coordinatedRoutePlan, 0, routeLimit*(1+planRetries))
	if hedgeActive || validationEnabled || coordinatedTransportFailoverEnabled(group) {
		// Keep distinct routes in the initial hedge rounds. If a response rule
		// rejects a route, ordinary failover also visits the remaining candidates
		// before spending scarce request attempts on the same failed source.
		for try := 0; try <= planRetries; try++ {
			for routeIndex := 0; routeIndex < routeLimit; routeIndex++ {
				plan = append(plan, coordinatedRoutePlan{
					Candidate: candidates[routeIndex], TryOnRoute: try,
					MaxTries: 1 + transportRetries, ResponseMaxTries: 1 + responseRetries,
				})
			}
		}
		return plan
	}
	for routeIndex := 0; routeIndex < routeLimit; routeIndex++ {
		for try := 0; try <= planRetries; try++ {
			plan = append(plan, coordinatedRoutePlan{
				Candidate: candidates[routeIndex], TryOnRoute: try,
				MaxTries: 1 + transportRetries, ResponseMaxTries: 1 + responseRetries,
			})
		}
	}
	return plan
}

func coordinatedTransportFailoverEnabled(group *storage.GatewayGroup) bool {
	return group != nil && group.RetryEnabled && group.FailoverEnabled && group.FailoverMax > 0
}

// Prefer fresh sources before using the last-resort same-source retry ladder.
// A failed source can publish its cooldown immediately for other requests;
// this request may still retry it if all available alternatives also fail.
func coordinatedPreferUntriedAlternative(group *storage.GatewayGroup, plan []coordinatedRoutePlan, number int, routeID uint) bool {
	if !coordinatedTransportFailoverEnabled(group) || number <= 0 {
		return false
	}
	for index := number; index < len(plan); index++ {
		if plan[index].TryOnRoute == 0 && plan[index].Candidate.Route.ID != routeID {
			return true
		}
	}
	return false
}

func coordinatedSameRouteRetryAllowed(group *storage.GatewayGroup, attempt *coordinatedForwardAttempt) bool {
	return group != nil && group.RetryEnabled && attempt != nil && attempt.Plan.TryOnRoute+1 < attempt.Plan.MaxTries
}

func effectiveResponseValidationRetryCount(group *storage.GatewayGroup) int {
	if group == nil || !group.RetryEnabled {
		return 0
	}
	retries := group.ResponseValidationRetryCount
	if retries < 0 {
		retries = group.RetryCount
	}
	if retries < 0 {
		return 0
	}
	if retries > 10 {
		return 10
	}
	return retries
}

func validateCoordinatedAttempt(attempt *coordinatedForwardAttempt, excludedRoutes *sync.Map) (bool, error) {
	if attempt == nil || attempt.Skipped {
		return false, errSkippedRejectedRoute
	}
	if excludedRoutes != nil {
		if _, excluded := excludedRoutes.Load(attempt.Route.ID); excluded {
			// Preparation/configuration failures are hard route exclusions and
			// cannot be retried on the same route.
			return false, errSkippedNonRetryableRoute
		}
	}
	validation, status, _, terminal := attempt.validationSnapshot()
	if validation.IsRejected() && !validation.PostCommit {
		return false, &responseRejectedError{Result: validation}
	}
	return (status >= 200 && status < 300) || terminal || validation.PostCommit, nil
}

func (rt *Runtime) prepareCoordinatedAttempt(req *coordinatedForwardRequest, attempt *coordinatedForwardAttempt) error {
	target, err := req.targetCache.resolve(rt, &attempt.Route)
	if err != nil {
		return err
	}
	attempt.Target = target
	target.onUpstreamStart = attempt.markUpstreamStarted
	rt.applyRouteUserAgent(target, req.group, &attempt.Route)
	groupMapping := ParseModelMapping(req.group.ModelMappingJSON)
	routeMapping := ParseModelMapping(attempt.Route.ModelMappingJSON)
	attempt.UpstreamModel, attempt.MappingChain = ResolveModel(req.requestedModel, routeMapping, groupMapping)
	if attempt.UpstreamModel == "" {
		attempt.UpstreamModel = req.requestedModel
	}
	reasoningEffort := ApplyModelReasoningEffort(
		req.reasoningEffort, req.reasoningDisabled, req.reasoningExperimentalPersistent,
		attempt.UpstreamModel, req.requestedModel,
	)
	reasoningEffort = ApplyThinkingEnabledEffortFallback(
		reasoningEffort, req.thinkingEnabled, attempt.UpstreamModel, req.requestedModel,
	)
	routeProtocol := rt.normalizeUpstreamProtocol(attempt.Route.UpstreamProtocol)
	if attempt.Route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider &&
		routeProtocol == storage.GatewayUpstreamProtocolAuto && target.Provider != nil {
		if providerProtocol := rt.normalizeProviderProtocol(target.Provider.UpstreamProtocol); providerProtocol != storage.GatewayUpstreamProtocolAuto {
			routeProtocol = providerProtocol
		}
	}
	attempt.UpstreamKind = imageGenerationUpstreamKind(target.Provider, attempt.UpstreamModel, req.path,
		protocol.ResolveUpstream(routeProtocol, req.kind, attempt.UpstreamModel))
	if protocol.IsOpenAIFamily(req.kind) && strings.Contains(req.path, "/completions") && !strings.Contains(req.path, "/chat/") {
		if attempt.UpstreamKind == protocolAnthropic || attempt.UpstreamKind == protocol.KindOpenAIResponses {
			return errors.New("protocol conversion for /v1/completions is not supported; use /v1/chat/completions")
		}
		attempt.UpstreamKind = protocol.KindOpenAIChat
	}
	attempt.ForwardBody, attempt.UpstreamPath, attempt.Converted, err = req.prepareCache.prepare(
		rt.Service, req.body, req.kind, attempt.UpstreamKind,
		req.requestedModel, attempt.UpstreamModel, req.stream, req.path,
	)
	if err == nil && isVideoTaskCreate(req.path) {
		attempt.ForwardBody, err = rewriteVideoFormModel(req.c.GetHeader("Content-Type"), attempt.ForwardBody, attempt.UpstreamModel)
	}
	if err == nil {
		attempt.ForwardBody, attempt.UpstreamPath, attempt.VideoAdapted, err = prepareVideoUpstreamRequest(
			target, req.path, attempt.ForwardBody, attempt.UpstreamPath,
		)
	}
	if err != nil {
		return fmt.Errorf("protocol convert failed: %w", err)
	}
	attempt.UpstreamURL = target.BaseURL + attempt.UpstreamPath
	attempt.UsageMeta = usageRecordMeta{
		SchedulingDecision:   attempt.Plan.Candidate.Decision,
		SchedulerObservation: rt.newSchedulerObservation(attempt.Plan.Candidate, attempt.StartedAt, target),
		InboundEndpoint:      req.path, UpstreamEndpoint: attempt.UpstreamPath,
		InboundProtocol: string(req.kind), UpstreamProtocol: string(attempt.UpstreamKind),
		ProtocolConverted: attempt.Converted || attempt.VideoAdapted, ServiceTier: req.serviceTier,
		ReasoningEffort: reasoningEffort, UpstreamURL: attempt.UpstreamURL,
	}
	return nil
}

func (rt *Runtime) runCoordinatedNonStreamAttempt(ctx context.Context, req *coordinatedForwardRequest, attempt *coordinatedForwardAttempt, timeout time.Duration) (*coordinatedForwardAttempt, error) {
	if attempt.Target != nil {
		attempt.Target.onUpstreamStart = attempt.markUpstreamStarted
	}
	ctx = gatewayAPICallContext(ctx, req.c)
	attempt.Status, attempt.Headers, attempt.UpstreamBody, attempt.FirstTokenMS, attempt.Err = rt.forwardOnce(
		ctx, nil, attempt.Target, attempt.UpstreamPath, req.c.Request.Method, req.c.Request.Header,
		attempt.ForwardBody, false, attempt.UpstreamKind, timeout,
	)
	attempt.DurationMS = time.Since(attempt.StartedAt).Milliseconds()
	if attempt.FirstTokenMS != nil && !rt.isFirstTokenTimeout(attempt.Err) {
		attempt.UsageMeta.SchedulerObservation.firstAt(float64(*attempt.FirstTokenMS))
	}
	modelValidation := acceptedValidation()
	_ = attempt.UsageMeta.ResponseModel.ObserveBody(attempt.UpstreamBody, func(model string) error {
		modelValidation = req.validator.ValidateResponseModel(string(req.kind), req.requestedModel, model)
		if modelValidation.IsRejected() {
			return &responseRejectedError{Result: modelValidation}
		}
		return nil
	})
	if attempt.Status >= 400 {
		attempt.ClientBody = rt.convertErrorBody(attempt.UpstreamBody, req.kind, attempt.UpstreamKind, attempt.Converted)
	} else {
		attempt.ClientBody = rt.convertUpstreamResponse(attempt.UpstreamBody, req.kind, attempt.UpstreamKind, attempt.UpstreamModel, false, attempt.Converted)
		attempt.Tokens = rt.parseUsageByKind(attempt.UpstreamBody, false, attempt.UpstreamKind)
	}
	if attempt.Err == nil {
		attempt.Validation = modelValidation
		if !attempt.Validation.IsRejected() && attempt.Status >= 200 && attempt.Status < 300 {
			attempt.Validation = req.validator.ValidateBodyUsage(attempt.UpstreamBody, string(req.kind), req.requestedModel)
		}
		if !attempt.Validation.IsRejected() && len(attempt.ClientBody) > 0 {
			attempt.Validation = req.validator.Validate(attempt.ClientBody, attempt.Headers, string(req.kind), req.requestedModel)
		}
		if attempt.Validation.IsRejected() {
			attempt.ErrInfo = validationErrorInfo(attempt.Validation)
			return attempt, nil
		}
	}
	if attempt.Err != nil || rt.isFailoverResponse(attempt.Status, req.group.FailoverOn4xx, attempt.UpstreamBody) {
		attempt.ErrInfo = rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), attempt.Err, attempt.Status, attempt.Headers, attempt.UpstreamBody, attempt.UpstreamURL, req.c.Request.Method)
		if attempt.Err == nil {
			attempt.Err = fmt.Errorf("upstream status %d: %s", attempt.Status, attempt.ErrInfo.Summary)
		}
		return attempt, attempt.Err
	}
	if attempt.Status >= 400 {
		attempt.Terminal = true
		attempt.ErrInfo = rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), nil, attempt.Status, attempt.Headers, attempt.UpstreamBody, attempt.UpstreamURL, req.c.Request.Method)
	}
	videoBody, videoErr := videoCreateClientBody(attempt.Target, req.path, attempt.UpstreamBody)
	if videoErr == nil {
		videoErr = rt.bindVideoTask(ctx, req.path, attempt.Status, attempt.UpstreamBody, req.key, req.group, &attempt.Route,
			attempt.Target, attempt.UpstreamKind, req.requestedModel, attempt.ForwardBody)
	}
	if videoErr != nil {
		attempt.Terminal = true
		attempt.Err = fmt.Errorf("%w: %v", errVideoTaskBinding, videoErr)
		attempt.ErrInfo = videoBindingErrorInfo(videoErr)
		return attempt, stopHedgeAttempts(attempt.Err)
	}
	if attempt.VideoAdapted {
		attempt.ClientBody = videoBody
		taskID, _ := videoTaskIDFromResponse(attempt.UpstreamBody)
		attempt.Headers = adaptedVideoHeaders(attempt.Headers, taskID)
	}
	return attempt, nil
}

func (rt *Runtime) runCoordinatedStreamAttempt(ctx context.Context, req *coordinatedForwardRequest, attempt *coordinatedForwardAttempt, timeout time.Duration) (*coordinatedForwardAttempt, error) {
	if attempt.Target != nil {
		attempt.Target.onUpstreamStart = attempt.markUpstreamStarted
	}
	streamValidator := req.validator.NewStreamValidator(string(req.kind), req.requestedModel)
	gate := newStreamPrefixGateWriter(req.c.Writer, streamValidator)
	clone := copyForwardContext(req.c)
	clone.Writer = gate
	clone.Request = req.c.Request.Clone(req.c.Request.Context())
	upstreamBase := context.WithoutCancel(req.c.Request.Context())
	upstreamCtx, cancel := context.WithCancel(upstreamBase)
	streamDone := make(chan streamAttemptResult, 1)
	attempt.streamMu.Lock()
	attempt.Gate = gate
	attempt.Cancel = cancel
	attempt.streamDone = streamDone
	attempt.streamMu.Unlock()
	go func() {
		result := rt.forwardStream(
			withPreservedAttemptCancel(upstreamCtx), clone, attempt.Target, attempt.UpstreamPath,
			req.c.Request.Method, req.c.Request.Header, attempt.ForwardBody,
			req.kind, attempt.UpstreamKind, attempt.UpstreamModel, attempt.Converted, timeout,
		)
		clientBody := []byte(nil)
		validation := result.ValidationRejection
		errInfo := usageErrorInfo{}
		terminal := false
		if result.Status >= 400 && len(result.Body) > 0 {
			clientBody = rt.convertErrorBody(result.Body, req.kind, attempt.UpstreamKind, attempt.Converted)
			validation = req.validator.Validate(clientBody, result.Headers, string(req.kind), req.requestedModel)
		}
		failureErr := result.Err
		if failureErr == nil && !rt.isClientDisconnectAfterCommit(result.ClientDisconnected, result.StreamErr) {
			failureErr = result.StreamErr
		}
		if !validation.IsRejected() && (failureErr != nil || rt.isFailoverResponse(result.Status, req.group.FailoverOn4xx, result.Body)) {
			errInfo = rt.buildUpstreamErrorInfoCfg(
				rt.gatewayRuntime(), failureErr, result.Status, result.Headers, result.Body,
				attempt.UpstreamURL, req.c.Request.Method,
			)
			if result.Err == nil {
				result.Err = failureErr
				if result.Err == nil {
					result.Err = fmt.Errorf("upstream status %d: %s", result.Status, errInfo.Summary)
				}
			}
		} else if result.Status >= 400 {
			terminal = true
			errInfo = rt.buildUpstreamErrorInfoCfg(
				rt.gatewayRuntime(), nil, result.Status, result.Headers, result.Body,
				attempt.UpstreamURL, req.c.Request.Method,
			)
		}
		// Publish transport/error state before Finish can signal a pending gate.
		// Otherwise a final validation-accepted decision could win a race with a
		// first-token timeout or a pre-commit buffer failure.
		attempt.streamMu.Lock()
		attempt.applyStreamResultLocked(result)
		attempt.ClientBody = clientBody
		attempt.Validation = validation
		attempt.ErrInfo = errInfo
		attempt.Terminal = terminal
		attempt.streamMu.Unlock()
		final := gate.Finish()
		if final.IsRejected() && !final.PostCommit {
			result.ValidationRejection = final
			validation = final
		}
		if result.PostCommitValidation.IsRejected() {
			// A strict usage failure is decisive even if Finish also finds an
			// audit-only text/model match in the already delivered response.
			validation = result.PostCommitValidation
		} else if late := gate.LateMatch(); late.IsRejected() {
			result.PostCommitValidation = late
			validation = late
		}
		if result.StreamErr != nil && !rt.isClientDisconnectAfterCommit(result.ClientDisconnected, result.StreamErr) {
			if strings.TrimSpace(errInfo.Summary) == "" {
				errInfo = rt.buildUpstreamErrorInfoCfg(
					rt.gatewayRuntime(), result.StreamErr, result.Status, result.Headers, result.Body,
					attempt.UpstreamURL, req.c.Request.Method,
				)
			}
			appendStreamFailureDiagnostics(&errInfo, result.Committed, result.FirstTokenMS, result.StreamErr, result.Headers, result.Body)
			if rt.Log != nil {
				responseID, errorCode := upstreamStreamFailureMetadata(result.Body)
				rt.Log.Warn("gateway coordinated stream attempt failed",
					"request_id", req.requestID,
					"attempt", attempt.Info.Number,
					"route_id", attempt.Route.ID,
					"status", result.Status,
					"upstream_url", attempt.UpstreamURL,
					"upstream_request_ids", upstreamRequestIDs(result.Headers),
					"upstream_client_request_id", sanitizeDiagnosticValue(result.Headers.Get("X-Client-Request-Id"), 256),
					"upstream_response_id", responseID,
					"upstream_error_code", errorCode,
					"failure_phase", streamFailurePhase(result.Committed, result.FirstTokenMS),
					"failure_kind", streamFailureKind(result.StreamErr),
					"first_token_ms", result.FirstTokenMS,
					"failure_frame_bytes", len(result.Body),
					"err", result.StreamErr.Error(),
				)
			}
		}
		attempt.streamMu.Lock()
		attempt.applyStreamResultLocked(result)
		attempt.ClientBody = clientBody
		attempt.Validation = validation
		attempt.ErrInfo = errInfo
		attempt.Terminal = terminal
		attempt.streamResult = result
		attempt.streamReady = true
		attempt.streamMu.Unlock()
		streamDone <- result
	}()

	select {
	case decision := <-gate.Ready():
		attempt.streamMu.Lock()
		if attempt.Status == 0 {
			attempt.Status = gate.Status()
			attempt.Headers = gate.Header().Clone()
		}
		if decision.IsRejected() {
			attempt.Validation = decision
		}
		rejected := attempt.Validation.IsRejected()
		status := attempt.Status
		attemptErr := attempt.Err
		attemptBody := attempt.UpstreamBody
		attempt.streamMu.Unlock()
		if rejected {
			cancel()
			// Finish signals the validation decision before the forwarding
			// goroutine publishes its final stream result. Wait for that result
			// before the caller inspects attempt state or starts another route.
			streamResult := attempt.awaitStreamResult()
			attempt.applyStreamResult(streamResult)
			return attempt, nil
		}
		// An HTTP 200 protocol failure envelope is still a route failure; it
		// must not be selected as a winner while another source can answer.
		if attemptErr != nil || rt.isFailoverResponse(status, req.group.FailoverOn4xx, attemptBody) {
			if attemptErr == nil {
				attemptErr = fmt.Errorf("upstream status %d", status)
				attempt.streamMu.Lock()
				attempt.Err = attemptErr
				attempt.streamMu.Unlock()
			}
			return attempt, attemptErr
		}
		return attempt, nil
	case result := <-streamDone:
		attempt.setStreamResult(result)
		attempt.applyStreamResult(result)
		attempt.streamMu.Lock()
		validation := attempt.Validation
		status := attempt.Status
		attemptErr := attempt.Err
		attemptBody := attempt.UpstreamBody
		if status >= 400 {
			attempt.Terminal = true
		}
		attempt.streamMu.Unlock()
		if validation.IsRejected() {
			return attempt, nil
		}
		if attemptErr != nil || rt.isFailoverResponse(status, req.group.FailoverOn4xx, attemptBody) {
			if attemptErr == nil {
				attemptErr = fmt.Errorf("upstream status %d", status)
				attempt.streamMu.Lock()
				attempt.Err = attemptErr
				attempt.streamMu.Unlock()
			}
			return attempt, attemptErr
		}
		return attempt, nil
	case <-ctx.Done():
		gate.Lose()
		cancel()
		attempt.streamMu.Lock()
		attemptErr := ctx.Err()
		attempt.Err = attemptErr
		attempt.streamMu.Unlock()
		return attempt, attemptErr
	}
}

func (a *coordinatedForwardAttempt) applyStreamResult(result streamAttemptResult) {
	a.streamMu.Lock()
	defer a.streamMu.Unlock()
	a.applyStreamResultLocked(result)
}

func (a *coordinatedForwardAttempt) applyStreamResultLocked(result streamAttemptResult) {
	a.UsageMeta.ResponseModel = result.ResponseModel
	a.Status = result.Status
	a.Headers = result.Headers
	a.UpstreamBody = result.Body
	a.Tokens = result.Tokens
	a.FirstTokenMS = result.FirstTokenMS
	a.Err = result.Err
	if result.ValidationRejection.IsRejected() {
		a.Validation = result.ValidationRejection
	}
	if result.PostCommitValidation.IsRejected() {
		a.Validation = result.PostCommitValidation
	}
	a.DurationMS = time.Since(a.StartedAt).Milliseconds()
}

func (a *coordinatedForwardAttempt) validationSnapshot() (validationResult, int, error, bool) {
	a.streamMu.Lock()
	defer a.streamMu.Unlock()
	return a.Validation, a.Status, a.Err, a.Terminal
}

func (a *coordinatedForwardAttempt) retryFailureSnapshot() (validationResult, int, error, bool, usageErrorInfo) {
	a.streamMu.Lock()
	defer a.streamMu.Unlock()
	return a.Validation, a.Status, a.Err, a.Terminal, a.ErrInfo
}

// coordinatedShouldSuppressSameRouteRetry closes the same-route retry ladder
// for this attempt. Switching sources is still preferred whenever the plan has
// an untried route left. When this is the last source, a transient failure
// declared inside an HTTP 200 stream (an overloaded upstream, for example)
// keeps its configured retry ladder instead of failing the caller at once;
// deterministic policy rejections (auth, group, unsupported model) stay
// suppressed because replaying them cannot change the outcome.
func coordinatedShouldSuppressSameRouteRetry(attempt *coordinatedForwardAttempt, plan []coordinatedRoutePlan) bool {
	if !coordinatedAttemptSuppressesSameRouteRetries(attempt) {
		return false
	}
	if coordinatedPlanHasLaterAlternative(plan, attempt.Info.Number, attempt.Route.ID) {
		return true
	}
	validation, status, _, _ := attempt.validationSnapshot()
	// Only an error the upstream itself declared (a rule targeting the upstream
	// error message) is worth replaying on the last source. A content rejection
	// would just burn attempts without changing the answer.
	if validation.IsRejected() && !coordinatedPolicyRejection(validation) &&
		strings.EqualFold(strings.TrimSpace(validation.Target), "error_message") &&
		status > 0 && status < http.StatusBadRequest {
		return false
	}
	return true
}

func coordinatedAttemptSuppressesSameRouteRetries(attempt *coordinatedForwardAttempt) bool {
	if attempt == nil {
		return false
	}
	validation, status, attemptErr, terminal, errInfo := attempt.retryFailureSnapshot()
	if errors.Is(attemptErr, errFirstTokenTimeout) || errors.Is(attemptErr, errUpstreamQueueTimeout) {
		return true
	}
	if validation.IsRejected() {
		// Deterministic auth/group errors cannot improve by replaying on the same
		// source. A zero-usage or model audit rejection can retain its explicitly
		// configured retry budget if no alternative works.
		if coordinatedPolicyRejection(validation) && !coordinatedPolicyPrefersAlternative(validation) {
			return true
		}
		if !coordinatedRejectedUpstreamFailure(attempt) {
			return false
		}
		if coordinatedPolicyPrefersAlternative(validation) {
			return false
		}
		// Matching a rule must not turn a retryable HTTP 500/502 into a
		// deterministic failure. Prefer a fresh source when one exists (the
		// caller handles that), but retain the configured retry ladder when
		// this is the last source. Structured failures inside HTTP 200 streams
		// still switch sources rather than replaying an overloaded stream.
		if status < 400 {
			return true
		}
		attempt.streamMu.Lock()
		errInfo.UpstreamBody = string(attempt.UpstreamBody)
		attempt.streamMu.Unlock()
		return !isSameRouteRetryableUpstreamFailure(status, errInfo)
	}
	failed := attemptErr != nil || terminal || status < 200 || status >= 300
	return failed && !isSameRouteRetryableUpstreamFailure(status, errInfo)
}

func coordinatedRejectedUpstreamFailure(attempt *coordinatedForwardAttempt) bool {
	attempt.streamMu.Lock()
	defer attempt.streamMu.Unlock()
	return coordinatedPolicyRejection(attempt.Validation) ||
		attempt.Validation.IsRejected() && !attempt.Validation.PostCommit &&
			(attempt.Status == http.StatusTooManyRequests || attempt.Status >= 500 ||
				hasStructuredUpstreamError(attempt.UpstreamBody))
}

// coordinatedPolicyRejection distinguishes a gateway-group's explicit policy
// checks from generic content rejection. Their cooldown must not affect a
// different group that applies different validation rules to the same route.
func coordinatedPolicyRejection(validation validationResult) bool {
	if !validation.IsRejected() || validation.PostCommit {
		return false
	}
	switch strings.TrimSpace(validation.Target) {
	case "zero_usage", "response_model":
		return true
	case "error_message":
		return isDeterministicRouteFailure(validation.MatchedOn)
	default:
		return false
	}
}

func coordinatedPolicyPrefersAlternative(validation validationResult) bool {
	if !validation.IsRejected() || validation.PostCommit {
		return false
	}
	return validation.Target == "zero_usage" || validation.Target == "response_model"
}

func coordinatedPlanHasLaterAlternative(plan []coordinatedRoutePlan, number int, routeID uint) bool {
	for index := number; index < len(plan); index++ {
		if plan[index].TryOnRoute == 0 && plan[index].Candidate.Route.ID != routeID {
			return true
		}
	}
	return false
}

func coordinatedRetrySuppressed(suppressedRoutes *sync.Map, plan coordinatedRoutePlan) bool {
	if suppressedRoutes == nil || plan.TryOnRoute <= 0 {
		return false
	}
	_, suppressed := suppressedRoutes.Load(plan.Candidate.Route.ID)
	return suppressed
}

func coordinatedRequestFailureIsSourceSpecific(attempt *coordinatedForwardAttempt, validation validationResult, status int, attemptErr error, terminal bool) bool {
	if attempt == nil || attempt.Skipped || errors.Is(attemptErr, context.Canceled) ||
		errors.Is(attemptErr, errVideoTaskBinding) ||
		errors.Is(attemptErr, errClientDisconnected) || errors.Is(attemptErr, errUpstreamQueueTimeout) ||
		errors.Is(attemptErr, errRequestFirstTokenBudget) {
		return false
	}
	if validation.IsRejected() && !validation.PostCommit {
		return coordinatedRejectedUpstreamFailure(attempt)
	}
	if validation.PostCommit {
		attempt.streamMu.Lock()
		streamResult, streamReady := attempt.streamResult, attempt.streamReady
		attempt.streamMu.Unlock()
		return streamReady && streamResult.Committed && !streamResult.ClientDisconnected &&
			!errors.Is(streamResult.StreamErr, errClientDisconnected)
	}
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError {
		_, _, _, _, info := attempt.retryFailureSnapshot()
		return shouldCooldownUpstreamFailure(status, info, attemptErr)
	}
	if status >= http.StatusOK && status < http.StatusMultipleChoices && attemptErr == nil && !terminal {
		return false
	}
	return attemptErr != nil || terminal || status < http.StatusOK || status >= http.StatusMultipleChoices
}

// Publish as soon as an attempt fails, before another winner's potentially
// long stream. OnComplete is serialized by the coordinator, including hedges.
func (rt *Runtime) publishCoordinatedFailure(req *coordinatedForwardRequest, attempt *coordinatedForwardAttempt, plan []coordinatedRoutePlan, number int) {
	if attempt == nil || attempt.Skipped || attempt.healthRecorded {
		return
	}
	validation, status, attemptErr, terminal, errInfo := attempt.retryFailureSnapshot()
	if errors.Is(attemptErr, errVideoTaskBinding) {
		return
	}
	adapterFailure := isPreconnectIntegrityFailure(errInfo.Summary) ||
		(attemptErr != nil && isPreconnectIntegrityFailure(attemptErr.Error()))
	// Only our own adapter's recorded protocol error may override a canceled
	// request. An upstream error message with the same wording is not proof
	// that the cancellation originated here rather than at the client.
	localAdapterFailure := false
	if writer := streamPreconnectFor(req.c); writer != nil {
		writer.mu.Lock()
		localAdapterFailure = writer.protocolErr != nil && errors.Is(attemptErr, writer.protocolErr)
		writer.mu.Unlock()
	}
	adapterFailure = adapterFailure || localAdapterFailure
	if (req.c.Request.Context().Err() != nil && !localAdapterFailure) || (errors.Is(attemptErr, context.Canceled) && !validation.IsRejected()) ||
		errors.Is(attemptErr, errUpstreamQueueTimeout) || errors.Is(attemptErr, errRequestFirstTokenBudget) {
		return
	}
	if validation.IsRejected() {
		if !coordinatedRejectedUpstreamFailure(attempt) {
			return
		}
	} else if terminal && attemptErr == nil {
		// Non-failover HTTP responses (for example invalid input) terminate
		// this request, but must not cool the model for unrelated callers.
		return
	} else if attemptErr == nil && !terminal && status >= 200 && status < 300 {
		return
	}
	// Rule summaries omit the upstream payload. Reconstruct it before deciding
	// cooldown scope so an upstream first-token budget error obeys the group's
	// timeout cooldown switch even when a regex rejected that response.
	if strings.TrimSpace(errInfo.Summary) == "" ||
		(validation.IsRejected() && validation.Target == "error_message") {
		attempt.streamMu.Lock()
		errInfo = rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), attemptErr, status, attempt.Headers, attempt.UpstreamBody, attempt.UpstreamURL, req.c.Request.Method)
		attempt.streamMu.Unlock()
	}
	// Generic caller/input 4xx responses still fail over to another route, but
	// they must not poison shared route health. Source-specific model/key/
	// permission/quota envelopes remain eligible for cooldown.
	if status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
		!shouldCooldownUpstreamFailure(status, errInfo, attemptErr) {
		return
	}
	if status >= http.StatusOK && status < http.StatusMultipleChoices && hasExplicitUpstreamError([]byte(errInfo.UpstreamBody)) &&
		!shouldCooldownUpstreamFailure(status, errInfo, attemptErr) {
		return
	}
	firstTokenTimedOut := rt.isFirstTokenTimeout(attemptErr)
	firstTokenBudgetFailed := isFirstTokenBudgetFailure(errInfo.Summary) ||
		matchUpstreamErrorEnvelope([]byte(errInfo.UpstreamBody), func(_ string, message string) bool {
			return isFirstTokenBudgetFailure(message)
		})
	suppress := coordinatedAttemptSuppressesSameRouteRetries(attempt) || coordinatedPreferUntriedAlternative(req.group, plan, number, attempt.Route.ID) ||
		coordinatedPolicyPrefersAlternative(validation) &&
			coordinatedPlanHasLaterAlternative(plan, number, attempt.Route.ID) &&
			requestAttemptsRemaining(req.c.Request.Context(), req.group.RequestMaxAttempts) != 0
	if !req.group.RetryEnabled || req.group.CooldownSeconds <= 0 ||
		((firstTokenTimedOut || firstTokenBudgetFailed) && !req.group.FirstTokenTimeoutCooldownEnabled) ||
		((firstTokenTimedOut || firstTokenBudgetFailed) && firstTokenCooldownExempt(&attempt.Route)) ||
		(!suppress && requestAttemptsRemaining(req.c.Request.Context(), req.group.RequestMaxAttempts) != 0 &&
			coordinatedPlanHasLaterRoute(plan, number, attempt.Route.ID)) {
		return
	}
	adapterFailure = adapterFailure || isPreconnectIntegrityFailure(errInfo.Summary)
	now := time.Now()
	until := now.Add(time.Duration(req.group.CooldownSeconds) * time.Second)
	probe := rt.gatewayRuntime().ModelCooldownProbeEnabled && modelCooldownProbeSupportedRequest(req.path, req.kind)
	var err error
	scope := storage.GatewayModelCooldownScopeShared
	if firstTokenTimedOut || firstTokenBudgetFailed {
		scope = storage.GatewayModelCooldownScopeGroup
		err = rt.Routes.SetGroupModelTempUnschedulableWithProbeProtocol(attempt.Route.ID, attempt.UpstreamModel, until, errInfo.Summary, now, req.requestID, probe, string(req.kind))
	} else if coordinatedPolicyRejection(validation) || adapterFailure {
		// Response validation is configured per gateway group. Keep this
		// cooldown local so stricter policies or preconnect adapter failures do
		// not disable the same upstream for other groups.
		scope = storage.GatewayModelCooldownScopeGroup
		err = rt.Routes.SetGroupModelTempUnschedulableWithProbeProtocol(attempt.Route.ID, attempt.UpstreamModel, until, errInfo.Summary, now, req.requestID, probe, string(req.kind))
	} else {
		err = rt.Routes.SetModelTempUnschedulableWithProbeProtocol(attempt.Route.ID, attempt.UpstreamModel, until, errInfo.Summary, now, req.requestID, probe, string(req.kind))
	}
	if err == nil {
		attempt.healthRecorded = true
		attempt.UsageMeta.CooldownUntil = &until
		attempt.cooldownSnapshot = &storage.GatewayRouteModelCooldown{
			RouteID: attempt.Route.ID, Model: storage.NormalizeGatewayModel(attempt.UpstreamModel),
			CooldownScope: scope, TempUnschedulableUntil: &until,
			TempUnschedulableAt: &now, TempUnschedulableRequestID: req.requestID,
			TempUnschedulableReason: errInfo.Summary,
		}
	}
}

func (rt *Runtime) cleanupCoordinatedStreamLosers(result hedgeRunResult[*coordinatedForwardAttempt], states *sync.Map) {
	winnerNumber := 0
	if result.Winner != nil {
		winnerNumber = result.Winner.Info.Number
	}
	states.Range(func(key, value any) bool {
		number, _ := key.(int)
		attempt, _ := value.(*coordinatedForwardAttempt)
		if attempt == nil || number == winnerNumber {
			return true
		}
		_, _, streamDone, ready := attempt.streamControlSnapshot()
		attempt.cancelStreamLoser()
		if ready {
			return true
		}
		if streamDone == nil {
			// The runner may still be resolving its route. Its shared context is
			// already canceled; auditCoordinatedAttempts will synthesize a
			// cancellation row if it misses the cleanup deadline.
			return true
		}
		select {
		case streamResult := <-streamDone:
			attempt.setStreamResult(streamResult)
			attempt.applyStreamResult(streamResult)
		default:
			// runHedge already gave canceled losers a bounded grace period. Do
			// not add a second blocking wait after the winner stream has ended;
			// auditCoordinatedAttempts safely emits a synthetic cancellation row
			// for a runner that is still unwinding.
		}
		return true
	})
}

func (rt *Runtime) auditCoordinatedAttempts(req *coordinatedForwardRequest, plan []coordinatedRoutePlan, result hedgeRunResult[*coordinatedForwardAttempt], states *sync.Map) uint {
	winnerNumber := 0
	if result.Winner != nil {
		winnerNumber = result.Winner.Info.Number
	}
	attempts := make(map[int]*coordinatedForwardAttempt, len(result.Attempts))
	outcomes := make(map[int]hedgeAttemptOutcome, len(result.Attempts))
	rejections := make(map[int]error, len(result.Attempts))
	infos := make(map[int]hedgeAttemptInfo, len(result.Attempts))
	for _, item := range result.Attempts {
		infos[item.Info.Number] = item.Info
		outcomes[item.Info.Number] = item.Outcome
		rejections[item.Info.Number] = item.Rejection
		if item.Value != nil {
			attempts[item.Info.Number] = item.Value
			if states != nil {
				states.Store(item.Info.Number, item.Value)
			}
		}
	}
	// Keep a state entry even when a cancellation-resistant runner did not
	// report a completion before the coordinator's cleanup deadline. Such an
	// attempt still incurred an upstream-side attempt and must be auditable.
	if states != nil {
		states.Range(func(key, value any) bool {
			number, ok := key.(int)
			if !ok || number <= 0 {
				return true
			}
			if attempt, ok := value.(*coordinatedForwardAttempt); ok && attempt != nil {
				if _, exists := attempts[number]; !exists {
					attempts[number] = attempt
				}
			}
			if _, exists := outcomes[number]; !exists {
				outcomes[number] = hedgeOutcomeCanceled
			}
			return true
		})
	}
	numbers := make([]int, 0, len(outcomes))
	for number := range outcomes {
		numbers = append(numbers, number)
	}
	for number := range attempts {
		if _, exists := outcomes[number]; !exists {
			outcomes[number] = hedgeOutcomeCanceled
			numbers = append(numbers, number)
		}
	}
	sort.Ints(numbers)

	var winnerUsageID uint
	for _, number := range numbers {
		attempt := attempts[number]
		if attempt == nil {
			entry := planEntryForAttempt(plan, number)
			attempt = &coordinatedForwardAttempt{
				Info: infos[number], Plan: entry,
				Route: entry.Candidate.Route, Err: context.Canceled,
				ErrInfo: usageErrorInfo{Type: "canceled", Summary: "attempt cleanup timed out after cancellation"},
			}
			if number == 1 && req.affinity.Recovery && attempt.Route.ID == req.affinity.RecoveryRouteID {
				attempt.Recovery = true
			}
		} else if attempt.runnerDone != nil {
			select {
			case <-attempt.runnerDone:
			default:
				// Do not read a live attempt's unsynchronized fields. The synthetic
				// cancellation record preserves the attempt count without racing the
				// runner that is still unwinding.
				entry := planEntryForAttempt(plan, number)
				liveAttempt := attempt
				info := infos[number]
				if info.Number == 0 {
					info = liveAttempt.Info
				}
				attempt = &coordinatedForwardAttempt{
					Info: info, Plan: entry,
					Route: entry.Candidate.Route, Err: context.Canceled,
					ErrInfo: usageErrorInfo{Type: "canceled", Summary: "attempt cleanup timed out after cancellation"},
				}
				attempt.upstreamStarted.Store(liveAttempt.didStartUpstream())
				if number == 1 && req.affinity.Recovery && attempt.Route.ID == req.affinity.RecoveryRouteID {
					attempt.Recovery = true
				}
			}
		}
		if attempt == nil || attempt.Skipped {
			continue
		}
		outcome := outcomes[number]
		rejection := rejections[number]
		isWinner := number == winnerNumber
		attemptKind := coordinatedAttemptKind(attempt, req.hedgeActive, number)
		attemptStatus := storage.GatewayAttemptStatusError
		var (
			status       int
			headers      http.Header
			upstreamBody []byte
			tokens       UsageTokens
			firstTokenMS *int64
			durationMS   int64
			attemptErr   error
			errInfo      usageErrorInfo
			validation   validationResult
			streamResult streamAttemptResult
			streamReady  bool
		)
		if req.stream {
			attempt.streamMu.Lock()
			status = attempt.Status
			headers = attempt.Headers
			upstreamBody = attempt.UpstreamBody
			tokens = attempt.Tokens
			firstTokenMS = attempt.FirstTokenMS
			durationMS = attempt.DurationMS
			attemptErr = attempt.Err
			errInfo = attempt.ErrInfo
			validation = attempt.Validation
			streamResult = attempt.streamResult
			streamReady = attempt.streamReady
			attempt.streamMu.Unlock()
		} else {
			status = attempt.Status
			headers = attempt.Headers
			upstreamBody = attempt.UpstreamBody
			tokens = attempt.Tokens
			firstTokenMS = attempt.FirstTokenMS
			durationMS = attempt.DurationMS
			attemptErr = attempt.Err
			errInfo = attempt.ErrInfo
			validation = attempt.Validation
		}
		if validation.IsRejected() && !validation.PostCommit {
			attemptKind = storage.GatewayAttemptKindRegexReject
			attemptStatus = storage.GatewayAttemptStatusRejected
			errInfo = validationErrorInfo(validation)
			if coordinatedRejectedUpstreamFailure(attempt) && !coordinatedPolicyRejection(validation) {
				errInfo = rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), nil, status, headers, upstreamBody, attempt.UpstreamURL, req.c.Request.Method)
				if status < 400 {
					errInfo.Type = "upstream_error"
				}
			}
		} else if outcome == hedgeOutcomeRejected && errors.Is(rejection, errSkippedRejectedRoute) {
			attemptStatus = storage.GatewayAttemptStatusCanceled
			if strings.TrimSpace(errInfo.Summary) == "" {
				errInfo = usageErrorInfo{Type: "canceled", Summary: "attempt canceled after response validation rejected its route"}
			}
		} else if req.c.Request != nil && errors.Is(context.Cause(req.c.Request.Context()), errRequestFirstTokenBudget) &&
			(errors.Is(attemptErr, context.Canceled) || errors.Is(attemptErr, context.DeadlineExceeded) || errors.Is(attemptErr, errRequestFirstTokenBudget)) {
			attemptStatus = storage.GatewayAttemptStatusError
			errInfo = usageErrorInfo{Type: "request_timeout", Summary: errRequestFirstTokenBudget.Error()}
		} else if outcome == hedgeOutcomeCanceled || outcome == hedgeOutcomeLost || errors.Is(attemptErr, context.Canceled) {
			attemptStatus = storage.GatewayAttemptStatusCanceled
			if strings.TrimSpace(errInfo.Summary) == "" {
				errInfo = usageErrorInfo{Type: "canceled", Summary: "attempt canceled after another upstream won"}
			}
		} else if status >= 200 && status < 300 && attemptErr == nil {
			attemptStatus = storage.GatewayAttemptStatusAccepted
		}

		if strings.TrimSpace(errInfo.Summary) == "" && attemptErr != nil {
			errInfo = rt.buildUpstreamErrorInfoCfg(
				rt.gatewayRuntime(), attemptErr, status, headers,
				upstreamBody, attempt.UpstreamURL, req.c.Request.Method,
			)
		}
		if strings.TrimSpace(errInfo.Summary) == "" && status >= 400 {
			errInfo = rt.buildUpstreamErrorInfoCfg(
				rt.gatewayRuntime(), nil, status, headers,
				upstreamBody, attempt.UpstreamURL, req.c.Request.Method,
			)
		}
		if attemptStatus == storage.GatewayAttemptStatusError || attemptStatus == storage.GatewayAttemptStatusRejected {
			rt.publishCoordinatedFailure(req, attempt, plan, number)
		}
		if attempt.healthRecorded {
			req.affinity.preservePreferredOnCooldown(attempt.Route.ID)
		}
		success := status >= 200 && status < 300 && attemptErr == nil &&
			(!validation.IsRejected() || validation.PostCommit)
		if req.stream && streamReady {
			onlyClientDisconnect := rt.isClientDisconnectAfterCommit(streamResult.ClientDisconnected, streamResult.StreamErr)
			success = success && (streamResult.StreamErr == nil || onlyClientDisconnect)
		}
		if isWinner && req.stream && success && tokens.InputTokens == 0 && !streamResult.InputUsageRecoveryAttempted {
			tokens = rt.recoverMissingStreamInputTokens(
				req.c.Request.Context(), req.c, attempt.Target, attempt.ForwardBody,
				attempt.UpstreamKind, tokens,
			)
			attempt.streamMu.Lock()
			attempt.Tokens = tokens
			attempt.streamMu.Unlock()
		}
		if attempt.Recovery {
			if success {
				if !isWinner {
					rt.noteRouteModelSuccess(&attempt.Route, attempt.UpstreamModel)
				}
				rt.finishRouteAffinityProbe(&req.affinity, attempt.Route.ID, true, nil, time.Now())
				if req.affinity.shouldRememberRoute(attempt.Route.ID) {
					rt.rememberRouteAffinity(req.affinity.Keys, attempt.Route.ID, time.Now())
				}
			} else {
				blockUntil := req.affinity.recoveryBlockedUntil(attempt.UsageMeta.CooldownUntil, time.Now())
				rt.finishRouteAffinityProbe(&req.affinity, attempt.Route.ID, false, blockUntil, time.Now())
			}
		}

		meta := attempt.UsageMeta
		meta.Attempt = number
		meta.AttemptKind = attemptKind
		meta.AttemptStatus = attemptStatus
		// Winner settlement is deliberately deferred until the downstream write
		// succeeds. The finalizer is the only place that may mark a usage row as
		// winner or charge the gateway key.
		meta.Winner = false
		meta.RequestWinner = isWinner
		meta.DeferSettlement = true
		meta.Validation = validation
		usageID := rt.recordUsage(
			req.key, req.group, &attempt.Route, attempt.Target,
			req.requestID, req.requestedModel, attempt.UpstreamModel, attempt.MappingChain,
			tokens, attempt.Plan.Candidate.EffectiveRate, attempt.Plan.Candidate.BillingRate,
			req.stream, status, success, errInfo, durationMS,
			firstTokenMS, req.c, meta,
		)
		if isWinner {
			winnerUsageID = usageID
		}
	}
	if result.Winner != nil {
		retainCoordinatedWinnerCooldown(result.Winner.Value, attempts)
	}
	return winnerUsageID
}

// A fallback can fail and leave this request to retry its original source.
// Carry this request's exact cooldown generation into the successful winner
// so normal settlement can recover it. Never load a newer database snapshot:
// that could erase another request's failure instead of our own.
func retainCoordinatedWinnerCooldown(winner *coordinatedForwardAttempt, attempts map[int]*coordinatedForwardAttempt) {
	if winner == nil {
		return
	}
	model := storage.NormalizeGatewayModel(winner.UpstreamModel)
	var latest *storage.GatewayRouteModelCooldown
	for _, attempt := range attempts {
		if attempt == nil || !attempt.healthRecorded || attempt.Route.ID != winner.Route.ID {
			continue
		}
		cooldown := attempt.cooldownSnapshot
		if cooldown == nil || cooldown.Model != model || cooldown.TempUnschedulableAt == nil {
			continue
		}
		if latest == nil || cooldown.TempUnschedulableAt.After(*latest.TempUnschedulableAt) {
			latest = cooldown
		}
	}
	if latest == nil {
		return
	}
	// Routes in the plan share the original read-cache snapshot. Copy its map
	// before adding request-local state, leaving other attempts untouched.
	cooldowns := make(map[string]storage.GatewayRouteModelCooldown, len(winner.Route.ModelCooldowns)+1)
	for key, cooldown := range winner.Route.ModelCooldowns {
		cooldowns[key] = cooldown
	}
	cooldowns[model] = *latest
	winner.Route.ModelCooldowns = cooldowns
}

func planEntryForAttempt(plan []coordinatedRoutePlan, number int) coordinatedRoutePlan {
	if number <= 0 || number > len(plan) {
		return coordinatedRoutePlan{}
	}
	return plan[number-1]
}

func coordinatedPlanHasLaterRoute(plan []coordinatedRoutePlan, number int, routeID uint) bool {
	for index := number; index < len(plan); index++ {
		if plan[index].Candidate.Route.ID == routeID {
			return true
		}
	}
	return false
}

func removeRecoveryRouteRetries(plan []coordinatedRoutePlan, routeID uint) []coordinatedRoutePlan {
	if routeID == 0 || len(plan) == 0 {
		return plan
	}
	out := plan[:0]
	for _, entry := range plan {
		if entry.Candidate.Route.ID == routeID && entry.TryOnRoute > 0 {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func coordinatedAttemptKind(attempt *coordinatedForwardAttempt, hedgeActive bool, number int) string {
	if attempt != nil && attempt.Recovery && number == 1 {
		return storage.GatewayAttemptKindRecovery
	}
	if number <= 1 {
		return storage.GatewayAttemptKindPrimary
	}
	// runHedge marks auxiliary attempts as hedge only in its concurrent
	// scheduler. When MaxParallel is one it falls back to the sequential
	// retry ladder, whose attempts must remain retry/failover for accounting.
	if attempt != nil && attempt.Info.Kind == attemptKindHedge && attempt.Info.Concurrent && attempt.didStartUpstream() {
		return storage.GatewayAttemptKindHedge
	}
	if attempt != nil && attempt.Plan.TryOnRoute > 0 {
		return storage.GatewayAttemptKindRetry
	}
	return storage.GatewayAttemptKindFailover
}

// coordinatedHedgeTriggered reports whether at least one auxiliary attempt
// overlapped another in-flight attempt. The result may contain a primary
// winner plus a canceled hedge, which still incurred upstream work and
// therefore qualifies for the virtual cache settlement. A fast failure or
// validation rejection that starts the next attempt after the first one has
// already completed remains sequential and is excluded.
func coordinatedHedgeTriggered(result hedgeRunResult[*coordinatedForwardAttempt], states *sync.Map) bool {
	for _, attempt := range result.Attempts {
		if attempt.Info.Kind != attemptKindHedge || !attempt.Info.Concurrent {
			continue
		}
		value := attempt.Value
		if value == nil && states != nil {
			if stored, ok := states.Load(attempt.Info.Number); ok {
				value, _ = stored.(*coordinatedForwardAttempt)
			}
		}
		if value != nil && value.didStartUpstream() {
			return true
		}
	}
	return false
}

func (rt *Runtime) virtualCacheReasonForWinner(req *coordinatedForwardRequest, winner *coordinatedForwardAttempt, states *sync.Map) string {
	if req == nil || req.group == nil || winner == nil || !winner.didStartUpstream() {
		return ""
	}
	var header http.Header
	if req.c != nil && req.c.Request != nil {
		header = req.c.Request.Header
	}
	modelForEligibility := strings.TrimSpace(winner.UpstreamModel)
	if modelForEligibility == "" {
		modelForEligibility = req.requestedModel
	}
	eligible := req.virtualCacheEligible
	if !req.hedgeEligibilityKnown {
		eligible = hedgeEligible(hedgeRequest{
			Path: req.path, Model: modelForEligibility, Header: header,
			Body: req.body, Stream: req.stream, Realtime: strings.Contains(strings.ToLower(req.path), "realtime"),
		})
	}
	if !eligible || mediaGenerationModel(modelForEligibility) {
		return ""
	}
	if req.group.HedgeVirtualCacheEnabled && states != nil {
		realConcurrentAttempt := false
		states.Range(func(_, value any) bool {
			attempt, _ := value.(*coordinatedForwardAttempt)
			if attempt != nil && attempt.Info.Kind == attemptKindHedge && attempt.Info.Concurrent && attempt.didStartUpstream() {
				realConcurrentAttempt = true
				return false
			}
			return true
		})
		if realConcurrentAttempt {
			return storage.GatewayVirtualCacheReasonHedge
		}
	}
	if req.group.ResponseValidationVirtualCacheEnabled && states != nil {
		winnerKind := coordinatedAttemptKind(winner, req.hedgeActive, winner.Info.Number)
		if winnerKind == storage.GatewayAttemptKindFailover || winnerKind == storage.GatewayAttemptKindHedge {
			priorRejectedRoute := false
			states.Range(func(_, value any) bool {
				attempt, _ := value.(*coordinatedForwardAttempt)
				if attempt == nil || attempt.Info.Number >= winner.Info.Number || !attempt.didStartUpstream() || attempt.Route.ID == winner.Route.ID {
					return true
				}
				validation, _, _, _ := attempt.validationSnapshot()
				if validation.IsRejected() && !validation.PostCommit {
					priorRejectedRoute = true
					return false
				}
				return true
			})
			if priorRejectedRoute {
				return storage.GatewayVirtualCacheReasonResponseRuleFailover
			}
		}
	}
	if winner.Target != nil {
		if percent, err := ProviderVirtualCachePercentForModel(winner.Target.Provider, modelForEligibility); err == nil && percent > 0 {
			return storage.GatewayVirtualCacheReasonProviderGlobal
		}
	}
	return ""
}

func (rt *Runtime) finishCoordinatedNonStream(req *coordinatedForwardRequest, winner *coordinatedForwardAttempt, usageID uint) {
	if winner == nil {
		rt.finalizeUsageFailure(req.requestID, req.key)
		return
	}
	settlement := rt.buildVirtualCacheSettlement(req, winner)
	if settlement.VirtualCacheReadEnabled {
		percent := effectiveGatewayVirtualCachePercent(req.group, 0)
		if settlement.VirtualCacheReason == storage.GatewayVirtualCacheReasonProviderGlobal && winner.Target != nil {
			percent = providerVirtualCachePercentForGroup(winner.Target.Provider, winner.UpstreamModel, req.group)
		}
		if rewritten, changed := rewriteVirtualCacheResponsePercent(winner.ClientBody, req.kind, percent); changed {
			winner.ClientBody = rewritten
		} else {
			settlement = storage.GatewayFinalizeRequestInput{}
		}
	}
	rt.copyResponseHeaders(req.c.Writer.Header(), winner.Headers)
	if winner.Converted || winner.Status >= 400 {
		req.c.Writer.Header().Del("Content-Length")
		req.c.Header("Content-Type", "application/json")
	}
	if settlement.VirtualCacheReadEnabled {
		req.c.Writer.Header().Del("Content-Length")
	}
	rt.setGatewayRequestIDHeaders(req.c, req.requestID)
	status := winner.Status
	if status == 0 {
		status = http.StatusBadGateway
	}
	req.c.Status(status)
	_, writeErr := req.c.Writer.Write(winner.ClientBody)
	if writeErr != nil || status < 200 || status >= 300 || usageID == 0 {
		rt.finalizeUsageFailure(req.requestID, req.key)
		return
	}
	rt.noteRouteModelSuccess(&winner.Route, winner.UpstreamModel)
	rt.finishRouteAffinityProbe(&req.affinity, winner.Route.ID, true, nil, time.Now())
	if req.affinity.shouldRememberRoute(winner.Route.ID) {
		rt.rememberRouteAffinity(req.affinity.Keys, winner.Route.ID, time.Now())
	}
	if err := rt.finalizeUsageWinnerWithSettlement(req.requestID, req.key, winner.Info.Number, usageID, settlement); err != nil {
		if rt.Log != nil {
			rt.Log.Error("finalize coordinated gateway winner failed", "request_id", req.requestID, "attempt", winner.Info.Number, "err", err)
		}
		// A virtual-cache validation failure must never leave a delivered request
		// uncharged. Retry the idempotent finalizer without the optional credit.
		if settlement.VirtualCacheReadEnabled {
			if fallbackErr := rt.finalizeUsageWinner(req.requestID, req.key, winner.Info.Number, usageID); fallbackErr != nil && rt.Log != nil {
				rt.Log.Error("fallback coordinated gateway winner finalization failed", "request_id", req.requestID, "attempt", winner.Info.Number, "err", fallbackErr)
			}
		}
	}
}

func (rt *Runtime) finishCoordinatedStream(req *coordinatedForwardRequest, winner *coordinatedForwardAttempt, usageID uint) {
	if winner == nil {
		rt.finalizeUsageFailure(req.requestID, req.key)
		return
	}
	gate, _, _, _ := winner.streamControlSnapshot()
	if gate == nil {
		rt.finalizeUsageFailure(req.requestID, req.key)
		return
	}
	streamResult := winner.awaitStreamResult()
	onlyClientDisconnect := rt.isClientDisconnectAfterCommit(streamResult.ClientDisconnected, streamResult.StreamErr)
	success := winner.gateCommitError() == nil && gate.CommitError() == nil && gate.DownstreamCommitted() &&
		winner.Status >= 200 && winner.Status < 300 && streamResult.Err == nil &&
		(streamResult.StreamErr == nil || onlyClientDisconnect)
	if !success || usageID == 0 {
		if streamResult.StreamErr != nil && !onlyClientDisconnect && streamResult.Committed && !streamResult.ClientDisconnected {
			rt.rememberRequestRouteFailure(&req.affinity, winner.Route.ID)
		}
		rt.finalizeUsageFailure(req.requestID, req.key)
		return
	}
	rt.noteRouteModelSuccess(&winner.Route, winner.UpstreamModel)
	rt.finishRouteAffinityProbe(&req.affinity, winner.Route.ID, true, nil, time.Now())
	if req.affinity.shouldRememberRoute(winner.Route.ID) {
		rt.rememberRouteAffinity(req.affinity.Keys, winner.Route.ID, time.Now())
	}
	settlement := rt.buildVirtualCacheSettlement(req, winner)
	if settlement.VirtualCacheReadEnabled && !gate.VirtualCacheApplied() {
		settlement = storage.GatewayFinalizeRequestInput{}
	}
	if err := rt.finalizeUsageWinnerWithSettlement(req.requestID, req.key, winner.Info.Number, usageID, settlement); err != nil {
		if rt.Log != nil {
			rt.Log.Error("finalize coordinated stream winner failed", "request_id", req.requestID, "attempt", winner.Info.Number, "err", err)
		}
		if settlement.VirtualCacheReadEnabled {
			if fallbackErr := rt.finalizeUsageWinner(req.requestID, req.key, winner.Info.Number, usageID); fallbackErr != nil && rt.Log != nil {
				rt.Log.Error("fallback coordinated stream winner finalization failed", "request_id", req.requestID, "attempt", winner.Info.Number, "err", fallbackErr)
			}
		}
	}
}

func (rt *Runtime) writeCoordinatedFailure(req *coordinatedForwardRequest, result hedgeRunResult[*coordinatedForwardAttempt], runErr error) {
	if req.c.Request != nil && errors.Is(context.Cause(req.c.Request.Context()), errRequestFirstTokenBudget) {
		rt.writeGatewayError(req.c, req.kind, http.StatusGatewayTimeout, "request_timeout", errRequestFirstTokenBudget.Error())
		return
	}
	if errors.Is(runErr, errRequestAttemptLimit) {
		rt.writeGatewayError(req.c, req.kind, http.StatusBadGateway, "attempt_limit", "upstream attempt limit reached")
		return
	}
	var (
		finalErr        error
		finalValidation validationResult
	)
	for i := len(result.Attempts) - 1; i >= 0; i-- {
		attempt := result.Attempts[i].Value
		if attempt == nil || attempt.Skipped {
			continue
		}
		if req.stream {
			attempt.streamMu.Lock()
			finalErr = attempt.Err
			finalValidation = attempt.Validation
			attempt.streamMu.Unlock()
		} else {
			finalErr = attempt.Err
			finalValidation = attempt.Validation
		}
		break
	}
	if errors.Is(finalErr, errVideoTaskBinding) {
		rt.writeGatewayError(req.c, req.kind, http.StatusServiceUnavailable, "api_error", "accepted video task could not be bound; submission was not retried")
		return
	}
	if errors.Is(finalErr, errFirstTokenTimeout) {
		rt.writeGatewayError(req.c, req.kind, http.StatusGatewayTimeout, "request_timeout", errFirstTokenTimeout.Error())
		return
	}
	message := "all upstream routes failed"
	if finalValidation.IsRejected() {
		// Client-visible text stays generic: rule ids, patterns and matched
		// content belong to the usage record, never to the downstream caller.
		message = "upstream response rejected"
	}
	// Never pass an exhausted source's raw HTTP body/status downstream. The
	// complete upstream detail remains available in per-attempt usage records.
	rt.writeGatewayError(req.c, req.kind, http.StatusBadGateway, "upstream_error", message)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
