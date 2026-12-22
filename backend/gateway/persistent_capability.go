package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	persistentProbeTimeout = 45 * time.Second
	persistentProbePrompt  = "Reply OK."
)

type PersistentCapabilityPolicyInput struct {
	PersistentProbeEnabled         *bool `json:"persistent_probe_enabled"`
	PersistentProbeIntervalMinutes *int  `json:"persistent_probe_interval_minutes"`
}

func applyPersistentCapabilityPolicy(p *storage.GatewayPersistentCapabilityPolicy, in PersistentCapabilityPolicyInput) error {
	if in.PersistentProbeEnabled != nil {
		p.PersistentProbeEnabled = *in.PersistentProbeEnabled
	}
	if in.PersistentProbeIntervalMinutes != nil {
		p.PersistentProbeIntervalMinutes = *in.PersistentProbeIntervalMinutes
	}
	if p.PersistentProbeIntervalMinutes < 1 || p.PersistentProbeIntervalMinutes > 1440 {
		return errors.New("Persistent 探测间隔必须为 1 到 1440 分钟")
	}
	return nil
}

type PersistentCapabilityResult struct {
	RouteID         uint       `json:"route_id"`
	ChannelID       uint       `json:"channel_id,omitempty"`
	ProviderID      uint       `json:"provider_id,omitempty"`
	SourceGroupID   *int64     `json:"source_group_id,omitempty"`
	SourceGroupName string     `json:"source_group_name,omitempty"`
	Label           string     `json:"label"`
	Enabled         bool       `json:"enabled"`
	Supported       bool       `json:"supported"`
	Status          string     `json:"status"` // supported | unsupported | unknown
	ProbeModel      string     `json:"probe_model,omitempty"`
	StatusCode      int        `json:"status_code"`
	CheckedAt       *time.Time `json:"checked_at,omitempty"`
	NextProbeAt     *time.Time `json:"next_probe_at,omitempty"`
	Reason          string     `json:"reason,omitempty"`
	FromCache       bool       `json:"from_cache"`
}

func persistentProbeSupported(status int, body []byte, errText string) (supported bool, transient bool, reason string) {
	if status < 200 || status >= 300 {
		reason = extractProbeFailure(body, errText, status)
		lower := strings.ToLower(reason)
		// HTTP 400/422 referencing reasoning effort/Persistent is a definite
		// capability rejection. Other 4xx such as 401/403/404/429 describe
		// credential, model, routing or rate availability, not Persistent support.
		if (status == http.StatusBadRequest || status == http.StatusUnprocessableEntity) &&
			(strings.Contains(lower, "reasoning effort") || strings.Contains(lower, "persistent") || strings.Contains(lower, "unsupported_value") || strings.Contains(lower, "invalid reasoning")) {
			return false, false, reason
		}
		return false, true, reason
	}
	if status >= 200 && status < 300 {
		if streamErr, ok := persistentStreamFailure(body); ok {
			lower := strings.ToLower(streamErr)
			if strings.Contains(lower, "persistent") || strings.Contains(lower, "reasoning effort") || strings.Contains(lower, "unsupported_value") || strings.Contains(lower, "invalid reasoning") {
				return false, false, streamErr
			}
			return false, true, streamErr
		}
		if hasExplicitUpstreamError(body) {
			return false, true, extractProbeFailure(body, "", status)
		}
	}
	return true, false, ""
}

func extractProbeFailure(body []byte, errText string, status int) string {
	message := strings.TrimSpace(errText)
	var item struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
		Msg     string `json:"msg"`
	}
	if json.Unmarshal(body, &item) == nil {
		parts := []string{}
		if item.Error.Message != "" {
			parts = append(parts, item.Error.Message)
		}
		if item.Message != "" {
			parts = append(parts, item.Message)
		}
		if item.Msg != "" {
			parts = append(parts, item.Msg)
		}
		if len(parts) > 0 {
			message = strings.Join(parts, ": ")
		}
	}
	if message == "" {
		message = fmt.Sprintf("HTTP %d", status)
	}
	if len(message) > 240 {
		message = message[:240]
	}
	return message
}

// persistentStreamFailure inspects protocol terminal events rather than
// assistant output. A Persistent rejection can arrive as HTTP 200 + SSE error.
func persistentStreamFailure(body []byte) (string, bool) {
	if len(body) == 0 || !looksLikeSSEBody(body) {
		return "", false
	}
	for _, frame := range bytes.Split(bytes.ReplaceAll(body, []byte("\r\n"), []byte("\n")), []byte("\n\n")) {
		if len(bytes.TrimSpace(frame)) == 0 {
			continue
		}
		eventName, data := (*Runtime)(nil).parseSSEEventLines(strings.Split(string(frame), "\n"))
		if err := upstreamStreamFailure(eventName, data); err != nil {
			return err.Error(), true
		}
	}
	return "", false
}

func persistentProbeModelFor(route *storage.GatewayRoute, group *storage.GatewayGroup, provider *storage.GatewayProvider) (string, string) {
	if route == nil {
		return "", ""
	}
	groupMapping := ParseModelMapping("")
	if group != nil {
		groupMapping = ParseModelMapping(group.ModelMappingJSON)
	}
	routeMapping := ParseModelMapping(route.ModelMappingJSON)
	candidates := make([]string, 0, 8)
	add := func(m string) {
		m = strings.TrimSpace(m)
		if m == "" {
			return
		}
		for _, old := range candidates {
			if old == m {
				return
			}
		}
		candidates = append(candidates, m)
	}
	for _, m := range []string{"gpt-6.3-astra", "gpt-6.3-astra-2026-12-01", "gpt-6.3"} {
		add(m)
	}
	for k, v := range groupMapping {
		if gpt63ModelID(v) {
			add(k)
			add(v)
		}
	}
	for k, v := range routeMapping {
		if gpt63ModelID(v) {
			add(k)
			add(v)
		}
	}
	if group != nil {
		for _, item := range (&Service{}).ParseModelsJSON(group.ModelsJSON) {
			if gpt63ModelID(item.ID) {
				add(item.ID)
			}
		}
	}
	for _, requested := range candidates {
		upstream, _ := ResolveModel(requested, routeMapping, groupMapping)
		if upstream == "" {
			upstream = requested
		}
		if !gpt63ModelID(upstream) {
			continue
		}
		if ok, err := RouteAllowsUpstreamModel(route, upstream); err != nil || !ok {
			continue
		}
		if provider != nil {
			if ok, err := ProviderAllowsUpstreamModel(provider, upstream); err != nil || !ok {
				continue
			}
		}
		return upstream, requested
	}
	if route.ModelPolicy == "" || strings.EqualFold(route.ModelPolicy, storage.GatewayProviderModelPolicyAll) {
		return "gpt-6.3-astra", "gpt-6.3-astra"
	}
	return "", ""
}

func (rt *Runtime) persistentProbeRequest(route *storage.GatewayRoute, provider *storage.GatewayProvider, model string) ([]byte, string, protocol.Kind, error) {
	if model == "" {
		return nil, "", protocol.KindOpenAIResponses, errors.New("route does not allow a GPT-6.3 model")
	}
	routeProto := rt.normalizeUpstreamProtocol(route.UpstreamProtocol)
	inbound := protocol.KindOpenAIResponses
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider && provider != nil && routeProto == storage.GatewayUpstreamProtocolAuto {
		if p := rt.normalizeProviderProtocol(provider.UpstreamProtocol); p != storage.GatewayUpstreamProtocolAuto {
			routeProto = p
		}
	}
	upKind := protocol.ResolveUpstream(routeProto, inbound, model)
	if upKind == protocol.KindAnthropic {
		return nil, "", upKind, errors.New("GPT-6.3 Persistent probe requires an OpenAI-compatible upstream protocol")
	}
	payload := map[string]any{
		"model": model, "input": persistentProbePrompt, "stream": true,
		"reasoning": map[string]any{"effort": "disabled"},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, "", upKind, err
	}
	// Use the same incoming Responses protocol as Codex. Its wire value
	// disabled is the Persistent signal for GPT-6.3; never rewrite it.
	body, path, _, err := rt.prepareUpstreamRequest(body, protocol.KindOpenAIResponses, upKind, model, true, "/v1/responses")
	return body, path, upKind, err
}

func persistentCapabilityResult(route *storage.GatewayRoute, state *storage.GatewayRoutePersistentCapability) PersistentCapabilityResult {
	label := fmt.Sprintf("route#%d", route.ID)
	if strings.TrimSpace(route.SourceGroupName) != "" {
		label += " · " + strings.TrimSpace(route.SourceGroupName)
	}
	result := PersistentCapabilityResult{
		RouteID: route.ID, ChannelID: route.SourceChannelID, ProviderID: route.GatewayProviderID,
		SourceGroupID: route.SourceGroupID, SourceGroupName: route.SourceGroupName, Label: label,
		Enabled: route.Enabled, ProbeModel: state.ProbeModel, StatusCode: state.StatusCode,
		CheckedAt: state.CheckedAt, NextProbeAt: state.NextProbeAt, Reason: state.Reason,
	}
	if state.CheckedAt != nil {
		result.FromCache = true
	}
	switch state.Status {
	case "supported":
		result.Supported, result.Status = state.Supported, "supported"
	case "unsupported":
		result.Status = "unsupported"
	default:
		result.Status = "unknown"
	}
	return result
}

func (rt *Runtime) probePersistentCapability(ctx context.Context, group *storage.GatewayGroup, route *storage.GatewayRoute, force bool, probeModel string) (PersistentCapabilityResult, error) {
	if rt == nil || rt.Service == nil || group == nil || route == nil || route.ID == 0 {
		return PersistentCapabilityResult{}, errors.New("route is unavailable")
	}
	var state *storage.GatewayRoutePersistentCapability
	if route.PersistentCapability != nil {
		state = route.PersistentCapability
	}
	if !force && state != nil && state.NextProbeAt != nil && state.NextProbeAt.After(time.Now()) {
		return persistentCapabilityResult(route, state), nil
	}
	target, err := rt.resolveUpstreamTarget(route)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	rt.applyRouteUserAgentForAdmin(target, group, route)
	model, _ := persistentProbeModelFor(route, group, target.Provider)
	if strings.TrimSpace(probeModel) != "" {
		mapped, _ := ResolveModel(probeModel, ParseModelMapping(route.ModelMappingJSON), ParseModelMapping(group.ModelMappingJSON))
		if mapped == "" {
			mapped = probeModel
		}
		if gpt63ModelID(mapped) {
			model = mapped
		}
	}
	body, path, upKind, err := rt.persistentProbeRequest(route, target.Provider, model)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, persistentProbeTimeout)
	defer cancel()
	probeCtx = apiCallPurpose(probeCtx, storage.GatewayAPICallPurposePersistentProbe)
	release, err := rt.acquireUpstreamConcurrencyForAttempt(probeCtx, target, time.Now(), persistentProbeTimeout)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	defer release()
	header := make(http.Header)
	header.Set("Content-Type", "application/json")
	header.Set("Accept", "text/event-stream")
	req, err := rt.buildUpstreamHTTPRequest(probeCtx, target, path, http.MethodPost, header, body, upKind, true)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	resp, err := rt.httpClientForTarget(target.Channel, target.Provider).Do(req)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	supported, transient, reason := persistentProbeSupported(resp.StatusCode, respBody, "")
	now := time.Now()
	interval := time.Duration(group.PersistentProbeIntervalMinutes) * time.Minute
	if interval < time.Minute {
		interval = 10 * time.Minute
	}
	verdict := "supported"
	if transient {
		verdict = "unknown"
		reason = "transient: " + reason
	} else if !supported {
		verdict = "unsupported"
	}
	// Transient failures (network/auth/5xx) do not prove lack of Persistent
	// support. Keep the last definite result and retry after a short delay.
	if transient {
		if err := rt.Routes.SavePersistentCapability(route.ID, model, verdict, false, resp.StatusCode, reason, now, 5*time.Minute); err != nil {
			return PersistentCapabilityResult{}, err
		}
		if state != nil && state.Status != "" && state.Status != "unknown" && state.Supported {
			// Preserve supported priority during an outage, but report the probe
			// error in this immediate response.
			result := persistentCapabilityResult(route, state)
			result.Status = "unknown"
			result.Supported = true
			result.Reason = reason
			result.FromCache = false
			return result, nil
		}
		result := persistentCapabilityResult(route, &storage.GatewayRoutePersistentCapability{
			RouteID: route.ID, ProbeModel: model, Status: "unknown", StatusCode: resp.StatusCode,
			Reason: reason, CheckedAt: &now,
		})
		result.Status = "unknown"
		result.Supported = false
		result.FromCache = false
		return result, nil
	}
	if err := rt.Routes.SavePersistentCapability(route.ID, model, verdict, supported, resp.StatusCode, reason, now, interval); err != nil {
		return PersistentCapabilityResult{}, err
	}
	var saved *storage.GatewayRoutePersistentCapability
	if fresh, err := rt.Routes.FindByID(route.ID); err == nil {
		saved = fresh.PersistentCapability
	}
	if saved == nil {
		saved = &storage.GatewayRoutePersistentCapability{RouteID: route.ID, ProbeModel: model, Status: verdict, Supported: supported, StatusCode: resp.StatusCode, Reason: reason, CheckedAt: &now}
	}
	return persistentCapabilityResult(route, saved), nil
}

// RunPersistentCapabilityProbes runs one bounded polling tick. Per-route
// NextProbeAt makes ticks idempotent and enforces each group's interval.
func (s *Service) RunPersistentCapabilityProbes(ctx context.Context) {
	if s == nil || s.Groups == nil || s.Routes == nil || !s.persistentProbeMu.TryLock() {
		return
	}
	defer s.persistentProbeMu.Unlock()
	groups, err := s.Groups.List()
	if err != nil {
		return
	}
	byID := map[uint]*storage.GatewayGroup{}
	for i := range groups {
		if groups[i].PersistentProbeEnabled && groups[i].Status != storage.GatewayGroupStatusDisabled {
			byID[groups[i].ID] = &groups[i]
		}
	}
	if len(byID) == 0 {
		return
	}
	routes, err := s.Routes.ListPersistentProbeRoutes()
	if err != nil {
		return
	}
	jobs := make(chan storage.GatewayRoute)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for route := range jobs {
				if ctx.Err() != nil {
					continue
				}
				group := byID[route.GatewayGroupID]
				if group == nil {
					continue
				}
				_, _ = s.runtime().probePersistentCapability(ctx, group, &route, false, "")
			}
		}()
	}
	for _, route := range routes {
		group := byID[route.GatewayGroupID]
		if group == nil {
			continue
		}
		state := route.PersistentCapability
		if state != nil && state.NextProbeAt != nil && state.NextProbeAt.After(time.Now()) {
			continue
		}
		select {
		case jobs <- route:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		}
	}
	close(jobs)
	wg.Wait()
}

func (rt *Runtime) probeGroupPersistentCapabilities(ctx context.Context, groupID uint, routeID uint, force bool, probeModel string) ([]PersistentCapabilityResult, error) {
	group, err := rt.Groups.FindByID(groupID)
	if err != nil {
		return nil, err
	}
	routes, err := rt.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	targets := make([]storage.GatewayRoute, 0, len(routes))
	for _, route := range routes {
		if routeID != 0 && route.ID != routeID {
			continue
		}
		if route.Enabled {
			targets = append(targets, route)
		}
	}
	results := make([]PersistentCapabilityResult, len(targets))
	sem := make(chan struct{}, maxInt(1, rt.gatewayRuntime().RouteBatchConcurrency))
	var wg sync.WaitGroup
	for i := range targets {
		i, route := i, targets[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i] = PersistentCapabilityResult{RouteID: route.ID, Label: fmt.Sprintf("route#%d", route.ID), Status: "unknown", Reason: ctx.Err().Error()}
				return
			}
			result, err := rt.probePersistentCapability(ctx, group, &route, force, probeModel)
			if err != nil {
				result = PersistentCapabilityResult{RouteID: route.ID, ChannelID: route.SourceChannelID, ProviderID: route.GatewayProviderID, SourceGroupID: route.SourceGroupID, SourceGroupName: route.SourceGroupName, Label: fmt.Sprintf("route#%d", route.ID), Enabled: route.Enabled, Status: "unknown", Reason: err.Error()}
			}
			results[i] = result
		}()
	}
	wg.Wait()
	return results, nil
}

func (a *AdminService) ProbeGroupPersistentCapabilities(ctx context.Context, groupID uint, force bool, probeModel string) ([]PersistentCapabilityResult, error) {
	if a == nil || a.Service == nil {
		return nil, errors.New("gateway is not configured")
	}
	return a.runtime().probeGroupPersistentCapabilities(ctx, groupID, 0, force, probeModel)
}

func (a *AdminService) ProbeRoutePersistentCapability(ctx context.Context, routeID uint, force bool, probeModel string) (PersistentCapabilityResult, error) {
	if a == nil || a.Service == nil {
		return PersistentCapabilityResult{}, errors.New("gateway is not configured")
	}
	route, err := a.Routes.FindByID(routeID)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	group, err := a.Groups.FindByID(route.GatewayGroupID)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	results, err := a.runtime().probeGroupPersistentCapabilities(ctx, group.ID, routeID, force, probeModel)
	if err != nil {
		return PersistentCapabilityResult{}, err
	}
	if len(results) == 0 {
		return PersistentCapabilityResult{}, errors.New("route is disabled or not found")
	}
	return results[0], nil
}

func (s *Service) invalidatePersistentCapabilities() {
	if s == nil || s.Routes == nil {
		return
	}
	rows, err := s.Routes.ListPersistentProbeStates()
	if err != nil {
		return
	}
	for _, row := range rows {
		_ = s.Routes.ClearPersistentCapability(row.RouteID)
	}
}

// persistentPreferenceCandidates lifts confirmed-supported routes within the
// same candidate tier. It does not bypass health, cooldown, concurrency,
// multiplier limits, reserve tiers, or the file-upload route pin.
func (rt *Runtime) persistentPreferenceCandidates(candidates []ScoredRoute, r *adaptiveRequest, now time.Time) []ScoredRoute {
	if len(candidates) < 2 || r == nil || r.group == nil {
		return candidates
	}
	liftTier := func(tier []ScoredRoute) []ScoredRoute {
		if len(tier) < 2 {
			return tier
		}
		var supported, other []ScoredRoute
		for _, c := range tier {
			if r.isPersistentFor(c.Route) && c.Route.PersistentCapability != nil && c.Route.PersistentCapability.Status == "supported" && c.Route.PersistentCapability.Supported {
				supported = append(supported, c)
			} else {
				other = append(other, c)
			}
		}
		if len(supported) == 0 || len(other) == 0 {
			return tier
		}
		return append(supported, other...)
	}
	var normal, reserve []ScoredRoute
	for _, c := range candidates {
		if c.Route.FallbackOnly {
			reserve = append(reserve, c)
		} else {
			normal = append(normal, c)
		}
	}
	normal = liftTier(normal)
	reserve = liftTier(reserve)
	return append(normal, reserve...)
}

func (r *adaptiveRequest) isPersistentFor(route storage.GatewayRoute) bool {
	if r == nil {
		return false
	}
	model := r.model
	if r.group != nil {
		model, _ = ResolveModel(r.model, ParseModelMapping(route.ModelMappingJSON), ParseModelMapping(r.group.ModelMappingJSON))
		if strings.TrimSpace(model) == "" {
			model = r.model
		}
	}
	effort := ApplyModelReasoningEffort(r.effort, r.effortDisabled, r.effortExperimentalPersistent, model, r.model)
	return strings.EqualFold(strings.TrimSpace(effort), "persistent")
}

func (a *AdminService) persistentGroupsProbeSettingsChanged(group *storage.GatewayGroup) {}
