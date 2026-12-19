package gateway

import (
	"context"
	"encoding/json"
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
	filesCapabilityTTL        = 30 * time.Minute
	filesCapabilityFailureTTL = 5 * time.Minute
	filesCapabilityMaxEntries = 4096
	filesCapabilityProbeBody  = "--files-probe\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nuser_data\r\n--files-probe\r\nContent-Disposition: form-data; name=\"file\"; filename=\"capability-probe.mp4\"\r\nContent-Type: video/mp4\r\n\r\nnot-an-mp4\r\n--files-probe--\r\n"
)

type filesCapabilityKey struct {
	RouteID     uint
	Fingerprint string
}

type filesCapabilityEntry struct {
	CheckedAt  time.Time
	ExpiresAt  time.Time
	Supported  bool
	StatusCode int
	Reason     string
}

type filesProbeCall struct {
	done chan struct{}
}

type filesCapabilityCache struct {
	mu       sync.Mutex
	entries  map[filesCapabilityKey]filesCapabilityEntry
	inflight map[filesCapabilityKey]*filesProbeCall
}

func (c *filesCapabilityCache) entry(key filesCapabilityKey, now time.Time) (filesCapabilityEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	item, ok := c.entries[key]
	if !ok || !item.ExpiresAt.After(now) {
		if ok {
			delete(c.entries, key)
		}
		return filesCapabilityEntry{}, false
	}
	return item, true
}

func (c *filesCapabilityCache) beginProbe(key filesCapabilityKey, now time.Time, force bool) (filesCapabilityEntry, bool, bool, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call := c.inflight[key]; call != nil {
		return filesCapabilityEntry{}, false, false, call.done
	}
	if !force {
		if item, ok := c.entries[key]; ok && item.ExpiresAt.After(now) {
			return item, true, false, nil
		}
	}
	if c.inflight == nil {
		c.inflight = make(map[filesCapabilityKey]*filesProbeCall)
	}
	call := &filesProbeCall{done: make(chan struct{})}
	c.inflight[key] = call
	return filesCapabilityEntry{}, false, true, nil
}

func (c *filesCapabilityCache) finishProbe(key filesCapabilityKey, item filesCapabilityEntry, now time.Time, store bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if store {
		if c.entries == nil {
			c.entries = make(map[filesCapabilityKey]filesCapabilityEntry)
		}
		if len(c.entries) >= filesCapabilityMaxEntries {
			for k, v := range c.entries {
				if !v.ExpiresAt.After(now) {
					delete(c.entries, k)
				}
			}
		}
		if len(c.entries) < filesCapabilityMaxEntries || c.entries[key].ExpiresAt.After(now) {
			c.entries[key] = item
		}
	}
	if call := c.inflight[key]; call != nil {
		delete(c.inflight, key)
		close(call.done)
	}
}

func (c *filesCapabilityCache) clear() {
	c.mu.Lock()
	c.entries = nil
	c.mu.Unlock()
}

func filesCapabilityFingerprint(route *storage.GatewayRoute, target *upstreamTarget) string {
	base, credential := "", ""
	if route != nil {
		h := schedulerCredential(route.SourceAPIKeyCipher, route.SourceGroupName)
		credential = fmt.Sprintf("%x", h[:])
		if route.NormalizeSourceKind() == storage.GatewayRouteSourceMonitor {
			base = route.SourceGroupName
		}
	}
	if target != nil {
		base = target.BaseURL + "\x00" + base
		if target.Provider != nil && route != nil {
			h := schedulerCredential(target.Provider.APIKeyCipher, target.Provider.BaseURL)
			credential = fmt.Sprintf("%x", h[:])
		}
	}
	return credential + "\x00" + base
}

func filesCapabilityKeyFor(rt *Runtime, route *storage.GatewayRoute) (filesCapabilityKey, *upstreamTarget, error) {
	if route == nil || route.ID == 0 {
		return filesCapabilityKey{}, nil, fmt.Errorf("route is unavailable")
	}
	target, err := rt.resolveUpstreamTarget(route)
	if err != nil {
		return filesCapabilityKey{}, nil, err
	}
	return filesCapabilityKey{RouteID: route.ID, Fingerprint: filesCapabilityFingerprint(route, target)}, target, nil
}

func (rt *Runtime) filesCapability(route *storage.GatewayRoute, now time.Time) (filesCapabilityEntry, bool) {
	if rt == nil || rt.Service == nil || route == nil || route.ID == 0 {
		return filesCapabilityEntry{}, false
	}
	key, _, err := filesCapabilityKeyFor(rt, route)
	if err != nil {
		return filesCapabilityEntry{}, false
	}
	return rt.Service.fileCapabilities.entry(key, now)
}

func (rt *Runtime) canUseTemporaryFiles(route *storage.GatewayRoute, now time.Time) bool {
	if route == nil || route.ID == 0 {
		return false
	}
	entry, ok := rt.filesCapability(route, now)
	return ok && entry.Supported
}

func (rt *Runtime) recordFilesCapability(route *storage.GatewayRoute, target *upstreamTarget, supported bool, status int, reason string, now time.Time) {
	if rt == nil || rt.Service == nil || route == nil || route.ID == 0 {
		return
	}
	if target == nil {
		var err error
		target, err = rt.resolveUpstreamTarget(route)
		if err != nil {
			return
		}
	}
	key := filesCapabilityKey{RouteID: route.ID, Fingerprint: filesCapabilityFingerprint(route, target)}
	ttl := filesCapabilityTTL
	if !supported {
		ttl = filesCapabilityFailureTTL
	}
	rt.Service.fileCapabilities.mu.Lock()
	if rt.Service.fileCapabilities.entries == nil {
		rt.Service.fileCapabilities.entries = make(map[filesCapabilityKey]filesCapabilityEntry)
	}
	rt.Service.fileCapabilities.entries[key] = filesCapabilityEntry{
		CheckedAt: now, ExpiresAt: now.Add(ttl), Supported: supported,
		StatusCode: status, Reason: strings.TrimSpace(reason),
	}
	rt.Service.fileCapabilities.mu.Unlock()
}

// probeFilesCapability probes one route with a deliberately invalid tiny MP4.
// A current sub2api temporary Files API answers invalid_file_format without
// allocating storage; an upstream without this endpoint answers 404/405.
func (rt *Runtime) probeFilesCapability(ctx context.Context, group *storage.GatewayGroup, route *storage.GatewayRoute, now time.Time, force bool) filesCapabilityEntry {
	if rt == nil || rt.Service == nil || route == nil || route.ID == 0 {
		return filesCapabilityEntry{CheckedAt: now, ExpiresAt: now.Add(filesCapabilityFailureTTL), Reason: "route is unavailable"}
	}
	key, target, err := filesCapabilityKeyFor(rt, route)
	if err != nil {
		return filesCapabilityEntry{CheckedAt: now, ExpiresAt: now.Add(filesCapabilityFailureTTL), Reason: "route target unavailable"}
	}
	cached, ok, leader, wait := rt.Service.fileCapabilities.beginProbe(key, now, force)
	if ok {
		return cached
	}
	if !leader {
		select {
		case <-wait:
			if item, found := rt.Service.fileCapabilities.entry(key, time.Now()); found {
				return item
			}
			return filesCapabilityEntry{CheckedAt: now, ExpiresAt: now.Add(filesCapabilityFailureTTL), Reason: "probe did not produce a result"}
		case <-ctx.Done():
			return filesCapabilityEntry{CheckedAt: now, ExpiresAt: now.Add(filesCapabilityFailureTTL), Reason: "probe canceled"}
		}
	}
	entry, transient := rt.probeFilesCapabilityRaw(ctx, group, route, target, now)
	// Never turn client cancellation, timeout, network failure, or auth/config
	// failures into a cached "unsupported" verdict. Only a definite HTTP
	// endpoint response is safe to reuse.
	store := !transient && ctx.Err() == nil
	rt.Service.fileCapabilities.finishProbe(key, entry, now, store)
	return entry
}

func (rt *Runtime) probeFilesCapabilityRaw(ctx context.Context, group *storage.GatewayGroup, route *storage.GatewayRoute, target *upstreamTarget, now time.Time) (filesCapabilityEntry, bool) {
	entry := filesCapabilityEntry{CheckedAt: now, ExpiresAt: now.Add(filesCapabilityFailureTTL)}
	rt.applyRouteUserAgentForAdmin(target, group, route)
	probeCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	probeCtx = apiCallPurpose(probeCtx, storage.GatewayAPICallPurposeFilesProbe)
	release, err := rt.acquireUpstreamConcurrencyForAttempt(probeCtx, target, now, 12*time.Second)
	if err != nil {
		entry.Reason = "upstream concurrency unavailable"
		return entry, true
	}
	defer release()
	header := make(http.Header)
	header.Set("Content-Type", "multipart/form-data; boundary=files-probe")
	req, err := rt.buildUpstreamHTTPRequest(probeCtx, target, "/v1/files", http.MethodPost, header, []byte(filesCapabilityProbeBody), protocol.KindOpenAIChat, false)
	if err != nil {
		entry.Reason = "upstream request could not be built"
		return entry, true
	}
	req.Header.Set("Cache-Control", "no-store")
	resp, err := rt.httpClientForTarget(target.Channel, target.Provider).Do(req)
	if err != nil {
		entry.Reason = "upstream request failed"
		if probeCtx.Err() != nil && ctx.Err() == nil {
			entry.Reason = "probe timed out"
		}
		return entry, true
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	entry.StatusCode = resp.StatusCode
	entry.Reason = filesProbeReason(resp.StatusCode, body)
	entry.Supported = filesProbeSupported(resp.StatusCode, body)
	if entry.Supported {
		entry.ExpiresAt = now.Add(filesCapabilityTTL)
	}
	// A 5xx or request-level auth error is not a conclusive endpoint verdict;
	// avoid caching an outage as a permanent incompatibility.
	transient := resp.StatusCode >= 500 || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests
	return entry, transient
}

func filesProbeSupported(status int, body []byte) bool {
	if status >= 200 && status < 300 {
		return true
	}
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &response)
	codes := strings.ToLower(response.Error.Code + " " + response.Error.Message + " " + response.Code + " " + response.Message)
	if strings.Contains(codes, "files api is not enabled") {
		return false
	}
	for _, marker := range []string{"invalid_file_format", "invalid_multipart", "missing_file", "invalid_purpose", "file_too_large"} {
		if strings.Contains(codes, marker) {
			return true
		}
	}
	return false
}

func filesProbeReason(status int, body []byte) string {
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &response)
	reason := strings.TrimSpace(response.Error.Code)
	if response.Error.Message != "" {
		if reason != "" {
			reason += ": "
		}
		reason += response.Error.Message
	}
	if len(reason) > 240 {
		reason = reason[:240]
	}
	if reason != "" {
		return reason
	}
	if status == http.StatusNotFound {
		return "Not Found"
	}
	return fmt.Sprintf("HTTP %d", status)
}

type FilesCapabilityResult struct {
	RouteID         uint      `json:"route_id"`
	ChannelID       uint      `json:"channel_id,omitempty"`
	ProviderID      uint      `json:"provider_id,omitempty"`
	SourceGroupID   *int64    `json:"source_group_id,omitempty"`
	SourceGroupName string    `json:"source_group_name,omitempty"`
	Label           string    `json:"label"`
	Enabled         bool      `json:"enabled"`
	Supported       bool      `json:"supported"`
	FromCache       bool      `json:"from_cache"`
	StatusCode      int       `json:"status_code"`
	CheckedAt       time.Time `json:"checked_at"`
	Reason          string    `json:"reason,omitempty"`
}

func filesCapabilityResultFromRoute(route *storage.GatewayRoute, entry filesCapabilityEntry, cached bool) FilesCapabilityResult {
	label := fmt.Sprintf("route#%d", route.ID)
	if route.SourceGroupName != "" {
		label += " · " + route.SourceGroupName
	}
	return FilesCapabilityResult{
		RouteID: route.ID, ChannelID: route.SourceChannelID, ProviderID: route.GatewayProviderID,
		SourceGroupID: route.SourceGroupID, SourceGroupName: route.SourceGroupName, Label: label,
		Enabled: route.Enabled, Supported: entry.Supported, FromCache: cached, StatusCode: entry.StatusCode,
		CheckedAt: entry.CheckedAt, Reason: entry.Reason,
	}
}

// filesCapabilityCandidates resolves unknown routes concurrently while
// preserving the caller's original route priority for confirmed-supported ones.
func (rt *Runtime) filesCapabilityCandidates(ctx context.Context, group *storage.GatewayGroup, routes []ScoredRoute, now time.Time) []ScoredRoute {
	if len(routes) == 0 {
		return nil
	}
	sem := make(chan struct{}, maxInt(1, rt.gatewayRuntime().RouteBatchConcurrency))
	var wg sync.WaitGroup
	for i := range routes {
		i := i
		if _, ok := rt.filesCapability(&routes[i].Route, now); ok {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
				rt.probeFilesCapability(ctx, group, &routes[i].Route, now, false)
			case <-ctx.Done():
			}
		}()
	}
	wg.Wait()
	confirmed := make([]ScoredRoute, 0, len(routes))
	for i := range routes {
		if rt.canUseTemporaryFiles(&routes[i].Route, time.Now()) {
			confirmed = append(confirmed, routes[i])
		}
	}
	return confirmed
}

func (rt *Runtime) probeGroupFilesCapabilities(ctx context.Context, groupID uint, routeID uint, force bool) ([]FilesCapabilityResult, error) {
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
	if len(targets) == 0 {
		return nil, nil
	}
	now := time.Now()
	results := make([]FilesCapabilityResult, len(targets))
	for i := range targets {
		route := &targets[i]
		if !force {
			if cached, ok := rt.filesCapability(route, now); ok {
				results[i] = filesCapabilityResultFromRoute(route, cached, true)
				continue
			}
		}
		entry := rt.probeFilesCapability(ctx, group, route, now, force)
		results[i] = filesCapabilityResultFromRoute(route, entry, false)
	}
	return results, nil
}

// ProbeGroupFilesCapabilities runs a manually requested, bounded batch probe
// for enabled routes and returns one result per route in group order.
func (a *AdminService) ProbeGroupFilesCapabilities(ctx context.Context, groupID uint, force bool) ([]FilesCapabilityResult, error) {
	if a == nil || a.Service == nil || a.Groups == nil || a.Routes == nil {
		return nil, fmt.Errorf("gateway is not configured")
	}
	group, err := a.Groups.FindByID(groupID)
	if err != nil {
		return nil, err
	}
	routes, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	targets := make([]storage.GatewayRoute, 0, len(routes))
	for _, route := range routes {
		if route.Enabled {
			targets = append(targets, route)
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}
	now := time.Now()
	results := make([]FilesCapabilityResult, len(targets))
	sem := make(chan struct{}, a.gatewayRuntime().RouteBatchConcurrency)
	var wg sync.WaitGroup
	for i := range targets {
		i, route := i, targets[i]
		if !force {
			if cached, ok := a.runtime().filesCapability(&route, now); ok {
				results[i] = filesCapabilityResultFromRoute(&route, cached, true)
				continue
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i] = filesCapabilityResultFromRoute(&route, filesCapabilityEntry{CheckedAt: now, Reason: ctx.Err().Error()}, false)
				return
			}
			entry := a.runtime().probeFilesCapability(ctx, group, &route, now, force)
			results[i] = filesCapabilityResultFromRoute(&route, entry, false)
		}()
	}
	wg.Wait()
	return results, nil
}
