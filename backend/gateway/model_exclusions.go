package gateway

import (
	"encoding/json"
	"github.com/bejix/upstream-ops/backend/storage"
	"log/slog"
	"strings"
	"sync"
	"time"
)

type exclusionKey struct {
	route    uint
	model    string
	revision int64
}
type modelExclusions struct {
	mu    sync.Mutex
	until map[exclusionKey]time.Time
}

func exclusionFor(r *storage.GatewayRoute, m string) exclusionKey {
	return exclusionKey{r.ID, strings.TrimSpace(m), r.UpdatedAt.UnixNano()}
}
func (m *modelExclusions) blocked(k exclusionKey, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.until[k].After(now)
}
func (m *modelExclusions) observe(r *storage.GatewayRoute, model string, status int, success bool, body string, now time.Time) {
	if r == nil || r.ID == 0 || strings.TrimSpace(model) == "" {
		return
	}
	k := exclusionFor(r, model)
	if !success {
		if status != 400 && status != 404 && status != 422 && status != 503 {
			return
		}
		var resp struct {
			Code  string
			Error struct {
				Code string
				Type string
			}
		}
		if json.Unmarshal([]byte(body), &resp) != nil {
			return
		}
		matched := false
		for _, code := range []string{resp.Code, resp.Error.Code, resp.Error.Type} {
			switch strings.ToLower(code) {
			case "model_not_found", "unsupported_model", "model_not_supported":
				matched = true
			}
		}
		if !matched {
			return
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if success {
		delete(m.until, k)
		return
	}
	if m.until == nil {
		m.until = make(map[exclusionKey]time.Time)
	}
	if len(m.until) >= 4096 {
		for id, end := range m.until {
			if !end.After(now) {
				delete(m.until, id)
			}
		}
		if len(m.until) >= 4096 {
			return
		}
	}
	m.until[k] = now.Add(5 * time.Minute)
}
func logModelExclusions(reqID string, routes, filtered []storage.GatewayRoute) {
	if len(routes) == len(filtered) {
		return
	}
	kept := map[uint]bool{}
	for _, r := range filtered {
		kept[r.ID] = true
	}
	var ids []uint
	for _, r := range routes {
		if !kept[r.ID] {
			ids = append(ids, r.ID)
		}
	}
	slog.Info("gateway_candidate_filter", "request_id", reqID, "reason", "model_or_provider_unavailable", "excluded_routes", ids)
}
