package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func (rt *Runtime) handleFilesEndpoint(c *gin.Context, path string, kind protocolKind, key *storage.GatewayKey, group *storage.GatewayGroup) {
	// Files are staged in an upstream process; this browser-visible endpoint is
	// intentionally a single, non-retrying pass-through.
	if rt.Routes == nil || rt.Cipher == nil {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "file routing is not configured")
		return
	}
	if group == nil || key == nil {
		rt.writeAuthError(c, kind, "authentication failed")
		return
	}
	method := c.Request.Method
	if path == "/v1/files" {
		if method != http.MethodPost {
			rt.writeGatewayError(c, kind, http.StatusMethodNotAllowed, "invalid_request_error", "files upload requires POST")
			return
		}
	} else {
		if method != http.MethodDelete {
			rt.writeGatewayError(c, kind, http.StatusMethodNotAllowed, "invalid_request_error", "file deletion requires DELETE")
			return
		}
		if strings.TrimSpace(strings.TrimPrefix(path, "/v1/files/")) == "" {
			rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", "file_id is required")
			return
		}
	}
	body := []byte(nil)
	if path == "/v1/files" {
		var err error
		body, err = io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, filesRequestMaxBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				rt.writeGatewayError(c, kind, http.StatusRequestEntityTooLarge, "invalid_request_error", "files upload exceeds 33 MiB")
				return
			}
			rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", "failed to read file request")
			return
		}
	}
	if path == "/v1/files" {
		mediaType, params, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
		if err != nil || !strings.EqualFold(mediaType, "multipart/form-data") || strings.TrimSpace(params["boundary"]) == "" {
			rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", "files upload requires multipart/form-data")
			return
		}
	}
	now := time.Now()
	rt.ensureGatewayRequestID(c)
	_ = rt.Keys.TouchLastUsed(key.ID, now)
	routes, err := rt.Routes.ListByGroupID(group.ID)
	if err != nil || len(routes) == 0 {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "file routes are unavailable")
		return
	}
	filtered := routes
	groupsByChannel := rt.loadGroupsByChannel(c.Request.Context(), filtered)
	fileID := ""
	if path != "/v1/files" {
		fileID = strings.TrimSpace(strings.TrimPrefix(path, "/v1/files/"))
	}
	var candidates []ScoredRoute
	pinnedRouteID := uint(0)
	if path != "/v1/files" {
		pinnedRouteID = rt.lookupFileRouteBinding(group.ID, key.ID, fileID, now)
	}
	all := rt.sortRoutesWithAffinity(filtered, groupsByChannel, group.RateSortDirection, now, nil, nil, "")
	if pinnedRouteID != 0 {
		for i := range all {
			if all[i].Route.ID == pinnedRouteID {
				candidates = append(candidates, all[i])
				break
			}
		}
		if len(candidates) > 0 {
			if entry, ok := rt.filesCapability(&candidates[0].Route, now); ok && !entry.Supported {
				candidates = nil
			}
		}
	} else if path == "/v1/files" {
		// Probe unknown routes concurrently, then preserve normal cache/TTFT/rate order among confirmed-compatible routes.
		candidates = rt.filesCapabilityCandidates(c.Request.Context(), group, all, now)
	} else {
		candidates = all
	}
	if len(candidates) == 0 {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "no upstream route supports temporary files")
		return
	}
	selected := &candidates[0]
	target, err := rt.resolveUpstreamTarget(&selected.Route)
	if err != nil {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "file route upstream is unavailable")
		return
	}
	rt.applyRouteUserAgent(target, group, &selected.Route)
	release, err := rt.acquireUpstreamConcurrencyForAttempt(c.Request.Context(), target, now, 0)
	if err != nil {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "file route upstream is busy")
		return
	}
	upCtx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	req, err := rt.buildUpstreamHTTPRequest(upCtx, target, path, method, c.Request.Header, body, protocol.KindOpenAIChat, false)
	if err != nil {
		release()
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "api_error", "file upstream request could not be built")
		return
	}
	req.Header.Set("Cache-Control", "no-store")
	resp, err := rt.httpClientForTarget(target.Channel, target.Provider).Do(req)
	if err != nil {
		release()
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "upstream_error", "file upstream request failed")
		return
	}
	defer resp.Body.Close()
	release()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "upstream_error", "file upstream response failed")
		return
	}
	if len(respBody) > 1<<20 {
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "upstream_error", "file upstream response too large")
		return
	}
	if len(respBody) > 0 {
		rt.copyResponseHeaders(c.Writer.Header(), resp.Header)
	}
	c.Header("Cache-Control", "private, no-store")
	if resp.Header.Get("Content-Type") != "" {
		c.Header("Content-Type", resp.Header.Get("Content-Type"))
	}
	rt.setGatewayRequestIDHeaders(c, rt.ensureGatewayRequestID(c))
	if path != "/v1/files" && resp.StatusCode == http.StatusOK && len(respBody) > 0 {
		rt.forgetFileRouteBinding(group.ID, key.ID, fileID)
	}
	if path == "/v1/files" && resp.StatusCode >= 200 && resp.StatusCode < 300 && len(respBody) > 0 {
		rt.rememberUploadedFileRoute(group.ID, key.ID, selected.Route.ID, respBody)
	}
	if len(respBody) > 0 {
		c.Data(resp.StatusCode, resp.Header.Get("Content-Type"), respBody)
	} else {
		c.Status(resp.StatusCode)
	}
}

func (rt *Runtime) rememberUploadedFileRoute(groupID, keyID, routeID uint, body []byte) {
	var response struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(body, &response) != nil || strings.TrimSpace(response.ID) == "" {
		return
	}
	rt.Service.rememberFileRouteBinding(groupID, keyID, routeID, strings.TrimSpace(response.ID), time.Now())
}

func (rt *Runtime) forgetFileRouteBinding(groupID, keyID uint, fileID string) {
	if rt == nil || rt.Service == nil {
		return
	}
	rt.Service.forgetFileRouteBinding(groupID, keyID, fileID)
}

// isTemporaryFilesEndpoint is intentionally limited to sub2api's memory-only
// MP4 staging API. These requests must not be hedged or sent to another route
// that does not own the staged file.
func isTemporaryFilesEndpoint(path string) bool {
	path = strings.TrimSpace(path)
	return path == "/v1/files" || strings.HasPrefix(path, "/v1/files/") ||
		path == "/files" || strings.HasPrefix(path, "/files/")
}

const filesRequestMaxBytes int64 = (32 << 20) + (1 << 20)

func responseFileReference(body []byte) string {
	var payload struct {
		Tools []struct {
			Type      string `json:"type"`
			Execution string `json:"execution"`
		} `json:"tools"`
		Input []struct {
			Type    string `json:"type"`
			Role    string `json:"role"`
			Content []struct {
				Type      string `json:"type"`
				Execution string `json:"execution"`
				FileID    string `json:"file_id"`
			} `json:"content"`
		} `json:"input"`
	}
	if json.Unmarshal(body, &payload) != nil || len(payload.Tools) != 1 || payload.Tools[0].Type != "video_read" || payload.Tools[0].Execution != "server" {
		return ""
	}
	var fileID string
	for _, message := range payload.Input {
		if message.Role != "user" {
			continue
		}
		for _, part := range message.Content {
			if part.Type != "input_video_reference" || part.Execution != "server" || strings.TrimSpace(part.FileID) == "" {
				continue
			}
			if fileID != "" && fileID != part.FileID {
				return ""
			}
			fileID = strings.TrimSpace(part.FileID)
		}
	}
	return fileID
}
