// 数据面：非流式转发与上游目标解析。
package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/gateway/protocol"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// HandleForward 主转发（含故障转移）。
func (rt *Runtime) HandleForward(c *gin.Context, path string, kind protocolKind) {
	requestStarted := time.Now()
	// 尽早生成/透传 request id，保证后续任意错误体都可带上
	reqID := rt.ensureGatewayRequestID(c)

	auth, err := rt.Authenticate(c)
	if err != nil {
		rt.writeAuthError(c, kind, err.Error())
		return
	}
	key, group := auth.Key, auth.Group
	if isVideoEndpoint(path) && (c.Request.Method == http.MethodGet || c.Request.Method == http.MethodHead) {
		rt.handleVideoTaskLookup(c, path, key, group)
		return
	}
	// sub2api /v1/files keeps an upload in process memory. Never retry it on a
	// different route and never run response-validation/hedging around it.
	if isTemporaryFilesEndpoint(path) {
		rt.handleFilesEndpoint(c, path, kind, key, group)
		return
	}
	if path == "/v1/media" || path == "/media" {
		rt.handleVideoMediaUpload(c, key, group)
		return
	}
	if isVideoTaskCreate(path) && (rt.Routes == nil || rt.Cipher == nil) {
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "video task binding is not configured")
		return
	}

	if isVideoTaskCreate(path) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, videoRequestBodyLimit)
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		rt.finalizeUsageFailure(reqID, key)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			rt.writeGatewayError(c, kind, http.StatusRequestEntityTooLarge, "invalid_request_error", "video request exceeds 256 MiB")
			return
		}
		rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", "failed to read body")
		return
	}
	// legacy completions 不做跨协议
	if kind == protocolOpenAI && strings.Contains(path, "/completions") && !strings.Contains(path, "/chat/") {
		// 仅透传；若路由强制 anthropic 则报错
	}

	if protocol.NormalizeKind(kind) == protocol.KindOpenAIResponses {
		// SDKs may replay output items on stateless follow-up turns. Remove
		// only our namespaced empty preconnect item, even if the option was
		// subsequently disabled; real reasoning and tool history stay intact.
		body = stripStreamPreconnectReplay(body)
	}
	requestInfo := analyzeRequestBody(body)
	requestedModel, stream := requestInfo.Model, requestInfo.Stream
	if isVideoTaskCreate(path) {
		form, formErr := videoFormFields(c.GetHeader("Content-Type"), body)
		if formErr != nil {
			rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", formErr.Error())
			return
		}
		if form != nil {
			requestedModel = strings.TrimSpace(form.Get("model"))
			streamValue := strings.TrimSpace(form.Get("stream"))
			stream = strings.EqualFold(streamValue, "true") || streamValue == "1"
		}
	}
	if isVideoTaskCreate(path) && stream {
		rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", "video task submission is asynchronous; omit stream or set it to false")
		return
	}
	formModel := ""
	if requestedModel == "" {
		// 图片编辑等 multipart 请求没有 JSON 体，模型名在表单字段里。
		formModel = extractMultipartModel(c.GetHeader("Content-Type"), body)
		requestedModel = formModel
	}
	serviceTier, reasoningEffort := requestInfo.ServiceTier, requestInfo.ReasoningEffort
	thinkingEnabled := requestInfo.ThinkingEnabled
	finishTiming := beginForwardRequest(c, requestStarted, group, kind, stream, rt.gatewayRuntime().ForwardTimeout())
	defer finishTiming()
	_ = rt.Keys.TouchLastUsed(key.ID, time.Now())

	routes, err := rt.Routes.ListByGroupID(group.ID)
	if err != nil {
		rt.finalizeUsageFailure(reqID, key)
		rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "failed to load routes")
		return
	}
	if len(routes) == 0 {
		rt.failNoRoutes(c, key, group, routes, requestedModel, path, kind, stream, "no routes configured", nil)
		return
	}
	diagnosticRoutes := routes

	groupMapping := ParseModelMapping(group.ModelMappingJSON)
	filteredRoutes, modelFilterErr := rt.filterRoutesForRequestedModel(routes, requestedModel, groupMapping)
	if modelFilterErr != nil {
		rt.finalizeUsageFailure(reqID, key)
		rt.writeGatewayError(c, kind, http.StatusInternalServerError, "api_error", modelFilterErr.Error())
		return
	}
	if strings.TrimSpace(requestedModel) != "" && len(filteredRoutes) == 0 {
		if formModel != "" && !isVideoTaskCreate(path) {
			// 图片等 multipart 接口以前看不到模型、从不按模型过滤。表单里的模型
			// 只用于定价与统计，不能因为路由白名单没列它就把请求拒掉。
			filteredRoutes = routes
		} else {
			rt.failNoRoutes(c, key, group, diagnosticRoutes, requestedModel, path, kind, stream,
				fmt.Sprintf("no available channel for model %s", requestedModel), nil)
			return
		}
	}
	logModelExclusions(reqID, routes, filteredRoutes)
	routes = filteredRoutes
	// Automatic restrictions must never empty an otherwise valid route pool.
	// This fail-open recovery is independent of retry/failover settings so a
	// single-route group can still make one upstream attempt while cooling.
	routes = rt.recoverWhenAllRoutesRestricted(routes, requestedModel, groupMapping, time.Now())
	routes = bindModelCooldownAliases(routes, requestedModel, groupMapping)
	// A model alias can map to a media-generation model only after route
	// selection. Disable concurrent hedge scheduling for such a request even
	// when the client-facing name itself looks like a text model.
	mappedMediaModel := mappedRouteContainsMediaModel(routes, requestedModel, groupMapping) ||
		rt.routesContainConfiguredImageModel(routes, requestedModel, groupMapping, path)
	affinity := rt.routeAffinityForAnalyzedRequest(c, key.ID, group.ID, string(kind), requestedModel, body, requestInfo.AffinityID)
	groupsByChannel := rt.loadGroupsByChannel(c.Request.Context(), routes)
	validator, validationErr := rt.responseValidatorForGroup(group)
	if validationErr != nil {
		rt.finalizeUsageFailure(reqID, key)
		rt.writeGatewayError(c, kind, http.StatusInternalServerError, "api_error", validationErr.Error())
		return
	}
	validator = validator.forEndpoint(path)
	useCoordinator, hedgeActive, virtualCacheEligible := rt.shouldUseCoordinatedForward(group, validator, hedgeRequest{
		Path: path, Model: requestedModel, Header: c.Request.Header, Body: body, Stream: stream,
		Realtime:          strings.Contains(strings.ToLower(path), "realtime"),
		BodyMediaAnalyzed: requestInfo.Parsed, BodyGeneratesMedia: requestInfo.MediaGeneration,
	})
	if mappedMediaModel {
		hedgeActive = false
		virtualCacheEligible = false
		// Response validation may still perform its configured sequential
		// failover; only concurrent media hedging is prohibited.
		useCoordinator = validator != nil && validator.Enabled()
	}
	finishPreconnect := beginStreamPreconnect(c, group, kind, path, stream,
		requestInfo.Parsed && !requestInfo.MediaGeneration && !mappedMediaModel && affinity.FileRouteID == 0, body)
	defer finishPreconnect()
	if useCoordinator {
		ftTimeoutSec := rt.clampFirstTokenTimeoutSec(group.FirstTokenTimeoutSec)
		var firstTokenTimeout time.Duration
		if ftTimeoutSec > 0 {
			firstTokenTimeout = time.Duration(ftTimeoutSec) * time.Second
		}
		rt.handleForwardCoordinated(coordinatedForwardRequest{
			c: c, path: path, kind: kind, key: key, group: group, body: body,
			requestedModel: requestedModel, stream: stream, serviceTier: serviceTier,
			reasoningEffort: reasoningEffort, reasoningDisabled: requestInfo.ReasoningDisabled, reasoningExperimentalPersistent: requestInfo.ReasoningExperimentalPersistent, thinkingEnabled: thinkingEnabled,
			routes: routes, validator: validator, requestID: reqID, affinity: affinity,
			diagnosticRoutes: diagnosticRoutes,
			firstToken:       firstTokenTimeout, hedgeActive: hedgeActive,
			hedgeEligibilityKnown: true, virtualCacheEligible: virtualCacheEligible,
			prepareCache: &upstreamRequestPrepareCache{}, targetCache: &upstreamTargetRequestCache{},
		})
		return
	}

	// 组级重试策略
	retryEnabled := group.RetryEnabled
	sameRouteRetries := group.RetryCount
	failoverEnabled := group.FailoverEnabled
	failoverMax := group.FailoverMax
	failoverOn4xx := group.FailoverOn4xx
	cooldownSec := group.CooldownSeconds
	ftTimeoutSec := rt.clampFirstTokenTimeoutSec(group.FirstTokenTimeoutSec)
	var firstTokenTimeout time.Duration
	if ftTimeoutSec > 0 {
		firstTokenTimeout = time.Duration(ftTimeoutSec) * time.Second
	}
	if sameRouteRetries < 0 {
		sameRouteRetries = 0
	}
	if failoverMax < 0 {
		failoverMax = 0
	}
	if affinity.FileRouteID != 0 {
		// A temporary video file exists only in the selected upstream process.
		// Keep this request on that route and never rotate to another source.
		failoverEnabled = false
		failoverMax = 0
	}
	if cooldownSec < 0 {
		cooldownSec = 0
	}
	// 重试总开关关闭：不重试、不顺延，失败直接回显
	if !retryEnabled {
		sameRouteRetries = 0
		failoverEnabled = false
		failoverMax = 0
		failoverOn4xx = false
	}

	exclude := map[uint]struct{}{}
	var lastStatus int
	var lastErr error
	// 已顺延次数（换到另一条路由的次数）
	failoversDone := 0
	// 全局尝试序号（写入 usage.attempt，同一 request_id 关联）
	attemptNo := 0
	routesTried := 0
	prepareCache := &upstreamRequestPrepareCache{}
	targetCache := &upstreamTargetRequestCache{}
	adaptive := newAdaptiveRequest(group, requestedModel, reasoningEffort, path, reqID, thinkingEnabled, len(body), virtualCacheEligible && !mappedMediaModel)
	adaptive.effortDisabled = requestInfo.ReasoningDisabled
	adaptive.effortExperimentalPersistent = requestInfo.ReasoningExperimentalPersistent
	finishRecoveryProbe := func(routeID uint) {
		if !affinity.Recovery || affinity.RecoveryRouteID != routeID {
			return
		}
		now := time.Now()
		rt.finishRouteAffinityProbe(&affinity, routeID, false, affinity.recoveryBlockedUntil(nil, now), now)
	}

	for {
		candidates := rt.sortRoutesWithAffinity(routes, groupsByChannel, group.RateSortDirection, time.Now(), exclude, &affinity, requestedModel)
		candidates = rt.orderDispatchCandidates(candidates, adaptive, &affinity, routesTried == 0, time.Now())
		if len(candidates) == 0 {
			if routesTried == 0 {
				rt.failNoRoutes(c, key, group, diagnosticRoutes, requestedModel, path, kind, stream, "no schedulable routes", adaptive)
				return
			}
			break
		}
		// 非首条路由 = 顺延；超过顺延次数则停止
		if routesTried > 0 {
			if !failoverEnabled || failoversDone >= failoverMax {
				break
			}
		}

		cand := candidates[0]
		route := cand.Route
		recoveryRoute := affinity.Recovery && affinity.RecoveryRouteID == route.ID && routesTried == 0
		exclude[route.ID] = struct{}{}
		if routesTried > 0 {
			failoversDone++
		}
		routesTried++

		routeMapping := ParseModelMapping(route.ModelMappingJSON)
		upstreamModel, chain := ResolveModel(requestedModel, routeMapping, groupMapping)
		if upstreamModel == "" {
			upstreamModel = requestedModel
		}
		// 映射后的上游模型可能是 kimi/glm 等；thinking 开了但无档位时补 high
		attemptReasoningEffort := ApplyModelReasoningEffort(
			reasoningEffort, requestInfo.ReasoningDisabled, requestInfo.ReasoningExperimentalPersistent,
			upstreamModel, requestedModel,
		)
		attemptReasoningEffort = ApplyThinkingEnabledEffortFallback(
			attemptReasoningEffort, thinkingEnabled, upstreamModel, requestedModel,
		)

		// Remaining candidates guide failover, never relax the attempt deadline.
		remainingAfter := SortRoutesForModel(routes, groupsByChannel, group.RateSortDirection, time.Now(), exclude, requestedModel)
		remainingAfter = rt.orderAdaptiveCandidates(remainingAfter, adaptive, &affinity, false, time.Now())
		attemptFTTimeout := firstTokenTimeout

		// 同一路由：1 次首次 + sameRouteRetries 次重试
		maxTriesOnRoute := 1 + sameRouteRetries
		if recoveryRoute {
			// A cooled route gets exactly one half-open recovery probe. If it
			// fails, continue with the configured fallback routes instead of
			// amplifying the probe through same-route retries.
			maxTriesOnRoute = 1
		}
		for tryOnRoute := 0; tryOnRoute < maxTriesOnRoute; tryOnRoute++ {
			if err := claimRequestAttempt(c.Request.Context(), group.RequestMaxAttempts); err != nil {
				lastErr = err
				goto finishError
			}
			attemptNo++
			attemptStarted := time.Now()
			attemptKind := attemptKindPrimary
			if tryOnRoute > 0 {
				attemptKind = attemptKindRetry
			} else if recoveryRoute {
				attemptKind = attemptKindRecovery
			} else if routesTried > 1 {
				attemptKind = attemptKindFailover
			}

			target, resolveErr := targetCache.resolve(rt, &route)
			if resolveErr != nil {
				lastErr = resolveErr
				errInfo := usageErrorInfo{
					Type:    "config",
					Summary: resolveErr.Error(),
					Detail:  fmt.Sprintf("config error\nroute_id: %d\nsource_kind: %s\nerror: %s\n", route.ID, route.NormalizeSourceKind(), resolveErr.Error()),
				}
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate, stream, 0, false, errInfo, 0, nil, c, usageRecordMeta{
					InboundEndpoint: path, InboundProtocol: string(kind), ServiceTier: serviceTier, ReasoningEffort: attemptReasoningEffort,
					Attempt: attemptNo, AttemptKind: attemptKind,
				})
				finishRecoveryProbe(route.ID)
				// 配置错误：不再重试同路由，进入顺延判断
				break
			}
			// 转发：组+路由 UA 三选一（透传 / 组 / 自定义）
			rt.applyRouteUserAgent(target, group, &route)

			// 协议：路由显式优先；route=auto 且为 provider 时用 provider 默认
			routeProto := rt.normalizeUpstreamProtocol(route.UpstreamProtocol)
			if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider &&
				routeProto == storage.GatewayUpstreamProtocolAuto &&
				target.Provider != nil {
				if p := rt.normalizeProviderProtocol(target.Provider.UpstreamProtocol); p != storage.GatewayUpstreamProtocolAuto {
					routeProto = p
				}
			}
			upstreamKind := imageGenerationUpstreamKind(target.Provider, upstreamModel, path,
				protocol.ResolveUpstream(routeProto, kind, upstreamModel))

			// legacy completions 不跨协议
			if protocol.IsOpenAIFamily(kind) && strings.Contains(path, "/completions") && !strings.Contains(path, "/chat/") {
				if upstreamKind == protocolAnthropic || upstreamKind == protocol.KindOpenAIResponses {
					message := "protocol conversion for /v1/completions is not supported; use /v1/chat/completions"
					errInfo := usageErrorInfo{
						Type: "config", Summary: message,
						Detail: fmt.Sprintf("protocol conversion error\nroute_id: %d\nupstream_protocol: %s\nerror: %s\n", route.ID, upstreamKind, message),
					}
					rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate, stream, 0, false, errInfo, 0, nil, c, usageRecordMeta{
						InboundEndpoint: path, InboundProtocol: string(kind), UpstreamProtocol: string(upstreamKind),
						UpstreamURL: target.BaseURL + path, ServiceTier: serviceTier, ReasoningEffort: attemptReasoningEffort,
						Attempt: attemptNo, AttemptKind: attemptKind,
					})
					finishRecoveryProbe(route.ID)
					rt.finalizeUsageFailure(reqID, key)
					rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", message)
					return
				}
				upstreamKind = protocol.KindOpenAIChat
			}

			fwdBody, upstreamPath, converted, convErr := prepareCache.prepare(
				rt.Service, body, kind, upstreamKind, requestedModel, upstreamModel, stream, path,
			)
			if convErr == nil && isVideoTaskCreate(path) {
				fwdBody, convErr = rewriteVideoFormModel(c.GetHeader("Content-Type"), fwdBody, upstreamModel)
			}
			videoAdapted := false
			if convErr == nil {
				fwdBody, upstreamPath, videoAdapted, convErr = prepareVideoUpstreamRequest(target, path, fwdBody, upstreamPath)
			}
			if convErr != nil {
				message := "protocol convert failed: " + convErr.Error()
				errInfo := usageErrorInfo{
					Type: "config", Summary: message,
					Detail: fmt.Sprintf("protocol conversion error\nroute_id: %d\nupstream_protocol: %s\nerror: %s\n", route.ID, upstreamKind, convErr.Error()),
				}
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate, stream, 0, false, errInfo, 0, nil, c, usageRecordMeta{
					InboundEndpoint: path, InboundProtocol: string(kind), UpstreamProtocol: string(upstreamKind),
					UpstreamURL: target.BaseURL + path, ServiceTier: serviceTier, ReasoningEffort: attemptReasoningEffort,
					Attempt: attemptNo, AttemptKind: attemptKind,
				})
				finishRecoveryProbe(route.ID)
				rt.finalizeUsageFailure(reqID, key)
				rt.writeGatewayError(c, kind, http.StatusBadRequest, "invalid_request_error", message)
				return
			}

			upstreamFullURL := target.BaseURL + upstreamPath
			usageMeta := usageRecordMeta{
				SchedulingDecision: cand.Decision,
				InboundEndpoint:    path,
				UpstreamEndpoint:   upstreamPath,
				InboundProtocol:    string(kind),
				UpstreamProtocol:   string(upstreamKind),
				ProtocolConverted:  converted || videoAdapted,
				ServiceTier:        serviceTier,
				ReasoningEffort:    attemptReasoningEffort,
				UpstreamURL:        upstreamFullURL,
				Attempt:            attemptNo,
				AttemptKind:        attemptKind,
			}
			providerVirtualCachePercent := 0
			if target.Provider != nil && virtualCacheEligible {
				providerVirtualCachePercent = providerVirtualCachePercentForGroup(target.Provider, upstreamModel, group)
			}

			start := time.Now()
			observation := rt.newSchedulerObservation(cand, attemptStarted, target)
			usageMeta.SchedulerObservation = observation
			target.onUpstreamStart = observation.markUpstreamStarted
			requestTiming(c.Request.Context()).setFirstObserver(observation.first)
			var (
				status                            int
				respHeaders                       http.Header
				respBody                          []byte
				firstTokenMS                      *int64
				fwdErr                            error
				streamCommitted                   bool
				streamTokens                      UsageTokens
				streamErr                         error
				clientDisconnected                bool
				streamVirtualCacheApplied         bool
				streamInputUsageRecoveryAttempted bool
			)
			if stream {
				// 真流式：边读上游 SSE 边写客户端。Committed 后禁止 retry/failover。
				res := rt.forwardStreamWithVirtualCache(
					c.Request.Context(), c, target, upstreamPath, c.Request.Method, c.Request.Header, fwdBody,
					kind, upstreamKind, upstreamModel, converted, attemptFTTimeout, providerVirtualCachePercent,
				)
				finalizeStreamPreconnect(c, &res)
				status = res.Status
				usageMeta.ResponseModel = res.ResponseModel
				respHeaders = res.Headers
				respBody = res.Body
				firstTokenMS = res.FirstTokenMS
				fwdErr = res.Err
				streamCommitted = res.Committed
				streamTokens = res.Tokens
				streamErr = res.StreamErr
				clientDisconnected = res.ClientDisconnected
				streamVirtualCacheApplied = res.VirtualCacheApplied
				streamInputUsageRecoveryAttempted = res.InputUsageRecoveryAttempted
			} else {
				status, respHeaders, respBody, firstTokenMS, fwdErr = rt.forwardOnce(
					c.Request.Context(), c, target, upstreamPath, c.Request.Method, c.Request.Header, fwdBody, false, upstreamKind, attemptFTTimeout,
				)
				if firstTokenMS != nil && !rt.isFirstTokenTimeout(fwdErr) {
					observation.firstAt(float64(*firstTokenMS))
				}
				_ = usageMeta.ResponseModel.ObserveBody(respBody, nil)
			}
			duration := time.Since(start).Milliseconds()

			// 已向客户端写出 SSE：不能再重试/顺延，直接记账并结束本次请求。
			// 客户端在 commit 后、终端帧交付前断开：记 success=true + error_type=client。
			// 若已写出 [DONE]/message_stop 后客户端才关连接，forwardStream 会清掉 client 标记，记普通成功。
			if stream && streamCommitted {
				usageMeta.RequestWinner = true
				onlyClientDisconnect := rt.isClientDisconnectAfterCommit(clientDisconnected, streamErr)
				// 仅客户端断开仍算业务成功；真实 stream 错误才算失败。
				success := streamErr == nil || onlyClientDisconnect
				if success && streamTokens.InputTokens == 0 && !streamInputUsageRecoveryAttempted {
					streamTokens = rt.recoverMissingStreamInputTokens(
						c.Request.Context(), c, target, fwdBody, upstreamKind, streamTokens,
					)
				}
				errInfo := usageErrorInfo{}
				gwCfg := rt.gatewayRuntime()
				headerJSON := rt.formatDebugHeaders(respHeaders, gwCfg.UsageErrorHeadersJSONBytes, gwCfg.UsageErrorHeaderValueRunes)
				headerPlain := rt.formatHeadersPlain(respHeaders, gwCfg.UsageErrorHeaderValueRunes)
				if onlyClientDisconnect {
					var detail strings.Builder
					fmt.Fprintf(&detail,
						"client disconnected after stream commit\nmethod: %s\nurl: %s\nnote: 已继续读取上游以同步 usage/计费；上游可能仍完整计费\n",
						c.Request.Method, upstreamFullURL,
					)
					if streamErr != nil {
						fmt.Fprintf(&detail, "stream_err: %s\n", streamErr.Error())
					}
					fmt.Fprintf(&detail,
						"tokens: input=%d output=%d cache_read=%d cache_creation=%d\n",
						streamTokens.InputTokens, streamTokens.OutputTokens,
						streamTokens.CacheReadTokens, streamTokens.CacheCreationTokens,
					)
					rt.appendUpstreamHeadersToDetail(&detail, headerPlain)
					errInfo = usageErrorInfo{
						Type:            "client",
						Summary:         "客户端主动断开（已尽量同步上游用量）",
						Detail:          detail.String(),
						UpstreamHeaders: headerJSON,
					}
					if rt.Log != nil {
						rt.Log.Info("gateway stream client disconnected after commit",
							"request_id", reqID,
							"attempt", attemptNo,
							"route_id", route.ID,
							"upstream_url", upstreamFullURL,
							"input_tokens", streamTokens.InputTokens,
							"output_tokens", streamTokens.OutputTokens,
							"cache_read", streamTokens.CacheReadTokens,
						)
					}
				} else if streamErr != nil {
					var detail strings.Builder
					fmt.Fprintf(&detail,
						"stream error after commit\nmethod: %s\nurl: %s\nerror: %s\nclient_disconnected: %v\n",
						c.Request.Method, upstreamFullURL, streamErr.Error(), clientDisconnected,
					)
					rt.appendUpstreamHeadersToDetail(&detail, headerPlain)
					errInfo = usageErrorInfo{
						Type:            "transport",
						Summary:         streamErr.Error(),
						Detail:          detail.String(),
						UpstreamHeaders: headerJSON,
					}
					if errors.Is(streamErr, errRequestFirstTokenBudget) {
						errInfo.Type = "request_timeout"
					}
					if errors.Is(streamErr, errUpstreamStreamFailure) {
						errInfo = rt.buildUpstreamErrorInfoCfg(gwCfg, streamErr, status, respHeaders, respBody, upstreamFullURL, c.Request.Method)
					}
					appendStreamFailureDiagnostics(&errInfo, streamCommitted, firstTokenMS, streamErr, respHeaders, respBody)
				}
				if success {
					rt.noteRouteModelSuccess(&route, upstreamModel)
					rt.finishRouteAffinityProbe(&affinity, route.ID, true, nil, time.Now())
					if affinity.shouldRememberRoute(route.ID) {
						rt.rememberRouteAffinity(affinity.Keys, route.ID, time.Now())
					}
				} else {
					if recoveryRoute {
						blockUntil := affinity.recoveryBlockedUntil(nil, time.Now())
						rt.finishRouteAffinityProbe(&affinity, route.ID, false, blockUntil, time.Now())
					}
					if rt.Log != nil {
						upstreamResponseID, upstreamErrorCode := upstreamStreamFailureMetadata(respBody)
						rt.Log.Warn("gateway stream ended with error after commit",
							"request_id", reqID,
							"attempt", attemptNo,
							"route_id", route.ID,
							"status", status,
							"upstream_url", upstreamFullURL,
							"upstream_request_ids", upstreamRequestIDs(respHeaders),
							"upstream_client_request_id", sanitizeDiagnosticValue(respHeaders.Get("X-Client-Request-Id"), 256),
							"upstream_response_id", upstreamResponseID,
							"upstream_error_code", upstreamErrorCode,
							"failure_phase", streamFailurePhase(streamCommitted, firstTokenMS),
							"failure_kind", streamFailureKind(streamErr),
							"first_token_ms", firstTokenMS,
							"failure_frame_bytes", len(respBody),
							"err", errInfo.Summary,
							"client_disconnected", clientDisconnected,
							"input_tokens", streamTokens.InputTokens,
							"output_tokens", streamTokens.OutputTokens,
						)
					}
				}
				// status 通常为 200；保留已 drain 的 tokens（含客户端断开后的用量同步）。
				if status == 0 {
					status = http.StatusOK
				}
				settlement := storage.GatewayFinalizeRequestInput{}
				if success && streamVirtualCacheApplied {
					settlement = rt.buildProviderVirtualCacheSettlement(
						target.Provider, upstreamModel, streamTokens, protocol.Kind(upstreamKind),
						cand.EffectiveRate, cand.BillingRate, virtualCacheEligible, group,
					)
				}
				usageMeta.DeferSettlement = settlement.VirtualCacheReadEnabled
				usageID := rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, streamTokens, cand.EffectiveRate, cand.BillingRate, stream, status, success, errInfo, duration, firstTokenMS, c, usageMeta)
				if !success {
					if streamErr != nil && !onlyClientDisconnect && !clientDisconnected &&
						!errors.Is(streamErr, context.Canceled) && !errors.Is(streamErr, errRequestFirstTokenBudget) &&
						!errors.Is(context.Cause(c.Request.Context()), errRequestFirstTokenBudget) {
						rt.rememberRequestRouteFailure(&affinity, route.ID)
					}
					rt.finalizeUsageFailure(reqID, key)
				} else {
					if settlement.VirtualCacheReadEnabled {
						if usageID == 0 {
							rt.finalizeUsageFailure(reqID, key)
						} else if err := rt.finalizeUsageWinnerWithSettlement(reqID, key, attemptNo, usageID, settlement); err != nil {
							_ = rt.finalizeUsageWinner(reqID, key, attemptNo, usageID)
						}
					}
				}
				return
			}

			if fwdErr != nil || rt.isFailoverResponse(status, failoverOn4xx, respBody) {
				gwCfg := rt.gatewayRuntime()
				errInfo := rt.buildUpstreamErrorInfoCfg(gwCfg, fwdErr, status, respHeaders, respBody, upstreamFullURL, c.Request.Method)
				if rt.isFirstTokenTimeout(fwdErr) {
					errInfo.Type = "transport"
					appliedSec := int(attemptFTTimeout / time.Second)
					if appliedSec <= 0 {
						appliedSec = ftTimeoutSec
					}
					errInfo.Summary = fmt.Sprintf("首字超时（%ds）：未在限定时间内收到上游首字节，已主动断开", appliedSec)
					var detail strings.Builder
					fmt.Fprintf(&detail,
						"first token timeout\nmethod: %s\nurl: %s\ntimeout: %ds\nwaited: %dms\nnote: 上游可能已开始计费；将走重试/顺延，可能增加费用\n",
						c.Request.Method, upstreamFullURL, appliedSec, duration,
					)
					// 保留已拿到的上游响应头（若有）
					rt.appendUpstreamHeadersToDetail(&detail, rt.formatHeadersPlain(respHeaders, gwCfg.UsageErrorHeaderValueRunes))
					if errInfo.UpstreamHeaders == "" {
						errInfo.UpstreamHeaders = rt.formatDebugHeaders(respHeaders, gwCfg.UsageErrorHeadersJSONBytes, gwCfg.UsageErrorHeaderValueRunes)
					}
					errInfo.Detail = detail.String()
				}
				if stream && fwdErr != nil {
					appendStreamFailureDiagnostics(&errInfo, false, firstTokenMS, fwdErr, respHeaders, respBody)
				}
				// 客户端断开 / 请求 context 已取消：父 context 污染会导致后续重试/顺延全部变成
				// "context canceled"，且误伤路由冷却。此类错误应立刻停止，不再重试/顺延/冷却。
				requestTimedOut := errors.Is(context.Cause(c.Request.Context()), errRequestFirstTokenBudget)
				clientCanceled := !requestTimedOut && (rt.isClientContextError(fwdErr, c) || clientDisconnected)
				if clientCanceled {
					rt.annotateClientContextError(&errInfo, c, upstreamFullURL, c.Request.Method, fwdErr)
				}
				if fwdErr != nil {
					lastErr = fwdErr
				} else {
					lastStatus = status
					lastErr = fmt.Errorf("upstream status %d: %s", status, errInfo.Summary)
				}
				if !clientCanceled && !requestTimedOut && !errors.Is(fwdErr, errUpstreamQueueTimeout) &&
					(status == 0 || shouldCooldownUpstreamFailure(status, errInfo, fwdErr)) {
					rt.rememberRequestRouteFailure(&affinity, route.ID)
				}
				// 最后一次同路由尝试失败才进入冷却（客户端取消 / 重试关闭时不写冷却）
				// Permanent capability/auth/balance errors do not benefit from
				// repeating the same request on the same route. Keep failover to
				// other routes available, but end this route's retry ladder now.
				preferAlternative := retryEnabled && failoverEnabled && failoversDone < failoverMax && len(remainingAfter) > 0
				if tryOnRoute < maxTriesOnRoute-1 && (preferAlternative || !isSameRouteRetryableUpstreamFailure(status, errInfo) ||
					rt.isFirstTokenTimeout(fwdErr) || errors.Is(fwdErr, errUpstreamQueueTimeout)) {
					maxTriesOnRoute = tryOnRoute + 1
				}
				lastTryOnRoute := tryOnRoute >= maxTriesOnRoute-1 || requestAttemptsRemaining(c.Request.Context(), group.RequestMaxAttempts) == 0
				var cooldownUntil *time.Time
				firstTokenTimedOut := rt.isFirstTokenTimeout(fwdErr)
				firstTokenBudgetFailed := isFirstTokenBudgetFailure(errInfo.Summary) ||
					matchUpstreamErrorEnvelope(respBody, func(_ string, message string) bool {
						return isFirstTokenBudgetFailure(message)
					})
				firstTokenCooldownEnabled := group.FirstTokenTimeoutCooldownEnabled
				// 首字超时白名单：勾选后该渠道不因首字超时进入冷却。
				firstTokenCoolable := !(firstTokenTimedOut || firstTokenBudgetFailed) ||
					(firstTokenCooldownEnabled && !firstTokenCooldownExempt(&route))
				cooldownEligible := shouldCooldownUpstreamFailure(status, errInfo, fwdErr)
				if retryEnabled && lastTryOnRoute && cooldownSec > 0 && cooldownEligible && !clientCanceled && !requestTimedOut &&
					!errors.Is(fwdErr, errUpstreamQueueTimeout) &&
					firstTokenCoolable {
					until := time.Now().Add(time.Duration(cooldownSec) * time.Second)
					cooldownUntil = &until
					pauseReason := errInfo.Summary
					if strings.TrimSpace(errInfo.Detail) != "" {
						pauseReason = rt.truncateRunes(errInfo.Detail, 4000)
					}
					var cooldownErr error
					probeEnabled := gwCfg.ModelCooldownProbeEnabled && modelCooldownProbeSupportedRequest(path, kind)
					if firstTokenTimedOut || firstTokenBudgetFailed {
						cooldownErr = rt.Routes.SetGroupModelTempUnschedulableWithProbeProtocol(
							route.ID, upstreamModel, until, pauseReason, time.Now(), reqID,
							probeEnabled, string(kind),
						)
					} else {
						cooldownErr = rt.Routes.SetModelTempUnschedulableWithProbeProtocol(
							route.ID, upstreamModel, until, pauseReason, time.Now(), reqID,
							probeEnabled, string(kind),
						)
					}
					if cooldownErr == nil && storage.NormalizeGatewayModel(upstreamModel) != "" {
						affinity.preservePreferredOnCooldown(route.ID)
					}
				}
				if recoveryRoute && lastTryOnRoute {
					blockUntil := affinity.recoveryBlockedUntil(cooldownUntil, time.Now())
					rt.finishRouteAffinityProbe(&affinity, route.ID, false, blockUntil, time.Now())
				}
				usageMeta.CooldownUntil = cooldownUntil
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate, stream, status, false, errInfo, duration, firstTokenMS, c, usageMeta)
				if rt.Log != nil {
					rt.Log.Warn("gateway upstream fail",
						"request_id", reqID,
						"attempt", attemptNo,
						"attempt_kind", attemptKind,
						"route_id", route.ID,
						"status", status,
						"upstream_url", upstreamFullURL,
						"err", errInfo.Summary,
						"client_canceled", clientCanceled,
					)
				}
				// 客户端已取消：立刻结束，避免用已取消 context 继续打上游
				if clientCanceled || requestTimedOut {
					goto finishError
				}
				// 重试关闭，或还可同路由重试则 continue；否则跳出到顺延
				if !retryEnabled {
					goto finishError
				}
				if tryOnRoute < maxTriesOnRoute-1 {
					continue
				}
				break // 同路由耗尽，顺延
			}

			// This branch is reserved for non-retryable non-4xx responses.  All
			// upstream 4xx statuses are handled by the failover branch above so a
			// recoverable route error is never committed to the client here.
			if status >= 400 {
				errInfo := rt.buildUpstreamErrorInfoCfg(rt.gatewayRuntime(), nil, status, respHeaders, respBody, upstreamFullURL, c.Request.Method)
				clientBody := rt.convertErrorBody(respBody, kind, upstreamKind, converted)
				clientBody = rt.injectUpstreamOpsRequestID(clientBody, reqID)
				rt.copyResponseHeaders(c.Writer.Header(), respHeaders)
				c.Writer.Header().Del("Content-Length")
				c.Header("Content-Type", "application/json")
				rt.setGatewayRequestIDHeaders(c, reqID)
				rt.writeGatewayErrorBody(c, status, clientBody)
				finishRecoveryProbe(route.ID)
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate, stream, status, false, errInfo, duration, firstTokenMS, c, usageMeta)
				rt.finalizeUsageFailure(reqID, key)
				return
			}

			// 非流式成功：整包转换后写出
			videoBody, videoErr := videoCreateClientBody(target, path, respBody)
			if videoErr == nil {
				videoErr = rt.bindVideoTask(c.Request.Context(), path, status, respBody, key, group, &route, target, upstreamKind, requestedModel, fwdBody)
			}
			if videoErr != nil {
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, UsageTokens{}, cand.EffectiveRate, cand.BillingRate,
					false, status, false, videoBindingErrorInfo(videoErr), duration, firstTokenMS, c, usageMeta)
				rt.finalizeUsageFailure(reqID, key)
				rt.writeGatewayError(c, kind, http.StatusServiceUnavailable, "api_error", "accepted video task could not be bound; submission was not retried")
				return
			}
			tokens := rt.parseUsageByKind(respBody, false, upstreamKind)
			clientBody := rt.convertUpstreamResponse(respBody, kind, upstreamKind, upstreamModel, false, converted)
			if videoAdapted {
				clientBody = videoBody
				taskID, _ := videoTaskIDFromResponse(respBody)
				respHeaders = adaptedVideoHeaders(respHeaders, taskID)
			}
			if converted && rt.Log != nil && len(clientBody) == 0 && len(respBody) > 0 {
				rt.Log.Warn("response convert produced empty body")
			}
			settlement := rt.buildProviderVirtualCacheSettlement(
				target.Provider, upstreamModel, tokens, protocol.Kind(upstreamKind),
				cand.EffectiveRate, cand.BillingRate, virtualCacheEligible, group,
			)
			virtualCacheChanged := false
			if settlement.VirtualCacheReadEnabled {
				if rewritten, changed := rewriteVirtualCacheResponsePercent(clientBody, kind, virtualCachePercentForSettlement(settlement, target.Provider, upstreamModel, group)); changed {
					clientBody = rewritten
					virtualCacheChanged = true
				} else {
					settlement = storage.GatewayFinalizeRequestInput{}
				}
			}
			rt.copyResponseHeaders(c.Writer.Header(), respHeaders)
			if converted {
				c.Writer.Header().Del("Content-Length")
				c.Header("Content-Type", "application/json")
			}
			if virtualCacheChanged {
				c.Writer.Header().Del("Content-Length")
			}
			c.Status(status)
			usageMeta.DeferSettlement = settlement.VirtualCacheReadEnabled
			usageMeta.RequestWinner = true
			written, writeErr := c.Writer.Write(clientBody)
			if writeErr != nil || (len(clientBody) > 0 && written != len(clientBody)) {
				if writeErr == nil {
					writeErr = io.ErrShortWrite
				}
				errInfo := usageErrorInfo{
					Type:    "client",
					Summary: "failed to deliver gateway response: " + writeErr.Error(),
					Detail:  fmt.Sprintf("downstream write error\nrequest_id: %s\nwritten_bytes: %d\nresponse_bytes: %d\nerror: %s\n", reqID, written, len(clientBody), writeErr.Error()),
				}
				finishRecoveryProbe(route.ID)
				rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, tokens, cand.EffectiveRate, cand.BillingRate, stream, status, false, errInfo, duration, firstTokenMS, c, usageMeta)
				rt.finalizeUsageFailure(reqID, key)
				return
			}
			// 成功：立刻恢复调度；连续成功达到阈值后自动清除错误残留展示
			rt.noteRouteModelSuccess(&route, upstreamModel)
			rt.finishRouteAffinityProbe(&affinity, route.ID, true, nil, time.Now())
			if affinity.shouldRememberRoute(route.ID) {
				rt.rememberRouteAffinity(affinity.Keys, route.ID, time.Now())
			}
			usageID := rt.recordUsage(key, group, &route, target, reqID, requestedModel, upstreamModel, chain, tokens, cand.EffectiveRate, cand.BillingRate, stream, status, true, usageErrorInfo{}, duration, firstTokenMS, c, usageMeta)
			if settlement.VirtualCacheReadEnabled {
				if usageID == 0 {
					rt.finalizeUsageFailure(reqID, key)
					return
				}
				if err := rt.finalizeUsageWinnerWithSettlement(reqID, key, attemptNo, usageID, settlement); err != nil {
					if rt.Log != nil {
						rt.Log.Error("finalize provider virtual cache winner failed", "request_id", reqID, "attempt", attemptNo, "err", err)
					}
					_ = rt.finalizeUsageWinner(reqID, key, attemptNo, usageID)
				}
			}
			return
		}

		// 同路由结束：判断能否顺延
		if !retryEnabled || !failoverEnabled || failoversDone >= failoverMax {
			break
		}
	}

finishError:
	rt.finalizeUsageFailure(reqID, key)
	if errors.Is(context.Cause(c.Request.Context()), errRequestFirstTokenBudget) {
		rt.writeGatewayError(c, kind, http.StatusGatewayTimeout, "request_timeout", errRequestFirstTokenBudget.Error())
		return
	}
	if errors.Is(lastErr, errRequestAttemptLimit) {
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "attempt_limit", lastErr.Error())
		return
	}
	if errors.Is(lastErr, errFirstTokenTimeout) {
		rt.writeGatewayError(c, kind, http.StatusGatewayTimeout, "request_timeout", errFirstTokenTimeout.Error())
		return
	}
	if lastStatus > 0 || routesTried > 0 {
		// Preserve each upstream's full response in usage diagnostics, but never
		// expose a failed source's raw 4xx/5xx/HTTP-200 error packet downstream
		// after the configured route budget is exhausted.
		rt.writeGatewayError(c, kind, http.StatusBadGateway, "upstream_error", "all upstream routes failed")
		return
	}
	msg := "all upstream routes failed"
	if lastErr != nil {
		msg = lastErr.Error()
	}
	rt.writeGatewayError(c, kind, http.StatusBadGateway, "api_error", msg)
}

// prepareUpstreamRequest 按入站/上游协议准备转发 body 与 path。

func (rt *Runtime) forwardOnce(
	ctx context.Context,
	c *gin.Context,
	target *upstreamTarget,
	path string,
	method string,
	inHeader http.Header,
	body []byte,
	stream bool,
	kind protocolKind,
	firstTokenTimeout time.Duration, // 0=关闭；从发起请求起算到首字节的总等待
) (status int, respHeader http.Header, respBody []byte, firstTokenMS *int64, err error) {
	if target == nil {
		return 0, nil, nil, nil, errors.New("upstream target is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	release, err := rt.acquireUpstreamConcurrencyForAttempt(ctx, target, start, firstTokenTimeout)
	if err != nil {
		var ft *int64
		if rt.isFirstTokenTimeout(err) {
			ms := time.Since(start).Milliseconds()
			ft = &ms
		}
		return 0, nil, nil, ft, err
	}
	defer release()

	// 可取消：首字超时需能打断卡住的 Do / body 读
	reqCtx, abortReq := context.WithCancel(ctx)
	defer abortReq()

	reqCtx = gatewayAPICallContext(reqCtx, c)
	req, err := rt.buildUpstreamHTTPRequest(reqCtx, target, path, method, inHeader, body, kind, stream)
	if err != nil {
		return 0, nil, nil, nil, err
	}

	if target.onUpstreamStart != nil {
		target.onUpstreamStart()
	}
	client := rt.httpClientForTarget(target.Channel, target.Provider)
	resp, err := rt.doHTTPWithFirstTokenDeadline(reqCtx, abortReq, client, req, start, firstTokenTimeout)
	if err != nil {
		return 0, nil, nil, nil, err
	}
	// 注意：超时断开时需主动 Close，正常路径 defer 关闭
	bodyClosed := false
	closeBody := func() {
		if !bodyClosed {
			bodyClosed = true
			_ = resp.Body.Close()
		}
	}
	defer closeBody()

	// 非 2xx 错误体整包读，不受首字超时约束
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(rt.gatewayRuntime().UsageErrorBodyBytes)+1))
		if readErr != nil && len(data) == 0 {
			return resp.StatusCode, resp.Header.Clone(), nil, nil, readErr
		}
		return resp.StatusCode, resp.Header.Clone(), data, nil, nil
	}

	// 流式/非流式成功响应：首字节超时从 start 起算剩余预算（含等响应头时间）。
	var ft *int64
	var data []byte

	bodyWait, timedOut := rt.remainingFirstTokenWait(start, firstTokenTimeout)
	if timedOut {
		closeBody()
		abortReq()
		ms := time.Since(start).Milliseconds()
		ft = &ms
		return 0, resp.Header.Clone(), nil, ft, fmt.Errorf("%w after %s", errFirstTokenTimeout, firstTokenTimeout)
	}

	firstChunk, firstErr := rt.readFirstChunk(resp.Body, bodyWait)
	if firstErr != nil {
		if rt.isFirstTokenTimeout(firstErr) {
			// 主动掐断连接，触发重试/顺延（上游可能已开始计费）
			closeBody()
			abortReq()
			ms := time.Since(start).Milliseconds()
			ft = &ms
			return 0, resp.Header.Clone(), nil, ft, fmt.Errorf("%w after %s", errFirstTokenTimeout, firstTokenTimeout)
		}
		return resp.StatusCode, resp.Header.Clone(), nil, nil, firstErr
	}
	if len(firstChunk) > 0 {
		ms := time.Since(start).Milliseconds()
		ft = &ms
		data = append(data, firstChunk...)
	}

	if stream {
		buf := make([]byte, 32*1024)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				data = append(data, buf[:n]...)
			}
			if readErr != nil {
				if readErr == io.EOF {
					break
				}
				return resp.StatusCode, resp.Header.Clone(), data, ft, readErr
			}
		}
	} else {
		rest, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return resp.StatusCode, resp.Header.Clone(), data, ft, readErr
		}
		if len(rest) > 0 {
			data = append(data, rest...)
		}
	}
	if kind == protocol.KindOpenAIImages {
		if errorBody := imageGenerationResponseError(data); errorBody != nil {
			return http.StatusBadGateway, resp.Header.Clone(), errorBody, ft, nil
		}
	}
	_ = c
	return resp.StatusCode, resp.Header.Clone(), data, ft, nil
}

// remainingFirstTokenWait 计算从 start 起算，首字超时还剩多少时间。
// configured<=0 表示关闭：left=0 且 timedOut=false（调用方按「无超时」处理）。
// 已耗尽：timedOut=true。

func (rt *Runtime) resolveUpstreamTarget(route *storage.GatewayRoute) (*upstreamTarget, error) {
	if route == nil {
		return nil, errors.New("route is nil")
	}
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		if rt.Providers == nil {
			return nil, errors.New("providers not configured")
		}
		if route.GatewayProviderID == 0 {
			return nil, errors.New("gateway_provider_id is required")
		}
		p, err := rt.Providers.FindByID(route.GatewayProviderID)
		if err != nil {
			return nil, fmt.Errorf("provider not found: %w", err)
		}
		if !p.Enabled {
			return nil, fmt.Errorf("provider %q is disabled", p.Name)
		}
		secret, err := rt.Cipher.Decrypt(p.APIKeyCipher)
		if err != nil || strings.TrimSpace(secret) == "" {
			return nil, errors.New("provider api key missing or decrypt failed")
		}
		return &upstreamTarget{
			BaseURL:       strings.TrimRight(p.BaseURL, "/"),
			AuditMetadata: routeAPIAuditMetadata(route),
			APIKey:        secret,
			Provider:      p,
		}, nil
	}
	ch, err := rt.Channels.FindByID(route.SourceChannelID)
	if err != nil {
		return nil, fmt.Errorf("channel not found: %w", err)
	}
	secret, err := rt.Cipher.Decrypt(route.SourceAPIKeyCipher)
	if err != nil || strings.TrimSpace(secret) == "" {
		return nil, errors.New("missing upstream api key; run ensure-keys")
	}
	return &upstreamTarget{
		BaseURL:       strings.TrimRight(ch.SiteURL, "/"),
		AuditMetadata: routeAPIAuditMetadata(route),
		APIKey:        secret,
		Channel:       ch,
	}, nil
}
