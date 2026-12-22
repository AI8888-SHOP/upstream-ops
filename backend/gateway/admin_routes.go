// 管理面：路由保存、倍率重排与 Ensure 上游密钥。
package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

// ListRoutes 列出路由（库内顺序，不实时拉上游）。
func (a *AdminService) ListRoutes(groupID uint) ([]storage.GatewayRoute, error) {
	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil || len(list) == 0 {
		return list, err
	}
	// 读路径补全源分组名（sub2api 历史路由常只有 id）；有变更则写回，避免持续显示「源 ID: N」
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	var dirty []storage.GatewayRoute
	for i := range list {
		before := strings.TrimSpace(list[i].SourceGroupName)
		a.enrichRouteSourceGroupName(&list[i], groupsByChannel[list[i].SourceChannelID])
		after := strings.TrimSpace(list[i].SourceGroupName)
		if after != "" && after != before && !a.isSourceGroupIDPlaceholder(after) {
			dirty = append(dirty, list[i])
		}
	}
	if len(dirty) > 0 && a.Routes != nil {
		for _, r := range dirty {
			_ = a.Routes.UpdateSourceGroupSnapshot(r.ID, r.SourceGroupID, r.SourceGroupName)
		}
	}
	return list, nil
}

// orderRoutesForGroup 按组倍率排序方向重排（展示与尝试顺序一致），并刷新账号计费倍率。
// 会请求上游源分组（带缓存）；仅保存/重排路径使用，勿用于高频只读列表。

func (a *AdminService) orderRoutesForGroup(groupID uint, list []storage.GatewayRoute) ([]storage.GatewayRoute, error) {
	if len(list) == 0 {
		return list, nil
	}
	dir := "asc"
	if g, err := a.Groups.FindByID(groupID); err == nil && g != nil {
		if d := strings.TrimSpace(g.RateSortDirection); d != "" {
			dir = d
		}
	}
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	ordered := OrderRoutesByRate(list, groupsByChannel, dir)
	// 与同步账号 Apply 一致：用实时源分组换算结果写回 billing_rate_multiplier
	for i := range ordered {
		rate := RateForRoute(&ordered[i], groupsByChannel[ordered[i].SourceChannelID])
		if rate > 0 {
			ordered[i].BillingRateMultiplier = rate
		}
	}
	return ordered, nil
}

// reorderRoutesPersisted 按当前组排序方向重写路由 position / 计费倍率并落库。

func (a *AdminService) reorderRoutesPersisted(groupID uint) error {
	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return nil
	}
	ordered, err := a.orderRoutesForGroup(groupID, list)
	if err != nil {
		return err
	}
	return a.Routes.SaveForGroup(groupID, ordered)
}

// ResortRoutesOnRateScan 倍率扫描结束后调用：对开启「渠道分组价格倍率重排」的组
// 按实时源分组倍率重写路由顺序与账号计费倍率（对齐上游同步账号 SyncAllOnRateScan）。

func (a *AdminService) ResortRoutesOnRateScan(ctx context.Context) {
	if a == nil || a.Service == nil || a.Groups == nil || a.Routes == nil {
		return
	}
	_ = ctx
	// 扫描刚更新完渠道倍率，丢掉旧源分组缓存再拉
	a.InvalidateChannelGroupsCache()
	groups, err := a.Groups.List()
	if err != nil {
		if a.Log != nil {
			a.Log.Warn("list gateway groups for rate resort", "err", err)
		}
		return
	}
	for _, g := range groups {
		if !g.RateResortEnabled && normalizeMaxBillingRateMultiplier(g.MaxBillingRateMultiplier) <= 0 {
			continue
		}
		if g.RateResortEnabled {
			if err := a.reorderRoutesPersisted(g.ID); err != nil && a.Log != nil {
				a.Log.Warn("resort gateway routes after rate scan", "group_id", g.ID, "name", g.Name, "err", err)
			}
		}
		if err := a.applyRateLimitForGroup(g.ID); err != nil && a.Log != nil {
			a.Log.Warn("apply gateway group multiplier limit after rate scan", "group_id", g.ID, "name", g.Name, "err", err)
		}
	}
}

// applyProviderRouteBilling 直连路由倍率落库：
//   - custom：账号计费倍率跟 rate_convert_value（缺省回落 provider 默认）
//   - raw 等非 custom：账号计费倍率强制用 provider.default_billing_rate
//
// 避免 raw 被写成 1 后，升序调度把直连排到最贵、监控渠道反而优先。

func (a *AdminService) SaveRoutes(groupID uint, inputs []RouteInput) ([]storage.GatewayRoute, error) {
	group, err := a.Groups.FindByID(groupID)
	if err != nil {
		return nil, err
	}
	list := make([]storage.GatewayRoute, 0, len(inputs))
	for i, in := range inputs {
		if in.Priority < 0 || in.Priority > 1000000 {
			return nil, fmt.Errorf("route[%d]: priority must be between 0 and 1000000", i)
		}
		modelPolicy, err := NormalizeProviderModelPolicy(in.ModelPolicy)
		if err != nil {
			return nil, fmt.Errorf("route[%d]: %w", i, err)
		}
		allowedModelsJSON, err := NormalizeProviderAllowedModelsJSON(in.AllowedModelsJSON)
		if err != nil {
			return nil, fmt.Errorf("route[%d]: %w", i, err)
		}
		kind := strings.ToLower(strings.TrimSpace(in.SourceKind))
		if kind == "" {
			if in.GatewayProviderID > 0 && in.SourceChannelID == 0 {
				kind = storage.GatewayRouteSourceProvider
			} else {
				kind = storage.GatewayRouteSourceMonitor
			}
		}
		up := a.normalizeUpstreamProtocol(in.UpstreamProtocol)
		uaMode := NormalizeUserAgentMode(in.UserAgentMode)
		uaCustom := strings.TrimSpace(in.UserAgentCustom)
		if uaMode != storage.GatewayUserAgentModeCustom {
			uaCustom = ""
		}
		route := storage.GatewayRoute{
			Priority:                 in.Priority,
			FallbackOnly:             in.FallbackOnly,
			FirstTokenCooldownExempt: in.FirstTokenCooldownExempt,
			ID:                       in.ID,
			SourceKind:               kind,
			SourceChannelID:          in.SourceChannelID,
			GatewayProviderID:        in.GatewayProviderID,
			SourceGroupID:            in.SourceGroupID,
			SourceGroupName:          strings.TrimSpace(in.SourceGroupName),
			Weight:                   in.Weight,
			RateConvertMode:          in.RateConvertMode,
			RateConvertValue:         in.RateConvertValue,
			BillingRateMultiplier:    in.BillingRateMultiplier,
			Enabled:                  in.Enabled,
			ModelMappingJSON:         strings.TrimSpace(in.ModelMappingJSON),
			ModelPolicy:              modelPolicy,
			AllowedModelsJSON:        allowedModelsJSON,
			UpstreamProtocol:         up,
			Concurrency:              in.Concurrency,
			UserAgentMode:            uaMode,
			UserAgentCustom:          uaCustom,
		}
		if kind == storage.GatewayRouteSourceProvider {
			if in.GatewayProviderID == 0 {
				return nil, fmt.Errorf("route[%d]: gateway_provider_id is required", i)
			}
			if a.Providers != nil {
				p, err := a.Providers.FindByID(in.GatewayProviderID)
				if err != nil {
					return nil, fmt.Errorf("route[%d]: provider %d not found", i, in.GatewayProviderID)
				}
				// 非 custom：账号计费倍率用 provider.default_billing_rate，避免 raw 落库 1 导致调度错位
				a.applyProviderRouteBilling(&route, p)
			}
			route.SourceChannelID = 0
			route.SourceGroupID = nil
			route.SourceGroupName = ""
		} else {
			if in.SourceChannelID == 0 {
				return nil, fmt.Errorf("route[%d]: source_channel_id is required", i)
			}
			route.GatewayProviderID = 0
		}
		list = append(list, route)
	}
	// 对齐同步账号：保存时按倍率重排，列表顺序 = 尝试顺序
	dir := group.RateSortDirection
	if dir == "" {
		dir = "asc"
	}
	groupsByChannel := a.loadGroupsByChannel(context.Background(), list)
	// sub2api 等有 group id 的渠道：补全空/占位的源分组名称，避免 UI 只显示「源 ID: N」
	for i := range list {
		a.enrichRouteSourceGroupName(&list[i], groupsByChannel[list[i].SourceChannelID])
	}
	list = OrderRoutesByRate(list, groupsByChannel, dir)
	// 监控路由的计费倍率以服务端刚拉到的源分组为准，不能持久化客户端提交的旧快照。
	// provider 已在上方按 default/custom 规则处理，保持其独立计费语义。
	for i := range list {
		if list[i].NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
			continue
		}
		if rate := RateForRoute(&list[i], groupsByChannel[list[i].SourceChannelID]); rate > 0 {
			list[i].BillingRateMultiplier = rate
		}
	}
	if err := a.Routes.SaveForGroup(groupID, list); err != nil {
		return nil, err
	}
	if err := a.applyRateLimitForGroup(groupID); err != nil {
		return nil, err
	}
	a.invalidateModelsCache(groupID)
	a.invalidateFilesCapabilities()
	a.invalidatePersistentCapabilities()
	return a.ListRoutes(groupID)
}

// EnsureKeyRouteResult 单条路由 ensure 结果（失败跳过，不中断其它路由）。

func (a *AdminService) EnsureRouteKeys(ctx context.Context, groupID uint) (*EnsureKeysResult, error) {
	routes, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	results := make([]EnsureKeyRouteResult, len(routes))
	if len(routes) == 0 {
		list, err := a.Routes.ListByGroupID(groupID)
		if err != nil {
			return nil, err
		}
		return &EnsureKeysResult{Items: list, Routes: results}, nil
	}

	// 同名上游 Key 串行 ensure，避免并发 Create 裂变；锁属于 Service，
	// 因而并发操作不同网关组时也会复用同一把受管上游 Key。
	lockKeyName := a.lockEnsureUpstreamKey

	sem := make(chan struct{}, a.gatewayRuntime().RouteBatchConcurrency)
	var wg sync.WaitGroup
	for i := range routes {
		i := i
		r := &routes[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i] = EnsureKeyRouteResult{
					RouteID:    r.ID,
					SourceKind: r.NormalizeSourceKind(),
					ChannelID:  r.SourceChannelID,
					ProviderID: r.GatewayProviderID,
					Error:      ctx.Err().Error(),
				}
				return
			}
			results[i] = a.ensureRouteKeyResult(ctx, groupID, r, lockKeyName)
		}()
	}
	wg.Wait()

	list, err := a.Routes.ListByGroupID(groupID)
	if err != nil {
		return nil, err
	}
	out := &EnsureKeysResult{Items: list, Routes: results}
	for _, r := range results {
		if r.Skipped {
			out.SkipCount++
		} else if r.OK {
			out.OKCount++
		} else {
			out.FailCount++
		}
	}
	return out, nil
}

// ensureRouteKeyResult 处理单条路由 ensure；lockKeyName 对相同稳定 Key 名加锁防并发创建。

func (a *AdminService) ensureRouteKeyResult(
	ctx context.Context,
	groupID uint,
	r *storage.GatewayRoute,
	lockKeyName func(string) func(),
) EnsureKeyRouteResult {
	rr := EnsureKeyRouteResult{
		RouteID:    r.ID,
		SourceKind: r.NormalizeSourceKind(),
		ChannelID:  r.SourceChannelID,
		ProviderID: r.GatewayProviderID,
	}
	if r.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		rr.Skipped = true
		rr.SkipReason = "直连渠道无需 ensure（密钥在直连配置中）"
		if a.Providers != nil && r.GatewayProviderID > 0 {
			if p, e := a.Providers.FindByID(r.GatewayProviderID); e == nil && p != nil {
				rr.ProviderName = p.Name
				rr.Label = p.Name
			}
		}
		if rr.Label == "" {
			rr.Label = fmt.Sprintf("直连 #%d", r.GatewayProviderID)
		}
		return rr
	}
	chName := ""
	if ch, e := a.Channels.FindByID(r.SourceChannelID); e == nil && ch != nil {
		chName = ch.Name
		rr.ChannelName = ch.Name
	}
	rr.Label = a.formatChannelGroupLabel(chName, r.SourceGroupName, r.SourceChannelID)
	rr.KeyName = a.stableUpstreamKeyName(r.SourceChannelID, r.SourceGroupID, r.SourceGroupName)

	if unlock := lockKeyName(rr.KeyName); unlock != nil {
		defer unlock()
	}
	if err := a.ensureSourceAPIKey(ctx, groupID, r); err != nil {
		rr.Error = err.Error()
		return rr
	}
	rr.OK = true
	// ensure 后名称以库为准
	if updated, e := a.Routes.FindByID(r.ID); e == nil && updated != nil {
		if n := strings.TrimSpace(updated.SourceAPIKeyName); n != "" {
			rr.KeyName = n
		}
	}
	return rr
}

// stableUpstreamKeyName 上游 API Key 统一命名（跨网关组复用）。
//
// 规则：同一「监控渠道 + 源分组」始终同一名字，避免多网关组各建一把 Key。
//
//	uops-ch{渠道ID}-sg{源分组ID}          // 有 remote group id
//	uops-ch{渠道ID}-sgn-{源分组名slug}    // 仅有分组名
//	uops-ch{渠道ID}-default               // 未绑定源分组
//
// 不再使用 upstream-ops-gw-g{组}-r{路由}（会按路由裂变）。

func (a *AdminService) ensureSourceAPIKey(ctx context.Context, groupID uint, route *storage.GatewayRoute) error {
	_ = groupID // 命名不再依赖网关组 ID，保留参数以兼容调用方
	if route.NormalizeSourceKind() == storage.GatewayRouteSourceProvider {
		return nil
	}
	sourceChannel, err := a.Channels.FindByID(route.SourceChannelID)
	if err != nil {
		return err
	}
	// 统一名：渠道 + 源分组；跨网关组共用
	keyName := a.stableUpstreamKeyName(route.SourceChannelID, route.SourceGroupID, route.SourceGroupName)
	legacyName := strings.TrimSpace(route.SourceAPIKeyName) // 旧版 g{组}-r{路由} 等，用于迁移复用

	unlimitedQuota := boolPtr(sourceChannel.Type == storage.ChannelTypeNewAPI)
	neverExpire := int64PtrIf(sourceChannel.Type == storage.ChannelTypeNewAPI, -1)

	// 优先复用统一名。部分上游的 search 接口不完整，且密钥可能不在
	// 第一页，所以查找会回退到完整分页列表；不能因为第一页未命中就新建。
	key, err := a.findManagedSourceAPIKey(ctx, route.SourceChannelID, keyName, route.SourceAPIKeyID, legacyName)
	if err != nil {
		return err
	}

	groupName := strings.TrimSpace(route.SourceGroupName)
	if key != nil {
		// 复用已有 Key：统一改名为稳定名，并同步源分组绑定
		name := keyName
		updated, err := a.ChannelAPI.UpdateAPIKey(ctx, route.SourceChannelID, key.ID, connector.APIKeyUpdateRequest{
			Name:           &name,
			Group:          stringPtrOrNil(groupName),
			GroupID:        route.SourceGroupID,
			UnlimitedQuota: unlimitedQuota,
			ExpiredTime:    neverExpire,
		})
		if err != nil {
			return err
		}
		key = updated
	} else {
		key, err = a.ChannelAPI.CreateAPIKey(ctx, route.SourceChannelID, connector.APIKeyCreateRequest{
			Name:           keyName,
			Group:          groupName,
			GroupID:        route.SourceGroupID,
			UnlimitedQuota: unlimitedQuota,
			ExpiredTime:    neverExpire,
		})
		if err != nil {
			// 另一进程可能恰好在本次远程 Create 前创建了同名受管 Key。
			// 若能重新查到它，安全地绑定它；否则保留原始创建错误。
			key, lookupErr := a.findManagedSourceAPIKey(ctx, route.SourceChannelID, keyName, 0, "")
			if lookupErr != nil || key == nil {
				return err
			}
		}
	}
	secret, err := a.ChannelAPI.RevealAPIKey(ctx, route.SourceChannelID, key.ID)
	if err != nil {
		return err
	}
	cipherText, err := a.Cipher.Encrypt(secret)
	if err != nil {
		return err
	}
	return a.Routes.UpdateSourceKey(route.ID, key.ID, keyName, cipherText)
}

// findManagedSourceAPIKey resolves only the stable managed name, then a key
// already bound to this route (including its former legacy name). It never
// adopts an arbitrary key from the same source group because that key may
// belong to another workflow with different quota or ownership semantics.
func (a *AdminService) findManagedSourceAPIKey(
	ctx context.Context,
	channelID uint,
	keyName string,
	knownID int64,
	legacyName string,
) (*connector.APIKey, error) {
	if a == nil || a.ChannelAPI == nil {
		return nil, fmt.Errorf("channel API key service is unavailable")
	}
	keyName = strings.TrimSpace(keyName)
	legacyName = strings.TrimSpace(legacyName)
	if keyName == "" {
		return nil, nil
	}

	// Search is cheap when supported, but is intentionally only an
	// optimization: connector implementations may ignore or partially support
	// it, so the complete list below remains authoritative.
	page, err := a.ChannelAPI.ListAPIKeys(ctx, channelID, connector.APIKeyQuery{
		Page: 1, PageSize: 100, Search: keyName,
	})
	if err != nil {
		return nil, err
	}
	if page != nil {
		if key := a.findAPIKeyByName(page.Items, keyName); key != nil {
			return key, nil
		}
	}

	var byID, byLegacy *connector.APIKey
	for pageNo := 1; ; pageNo++ {
		page, err = a.ChannelAPI.ListAPIKeys(ctx, channelID, connector.APIKeyQuery{Page: pageNo, PageSize: 100})
		if err != nil {
			return nil, err
		}
		if page == nil {
			break
		}
		if key := a.findAPIKeyByName(page.Items, keyName); key != nil {
			return key, nil
		}
		if byID == nil && knownID > 0 {
			byID = a.findAPIKeyByID(page.Items, knownID)
		}
		if byLegacy == nil && legacyName != "" && legacyName != keyName {
			byLegacy = a.findAPIKeyByName(page.Items, legacyName)
		}

		pages := page.Pages
		if pages <= 0 && page.Total > 0 && page.PageSize > 0 {
			pages = int((page.Total + int64(page.PageSize) - 1) / int64(page.PageSize))
		}
		if pages <= pageNo || pages <= 0 {
			break
		}
	}
	if byID != nil {
		return byID, nil
	}
	return byLegacy, nil
}

// ClearRoutePause 清除路由暂停。
func (a *AdminService) ClearRoutePause(routeID uint) error {
	return a.Routes.ClearTempUnschedulable(routeID)
}

// ---------- models list ----------

// ModelSource 模型在某条路由上的来源（渠道 + 源分组）。
