// 网关相关仓储：直连渠道、分组、密钥、路由、用量、模型价目覆盖。
package storage

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ---------- GatewayProviders（直连渠道） ----------

// GatewayProviders 直连上游仓储。
type GatewayProviders struct {
	db         *gorm.DB
	readCaches *storageReadCaches
}

// NewGatewayProviders 构造直连渠道仓储。
func NewGatewayProviders(db *gorm.DB) *GatewayProviders {
	return &GatewayProviders{db: db, readCaches: readCachesForDB(db)}
}

// GatewayProviderQuery 分页列表查询。
type GatewayProviderQuery struct {
	Q        string
	Page     int
	PageSize int
	// EnabledOnly 为 true 时只返回 enabled
	EnabledOnly bool
}

// GatewayProviderPage 分页结果。
type GatewayProviderPage struct {
	Items    []GatewayProvider `json:"items"`
	Total    int64             `json:"total"`
	Page     int               `json:"page"`
	PageSize int               `json:"page_size"`
	Pages    int               `json:"pages"`
}

// List 分页列表。
func (r *GatewayProviders) List(q GatewayProviderQuery) (*GatewayProviderPage, error) {
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 100 {
		q.PageSize = 100
	}
	db := r.db.Model(&GatewayProvider{})
	if q.EnabledOnly {
		db = db.Where("enabled = ?", true)
	}
	if s := strings.TrimSpace(q.Q); s != "" {
		like := "%" + s + "%"
		db = db.Where("name LIKE ? OR base_url LIKE ?", like, like)
	}
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, err
	}
	var items []GatewayProvider
	offset := (q.Page - 1) * q.PageSize
	if err := db.Order("id DESC").Offset(offset).Limit(q.PageSize).Find(&items).Error; err != nil {
		return nil, err
	}
	pages := int(total) / q.PageSize
	if int(total)%q.PageSize != 0 {
		pages++
	}
	return &GatewayProviderPage{
		Items:    items,
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
		Pages:    pages,
	}, nil
}

// ListOptions 返回启用的轻量列表（路由下拉），最多 500 条。
func (r *GatewayProviders) ListOptions(q string) ([]GatewayProvider, error) {
	db := r.db.Model(&GatewayProvider{}).Where("enabled = ?", true)
	if s := strings.TrimSpace(q); s != "" {
		like := "%" + s + "%"
		db = db.Where("name LIKE ? OR base_url LIKE ?", like, like)
	}
	var items []GatewayProvider
	if err := db.Order("name ASC").Limit(500).Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

// FindByID 按主键查询。
func (r *GatewayProviders) FindByID(id uint) (*GatewayProvider, error) {
	item, err := r.readCaches.gatewayProviders.load(id, func() (GatewayProvider, error) {
		var loaded GatewayProvider
		err := r.db.First(&loaded, id).Error
		return loaded, err
	}, nil)
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayProviders) FindByName(name string) (*GatewayProvider, error) {
	var item GatewayProvider
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
func (r *GatewayProviders) Create(item *GatewayProvider) error {
	err := r.db.Create(item).Error
	if err == nil {
		r.readCaches.gatewayProviders.invalidate(item.ID)
	}
	return err
}

// Update 全量保存。
func (r *GatewayProviders) Update(item *GatewayProvider) error {
	err := r.db.Save(item).Error
	if err == nil {
		r.readCaches.gatewayProviders.invalidate(item.ID)
	}
	return err
}

// Delete 按主键删除。
func (r *GatewayProviders) Delete(id uint) error {
	err := r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Delete(&GatewayProvider{}, id).Error; err != nil {
			return err
		}
		return tx.Where("source_kind = ? AND source_id = ?", GatewayRouteSourceProvider, id).
			Delete(&GatewayChannelCacheHealth{}).Error
	})
	if err == nil {
		r.readCaches.gatewayProviders.invalidate(id)
	}
	return err
}

// GatewayCacheHealthAggregate is the rolling, real-upstream cache usage
// summary for one source. Virtual cache credits are deliberately excluded.
type GatewayCacheHealthAggregate struct {
	GatewayGroupID      uint      `json:"gateway_group_id"`
	RouteID             uint      `json:"route_id"`
	SourceKind          string    `json:"source_kind"`
	SourceID            uint      `json:"source_id"`
	HitRate             float64   `json:"hit_rate"`
	RequestCount        int64     `json:"request_count"`
	InputTokens         int64     `json:"input_tokens"`
	CacheReadTokens     int64     `json:"cache_read_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	WindowStart         time.Time `json:"window_start"`
}

// normalizeCacheHealthSource keeps the storage key stable for old callers.
func normalizeCacheHealthSource(kind string) string {
	if strings.EqualFold(strings.TrimSpace(kind), GatewayRouteSourceProvider) {
		return GatewayRouteSourceProvider
	}
	return GatewayRouteSourceMonitor
}

func cacheHealthSourceWhere(db *gorm.DB, sourceKind string, sourceID uint) *gorm.DB {
	if normalizeCacheHealthSource(sourceKind) == GatewayRouteSourceProvider {
		return db.Where("gateway_provider_id = ?", sourceID)
	}
	return db.Where("gateway_provider_id = 0 AND channel_id = ?", sourceID)
}

func cacheHealthGroupWhere(db *gorm.DB, groupID uint) *gorm.DB {
	if groupID > 0 {
		return db.Where("gateway_group_id = ?", groupID)
	}
	return db
}

func cacheHealthFromWhere(db *gorm.DB, from time.Time) *gorm.DB {
	if isSQLite(db) {
		return db.Where("CAST(strftime('%s', created_at) AS INTEGER) >= ?", from.Unix())
	}
	return db.Where("created_at >= ?", from)
}

// CacheHealthGroupIDs returns the gateway groups that have recent successful
// usage for one source. It lets the legacy source-wide evaluator fan out to
// the new group-scoped state without losing compatibility with old callers.
func (r *GatewayUsageLogs) CacheHealthGroupIDs(sourceKind string, sourceID uint, from time.Time) ([]uint, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	if sourceID == 0 {
		return nil, fmt.Errorf("cache health source id is required")
	}
	if from.IsZero() {
		from = time.Now()
	}
	kind := normalizeCacheHealthSource(sourceKind)
	query := cacheHealthFromWhere(cacheHealthSourceWhere(r.db.Model(&GatewayUsageLog{}), kind, sourceID), from).
		Where("success = ?", true).Select("DISTINCT gateway_group_id").Order("gateway_group_id ASC")
	var groups []uint
	if err := query.Pluck("gateway_group_id", &groups).Error; err != nil {
		return nil, err
	}
	return groups, nil
}

// CacheHealthRouteIDsForGroup returns the independently schedulable routes
// represented by recent successful usage for one source inside one group.
func (r *GatewayUsageLogs) CacheHealthRouteIDsForGroup(sourceKind string, sourceID, groupID uint, from time.Time) ([]uint, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	if sourceID == 0 {
		return nil, fmt.Errorf("cache health source id is required")
	}
	if from.IsZero() {
		from = time.Now()
	}
	kind := normalizeCacheHealthSource(sourceKind)
	query := cacheHealthFromWhere(cacheHealthSourceWhere(r.db.Model(&GatewayUsageLog{}), kind, sourceID), from).
		Where("gateway_group_id = ? AND success = ?", groupID, true).
		Select("DISTINCT route_id").Order("route_id ASC")
	var routeIDs []uint
	if err := query.Pluck("route_id", &routeIDs).Error; err != nil {
		return nil, err
	}
	return routeIDs, nil
}

func cacheHitRatePercent(inputTokens, cacheReadTokens, cacheCreationTokens int64) float64 {
	denominator := inputTokens + cacheReadTokens + cacheCreationTokens
	if denominator <= 0 || cacheReadTokens <= 0 {
		return 0
	}
	rate := float64(cacheReadTokens) / float64(denominator) * 100
	if rate > 100 {
		return 100
	}
	return rate
}

// CacheHealthAggregate computes a rolling aggregate over successful upstream
// attempts. InputTokens is the fresh-input bucket; cache read/creation buckets
// are mutually exclusive, so the hit rate is read/(fresh+read+creation).
func (r *GatewayUsageLogs) CacheHealthAggregate(sourceKind string, sourceID uint, from time.Time) (*GatewayCacheHealthAggregate, error) {
	return r.cacheHealthAggregate(sourceKind, sourceID, 0, 0, from, false, false)
}

// CacheHealthAggregateForGroup computes cache health for one source inside
// one gateway group. This is the scheduling/display path; the legacy method
// above intentionally keeps its all-groups behavior for provider summaries.
func (r *GatewayUsageLogs) CacheHealthAggregateForGroup(sourceKind string, sourceID, groupID uint, from time.Time) (*GatewayCacheHealthAggregate, error) {
	return r.cacheHealthAggregate(sourceKind, sourceID, groupID, 0, from, true, false)
}

// CacheHealthAggregateForRoute computes cache health for one concrete route.
// RouteID is the source-group boundary used by scheduling and cooldown state.
func (r *GatewayUsageLogs) CacheHealthAggregateForRoute(sourceKind string, sourceID, groupID, routeID uint, from time.Time) (*GatewayCacheHealthAggregate, error) {
	return r.cacheHealthAggregate(sourceKind, sourceID, groupID, routeID, from, true, true)
}

func (r *GatewayUsageLogs) cacheHealthAggregate(sourceKind string, sourceID, groupID, routeID uint, from time.Time, exactGroup, exactRoute bool) (*GatewayCacheHealthAggregate, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	if sourceID == 0 {
		return nil, fmt.Errorf("cache health source id is required")
	}
	if from.IsZero() {
		from = time.Now()
	}
	kind := normalizeCacheHealthSource(sourceKind)
	type row struct {
		RequestCount        int64
		InputTokens         int64
		CacheReadTokens     int64
		CacheCreationTokens int64
	}
	base := cacheHealthSourceWhere(r.db.Model(&GatewayUsageLog{}), kind, sourceID)
	if exactGroup {
		base = base.Where("gateway_group_id = ?", groupID)
	} else {
		base = cacheHealthGroupWhere(base, groupID)
	}
	if exactRoute {
		base = base.Where("route_id = ?", routeID)
	}
	query := cacheHealthFromWhere(base, from).Where("success = ?", true)
	var value row
	if err := query.Select(`
		COUNT(DISTINCT request_id) AS request_count,
		COALESCE(SUM(input_tokens), 0) AS input_tokens,
		COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
		COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens
	`).Scan(&value).Error; err != nil {
		return nil, err
	}
	rate := cacheHitRatePercent(value.InputTokens, value.CacheReadTokens, value.CacheCreationTokens)
	return &GatewayCacheHealthAggregate{
		GatewayGroupID: groupID, RouteID: routeID, SourceKind: kind, SourceID: sourceID, HitRate: rate,
		RequestCount: value.RequestCount, InputTokens: value.InputTokens,
		CacheReadTokens: value.CacheReadTokens, CacheCreationTokens: value.CacheCreationTokens,
		WindowStart: from,
	}, nil
}

// CacheHealthAggregates returns grouped rolling aggregates for an optional
// source id list. An empty list means all sources of the requested kind.
func (r *GatewayUsageLogs) CacheHealthAggregates(sourceKind string, sourceIDs []uint, from time.Time) ([]GatewayCacheHealthAggregate, error) {
	return r.cacheHealthAggregates(sourceKind, sourceIDs, 0, from, false)
}

// CacheHealthAggregatesForGroup returns source aggregates scoped to one
// gateway group. It is used by route/admin views that must not mix groups.
func (r *GatewayUsageLogs) CacheHealthAggregatesForGroup(sourceKind string, sourceIDs []uint, groupID uint, from time.Time) ([]GatewayCacheHealthAggregate, error) {
	return r.cacheHealthAggregates(sourceKind, sourceIDs, groupID, from, true)
}

func (r *GatewayUsageLogs) cacheHealthAggregates(sourceKind string, sourceIDs []uint, groupID uint, from time.Time, exactGroup bool) ([]GatewayCacheHealthAggregate, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	if from.IsZero() {
		from = time.Now()
	}
	kind := normalizeCacheHealthSource(sourceKind)
	type row struct {
		SourceID            uint  `gorm:"column:source_id"`
		RouteID             uint  `gorm:"column:route_id"`
		RequestCount        int64 `gorm:"column:request_count"`
		InputTokens         int64 `gorm:"column:input_tokens"`
		CacheReadTokens     int64 `gorm:"column:cache_read_tokens"`
		CacheCreationTokens int64 `gorm:"column:cache_creation_tokens"`
	}
	var rows []row
	base := r.db.Model(&GatewayUsageLog{})
	if exactGroup {
		base = base.Where("gateway_group_id = ?", groupID)
	}
	db := cacheHealthFromWhere(base, from).Where("success = ?", true)
	if kind == GatewayRouteSourceProvider {
		db = db.Where("gateway_provider_id > 0")
		if len(sourceIDs) > 0 {
			db = db.Where("gateway_provider_id IN ?", sourceIDs)
		}
		selectSQL := `gateway_provider_id AS source_id,
			COUNT(DISTINCT request_id) AS request_count,
			COALESCE(SUM(input_tokens), 0) AS input_tokens,
			COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
			COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens`
		groupBy := "gateway_provider_id"
		if exactGroup {
			selectSQL = "gateway_provider_id AS source_id, route_id AS route_id," + strings.TrimPrefix(selectSQL, "gateway_provider_id AS source_id,")
			groupBy += ", route_id"
		}
		db = db.Select(selectSQL).Group(groupBy)
	} else {
		db = db.Where("gateway_provider_id = 0 AND channel_id > 0")
		if len(sourceIDs) > 0 {
			db = db.Where("channel_id IN ?", sourceIDs)
		}
		selectSQL := `channel_id AS source_id,
			COUNT(DISTINCT request_id) AS request_count,
			COALESCE(SUM(input_tokens), 0) AS input_tokens,
			COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
			COALESCE(SUM(cache_creation_tokens), 0) AS cache_creation_tokens`
		groupBy := "channel_id"
		if exactGroup {
			selectSQL = "channel_id AS source_id, route_id AS route_id," + strings.TrimPrefix(selectSQL, "channel_id AS source_id,")
			groupBy += ", route_id"
		}
		db = db.Select(selectSQL).Group(groupBy)
	}
	if err := db.Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]GatewayCacheHealthAggregate, 0, len(rows))
	for _, row := range rows {
		rate := cacheHitRatePercent(row.InputTokens, row.CacheReadTokens, row.CacheCreationTokens)
		out = append(out, GatewayCacheHealthAggregate{
			GatewayGroupID: groupID, RouteID: row.RouteID, SourceKind: kind, SourceID: row.SourceID, HitRate: rate,
			RequestCount: row.RequestCount, InputTokens: row.InputTokens,
			CacheReadTokens: row.CacheReadTokens, CacheCreationTokens: row.CacheCreationTokens,
			WindowStart: from,
		})
	}
	return out, nil
}

// CacheHealthStates loads persisted evaluator state for the requested sources.
func (r *GatewayUsageLogs) CacheHealthStates(sourceKind string, sourceIDs []uint) ([]GatewayChannelCacheHealth, error) {
	return r.cacheHealthStates(sourceKind, sourceIDs, 0, 0, false, false)
}

// CacheHealthStatesForGroup loads persisted cache health for one gateway
// group. A zero group ID is reserved for legacy/global state.
func (r *GatewayUsageLogs) CacheHealthStatesForGroup(sourceKind string, sourceIDs []uint, groupID uint) ([]GatewayChannelCacheHealth, error) {
	return r.cacheHealthStates(sourceKind, sourceIDs, groupID, 0, true, false)
}

// CacheHealthStatesForRoute loads only the concrete route state. Callers that
// need compatibility fallback can separately inspect the route_id=0 row.
func (r *GatewayUsageLogs) CacheHealthStatesForRoute(sourceKind string, sourceID, groupID, routeID uint) ([]GatewayChannelCacheHealth, error) {
	return r.cacheHealthStates(sourceKind, []uint{sourceID}, groupID, routeID, true, true)
}

func (r *GatewayUsageLogs) cacheHealthStates(sourceKind string, sourceIDs []uint, groupID, routeID uint, exactGroup, exactRoute bool) ([]GatewayChannelCacheHealth, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	kind := normalizeCacheHealthSource(sourceKind)
	db := r.db.Where("source_kind = ?", kind)
	if exactGroup {
		db = db.Where("gateway_group_id = ?", groupID)
	}
	if exactRoute {
		db = db.Where("route_id = ?", routeID)
	}
	if len(sourceIDs) > 0 {
		db = db.Where("source_id IN ?", sourceIDs)
	}
	var rows []GatewayChannelCacheHealth
	if err := db.Find(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}

// UpsertCacheHealth persists evaluator output atomically by source key.
func (r *GatewayUsageLogs) UpsertCacheHealth(state *GatewayChannelCacheHealth) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("usage storage is unavailable")
	}
	if state == nil || state.SourceID == 0 {
		return fmt.Errorf("cache health state source is required")
	}
	state.SourceKind = normalizeCacheHealthSource(state.SourceKind)
	return r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "gateway_group_id"}, {Name: "route_id"}, {Name: "source_kind"}, {Name: "source_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"hit_rate", "request_count", "input_tokens", "cache_read_tokens",
			"cache_creation_tokens", "window_start", "evaluated_at",
			"blacklisted_until", "blacklist_reason", "manual_clear_until", "updated_at",
		}),
	}).Create(state).Error
}

// ClearCacheHealthBlacklists removes automatic pauses when the feature is
// disabled. Manual provider/route enabled flags are untouched.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklists() error {
	if r == nil || r.db == nil {
		return nil
	}
	return r.db.Model(&GatewayChannelCacheHealth{}).Where("1 = 1").Updates(map[string]any{
		"blacklisted_until":  nil,
		"blacklist_reason":   "",
		"manual_clear_until": nil,
		"updated_at":         time.Now(),
	}).Error
}

// ClearCacheHealthStateForGroup releases automatic restrictions for one group
// while retaining the rolling counters shown in the admin UI.
func (r *GatewayUsageLogs) ClearCacheHealthStateForGroup(groupID uint) error {
	if r == nil || r.db == nil {
		return nil
	}
	return r.db.Model(&GatewayChannelCacheHealth{}).
		Where("gateway_group_id = ?", groupID).
		Updates(map[string]any{
			"blacklisted_until":  nil,
			"blacklist_reason":   "",
			"manual_clear_until": nil,
			"updated_at":         time.Now(),
		}).Error
}

// ClearCacheHealthBlacklistsBelowMinimum releases stale restrictions that
// were created under an older, smaller warm-up threshold. Without this
// cleanup, a blocked source may receive no traffic and therefore never be
// reevaluated under the new threshold.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklistsBelowMinimum(minimum int64) (int64, error) {
	if r == nil || r.db == nil || minimum <= 0 {
		return 0, nil
	}
	result := r.db.Model(&GatewayChannelCacheHealth{}).
		Where("request_count < ? AND blacklisted_until IS NOT NULL", minimum).
		Updates(map[string]any{
			"blacklisted_until": nil,
			"blacklist_reason":  "",
			"updated_at":        time.Now(),
		})
	return result.RowsAffected, result.Error
}

// ClearCacheHealthBlacklistsBelowMinimumForGroup applies the warm-up release
// to exactly one gateway group, including the legacy group_id=0 scope.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklistsBelowMinimumForGroup(groupID uint, minimum int64) (int64, error) {
	if r == nil || r.db == nil || minimum <= 0 {
		return 0, nil
	}
	result := r.db.Model(&GatewayChannelCacheHealth{}).
		Where("gateway_group_id = ? AND request_count < ? AND blacklisted_until IS NOT NULL", groupID, minimum).
		Updates(map[string]any{
			"blacklisted_until": nil,
			"blacklist_reason":  "",
			"updated_at":        time.Now(),
		})
	return result.RowsAffected, result.Error
}

// ClearCacheHealthBlacklist removes the automatic pause for one upstream
// source while retaining its rolling statistics and evaluation timestamp.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklist(sourceKind string, sourceID uint) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, 0, 0, false, time.Time{})
}

// ClearCacheHealthBlacklistWithSuppression releases one source and records a
// grace period during which rolling low-hit-rate data cannot immediately
// reapply the automatic blacklist.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklistWithSuppression(sourceKind string, sourceID uint, until time.Time) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, 0, 0, false, until)
}

// ClearCacheHealthBlacklistForGroup releases one source only inside one
// gateway group. The source-wide method remains available for provider admin.
func (r *GatewayUsageLogs) ClearCacheHealthBlacklistForGroup(sourceKind string, sourceID, groupID uint) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, groupID, 0, false, time.Time{})
}

func (r *GatewayUsageLogs) ClearCacheHealthBlacklistWithSuppressionForGroup(sourceKind string, sourceID, groupID uint, until time.Time) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, groupID, 0, false, until)
}

func (r *GatewayUsageLogs) ClearCacheHealthBlacklistForRoute(sourceKind string, sourceID, groupID, routeID uint) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, groupID, routeID, true, time.Time{})
}

func (r *GatewayUsageLogs) ClearCacheHealthBlacklistWithSuppressionForRoute(sourceKind string, sourceID, groupID, routeID uint, until time.Time) error {
	return r.clearCacheHealthBlacklist(sourceKind, sourceID, groupID, routeID, true, until)
}

func (r *GatewayUsageLogs) clearCacheHealthBlacklist(sourceKind string, sourceID, groupID, routeID uint, exactRoute bool, until time.Time) error {
	if r == nil || r.db == nil {
		return nil
	}
	if sourceID == 0 {
		return fmt.Errorf("cache health source id is required")
	}
	kind := normalizeCacheHealthSource(sourceKind)
	var manualClearUntil any
	if !until.IsZero() {
		manualClearUntil = until
	}
	query := `UPDATE gateway_channel_cache_health
		 SET blacklisted_until = NULL, blacklist_reason = '', manual_clear_until = ?, updated_at = ?
		 WHERE source_kind = ? AND source_id = ?`
	args := []any{manualClearUntil, time.Now(), kind, sourceID}
	if groupID > 0 {
		query += " AND gateway_group_id = ?"
		args = append(args, groupID)
	}
	if exactRoute {
		query += " AND route_id = ?"
		args = append(args, routeID)
	}
	return r.db.Exec(query, args...).Error
}

// GatewayGroups 网关组仓储。
type GatewayGroups struct {
	db         *gorm.DB
	readCaches *storageReadCaches
}

// NewGatewayGroups 构造网关分组仓储。
func NewGatewayGroups(db *gorm.DB) *GatewayGroups {
	return &GatewayGroups{db: db, readCaches: readCachesForDB(db)}
}

// List 分页列表。
func (r *GatewayGroups) List() ([]GatewayGroup, error) {
	var list []GatewayGroup
	// position 升序；同 position 时较新 id 在前（兼容尚未重排的旧数据）
	if err := r.db.Order("position ASC, id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// NextPosition 返回新建组应使用的 position（当前最大 + 1）。
func (r *GatewayGroups) NextPosition() (int, error) {
	var maxPos *int
	if err := r.db.Model(&GatewayGroup{}).Select("MAX(position)").Scan(&maxPos).Error; err != nil {
		return 0, err
	}
	if maxPos == nil {
		return 0, nil
	}
	return *maxPos + 1, nil
}

// Reorder 按 ids 顺序重写 position（0..n-1）。未出现在 ids 中的组保持原 position。
func (r *GatewayGroups) Reorder(ids []uint) error {
	if len(ids) == 0 {
		return nil
	}
	err := r.db.Transaction(func(tx *gorm.DB) error {
		seen := make(map[uint]struct{}, len(ids))
		for i, id := range ids {
			if id == 0 {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if err := tx.Model(&GatewayGroup{}).Where("id = ?", id).
				Update("position", i).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		r.readCaches.gatewayGroups.clear()
	}
	return err
}

// FindByID 按主键查询。
func (r *GatewayGroups) FindByID(id uint) (*GatewayGroup, error) {
	item, err := r.readCaches.gatewayGroups.load(id, func() (GatewayGroup, error) {
		var loaded GatewayGroup
		err := r.db.First(&loaded, id).Error
		return loaded, err
	}, nil)
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayGroups) FindByName(name string) (*GatewayGroup, error) {
	var item GatewayGroup
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
func (r *GatewayGroups) Create(item *GatewayGroup) error {
	err := r.db.Create(item).Error
	if err == nil {
		r.readCaches.gatewayGroups.invalidate(item.ID)
	}
	return err
}

// Update 全量保存。
func (r *GatewayGroups) Update(item *GatewayGroup) error {
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var previous GatewayGroup
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&previous, item.ID).Error; err != nil {
			return err
		}
		if err := tx.Save(item).Error; err != nil {
			return err
		}
		// Removing the lease generation also prevents off/on or A/B/A edits
		// from resurrecting a result produced under an earlier configuration.
		if previous.GatewayPersistentCapabilityPolicy != item.GatewayPersistentCapabilityPolicy {
			if err := tx.Where("route_id IN (?)", tx.Model(&GatewayRoute{}).Select("id").Where("gateway_group_id = ?", item.ID)).Delete(&GatewayRoutePersistentCapability{}).Error; err != nil {
				return err
			}
		}
		if previous.GatewayCandyCheckPolicy != item.GatewayCandyCheckPolicy || previous.ModelMappingJSON != item.ModelMappingJSON || previous.UserAgent != item.UserAgent {
			return tx.Where("route_id IN (?)", tx.Model(&GatewayRoute{}).Select("id").Where("gateway_group_id = ?", item.ID)).Delete(&GatewayRouteCandyCheck{}).Error
		}
		return nil
	})
	if err == nil {
		r.readCaches.gatewayGroups.invalidate(item.ID)
		r.readCaches.gatewayRoutes.invalidate(item.ID)
	}
	return err
}

// Delete 按主键删除。
func (r *GatewayGroups) Delete(id uint) error {
	err := r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("gateway_group_id = ?", id).Delete(&GatewayResponseRule{}).Error; err != nil {
			return err
		}
		var routeIDs []uint
		if err := tx.Model(&GatewayRoute{}).Where("gateway_group_id = ?", id).Pluck("id", &routeIDs).Error; err != nil {
			return err
		}
		if len(routeIDs) > 0 {
			if err := tx.Where("route_id IN ?", routeIDs).Delete(&GatewayRoutePersistentCapability{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id IN ?", routeIDs).Delete(&GatewayRouteCandyCheck{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id IN ?", routeIDs).Delete(&GatewayCandyCheckEvent{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id IN ?", routeIDs).Delete(&GatewayRouteModelCooldown{}).Error; err != nil {
				return err
			}
		}
		if err := tx.Where("gateway_group_id = ?", id).Delete(&GatewayChannelCacheHealth{}).Error; err != nil {
			return err
		}
		if err := tx.Where("gateway_group_id = ?", id).Delete(&GatewayRoute{}).Error; err != nil {
			return err
		}
		if err := tx.Where("group_id = ?", id).Delete(&GatewayKey{}).Error; err != nil {
			return err
		}
		return tx.Delete(&GatewayGroup{}, id).Error
	})
	if err == nil {
		r.readCaches.gatewayGroups.invalidate(id)
		r.readCaches.gatewayRoutes.invalidate(id)
		// Group deletion is an administrative operation. Clearing this small
		// cache also covers in-flight lookups for keys removed by the transaction.
		r.readCaches.clearGatewayKeys()
	}
	return err
}

// GatewayGroupCloneKey contains the newly generated credential material for a
// source gateway key. The source key's user-editable configuration is loaded
// inside the clone transaction; only the encrypted replacement credential is
// supplied by the gateway service.
//
// KeyHash and KeyCipher are deliberately accepted only in their persisted
// forms. A plaintext client key must never cross the storage boundary.
type GatewayGroupCloneKey struct {
	SourceID  uint
	KeyHash   string
	KeyPrefix string
	KeyCipher string
}

// GatewayGroupCloneResult is returned after a complete group clone commits.
// Keys contain persisted metadata only; plaintext secrets are attached by the
// admin service in its one-time API response.
type GatewayGroupCloneResult struct {
	Group        GatewayGroup
	Keys         []GatewayKey
	KeySourceIDs []uint
}

// Clone creates a complete, independent gateway group in one transaction.
// Group policy, routes, model mappings, response rules and gateway-key
// configuration are copied. Usage counters and all automatic route cooldown /
// temporary-unschedulable state are intentionally reset.
//
// The clone key templates must contain exactly one replacement credential for
// every source key. This keeps the source configuration authoritative while
// allowing the gateway service to generate new client secrets without exposing
// plaintext to storage.
func (r *GatewayGroups) Clone(id uint, requestedName string, keyTemplates []GatewayGroupCloneKey) (*GatewayGroupCloneResult, error) {
	if id == 0 {
		return nil, fmt.Errorf("gateway group id is required")
	}
	result := &GatewayGroupCloneResult{
		Keys:         make([]GatewayKey, 0, len(keyTemplates)),
		KeySourceIDs: make([]uint, 0, len(keyTemplates)),
	}
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var source GatewayGroup
		if err := tx.First(&source, id).Error; err != nil {
			return err
		}

		name := strings.TrimSpace(requestedName)
		if name == "" {
			name = source.Name + " (copy)"
		}
		var err error
		name, err = uniqueGatewayCloneName(tx, "gateway_groups", name, 128)
		if err != nil {
			return err
		}
		var maxPosition *int
		if err := tx.Model(&GatewayGroup{}).Select("MAX(position)").Scan(&maxPosition).Error; err != nil {
			return err
		}
		position := 0
		if maxPosition != nil {
			position = *maxPosition + 1
		}
		clone := source
		clone.ID = 0
		clone.Name = name
		clone.Position = position
		clone.CreatedAt = time.Time{}
		clone.UpdatedAt = time.Time{}
		if err := tx.Create(&clone).Error; err != nil {
			return err
		}
		result.Group = clone

		var sourceRoutes []GatewayRoute
		if err := tx.Where("gateway_group_id = ?", id).Order("position ASC, id ASC").Find(&sourceRoutes).Error; err != nil {
			return err
		}
		for _, sourceRoute := range sourceRoutes {
			route := sourceRoute
			route.ID = 0
			route.GatewayGroupID = clone.ID
			route.RateLimitAutoDisabled = false
			route.RateLimitAutoDisabledReason = ""
			route.TempUnschedulableUntil = nil
			route.TempUnschedulableReason = ""
			route.TempUnschedulableAt = nil
			route.TempUnschedulableRequestID = ""
			route.RecoverSuccessStreak = 0
			route.ModelCooldowns = nil
			route.CreatedAt = time.Time{}
			route.UpdatedAt = time.Time{}
			if err := tx.Create(&route).Error; err != nil {
				return err
			}
		}

		var sourceRules []GatewayResponseRule
		if err := tx.Where("gateway_group_id = ?", id).Order("priority ASC, id ASC").Find(&sourceRules).Error; err != nil {
			return err
		}
		for _, sourceRule := range sourceRules {
			rule := sourceRule
			rule.ID = 0
			rule.GatewayGroupID = clone.ID
			rule.CreatedAt = time.Time{}
			rule.UpdatedAt = time.Time{}
			if err := tx.Create(&rule).Error; err != nil {
				return err
			}
		}

		var sourceKeys []GatewayKey
		if err := tx.Where("group_id = ?", id).Order("id ASC").Find(&sourceKeys).Error; err != nil {
			return err
		}
		if len(sourceKeys) != len(keyTemplates) {
			return fmt.Errorf("clone key templates do not match source keys")
		}
		templatesBySourceID := make(map[uint]GatewayGroupCloneKey, len(keyTemplates))
		for _, template := range keyTemplates {
			if template.SourceID == 0 || template.KeyHash == "" || template.KeyPrefix == "" || template.KeyCipher == "" {
				return fmt.Errorf("clone key template is incomplete")
			}
			if _, exists := templatesBySourceID[template.SourceID]; exists {
				return fmt.Errorf("duplicate clone key template for source key %d", template.SourceID)
			}
			templatesBySourceID[template.SourceID] = template
		}
		for _, sourceKey := range sourceKeys {
			template, ok := templatesBySourceID[sourceKey.ID]
			if !ok {
				return fmt.Errorf("missing clone key template for source key %d", sourceKey.ID)
			}
			var hashCount int64
			if err := tx.Model(&GatewayKey{}).Where("key_hash = ?", template.KeyHash).Count(&hashCount).Error; err != nil {
				return err
			}
			if hashCount > 0 {
				return fmt.Errorf("clone key hash already exists")
			}
			keyName, err := uniqueGatewayCloneName(tx, "gateway_keys", sourceKey.Name+" (copy)", 128)
			if err != nil {
				return err
			}
			key := GatewayKey{
				GroupID:         clone.ID,
				Name:            keyName,
				KeyHash:         template.KeyHash,
				KeyPrefix:       template.KeyPrefix,
				KeyCipher:       template.KeyCipher,
				Status:          sourceKey.Status,
				Quota:           sourceKey.Quota,
				QuotaUsed:       0,
				IPWhitelistJSON: sourceKey.IPWhitelistJSON,
				IPBlacklistJSON: sourceKey.IPBlacklistJSON,
				LastUsedAt:      nil,
			}
			if err := tx.Create(&key).Error; err != nil {
				return err
			}
			result.Keys = append(result.Keys, key)
			result.KeySourceIDs = append(result.KeySourceIDs, sourceKey.ID)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.readCaches.gatewayGroups.invalidate(result.Group.ID)
	r.readCaches.gatewayRoutes.invalidate(result.Group.ID)
	for _, key := range result.Keys {
		r.readCaches.rememberGatewayKey(key)
		r.readCaches.gatewayKeys.invalidate(key.KeyHash)
	}
	return result, nil
}

// uniqueGatewayCloneName returns a case-insensitively unique name in one of
// the two gateway tables. The suffix is trimmed to the model's byte limit so
// names containing multibyte characters remain valid UTF-8.
func uniqueGatewayCloneName(tx *gorm.DB, table, requested string, maxBytes int) (string, error) {
	base := strings.TrimSpace(requested)
	if base == "" {
		base = "copy"
	}
	base = truncateGatewayCloneName(base, maxBytes)
	if available, err := gatewayCloneNameAvailable(tx, table, base); err != nil {
		return "", err
	} else if available {
		return base, nil
	}
	for suffix := 2; ; suffix++ {
		tail := fmt.Sprintf(" (%d)", suffix)
		prefix := truncateGatewayCloneName(base, maxBytes-len(tail))
		candidate := prefix + tail
		available, err := gatewayCloneNameAvailable(tx, table, candidate)
		if err != nil {
			return "", err
		}
		if available {
			return candidate, nil
		}
	}
}

func gatewayCloneNameAvailable(tx *gorm.DB, table, name string) (bool, error) {
	var count int64
	if err := tx.Table(table).Where("LOWER(name) = LOWER(?)", name).Count(&count).Error; err != nil {
		return false, err
	}
	return count == 0, nil
}

func truncateGatewayCloneName(value string, maxBytes int) string {
	if maxBytes <= 0 || len(value) <= maxBytes {
		return value
	}
	value = value[:maxBytes]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}

// GatewayResponseRules 组级响应正则规则仓储。
type GatewayResponseRules struct{ db *gorm.DB }

// GatewayResponseRuleBundleKind identifies the portable response-rule export
// format. The bundle intentionally contains no gateway group IDs, so it can
// be imported into any group.
const GatewayResponseRuleBundleKind = "upstream_ops.gateway_response_rules"

// GatewayResponseRuleBundleVersion is incremented when the portable schema
// changes incompatibly.
const GatewayResponseRuleBundleVersion = 1

// GatewayResponseRuleBundle is the portable response-rule export format.
// Rules contain only user-editable fields; database IDs and timestamps are
// deliberately omitted.
type GatewayResponseRuleBundle struct {
	Kind       string                          `json:"kind"`
	Version    int                             `json:"version"`
	ExportedAt time.Time                       `json:"exported_at"`
	Rules      []GatewayResponseRuleBundleRule `json:"rules"`
}

// GatewayResponseRuleBundleRule is a group-independent response rule.
// Enabled is a pointer so imports of hand-written bundles can retain the
// existing create API default (enabled=true) when the field is omitted.
type GatewayResponseRuleBundleRule struct {
	Name      string   `json:"name"`
	Enabled   *bool    `json:"enabled,omitempty"`
	Priority  int      `json:"priority"`
	Pattern   string   `json:"pattern"`
	Target    string   `json:"target"`
	Models    []string `json:"models"`
	Protocols []string `json:"protocols"`
}

// GatewayResponseRuleImportStrategy controls what happens when a rule with
// the same (case-insensitive) name already exists in the target group.
type GatewayResponseRuleImportStrategy string

const (
	GatewayResponseRuleImportSkip    GatewayResponseRuleImportStrategy = "skip"
	GatewayResponseRuleImportReplace GatewayResponseRuleImportStrategy = "replace"
	GatewayResponseRuleImportRename  GatewayResponseRuleImportStrategy = "rename"
)

// GatewayResponseRuleImportResult summarizes a successful import.
type GatewayResponseRuleImportResult struct {
	Strategy GatewayResponseRuleImportStrategy `json:"strategy"`
	Created  int                               `json:"created"`
	Replaced int                               `json:"replaced"`
	Renamed  int                               `json:"renamed"`
	Skipped  int                               `json:"skipped"`
	Items    []GatewayResponseRule             `json:"items"`
}

// NewGatewayResponseRules 构造响应规则仓储。
func NewGatewayResponseRules(db *gorm.DB) *GatewayResponseRules {
	return &GatewayResponseRules{db: db}
}

// List 按组、优先级和主键稳定排序；groupID=0 时列出全部组。
func (r *GatewayResponseRules) List(groupID uint) ([]GatewayResponseRule, error) {
	var list []GatewayResponseRule
	db := r.db
	if groupID > 0 {
		db = db.Where("gateway_group_id = ?", groupID)
	}
	if err := db.Order("gateway_group_id ASC, priority ASC, id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// ListByGroupID 列出组内全部规则。
func (r *GatewayResponseRules) ListByGroupID(groupID uint) ([]GatewayResponseRule, error) {
	return r.List(groupID)
}

// ListEnabledByGroupID 返回运行时需要的启用规则。
func (r *GatewayResponseRules) ListEnabledByGroupID(groupID uint) ([]GatewayResponseRule, error) {
	var list []GatewayResponseRule
	if err := r.db.Where("gateway_group_id = ? AND enabled = ?", groupID, true).
		Order("priority ASC, id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// FindByID 按主键查询。
func (r *GatewayResponseRules) FindByID(id uint) (*GatewayResponseRule, error) {
	var item GatewayResponseRule
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 校验并编译正则后插入。
func (r *GatewayResponseRules) Create(item *GatewayResponseRule) error {
	if err := normalizeGatewayResponseRule(item); err != nil {
		return err
	}
	if err := r.ensureGroupExists(item.GatewayGroupID); err != nil {
		return err
	}
	if err := r.ensureUniqueName(item.GatewayGroupID, item.Name, 0); err != nil {
		return err
	}
	return r.db.Create(item).Error
}

// Update 校验并编译正则后保存。
func (r *GatewayResponseRules) Update(item *GatewayResponseRule) error {
	if item == nil || item.ID == 0 {
		return fmt.Errorf("response rule id is required")
	}
	if err := normalizeGatewayResponseRule(item); err != nil {
		return err
	}
	if err := r.ensureGroupExists(item.GatewayGroupID); err != nil {
		return err
	}
	if err := r.ensureUniqueName(item.GatewayGroupID, item.Name, item.ID); err != nil {
		return err
	}
	return r.db.Save(item).Error
}

// Delete 按主键删除。
func (r *GatewayResponseRules) Delete(id uint) error {
	return r.db.Delete(&GatewayResponseRule{}, id).Error
}

// Export returns a group-independent rule bundle. IDs, group IDs and
// timestamps are intentionally excluded from the returned schema.
func (r *GatewayResponseRules) Export(groupID uint) (GatewayResponseRuleBundle, error) {
	if err := r.ensureGroupExists(groupID); err != nil {
		return GatewayResponseRuleBundle{}, err
	}
	items, err := r.ListByGroupID(groupID)
	if err != nil {
		return GatewayResponseRuleBundle{}, err
	}
	bundle := GatewayResponseRuleBundle{
		Kind:       GatewayResponseRuleBundleKind,
		Version:    GatewayResponseRuleBundleVersion,
		ExportedAt: time.Now().UTC(),
		Rules:      make([]GatewayResponseRuleBundleRule, 0, len(items)),
	}
	for _, item := range items {
		models, err := decodeGatewayResponseRuleList(item.ModelsJSON, false, 256)
		if err != nil {
			return GatewayResponseRuleBundle{}, fmt.Errorf("rule %q models_json: %w", item.Name, err)
		}
		protocols, err := decodeGatewayResponseRuleList(item.ProtocolsJSON, true, 64)
		if err != nil {
			return GatewayResponseRuleBundle{}, fmt.Errorf("rule %q protocols_json: %w", item.Name, err)
		}
		enabled := item.Enabled
		bundle.Rules = append(bundle.Rules, GatewayResponseRuleBundleRule{
			Name: item.Name, Enabled: &enabled, Priority: item.Priority,
			Pattern: item.Pattern, Target: item.Target,
			Models: models, Protocols: protocols,
		})
	}
	return bundle, nil
}

// Import applies a validated rule bundle to one target group in a single
// transaction. It performs all regex and field validation before writing any
// row, so malformed input cannot leave a partially imported set behind.
func (r *GatewayResponseRules) Import(groupID uint, bundle GatewayResponseRuleBundle, strategy GatewayResponseRuleImportStrategy) (*GatewayResponseRuleImportResult, error) {
	if err := r.ensureGroupExists(groupID); err != nil {
		return nil, err
	}
	if bundle.Kind == "" {
		// Allow a plain {rules:[...]} payload for hand-written imports while
		// still normalizing it to the current portable format.
		bundle.Kind = GatewayResponseRuleBundleKind
	}
	if bundle.Kind != GatewayResponseRuleBundleKind {
		return nil, fmt.Errorf("unsupported response rule bundle kind %q", bundle.Kind)
	}
	if bundle.Version == 0 {
		bundle.Version = GatewayResponseRuleBundleVersion
	}
	if bundle.Version != GatewayResponseRuleBundleVersion {
		return nil, fmt.Errorf("unsupported response rule bundle version %d", bundle.Version)
	}
	strategy = normalizeGatewayResponseRuleImportStrategy(strategy)
	switch strategy {
	case GatewayResponseRuleImportSkip, GatewayResponseRuleImportReplace, GatewayResponseRuleImportRename:
	default:
		return nil, fmt.Errorf("strategy must be skip, replace, or rename")
	}
	if len(bundle.Rules) > 512 {
		return nil, fmt.Errorf("bundle contains too many rules (maximum 512)")
	}

	// Normalize and validate every rule before opening the write transaction.
	// This also catches duplicate names within the uploaded file rather than
	// allowing their result to depend on input order.
	validated := make([]GatewayResponseRule, 0, len(bundle.Rules))
	seen := make(map[string]struct{}, len(bundle.Rules))
	for index, spec := range bundle.Rules {
		enabled := true
		if spec.Enabled != nil {
			enabled = *spec.Enabled
		}
		modelsJSON, err := json.Marshal(spec.Models)
		if err != nil {
			return nil, fmt.Errorf("rule %d models: %w", index+1, err)
		}
		protocolsJSON, err := json.Marshal(spec.Protocols)
		if err != nil {
			return nil, fmt.Errorf("rule %d protocols: %w", index+1, err)
		}
		item := GatewayResponseRule{
			GatewayGroupID: groupID,
			Name:           spec.Name,
			Enabled:        enabled,
			Priority:       spec.Priority,
			Pattern:        spec.Pattern,
			Target:         spec.Target,
			ModelsJSON:     string(modelsJSON),
			ProtocolsJSON:  string(protocolsJSON),
		}
		if err := normalizeGatewayResponseRule(&item); err != nil {
			return nil, fmt.Errorf("rule %d: %w", index+1, err)
		}
		nameKey := strings.ToLower(item.Name)
		if _, exists := seen[nameKey]; exists {
			return nil, fmt.Errorf("bundle contains duplicate rule name %q", item.Name)
		}
		seen[nameKey] = struct{}{}
		validated = append(validated, item)
	}

	result := &GatewayResponseRuleImportResult{
		Strategy: strategy,
		Items:    make([]GatewayResponseRule, 0, len(validated)),
	}
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var existing []GatewayResponseRule
		if err := tx.Where("gateway_group_id = ?", groupID).
			Order("priority ASC, id ASC").Find(&existing).Error; err != nil {
			return err
		}
		existingByName := make(map[string]GatewayResponseRule, len(existing))
		for _, item := range existing {
			existingByName[strings.ToLower(item.Name)] = item
		}

		for _, item := range validated {
			nameKey := strings.ToLower(item.Name)
			if old, exists := existingByName[nameKey]; exists {
				switch strategy {
				case GatewayResponseRuleImportSkip:
					result.Skipped++
					continue
				case GatewayResponseRuleImportReplace:
					item.ID = old.ID
					item.CreatedAt = old.CreatedAt
					if err := tx.Save(&item).Error; err != nil {
						return err
					}
					result.Replaced++
					result.Items = append(result.Items, item)
					continue
				case GatewayResponseRuleImportRename:
					item.Name = uniqueGatewayResponseRuleName(item.Name, existingByName)
					nameKey = strings.ToLower(item.Name)
					result.Renamed++
				}
			}
			if err := tx.Create(&item).Error; err != nil {
				return err
			}
			existingByName[nameKey] = item
			result.Created++
			result.Items = append(result.Items, item)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func normalizeGatewayResponseRuleImportStrategy(strategy GatewayResponseRuleImportStrategy) GatewayResponseRuleImportStrategy {
	return GatewayResponseRuleImportStrategy(strings.ToLower(strings.TrimSpace(string(strategy))))
}

func uniqueGatewayResponseRuleName(base string, existing map[string]GatewayResponseRule) string {
	for suffix := 2; ; suffix++ {
		candidateSuffix := fmt.Sprintf(" (%d)", suffix)
		prefix := base
		for len(prefix)+len(candidateSuffix) > 128 {
			_, size := utf8.DecodeLastRuneInString(prefix)
			if size <= 0 || size > len(prefix) {
				break
			}
			prefix = prefix[:len(prefix)-size]
		}
		candidate := prefix + candidateSuffix
		if _, exists := existing[strings.ToLower(candidate)]; !exists {
			return candidate
		}
	}
}

func decodeGatewayResponseRuleList(raw string, lower bool, maxItemBytes int) ([]string, error) {
	normalized, err := normalizeResponseRuleListJSON(raw, lower, maxItemBytes)
	if err != nil {
		return nil, err
	}
	var values []string
	if err := json.Unmarshal([]byte(normalized), &values); err != nil {
		return nil, err
	}
	return values, nil
}

func (r *GatewayResponseRules) ensureGroupExists(groupID uint) error {
	var count int64
	if err := r.db.Model(&GatewayGroup{}).Where("id = ?", groupID).Count(&count).Error; err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("gateway group not found")
	}
	return nil
}

func (r *GatewayResponseRules) ensureUniqueName(groupID uint, name string, exceptID uint) error {
	q := r.db.Model(&GatewayResponseRule{}).
		Where("gateway_group_id = ? AND LOWER(name) = LOWER(?)", groupID, name)
	if exceptID > 0 {
		q = q.Where("id <> ?", exceptID)
	}
	var count int64
	if err := q.Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return fmt.Errorf("response rule name already exists")
	}
	return nil
}

func normalizeGatewayResponseRule(item *GatewayResponseRule) error {
	if item == nil {
		return fmt.Errorf("response rule is required")
	}
	if item.GatewayGroupID == 0 {
		return fmt.Errorf("gateway_group_id is required")
	}
	item.Name = strings.TrimSpace(item.Name)
	if item.Name == "" {
		return fmt.Errorf("name is required")
	}
	if len(item.Name) > 128 {
		return fmt.Errorf("name exceeds 128 bytes")
	}
	item.Target = strings.ToLower(strings.TrimSpace(item.Target))
	if item.Target == GatewayResponseRuleTargetZeroUsage {
		item.Pattern = GatewayResponseRuleZeroUsagePattern
	}
	if strings.TrimSpace(item.Pattern) == "" {
		return fmt.Errorf("pattern is required")
	}
	if len(item.Pattern) > 16*1024 {
		return fmt.Errorf("pattern exceeds 16384 bytes")
	}
	if _, err := regexp.Compile(item.Pattern); err != nil {
		return fmt.Errorf("compile response rule %q: %w", item.Name, err)
	}
	if item.Target == "" {
		item.Target = GatewayResponseRuleTargetAssistantText
	}
	switch item.Target {
	case GatewayResponseRuleTargetAssistantText, GatewayResponseRuleTargetRawBody, GatewayResponseRuleTargetErrorMessage, GatewayResponseRuleTargetResponseModel, GatewayResponseRuleTargetZeroUsage:
	default:
		return fmt.Errorf("target must be assistant_text, raw_body, error_message, response_model, or zero_usage")
	}
	if item.Priority < 0 || item.Priority > 100000 {
		return fmt.Errorf("priority must be between 0 and 100000")
	}
	models, err := normalizeResponseRuleListJSON(item.ModelsJSON, false, 256)
	if err != nil {
		return fmt.Errorf("models_json: %w", err)
	}
	protocols, err := normalizeResponseRuleListJSON(item.ProtocolsJSON, true, 64)
	if err != nil {
		return fmt.Errorf("protocols_json: %w", err)
	}
	item.ModelsJSON = models
	item.ProtocolsJSON = protocols
	return nil
}

func normalizeResponseRuleListJSON(raw string, lower bool, maxItemBytes int) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return "[]", nil
	}
	var input []string
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		return "", fmt.Errorf("must be a JSON string array: %w", err)
	}
	if len(input) > 256 {
		return "", fmt.Errorf("must contain at most 256 items")
	}
	seen := make(map[string]struct{}, len(input))
	out := make([]string, 0, len(input))
	for _, value := range input {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if lower {
			value = strings.ToLower(value)
		}
		if len(value) > maxItemBytes {
			return "", fmt.Errorf("item exceeds %d bytes", maxItemBytes)
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// GatewayKeys 网关密钥仓储。
const gatewayKeyLastUsedWriteInterval = 30 * time.Second

type GatewayKeys struct {
	db         *gorm.DB
	readCaches *storageReadCaches

	// LastUsedAt is informational metadata. Keeping a short in-process write
	// throttle prevents every streamed request from becoming a SQLite UPDATE;
	// the first request after a process restart still records immediately. A
	// per-key lock keeps a slow write for one key from blocking unrelated keys.
	lastUsedMu sync.Mutex
	lastUsed   map[uint]*gatewayKeyLastUsedState
}

type gatewayKeyLastUsedState struct {
	mu sync.Mutex
	at time.Time
}

// NewGatewayKeys 构造网关密钥仓储。
func NewGatewayKeys(db *gorm.DB) *GatewayKeys {
	return &GatewayKeys{
		db:         db,
		readCaches: readCachesForDB(db),
		lastUsed:   make(map[uint]*gatewayKeyLastUsedState),
	}
}

func (r *GatewayKeys) invalidateReadCache(id uint, currentHash ...string) {
	hash := ""
	if len(currentHash) > 0 {
		hash = currentHash[0]
	}
	r.readCaches.invalidateGatewayKey(id, hash)
}

// List 分页列表。
func (r *GatewayKeys) List() ([]GatewayKey, error) {
	var list []GatewayKey
	if err := r.db.Order("id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// ListByGroupID 列出某分组下资源。
func (r *GatewayKeys) ListByGroupID(groupID uint) ([]GatewayKey, error) {
	var list []GatewayKey
	if err := r.db.Where("group_id = ?", groupID).Order("id DESC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// FindByID 按主键查询。
func (r *GatewayKeys) FindByID(id uint) (*GatewayKey, error) {
	var item GatewayKey
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByHash 按密钥哈希查询。
func (r *GatewayKeys) FindByHash(hash string) (*GatewayKey, error) {
	item, err := r.readCaches.gatewayKeys.load(hash, func() (GatewayKey, error) {
		var loaded GatewayKey
		err := r.db.Where("key_hash = ?", hash).First(&loaded).Error
		return loaded, err
	}, func(item GatewayKey) bool {
		return item.Quota <= 0
	})
	if err != nil {
		return nil, err
	}
	r.readCaches.rememberGatewayKey(item)
	return &item, nil
}

// FindByName 按名称查询。
func (r *GatewayKeys) FindByName(name string) (*GatewayKey, error) {
	var item GatewayKey
	if err := r.db.Where("name = ?", name).First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// Create 插入记录。
func (r *GatewayKeys) Create(item *GatewayKey) error {
	err := r.db.Create(item).Error
	if err == nil {
		r.invalidateReadCache(item.ID, item.KeyHash)
	}
	return err
}

// Update 全量保存。
func (r *GatewayKeys) Update(item *GatewayKey) error {
	err := r.db.Save(item).Error
	if err == nil {
		r.invalidateReadCache(item.ID, item.KeyHash)
	}
	return err
}

// Delete 按主键删除。
func (r *GatewayKeys) Delete(id uint) error {
	err := r.db.Delete(&GatewayKey{}, id).Error
	if err == nil {
		r.lastUsedMu.Lock()
		delete(r.lastUsed, id)
		r.lastUsedMu.Unlock()
		r.invalidateReadCache(id)
	}
	return err
}

// TouchLastUsed 更新密钥最近使用时间。
func (r *GatewayKeys) TouchLastUsed(id uint, at time.Time) error {
	if r == nil || r.db == nil || id == 0 {
		return nil
	}
	if at.IsZero() {
		at = time.Now()
	}
	r.lastUsedMu.Lock()
	state := r.lastUsed[id]
	if state == nil {
		state = &gatewayKeyLastUsedState{}
		r.lastUsed[id] = state
	}
	r.lastUsedMu.Unlock()
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.at.IsZero() && at.Sub(state.at) < gatewayKeyLastUsedWriteInterval {
		return nil
	}
	err := r.db.Model(&GatewayKey{}).Where("id = ?", id).Updates(map[string]any{
		"last_used_at": at,
	}).Error
	if err == nil {
		state.at = at
		r.invalidateReadCache(id)
	}
	return err
}

// AddQuotaUsed 累加密钥已用额度。
func (r *GatewayKeys) AddQuotaUsed(id uint, amount float64) error {
	if amount == 0 {
		return nil
	}
	err := r.db.Model(&GatewayKey{}).Where("id = ?", id).
		UpdateColumn("quota_used", gorm.Expr("quota_used + ?", amount)).Error
	if err == nil {
		r.invalidateReadCache(id)
	}
	return err
}

// GatewayRoutes 网关路由仓储。
type GatewayRoutes struct {
	db         *gorm.DB
	readCaches *storageReadCaches
}

// NewGatewayRoutes 构造网关路由仓储。
func NewGatewayRoutes(db *gorm.DB) *GatewayRoutes {
	return &GatewayRoutes{db: db, readCaches: readCachesForDB(db)}
}

// ListByGroupID 列出某分组下资源。
func (r *GatewayRoutes) ListByGroupID(groupID uint) ([]GatewayRoute, error) {
	list, err := r.readCaches.gatewayRoutes.load(groupID, func() ([]GatewayRoute, error) {
		var loaded []GatewayRoute
		if err := r.db.Where("gateway_group_id = ?", groupID).Order("position ASC, id ASC").Find(&loaded).Error; err != nil {
			return nil, err
		}
		if err := r.loadModelCooldowns(loaded); err != nil {
			return nil, err
		}
		if err := r.loadCacheHealth(loaded); err != nil {
			return nil, err
		}
		if err := r.loadCandyChecks(loaded); err != nil {
			return nil, err
		}
		if err := r.loadPersistentCapabilities(loaded); err != nil {
			return nil, err
		}
		return loaded, nil
	}, nil)
	if err != nil {
		return nil, err
	}
	r.readCaches.rememberGatewayRoutes(groupID, list)
	// 不过期即清 reason：调度层用 until 判断是否仍暂停；reason 作为「上次错误」保留供管理端查看
	return list, nil
}

// FindByID 按主键查询。
func (r *GatewayRoutes) FindByID(id uint) (*GatewayRoute, error) {
	var item GatewayRoute
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	list := []GatewayRoute{item}
	if err := r.loadModelCooldowns(list); err != nil {
		return nil, err
	}
	if err := r.loadCacheHealth(list); err != nil {
		return nil, err
	}
	if err := r.loadCandyChecks(list); err != nil {
		return nil, err
	}
	if err := r.loadPersistentCapabilities(list); err != nil {
		return nil, err
	}
	item = list[0]
	r.readCaches.rememberGatewayRoutes(item.GatewayGroupID, list)
	return &item, nil
}

func (r *GatewayRoutes) loadModelCooldowns(routes []GatewayRoute) error {
	if len(routes) == 0 {
		return nil
	}
	ids := make([]uint, 0, len(routes))
	for _, route := range routes {
		if route.ID > 0 {
			ids = append(ids, route.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var cooldowns []GatewayRouteModelCooldown
	if err := r.db.Where("route_id IN ?", ids).Find(&cooldowns).Error; err != nil {
		return err
	}
	byRoute := make(map[uint]map[string]GatewayRouteModelCooldown, len(ids))
	for _, cooldown := range cooldowns {
		key := NormalizeGatewayModel(cooldown.Model)
		if key == "" {
			continue
		}
		if byRoute[cooldown.RouteID] == nil {
			byRoute[cooldown.RouteID] = make(map[string]GatewayRouteModelCooldown)
		}
		cooldown.Model = key
		byRoute[cooldown.RouteID][key] = cooldown
	}
	for i := range routes {
		if models := byRoute[routes[i].ID]; len(models) > 0 {
			routes[i].ModelCooldowns = models
		}
	}

	// Shared model cooldowns are projected into every route that uses the same
	// actual upstream credential. They intentionally overwrite a same-model
	// legacy row: the shared row is the canonical lease/state after migration.
	scopes := make([]string, 0, len(routes))
	routesByScope := make(map[string][]int, len(routes))
	for i := range routes {
		scope := GatewaySharedModelCooldownScope(&routes[i])
		if scope == "" {
			continue
		}
		if _, exists := routesByScope[scope]; !exists {
			scopes = append(scopes, scope)
		}
		routesByScope[scope] = append(routesByScope[scope], i)
	}
	if len(scopes) == 0 {
		return nil
	}
	var shared []GatewaySharedModelCooldown
	if err := r.db.Where("scope_key IN ?", scopes).Find(&shared).Error; err != nil {
		return err
	}
	for _, cooldown := range shared {
		model := NormalizeGatewayModel(cooldown.Model)
		if model == "" {
			continue
		}
		for _, i := range routesByScope[cooldown.ScopeKey] {
			if routes[i].ModelCooldowns == nil {
				routes[i].ModelCooldowns = make(map[string]GatewayRouteModelCooldown)
			}
			sharedSnapshot := sharedCooldownAsRouteCooldown(cooldown, routes[i].ID)
			if localSnapshot, exists := routes[i].ModelCooldowns[model]; exists && isGatewayGroupScopedModelCooldown(localSnapshot) {
				// A first-token timeout can coexist with a shared transport/model
				// failure for the same model. Keep whichever restriction is currently
				// effective (and, when both are active, the later expiry) visible to
				// scheduling and recovery without leaking the local row into sharing.
				routes[i].ModelCooldowns[model] = mergeRouteModelCooldownSnapshots(localSnapshot, sharedSnapshot, time.Now())
				continue
			}
			routes[i].ModelCooldowns[model] = sharedSnapshot
		}
	}
	return nil
}

func routeModelCooldownSnapshotBlocks(cooldown GatewayRouteModelCooldown, now time.Time) bool {
	if cooldown.TempUnschedulableUntil != nil && cooldown.TempUnschedulableUntil.After(now) {
		return true
	}
	if cooldown.ProbeStatus == GatewayModelProbeStatusProbing {
		return cooldown.ProbeLeaseUntil != nil && cooldown.ProbeLeaseUntil.After(now)
	}
	return cooldown.ProbeStatus != GatewayModelProbeStatusHealthy &&
		cooldown.ProbeStatus != GatewayModelProbeStatusManual &&
		cooldown.NextProbeAt != nil && !cooldown.NextProbeAt.After(now)
}

func mergeRouteModelCooldownSnapshots(local, shared GatewayRouteModelCooldown, now time.Time) GatewayRouteModelCooldown {
	localBlocks := routeModelCooldownSnapshotBlocks(local, now)
	sharedBlocks := routeModelCooldownSnapshotBlocks(shared, now)
	if localBlocks != sharedBlocks {
		if localBlocks {
			return local
		}
		return shared
	}
	if local.TempUnschedulableUntil != nil && shared.TempUnschedulableUntil != nil {
		if local.TempUnschedulableUntil.After(*shared.TempUnschedulableUntil) {
			return local
		}
		if shared.TempUnschedulableUntil.After(*local.TempUnschedulableUntil) {
			return shared
		}
	}
	if local.UpdatedAt.After(shared.UpdatedAt) {
		return local
	}
	return shared
}

// loadCacheHealth hydrates route-scoped automatic blacklist state into the
// request-local snapshot. Legacy route_id=0 rows are used only when a concrete
// route has not yet produced its own evaluator state.
func (r *GatewayRoutes) loadCacheHealth(routes []GatewayRoute) error {
	if r == nil || r.db == nil || len(routes) == 0 {
		return nil
	}
	ids := make([]uint, 0, len(routes))
	seen := make(map[uint]struct{}, len(routes))
	for _, route := range routes {
		id := route.GatewayProviderID
		if route.NormalizeSourceKind() != GatewayRouteSourceProvider {
			id = route.SourceChannelID
		}
		if id > 0 {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	groupID := routes[0].GatewayGroupID
	var states []GatewayChannelCacheHealth
	if err := r.db.Where("gateway_group_id = ? AND source_id IN ?", groupID, ids).Find(&states).Error; err != nil {
		return err
	}
	byRoute := make(map[string]GatewayChannelCacheHealth, len(states))
	legacyBySource := make(map[string]GatewayChannelCacheHealth, len(states))
	for _, state := range states {
		sourceKey := fmt.Sprintf("%s:%d", normalizeCacheHealthSource(state.SourceKind), state.SourceID)
		if state.RouteID == 0 {
			legacyBySource[sourceKey] = state
			continue
		}
		byRoute[fmt.Sprintf("%s:%d", sourceKey, state.RouteID)] = state
	}
	for i := range routes {
		kind := routes[i].NormalizeSourceKind()
		id := routes[i].GatewayProviderID
		if kind != GatewayRouteSourceProvider {
			id = routes[i].SourceChannelID
		}
		sourceKey := fmt.Sprintf("%s:%d", kind, id)
		state, ok := byRoute[fmt.Sprintf("%s:%d", sourceKey, routes[i].ID)]
		if !ok {
			state, ok = legacyBySource[sourceKey]
		}
		if !ok {
			continue
		}
		routes[i].CacheHealthHitRate = state.HitRate
		routes[i].CacheHealthRequestCount = state.RequestCount
		routes[i].CacheHealthEvaluatedAt = clonePointer(state.EvaluatedAt)
		routes[i].CacheHealthBlacklistedUntil = clonePointer(state.BlacklistedUntil)
		routes[i].CacheHealthBlacklistReason = state.BlacklistReason
		routes[i].CacheHealthManualClearUntil = clonePointer(state.ManualClearUntil)
	}
	return nil
}

// InvalidateCacheHealthSource invalidates every cached route referencing a
// source after its health state changes. It remains source-wide for legacy
// callers; new request-driven evaluation uses the group-scoped variant below.
func (r *GatewayRoutes) InvalidateCacheHealthSource(sourceKind string, sourceID uint) {
	r.InvalidateCacheHealthRoute(sourceKind, sourceID, 0, 0)
}

// InvalidateCacheHealthSourceForGroup invalidates only route snapshots in one
// gateway group after that group's cache health state changes.
func (r *GatewayRoutes) InvalidateCacheHealthSourceForGroup(sourceKind string, sourceID, groupID uint) {
	r.InvalidateCacheHealthRoute(sourceKind, sourceID, groupID, 0)
}

// InvalidateCacheHealthRoute invalidates route snapshots affected by one
// route-scoped evaluator write. Route caches are stored per gateway group, so
// the matching group entry is discarded atomically.
func (r *GatewayRoutes) InvalidateCacheHealthRoute(sourceKind string, sourceID, groupID, routeID uint) {
	if r == nil || r.readCaches == nil || sourceID == 0 {
		return
	}
	kind := normalizeCacheHealthSource(sourceKind)
	r.readCaches.gatewayRoutes.invalidateWhere(func(routes []GatewayRoute) bool {
		if groupID > 0 && len(routes) > 0 && routes[0].GatewayGroupID != groupID {
			return false
		}
		for _, route := range routes {
			if routeID > 0 && route.ID != routeID {
				continue
			}
			if route.NormalizeSourceKind() != kind {
				continue
			}
			id := route.GatewayProviderID
			if kind != GatewayRouteSourceProvider {
				id = route.SourceChannelID
			}
			if id == sourceID {
				return true
			}
		}
		return false
	})
}

// InvalidateAllCacheHealth drops every cached route snapshot after a global
// cache-health setting change.
func (r *GatewayRoutes) InvalidateAllCacheHealth() {
	if r == nil || r.readCaches == nil {
		return
	}
	r.readCaches.gatewayRoutes.clear()
}

// InvalidateCacheHealthForGroup drops one group's cached route snapshot after
// its effective cache-health policy changes.
func (r *GatewayRoutes) InvalidateCacheHealthForGroup(groupID uint) {
	if r == nil || r.readCaches == nil {
		return
	}
	r.readCaches.gatewayRoutes.invalidate(groupID)
}

// SaveForGroup 全量保存某组下的路由列表。
//
// 重要：尽量保留已有 route.ID（原地 Update），避免「删表重建」导致 usage 日志里的
// route_id 悬空，从而丢失「上游密钥名 / 源分组」等展示字段。仅真正删除的路由才 Delete。
//
// position 有 (group_id, position) 唯一索引：先写临时 position 再写最终值，避免换序冲突。
func (r *GatewayRoutes) SaveForGroup(groupID uint, list []GatewayRoute) error {
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var existing []GatewayRoute
		if err := tx.Where("gateway_group_id = ?", groupID).Find(&existing).Error; err != nil {
			return err
		}
		byID := make(map[uint]GatewayRoute, len(existing))
		for _, e := range existing {
			byID[e.ID] = e
		}
		keep := make(map[uint]struct{}, len(list))

		// 阶段 1：已有行先挪到临时 position，腾出唯一索引槽位
		tmpBase := 1_000_000
		for _, e := range existing {
			if err := tx.Model(&GatewayRoute{}).Where("id = ?", e.ID).
				Update("position", tmpBase+int(e.ID)).Error; err != nil {
				return err
			}
		}

		for i := range list {
			prev, hasPrev := byID[list[i].ID]
			if !hasPrev {
				// 客户端传来的 id 不属于本组（或不存在）→ 视为新建
				list[i].ID = 0
			} else {
				keep[list[i].ID] = struct{}{}
			}
			list[i].GatewayGroupID = groupID
			list[i].Position = i
			normalizeGatewayRoute(&list[i])

			// 保留已有上游密钥 / 暂停状态：来源未变时不丢
			sameSource := hasPrev && gatewayRouteSourceEqual(&prev, &list[i])
			if sameSource {
				list[i].SourceAPIKeyID = prev.SourceAPIKeyID
				list[i].SourceAPIKeyName = prev.SourceAPIKeyName
				list[i].SourceAPIKeyCipher = prev.SourceAPIKeyCipher
				list[i].RateLimitAutoDisabled = prev.RateLimitAutoDisabled
				list[i].RateLimitAutoDisabledReason = prev.RateLimitAutoDisabledReason
				list[i].TempUnschedulableUntil = prev.TempUnschedulableUntil
				list[i].TempUnschedulableReason = prev.TempUnschedulableReason
				list[i].TempUnschedulableAt = prev.TempUnschedulableAt
				list[i].TempUnschedulableRequestID = prev.TempUnschedulableRequestID
				list[i].RecoverSuccessStreak = prev.RecoverSuccessStreak
				list[i].CreatedAt = prev.CreatedAt
			} else {
				list[i].SourceAPIKeyID = 0
				list[i].SourceAPIKeyName = ""
				list[i].SourceAPIKeyCipher = ""
				list[i].RateLimitAutoDisabled = false
				list[i].RateLimitAutoDisabledReason = ""
				list[i].TempUnschedulableUntil = nil
				list[i].TempUnschedulableReason = ""
				list[i].TempUnschedulableAt = nil
				list[i].TempUnschedulableRequestID = ""
				list[i].RecoverSuccessStreak = 0
			}

			if hasPrev {
				if GatewayCandyCheckConfigKey(&GatewayGroup{}, &prev, nil) != GatewayCandyCheckConfigKey(&GatewayGroup{}, &list[i], nil) {
					if err := tx.Where("route_id = ?", list[i].ID).Delete(&GatewayRouteCandyCheck{}).Error; err != nil {
						return err
					}
				}
				if !sameSource {
					if err := tx.Where("route_id = ?", list[i].ID).Delete(&GatewayRoutePersistentCapability{}).Error; err != nil {
						return err
					}
					if err := tx.Where("route_id = ?", list[i].ID).Delete(&GatewayRouteModelCooldown{}).Error; err != nil {
						return err
					}
					if err := tx.Where("route_id = ?", list[i].ID).Delete(&GatewayChannelCacheHealth{}).Error; err != nil {
						return err
					}
				}
				if err := tx.Save(&list[i]).Error; err != nil {
					return err
				}
			} else {
				list[i].ID = 0
				if err := tx.Create(&list[i]).Error; err != nil {
					return err
				}
			}
		}
		// 删除本次未提交的旧路由
		for id := range byID {
			if _, ok := keep[id]; ok {
				continue
			}
			if err := tx.Where("route_id = ?", id).Delete(&GatewayRoutePersistentCapability{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id = ?", id).Delete(&GatewayRouteCandyCheck{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id = ?", id).Delete(&GatewayCandyCheckEvent{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id = ?", id).Delete(&GatewayRouteModelCooldown{}).Error; err != nil {
				return err
			}
			if err := tx.Where("route_id = ?", id).Delete(&GatewayChannelCacheHealth{}).Error; err != nil {
				return err
			}
			if err := tx.Delete(&GatewayRoute{}, id).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		r.readCaches.rememberGatewayRoutes(groupID, list)
		r.readCaches.gatewayRoutes.invalidate(groupID)
	}
	return err
}

// gatewayRouteSourceEqual reports whether two route rows still point at the
// same independently schedulable source. SourceGroupID is authoritative when
// both rows have it; names are retained as a compatibility fallback for older
// rows that predate persisted remote group ids. A group change must not carry
// the previous group's API key or model cooldown into the replacement row.
func gatewayRouteSourceEqual(a, b *GatewayRoute) bool {
	if a == nil || b == nil || a.NormalizeSourceKind() != b.NormalizeSourceKind() {
		return false
	}
	if a.NormalizeSourceKind() == GatewayRouteSourceProvider {
		return a.GatewayProviderID > 0 && a.GatewayProviderID == b.GatewayProviderID
	}
	if a.SourceChannelID == 0 || a.SourceChannelID != b.SourceChannelID {
		return false
	}
	if a.SourceGroupID != nil && *a.SourceGroupID > 0 && b.SourceGroupID != nil && *b.SourceGroupID > 0 {
		return *a.SourceGroupID == *b.SourceGroupID
	}
	leftName := strings.TrimSpace(a.SourceGroupName)
	rightName := strings.TrimSpace(b.SourceGroupName)
	if leftName != "" && rightName != "" {
		return strings.EqualFold(leftName, rightName)
	}
	// If one side only has an id and the other side has no group information,
	// they are not proven to be the same source. This deliberately resets stale
	// credentials/cooldowns instead of silently sharing them with the default
	// group.
	return leftName == "" && rightName == "" &&
		(a.SourceGroupID == nil || *a.SourceGroupID <= 0) &&
		(b.SourceGroupID == nil || *b.SourceGroupID <= 0)
}

func normalizeGatewayRoute(item *GatewayRoute) {
	kind := item.NormalizeSourceKind()
	item.SourceKind = kind
	if kind == GatewayRouteSourceProvider {
		item.SourceChannelID = 0
		item.SourceGroupID = nil
		item.SourceGroupName = ""
	} else {
		item.GatewayProviderID = 0
	}
	if item.Weight <= 0 {
		item.Weight = 1
	}
	if strings.TrimSpace(item.RateConvertMode) == "" {
		item.RateConvertMode = "raw"
	}
	// UA 策略：非法/空 → passthrough；非 custom 清空自定义串
	mode := strings.ToLower(strings.TrimSpace(item.UserAgentMode))
	switch mode {
	case GatewayUserAgentModeGroup, GatewayUserAgentModeCustom:
		item.UserAgentMode = mode
	default:
		item.UserAgentMode = GatewayUserAgentModePassthrough
	}
	item.UserAgentCustom = strings.TrimSpace(item.UserAgentCustom)
	if item.UserAgentMode != GatewayUserAgentModeCustom {
		item.UserAgentCustom = ""
	}
	// 非 custom 时 rate_convert_value 仅作占位，与上游同步一致置 1；
	// billing_rate_multiplier 由前端按源分组换算写入（原值=源 ratio），
	// 运行时计费以 RateForRoute 为准，此处不强制改写为 1。
	if strings.TrimSpace(item.RateConvertMode) != "custom" && item.RateConvertValue == 0 {
		item.RateConvertValue = 1
	}
	if item.BillingRateMultiplier <= 0 {
		item.BillingRateMultiplier = 1
	}
	if item.Concurrency <= 0 {
		item.Concurrency = 10
	}
	up := strings.ToLower(strings.TrimSpace(item.UpstreamProtocol))
	switch up {
	case GatewayUpstreamProtocolOpenAI, "chat", "chat_completions":
		item.UpstreamProtocol = GatewayUpstreamProtocolOpenAIChat
	case GatewayUpstreamProtocolOpenAIChat,
		GatewayUpstreamProtocolOpenAIResponses,
		GatewayUpstreamProtocolAnthropic,
		GatewayUpstreamProtocolAuto:
		item.UpstreamProtocol = up
	case "responses":
		item.UpstreamProtocol = GatewayUpstreamProtocolOpenAIResponses
	case "":
		item.UpstreamProtocol = GatewayUpstreamProtocolAuto
	default:
		item.UpstreamProtocol = GatewayUpstreamProtocolAuto
	}
	item.SourceGroupName = strings.TrimSpace(item.SourceGroupName)
}

// Update 全量保存。
func (r *GatewayRoutes) Update(item *GatewayRoute) error {
	err := r.db.Save(item).Error
	if err == nil {
		r.readCaches.rememberGatewayRoutes(item.GatewayGroupID, []GatewayRoute{*item})
		r.readCaches.invalidateGatewayRoute(item.ID)
		r.readCaches.gatewayRoutes.invalidate(item.GatewayGroupID)
	}
	return err
}

// SetRateLimitAutoDisabled updates only the derived multiplier guard state.
// Keeping this as a targeted update avoids overwriting concurrent cooldown or
// upstream-key changes with a stale route snapshot.
func (r *GatewayRoutes) SetRateLimitAutoDisabled(id uint, disabled bool, reason string) error {
	result := r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"rate_limit_auto_disabled":        disabled,
		"rate_limit_auto_disabled_reason": strings.TrimSpace(reason),
	})
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// SetProviderBillingSnapshot updates the persisted provider billing fields
// without overwriting concurrent cooldown, key, or route-policy fields.
func (r *GatewayRoutes) SetProviderBillingSnapshot(id uint, rate, convertValue float64) error {
	result := r.db.Model(&GatewayRoute{}).Where("id = ?", id).
		Updates(map[string]any{
			"billing_rate_multiplier": rate,
			"rate_convert_value":      convertValue,
		})
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// UpdateSourceKey 更新路由绑定的上游密钥密文。
func (r *GatewayRoutes) UpdateSourceKey(id uint, keyID int64, keyName, keyCipher string) error {
	result := r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"source_api_key_id":     keyID,
		"source_api_key_name":   keyName,
		"source_api_key_cipher": keyCipher,
	})
	if result.Error == nil && result.RowsAffected > 0 {
		if err := r.promoteRouteLocalModelCooldownsToShared(id); err != nil {
			return err
		}
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// UpdateSourceGroupSnapshot 补全源分组显示名（保留 source_group_id）。
func (r *GatewayRoutes) UpdateSourceGroupSnapshot(id uint, groupID *int64, groupName string) error {
	updates := map[string]any{
		"source_group_name": strings.TrimSpace(groupName),
	}
	if groupID != nil {
		updates["source_group_id"] = *groupID
	}
	result := r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(updates)
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// SetTempUnschedulable 写入冷却截止时间、错误详情，以及触发失败的请求时间/ request_id。
func (r *GatewayRoutes) SetTempUnschedulable(id uint, until time.Time, reason string, failedAt time.Time, requestID string) error {
	if failedAt.IsZero() {
		failedAt = time.Now()
	}
	result := r.db.Model(&GatewayRoute{}).Where("id = ?", id).Updates(map[string]any{
		"temp_unschedulable_until":      until,
		"temp_unschedulable_reason":     reason,
		"temp_unschedulable_at":         failedAt,
		"temp_unschedulable_request_id": strings.TrimSpace(requestID),
		"recover_success_streak":        0,
	})
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// SetModelTempUnschedulable writes automatic cooldown state for one model on a
// route. The legacy entry point assumes active probing so existing callers
// continue to get automatic recovery behavior.
func (r *GatewayRoutes) SetModelTempUnschedulable(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string) error {
	return r.setModelTempUnschedulable(id, model, until, reason, failedAt, requestID, true, "openai_chat")
}

// SetModelTempUnschedulableWithProbe is used by the runtime failure path so a
// disabled feature cannot leave a newly-created row in a probe-pending state.
func (r *GatewayRoutes) SetModelTempUnschedulableWithProbe(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string, probeEnabled bool) error {
	return r.setModelTempUnschedulable(id, model, until, reason, failedAt, requestID, probeEnabled, "openai_chat")
}

// SetModelTempUnschedulableWithProbeProtocol records the inbound protocol that
// caused the failure so an automatic probe can replay the same endpoint when a
// route is configured with protocol=auto (notably /v1/responses).
func (r *GatewayRoutes) SetModelTempUnschedulableWithProbeProtocol(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string, probeEnabled bool, inboundProtocol string) error {
	return r.setModelTempUnschedulable(id, model, until, reason, failedAt, requestID, probeEnabled, inboundProtocol)
}

// SetGroupModelTempUnschedulableWithProbeProtocol records a model cooldown for
// one route in its current gateway group. Unlike the ordinary model cooldown,
// this state deliberately bypasses the shared-credential table so a first-token
// timeout in one gateway group cannot pause the same upstream in another group.
func (r *GatewayRoutes) SetGroupModelTempUnschedulableWithProbeProtocol(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string, probeEnabled bool, inboundProtocol string) error {
	return r.setRouteLocalModelTempUnschedulable(id, model, until, reason, failedAt, requestID, probeEnabled, inboundProtocol, GatewayModelCooldownScopeGroup)
}

func (r *GatewayRoutes) setModelTempUnschedulable(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string, probeEnabled bool, inboundProtocol string) error {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" {
		return nil
	}
	if handled, err := r.setSharedModelTempUnschedulable(id, model, until, reason, failedAt, requestID, probeEnabled, inboundProtocol); handled {
		return err
	}
	return r.setRouteLocalModelTempUnschedulable(id, model, until, reason, failedAt, requestID, probeEnabled, inboundProtocol, GatewayModelCooldownScopeShared)
}

func (r *GatewayRoutes) setRouteLocalModelTempUnschedulable(id uint, model string, until time.Time, reason string, failedAt time.Time, requestID string, probeEnabled bool, inboundProtocol, cooldownScope string) error {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" {
		return nil
	}
	if failedAt.IsZero() {
		failedAt = time.Now()
	}
	requestID = strings.TrimSpace(requestID)
	inboundProtocol = normalizeGatewayProbeInboundProtocol(inboundProtocol)
	now := time.Now()
	var nextProbeAt *time.Time
	probeStatus := GatewayModelProbeStatusManual
	if probeEnabled {
		next := modelCooldownInitialProbeAt(until, now)
		nextProbeAt = &next
		probeStatus = GatewayModelProbeStatusPending
	}
	err := r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "route_id"}, {Name: "model"}},
		DoUpdates: clause.Assignments(map[string]any{
			"cooldown_scope":                cooldownScope,
			"temp_unschedulable_until":      until,
			"temp_unschedulable_reason":     reason,
			"temp_unschedulable_at":         failedAt,
			"temp_unschedulable_request_id": requestID,
			"recover_success_streak":        0,
			"next_probe_at":                 nextProbeAt,
			"last_probe_at":                 nil,
			"probe_lease_until":             nil,
			"probe_status":                  probeStatus,
			"probe_failure_count":           0,
			"probe_request_id":              "",
			"probe_inbound_protocol":        inboundProtocol,
			"probe_last_status_code":        0,
			"probe_last_error":              "",
			"updated_at":                    now,
		}),
	}).Create(&GatewayRouteModelCooldown{
		RouteID: id, Model: model, TempUnschedulableUntil: &until,
		TempUnschedulableReason: reason, TempUnschedulableAt: &failedAt,
		TempUnschedulableRequestID: requestID,
		CooldownScope:              cooldownScope,
		NextProbeAt:                nextProbeAt, ProbeStatus: probeStatus, ProbeInboundProtocol: inboundProtocol,
	}).Error
	if err == nil {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return err
}

func normalizeGatewayProbeInboundProtocol(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "anthropic":
		return "anthropic"
	case "openai_responses", "responses":
		return "openai_responses"
	default:
		return "openai_chat"
	}
}

// modelCooldownInitialProbeAt schedules the first health check shortly before
// the user-facing cooldown expires. The scheduler itself polls more often than
// this lead time, so a low-traffic route is normally checked before a request
// can become its first recovery attempt.
func modelCooldownInitialProbeAt(until, now time.Time) time.Time {
	if until.IsZero() {
		return now
	}
	lead := 10 * time.Second
	if until.Before(now.Add(lead)) {
		return now
	}
	return until.Add(-lead)
}

// ConfigureModelCooldownProbes synchronizes persisted scheduling state with
// the runtime feature switch. Disabling the worker must not leave rows stuck in
// a probe-pending state; enabling it re-arms active rows without touching the
// original failure generation or diagnostics.
func (r *GatewayRoutes) ConfigureModelCooldownProbes(enabled bool, now time.Time) error {
	if r == nil || r.db == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	if err := r.configureSharedModelCooldownProbes(enabled, now); err != nil {
		return err
	}
	var rows []GatewayRouteModelCooldown
	if err := r.db.Where(
		"temp_unschedulable_until IS NOT NULL OR next_probe_at IS NOT NULL OR probe_lease_until IS NOT NULL OR probe_status = ?",
		GatewayModelProbeStatusProbing,
	).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		updates := map[string]any{}
		if !enabled {
			// Let an in-flight request finish with its current lease. The worker
			// observes the hot-reloaded flag when it records the result and will
			// release the lease in manual mode. Clearing a live lease here would
			// allow a second worker (or a user request) to race the probe.
			if row.ProbeStatus == GatewayModelProbeStatusProbing &&
				row.ProbeLeaseUntil != nil && row.ProbeLeaseUntil.After(now) {
				continue
			}
			if row.ProbeStatus == GatewayModelProbeStatusManual && row.NextProbeAt == nil &&
				row.ProbeLeaseUntil == nil && row.ProbeRequestID == "" {
				continue
			}
			updates["next_probe_at"] = nil
			updates["probe_lease_until"] = nil
			updates["probe_request_id"] = ""
			updates["probe_status"] = GatewayModelProbeStatusManual
		} else if row.ProbeStatus != GatewayModelProbeStatusProbing &&
			(row.ProbeStatus == "" ||
				row.ProbeStatus == GatewayModelProbeStatusManual ||
				row.ProbeStatus == GatewayModelProbeStatusHealthy ||
				row.NextProbeAt == nil) {
			// Existing pending/failure rows already carry their intended retry
			// time, and an in-flight row owns a live lease. Re-applying an
			// unrelated setting must not reset either state or duplicate probes.
			next := now
			if row.NextProbeAt != nil && !row.NextProbeAt.IsZero() {
				next = *row.NextProbeAt
			} else if row.TempUnschedulableUntil != nil {
				next = modelCooldownInitialProbeAt(*row.TempUnschedulableUntil, now)
			}
			updates["next_probe_at"] = next
			updates["probe_status"] = GatewayModelProbeStatusPending
		}
		if len(updates) == 0 {
			continue
		}
		updates["updated_at"] = now
		query := r.db.Model(&GatewayRouteModelCooldown{}).Where("id = ?", row.ID)
		if !enabled {
			// Do not overwrite a probe claimed after the snapshot above. An
			// expired lease is safe to normalize because the owner can no longer
			// be considered in flight.
			query = query.Where("probe_status <> ? OR probe_lease_until IS NULL OR probe_lease_until <= ?", GatewayModelProbeStatusProbing, now)
		} else {
			// A stale probing row is deliberately left for ClaimDue to reclaim;
			// re-applying settings must never replace its request id/lease.
			query = query.Where("probe_status <> ?", GatewayModelProbeStatusProbing)
		}
		result := query.Updates(updates)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected > 0 {
			r.readCaches.invalidateGatewayRoute(row.RouteID)
		}
	}
	return nil
}

// ClaimDueModelCooldownProbes atomically leases due cooldown rows for a
// background worker. Conditional updates make this safe when more than one
// application instance runs the scheduler against the same database.
func (r *GatewayRoutes) ClaimDueModelCooldownProbes(now time.Time, limit int, lease time.Duration) ([]GatewayRouteModelCooldown, error) {
	if r == nil || r.db == nil || limit <= 0 {
		return nil, nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	claimed, err := r.claimDueSharedModelCooldownProbes(now, limit, lease)
	if err != nil || len(claimed) >= limit {
		return claimed, err
	}
	remaining := limit - len(claimed)
	// Read a small cushion because some rows may be claimed by another worker
	// between SELECT and the conditional UPDATE below.
	var candidates []GatewayRouteModelCooldown
	probeDueBefore := now.Add(10 * time.Second)
	err = r.db.Where("temp_unschedulable_until IS NOT NULL").
		Where("(next_probe_at <= ? OR (next_probe_at IS NULL AND temp_unschedulable_until <= ?))", now, probeDueBefore).
		Where("(probe_status IS NULL OR probe_status <> ?)", GatewayModelProbeStatusManual).
		Where("(probe_status IS NULL OR probe_status <> ? OR probe_lease_until IS NULL OR probe_lease_until <= ?)", GatewayModelProbeStatusProbing, now).
		Order("next_probe_at ASC, updated_at ASC, id ASC").
		Limit(remaining * 4).Find(&candidates).Error
	if err != nil {
		return nil, err
	}
	if claimed == nil {
		claimed = make([]GatewayRouteModelCooldown, 0, limit)
	}
	for _, candidate := range candidates {
		if len(claimed) >= limit {
			break
		}
		leaseUntil := now.Add(lease)
		holdUntil := leaseUntil
		if candidate.TempUnschedulableUntil != nil && candidate.TempUnschedulableUntil.After(holdUntil) {
			holdUntil = *candidate.TempUnschedulableUntil
		}
		requestID := fmt.Sprintf("probe-%d-%d", candidate.ID, now.UnixNano())
		query := r.db.Model(&GatewayRouteModelCooldown{}).
			Where("id = ?", candidate.ID).
			Where("(probe_status IS NULL OR probe_status <> ? OR probe_lease_until IS NULL OR probe_lease_until <= ?)", GatewayModelProbeStatusProbing, now).
			Where("(probe_status IS NULL OR probe_status <> ?)", GatewayModelProbeStatusManual).
			Where("(next_probe_at <= ? OR (next_probe_at IS NULL AND temp_unschedulable_until <= ?))", now, probeDueBefore)
		if candidate.TempUnschedulableUntil != nil {
			query = query.Where("temp_unschedulable_until = ?", *candidate.TempUnschedulableUntil)
		}
		if candidate.TempUnschedulableAt == nil {
			query = query.Where("temp_unschedulable_at IS NULL")
		} else {
			query = query.Where("temp_unschedulable_at = ?", *candidate.TempUnschedulableAt)
		}
		query = query.Where("temp_unschedulable_request_id = ?", candidate.TempUnschedulableRequestID)
		result := query.Updates(map[string]any{
			"probe_status":      GatewayModelProbeStatusProbing,
			"probe_lease_until": leaseUntil,
			"probe_request_id":  requestID,
			// Hold the route out of normal scheduling while the probe is in
			// flight, including the small window after the original expiry.
			"temp_unschedulable_until": holdUntil,
			"updated_at":               now,
		})
		if result.Error != nil {
			return claimed, result.Error
		}
		if result.RowsAffected == 0 {
			continue
		}
		candidate.ProbeStatus = GatewayModelProbeStatusProbing
		candidate.ProbeLeaseUntil = &leaseUntil
		candidate.ProbeRequestID = requestID
		candidate.TempUnschedulableUntil = &holdUntil
		claimed = append(claimed, candidate)
		r.readCaches.invalidateGatewayRoute(candidate.RouteID)
	}
	return claimed, nil
}

// ClaimModelCooldownProbe leases one row regardless of its next_probe_at. It
// powers the administrator's "probe now" action while retaining the same CAS
// semantics as the periodic worker.
func (r *GatewayRoutes) ClaimModelCooldownProbe(id uint, model string, now time.Time, lease time.Duration) (*GatewayRouteModelCooldown, error) {
	model = NormalizeGatewayModel(model)
	if r == nil || r.db == nil || id == 0 || model == "" {
		return nil, nil
	}
	if claim, handled, err := r.claimGatewayGroupModelCooldownProbe(id, model, now, lease); handled {
		return claim, err
	}
	if claim, handled, err := r.claimSharedModelCooldownProbe(id, model, now, lease); handled {
		return claim, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	var candidate GatewayRouteModelCooldown
	if err := r.db.Where("route_id = ? AND model = ?", id, model).First(&candidate).Error; err != nil {
		return nil, err
	}
	leaseUntil := now.Add(lease)
	holdUntil := leaseUntil
	if candidate.TempUnschedulableUntil != nil && candidate.TempUnschedulableUntil.After(holdUntil) {
		holdUntil = *candidate.TempUnschedulableUntil
	}
	requestID := fmt.Sprintf("probe-manual-%d-%d", candidate.ID, now.UnixNano())
	query := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("id = ?", candidate.ID).
		Where("(probe_status IS NULL OR probe_status <> ? OR probe_lease_until IS NULL OR probe_lease_until <= ?)", GatewayModelProbeStatusProbing, now)
	result := query.Updates(map[string]any{
		"probe_status":             GatewayModelProbeStatusProbing,
		"probe_lease_until":        leaseUntil,
		"probe_request_id":         requestID,
		"temp_unschedulable_until": holdUntil,
		"next_probe_at":            now,
		"updated_at":               now,
	})
	if result.Error != nil {
		return nil, result.Error
	}
	if result.RowsAffected == 0 {
		return nil, nil
	}
	candidate.ProbeStatus = GatewayModelProbeStatusProbing
	candidate.ProbeLeaseUntil = &leaseUntil
	candidate.ProbeRequestID = requestID
	candidate.TempUnschedulableUntil = &holdUntil
	candidate.NextProbeAt = &now
	r.readCaches.invalidateGatewayRoute(id)
	return &candidate, nil
}

func (r *GatewayRoutes) claimGatewayGroupModelCooldownProbe(id uint, model string, now time.Time, lease time.Duration) (*GatewayRouteModelCooldown, bool, error) {
	var candidate GatewayRouteModelCooldown
	if err := r.db.Where("route_id = ? AND model = ? AND cooldown_scope = ?", id, model, GatewayModelCooldownScopeGroup).First(&candidate).Error; err != nil {
		if err == gorm.ErrRecordNotFound {
			return nil, false, nil
		}
		return nil, true, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	leaseUntil := now.Add(lease)
	holdUntil := leaseUntil
	if candidate.TempUnschedulableUntil != nil && candidate.TempUnschedulableUntil.After(holdUntil) {
		holdUntil = *candidate.TempUnschedulableUntil
	}
	requestID := fmt.Sprintf("probe-manual-%d-%d", candidate.ID, now.UnixNano())
	result := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("id = ? AND cooldown_scope = ?", candidate.ID, GatewayModelCooldownScopeGroup).
		Where("(probe_status IS NULL OR probe_status <> ? OR probe_lease_until IS NULL OR probe_lease_until <= ?)", GatewayModelProbeStatusProbing, now).
		Updates(map[string]any{
			"probe_status":             GatewayModelProbeStatusProbing,
			"probe_lease_until":        leaseUntil,
			"probe_request_id":         requestID,
			"temp_unschedulable_until": holdUntil,
			"next_probe_at":            now,
			"updated_at":               now,
		})
	if result.Error != nil {
		return nil, true, result.Error
	}
	if result.RowsAffected == 0 {
		return nil, true, nil
	}
	candidate.ProbeStatus = GatewayModelProbeStatusProbing
	candidate.ProbeLeaseUntil = &leaseUntil
	candidate.ProbeRequestID = requestID
	candidate.TempUnschedulableUntil = &holdUntil
	candidate.NextProbeAt = &now
	r.readCaches.invalidateGatewayRoute(id)
	return &candidate, true, nil
}

// MarkModelProbeSuccess clears the active pause only if the worker still owns
// the same failure generation and lease. A newer user failure therefore wins.
func (r *GatewayRoutes) MarkModelProbeSuccess(claim GatewayRouteModelCooldown, now time.Time, statusCode int) (bool, error) {
	if r == nil || r.db == nil || claim.ID == 0 {
		return false, nil
	}
	if handled, updated, err := r.markSharedModelProbeSuccess(claim, now, statusCode); handled {
		return updated, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	query := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("id = ? AND probe_status = ? AND probe_request_id = ?", claim.ID, GatewayModelProbeStatusProbing, claim.ProbeRequestID)
	if claim.TempUnschedulableAt == nil {
		query = query.Where("temp_unschedulable_at IS NULL")
	} else {
		query = query.Where("temp_unschedulable_at = ?", *claim.TempUnschedulableAt)
	}
	query = query.Where("temp_unschedulable_request_id = ?", claim.TempUnschedulableRequestID)
	result := query.Updates(map[string]any{
		"temp_unschedulable_until": nil,
		"next_probe_at":            nil,
		"last_probe_at":            now,
		"probe_lease_until":        nil,
		"probe_status":             GatewayModelProbeStatusHealthy,
		"probe_failure_count":      0,
		"probe_request_id":         "",
		"probe_last_status_code":   statusCode,
		"probe_last_error":         "",
		"updated_at":               now,
	})
	if result.Error != nil {
		return false, result.Error
	}
	if result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(claim.RouteID)
	}
	return result.RowsAffected > 0, nil
}

// MarkModelProbeFailure keeps a route blocked and schedules the next attempt.
// Permanent failures use the same backoff value supplied by the caller but are
// surfaced separately so the UI can tell operators why recovery is delayed.
func (r *GatewayRoutes) MarkModelProbeFailure(claim GatewayRouteModelCooldown, now, next time.Time, statusCode int, message string, permanent bool) (bool, error) {
	if r == nil || r.db == nil || claim.ID == 0 {
		return false, nil
	}
	if handled, updated, err := r.markSharedModelProbeFailure(claim, now, next, statusCode, message, permanent); handled {
		return updated, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if next.IsZero() || !next.After(now) {
		next = now.Add(time.Minute)
	}
	status := GatewayModelProbeStatusTransient
	if permanent {
		status = GatewayModelProbeStatusPermanent
	}
	query := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("id = ? AND probe_status = ? AND probe_request_id = ?", claim.ID, GatewayModelProbeStatusProbing, claim.ProbeRequestID)
	if claim.TempUnschedulableAt == nil {
		query = query.Where("temp_unschedulable_at IS NULL")
	} else {
		query = query.Where("temp_unschedulable_at = ?", *claim.TempUnschedulableAt)
	}
	query = query.Where("temp_unschedulable_request_id = ?", claim.TempUnschedulableRequestID)
	result := query.Updates(map[string]any{
		"temp_unschedulable_until": next,
		"next_probe_at":            next,
		"last_probe_at":            now,
		"probe_lease_until":        nil,
		"probe_status":             status,
		"probe_failure_count":      gorm.Expr("probe_failure_count + 1"),
		"probe_request_id":         "",
		"probe_last_status_code":   statusCode,
		"probe_last_error":         strings.TrimSpace(message),
		"updated_at":               now,
	})
	if result.Error != nil {
		return false, result.Error
	}
	if result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(claim.RouteID)
	}
	return result.RowsAffected > 0, nil
}

// MarkManualModelProbeFailure records an explicitly requested probe failure
// without arming the background worker. The current cooldown window remains in
// place (the claim may have extended it while the request was in flight), but
// no due timestamp is left behind when automatic probing is disabled.
func (r *GatewayRoutes) MarkManualModelProbeFailure(claim GatewayRouteModelCooldown, now time.Time, statusCode int, message string) (bool, error) {
	if r == nil || r.db == nil || claim.ID == 0 {
		return false, nil
	}
	if handled, updated, err := r.markSharedManualModelProbeFailure(claim, now, statusCode, message); handled {
		return updated, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	query := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("id = ? AND probe_status = ? AND probe_request_id = ?", claim.ID, GatewayModelProbeStatusProbing, claim.ProbeRequestID)
	if claim.TempUnschedulableAt == nil {
		query = query.Where("temp_unschedulable_at IS NULL")
	} else {
		query = query.Where("temp_unschedulable_at = ?", *claim.TempUnschedulableAt)
	}
	query = query.Where("temp_unschedulable_request_id = ?", claim.TempUnschedulableRequestID)
	result := query.Updates(map[string]any{
		"next_probe_at":          nil,
		"last_probe_at":          now,
		"probe_lease_until":      nil,
		"probe_status":           GatewayModelProbeStatusManual,
		"probe_failure_count":    gorm.Expr("probe_failure_count + 1"),
		"probe_request_id":       "",
		"probe_last_status_code": statusCode,
		"probe_last_error":       strings.TrimSpace(message),
		"updated_at":             now,
	})
	if result.Error != nil {
		return false, result.Error
	}
	if result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(claim.RouteID)
	}
	return result.RowsAffected > 0, nil
}

// ClearModelTempUnschedulable clears one model's automatic cooldown state.
func (r *GatewayRoutes) ClearModelTempUnschedulable(id uint, model string) error {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" {
		return nil
	}
	if _, err := r.clearGatewayGroupModelTempUnschedulable(id, model, false); err != nil {
		return err
	}
	if handled, err := r.clearSharedModelTempUnschedulable(id, model, false); handled {
		return err
	}
	result := r.db.Exec(
		`UPDATE gateway_route_model_cooldowns
		 SET temp_unschedulable_until = NULL, temp_unschedulable_reason = '',
		     temp_unschedulable_at = NULL, temp_unschedulable_request_id = '',
		     recover_success_streak = 0, next_probe_at = NULL,
		     probe_lease_until = NULL, probe_status = ?, probe_request_id = '',
		     updated_at = ?
		 WHERE route_id = ? AND model = ?`,
		GatewayModelProbeStatusManual, time.Now(), id, model,
	)
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// ClearModelTempUnschedulableUntil ends one model's automatic pause while
// retaining the failure reason, timestamp, request id, and recovery streak
// for management diagnostics. This is used for a bounded emergency recovery
// probe when every otherwise-valid route is cooling for the requested model.
func (r *GatewayRoutes) ClearModelTempUnschedulableUntil(id uint, model string) error {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" {
		return nil
	}
	if _, err := r.clearGatewayGroupModelTempUnschedulable(id, model, true); err != nil {
		return err
	}
	if handled, err := r.clearSharedModelTempUnschedulable(id, model, true); handled {
		return err
	}
	result := r.db.Exec(
		`UPDATE gateway_route_model_cooldowns
		 SET temp_unschedulable_until = NULL, next_probe_at = NULL,
		     probe_lease_until = NULL, probe_status = ?, probe_request_id = '',
		     updated_at = ?
		 WHERE route_id = ? AND model = ?`,
		GatewayModelProbeStatusManual, time.Now(), id, model,
	)
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.Error
}

// ClearModelTempUnschedulableUntilIfMatch ends one model's automatic pause
// only when the cooldown still has the values observed by the caller. This
// prevents an older recovery probe from clearing a newer failure written by a
// concurrent request.
func (r *GatewayRoutes) ClearModelTempUnschedulableUntilIfMatch(
	id uint,
	model string,
	until time.Time,
	failedAt *time.Time,
	requestID string,
) (bool, error) {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" || until.IsZero() {
		return false, nil
	}
	groupCleared, err := r.clearGatewayGroupModelTempUnschedulableUntilIfMatch(id, model, until, failedAt, requestID)
	if err != nil {
		return false, err
	}
	if handled, cleared, err := r.clearSharedModelTempUnschedulableUntilIfMatch(id, model, until, failedAt, requestID); handled {
		return groupCleared || cleared, err
	}
	query := `UPDATE gateway_route_model_cooldowns
		SET temp_unschedulable_until = NULL, next_probe_at = NULL,
		    probe_lease_until = NULL, probe_status = ?, probe_request_id = '', updated_at = ?
		WHERE route_id = ? AND model = ? AND temp_unschedulable_until = ?`
	args := []any{GatewayModelProbeStatusManual, time.Now(), id, model, until}
	if failedAt == nil || failedAt.IsZero() {
		query += ` AND temp_unschedulable_at IS NULL`
	} else {
		query += ` AND temp_unschedulable_at = ?`
		args = append(args, *failedAt)
	}
	query += ` AND temp_unschedulable_request_id = ?`
	args = append(args, requestID)
	result := r.db.Exec(query, args...)
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return groupCleared || result.RowsAffected > 0, result.Error
}

func (r *GatewayRoutes) clearGatewayGroupModelTempUnschedulable(id uint, model string, diagnostics bool) (bool, error) {
	updates := map[string]any{
		"temp_unschedulable_until": nil,
		"next_probe_at":            nil,
		"probe_lease_until":        nil,
		"probe_status":             GatewayModelProbeStatusManual,
		"probe_request_id":         "",
		"updated_at":               time.Now(),
	}
	if !diagnostics {
		updates["temp_unschedulable_reason"] = ""
		updates["temp_unschedulable_at"] = nil
		updates["temp_unschedulable_request_id"] = ""
		updates["recover_success_streak"] = 0
	}
	result := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("route_id = ? AND model = ? AND cooldown_scope = ?", id, model, GatewayModelCooldownScopeGroup).
		Updates(updates)
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.RowsAffected > 0, result.Error
}

func (r *GatewayRoutes) clearGatewayGroupModelTempUnschedulableUntilIfMatch(id uint, model string, until time.Time, failedAt *time.Time, requestID string) (bool, error) {
	query := r.db.Model(&GatewayRouteModelCooldown{}).
		Where("route_id = ? AND model = ? AND cooldown_scope = ? AND temp_unschedulable_until = ?", id, model, GatewayModelCooldownScopeGroup, until)
	if failedAt == nil || failedAt.IsZero() {
		query = query.Where("temp_unschedulable_at IS NULL")
	} else {
		query = query.Where("temp_unschedulable_at = ?", *failedAt)
	}
	result := query.Where("temp_unschedulable_request_id = ?", requestID).Updates(map[string]any{
		"temp_unschedulable_until": nil,
		"next_probe_at":            nil,
		"probe_lease_until":        nil,
		"probe_status":             GatewayModelProbeStatusManual,
		"probe_request_id":         "",
		"updated_at":               time.Now(),
	})
	if result.Error == nil && result.RowsAffected > 0 {
		r.readCaches.invalidateGatewayRoute(id)
	}
	return result.RowsAffected > 0, result.Error
}

// NoteSuccessForModelPauseError mirrors route-level recovery bookkeeping for
// one model and leaves every other model cooldown untouched. The observed
// failure generation is required so an older successful request cannot clear
// a newer cooldown written concurrently for the same route and model.
func (r *GatewayRoutes) NoteSuccessForModelPauseError(
	id uint,
	model string,
	failedAt *time.Time,
	requestID string,
) error {
	model = NormalizeGatewayModel(model)
	if id == 0 || model == "" {
		return nil
	}
	if handled, err := r.noteLocalModelPauseError(id, model, failedAt, requestID, GatewayModelCooldownScopeGroup); handled {
		return err
	}
	if handled, err := r.noteSharedSuccessForModelPauseError(id, model, failedAt, requestID); handled {
		return err
	}
	_, err := r.noteLocalModelPauseError(id, model, failedAt, requestID, "")
	return err
}

func (r *GatewayRoutes) noteLocalModelPauseError(id uint, model string, failedAt *time.Time, requestID, scope string) (bool, error) {
	requestID = strings.TrimSpace(requestID)
	existsQuery := r.db.Model(&GatewayRouteModelCooldown{}).Where("route_id = ? AND model = ?", id, model)
	if scope != "" {
		existsQuery = existsQuery.Where("cooldown_scope = ?", scope)
	}
	existsQuery = existsQuery.Where("temp_unschedulable_request_id = ?", requestID)
	if failedAt == nil || failedAt.IsZero() {
		existsQuery = existsQuery.Where("temp_unschedulable_at IS NULL")
	} else {
		existsQuery = existsQuery.Where("temp_unschedulable_at = ?", *failedAt)
	}
	var existing int64
	if err := existsQuery.Count(&existing).Error; err != nil {
		return true, err
	}
	if existing == 0 {
		return false, nil
	}
	generationSQL := ` AND temp_unschedulable_request_id = ?`
	generationArgs := []any{requestID}
	if failedAt == nil || failedAt.IsZero() {
		generationSQL += ` AND temp_unschedulable_at IS NULL`
	} else {
		generationSQL += ` AND temp_unschedulable_at = ?`
		generationArgs = append(generationArgs, *failedAt)
	}
	now := time.Now()
	scopeSQL := ""
	scopeArgs := []any{}
	if scope != "" {
		scopeSQL = ` AND cooldown_scope = ?`
		scopeArgs = append(scopeArgs, scope)
	}
	updateSQL :=
		`UPDATE gateway_route_model_cooldowns
		 SET recover_success_streak = recover_success_streak + 1,
		     temp_unschedulable_until = NULL, next_probe_at = NULL,
		     probe_lease_until = NULL, probe_status = ?, probe_request_id = '',
		     updated_at = ?
		 WHERE route_id = ? AND model = ?
		   AND (
		     (temp_unschedulable_reason IS NOT NULL AND temp_unschedulable_reason != '')
		     OR temp_unschedulable_until IS NOT NULL
		     OR (temp_unschedulable_request_id IS NOT NULL AND temp_unschedulable_request_id != '')
		     OR temp_unschedulable_at IS NOT NULL
		   )` + scopeSQL + generationSQL
	updateArgs := append([]any{GatewayModelProbeStatusHealthy, now, id, model}, scopeArgs...)
	updateArgs = append(updateArgs, generationArgs...)
	result := r.db.Exec(updateSQL, updateArgs...)
	if result.Error != nil {
		return true, result.Error
	}
	// Healthy routes do not have a cooldown row to recover. Avoid issuing the
	// second UPDATE in that overwhelmingly common case; this method is called
	// after every successful gateway request.
	if result.RowsAffected == 0 {
		return true, nil
	}
	clearSQL :=
		`UPDATE gateway_route_model_cooldowns
		 SET temp_unschedulable_until = NULL, temp_unschedulable_reason = '',
		     temp_unschedulable_at = NULL, temp_unschedulable_request_id = '',
		     recover_success_streak = 0, next_probe_at = NULL,
		     last_probe_at = NULL, probe_lease_until = NULL,
		     probe_status = '', probe_failure_count = 0, probe_request_id = '',
		     probe_inbound_protocol = 'openai_chat', probe_last_status_code = 0,
		     probe_last_error = '', updated_at = ?
		 WHERE route_id = ? AND model = ? AND recover_success_streak >= ?` + scopeSQL + generationSQL
	clearArgs := append([]any{now, id, model, RouteRecoverSuccessClearStreak}, scopeArgs...)
	clearArgs = append(clearArgs, generationArgs...)
	clearResult := r.db.Exec(clearSQL, clearArgs...)
	r.readCaches.invalidateGatewayRoute(id)
	return true, clearResult.Error
}

// ClearTempUnschedulable 手动清除暂停时间与错误信息。
func (r *GatewayRoutes) ClearTempUnschedulable(id uint) error {
	if err := r.clearSharedCooldownsForRoute(id, true); err != nil {
		return err
	}
	// 用 Exec 强制写 NULL；GORM Updates(map) 对 nil 在部分版本会跳过
	if err := r.db.Exec(
		`UPDATE gateway_routes SET temp_unschedulable_until = NULL, temp_unschedulable_reason = '', temp_unschedulable_at = NULL, temp_unschedulable_request_id = '', recover_success_streak = 0, updated_at = ? WHERE id = ?`,
		time.Now(), id,
	).Error; err != nil {
		return err
	}
	result := r.db.Where("route_id = ?", id).Delete(&GatewayRouteModelCooldown{})
	r.readCaches.invalidateGatewayRoute(id)
	return result.Error
}

// ClearTempUnschedulableUntil 仅结束临时暂停（恢复调度），保留 reason / request_id / at 供排查。
func (r *GatewayRoutes) ClearTempUnschedulableUntil(id uint) error {
	if err := r.clearSharedCooldownsForRoute(id, false); err != nil {
		return err
	}
	if err := r.db.Exec(
		`UPDATE gateway_routes SET temp_unschedulable_until = NULL, updated_at = ? WHERE id = ?`,
		time.Now(), id,
	).Error; err != nil {
		return err
	}
	result := r.db.Exec(
		`UPDATE gateway_route_model_cooldowns SET temp_unschedulable_until = NULL, updated_at = ? WHERE route_id = ?`,
		time.Now(), id,
	)
	r.readCaches.invalidateGatewayRoute(id)
	return result.Error
}

// NoteSuccessForPauseError 路由请求成功时调用：
// 1) 立刻结束冷却（恢复可调度）；
// 2) 若仍有错误残留，累加连续成功次数；
// 3) 达到 RouteRecoverSuccessClearStreak 后清空「已恢复/错误/清除」相关展示字段。
func (r *GatewayRoutes) NoteSuccessForPauseError(id uint) error {
	if id == 0 {
		return nil
	}
	now := time.Now()
	// 仅处理仍有暂停/错误残留的路由，避免无意义写放大
	result := r.db.Exec(
		`UPDATE gateway_routes
		 SET recover_success_streak = recover_success_streak + 1,
		     temp_unschedulable_until = NULL,
		     updated_at = ?
		 WHERE id = ?
		   AND (
		     (temp_unschedulable_reason IS NOT NULL AND temp_unschedulable_reason != '')
		     OR temp_unschedulable_until IS NOT NULL
		     OR (temp_unschedulable_request_id IS NOT NULL AND temp_unschedulable_request_id != '')
		     OR temp_unschedulable_at IS NOT NULL
		   )`,
		now, id,
	)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return nil
	}
	clearResult := r.db.Exec(
		`UPDATE gateway_routes
		 SET temp_unschedulable_until = NULL,
		     temp_unschedulable_reason = '',
		     temp_unschedulable_at = NULL,
		     temp_unschedulable_request_id = '',
		     recover_success_streak = 0,
		     updated_at = ?
		 WHERE id = ? AND recover_success_streak >= ?`,
		now, id, RouteRecoverSuccessClearStreak,
	)
	r.readCaches.invalidateGatewayRoute(id)
	return clearResult.Error
}

// GatewayUsageLogs 使用记录仓储。
type GatewayUsageLogs struct {
	db         *gorm.DB
	statsMu    sync.Mutex
	statsEpoch uint64
	// statsQueryMu serializes expensive aggregate refreshes across distinct
	// dashboard filter keys. Per-key single-flight alone still allows a
	// dashboard to launch several parallel COUNT(DISTINCT ...) scans.
	statsQueryMu   sync.Mutex
	statsCache     map[gatewayStatsQueryKey]gatewayStatsCacheEntry
	statsInFlight  map[gatewayStatsQueryKey]*gatewayStatsCall
	statsLastWrite atomic.Int64
}

type gatewayStatsCacheEntry struct {
	at    time.Time
	value *GatewayUsageStats
}

type gatewayStatsQueryKey struct {
	gatewayGroupID   uint
	gatewayKeyID     uint
	channelID        uint
	providerID       uint
	sourceGroupID    int64
	sourceGroupIDSet bool
	sourceGroupName  string
	includeEndpoints bool
	model            string
	requestID        string
	resultMode       string
	requestType      int
	requestTypeSet   bool
	successOnly      bool
	successSet       bool
	fromUnixNano     int64
	fromSet          bool
	toUnixNano       int64
	toSet            bool
}

type gatewayStatsCall struct {
	done  chan struct{}
	value *GatewayUsageStats
	err   error
}

const (
	// Stats are an operator-facing aggregate, not a billing source of truth.
	// The bundled UI polls every 30 seconds, so refresh less frequently under
	// sustained writes while retaining a bounded hard lifetime for idle caches.
	gatewayStatsCacheTTL        = 10 * time.Minute
	gatewayStatsRefreshInterval = 2 * time.Minute
	gatewayStatsCacheMaxEntries = 256
)

// NewGatewayUsageLogs 构造用量日志仓储。
func NewGatewayUsageLogs(db *gorm.DB) *GatewayUsageLogs {
	return &GatewayUsageLogs{
		db:            db,
		statsCache:    make(map[gatewayStatsQueryKey]gatewayStatsCacheEntry),
		statsInFlight: make(map[gatewayStatsQueryKey]*gatewayStatsCall),
	}
}

// Create 插入记录。
func (r *GatewayUsageLogs) Create(item *GatewayUsageLog) error {
	if r == nil || r.db == nil || item == nil {
		return fmt.Errorf("usage storage is unavailable")
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now()
	}
	err := r.db.Create(item).Error
	if err == nil {
		r.markStatsChanged()
	}
	return err
}

// GatewayFinalizeRequestInput 描述一次请求的终态。Delivered=false 也必须写入
// finalization，以便失败请求重放时不会产生隐性扣费。
type GatewayFinalizeRequestInput struct {
	RequestID        string
	GatewayKeyID     uint
	Delivered        bool
	WinnerAttempt    int
	WinnerUsageLogID uint
	// BilledCost is optional for backwards compatibility. When BilledCostSet
	// is true it is the amount charged to the gateway key; ActualCost on the
	// usage row remains the raw upstream cost.
	BilledCost    float64
	BilledCostSet bool
	// HedgeTriggered must be set by the runtime only after an auxiliary hedge
	// attempt was actually launched. It allows a primary winner to receive the
	// credit when the hedge ran but lost the race.
	HedgeTriggered          bool
	VirtualCacheReadEnabled bool
	VirtualCacheReadTokens  int
	VirtualCacheReadCost    float64
	VirtualCacheReason      string
}

// FinalizeRequest 原子完成 winner-only 结算。返回值表示本次调用是否首次
// 成功抢到 request_id 的终态；重复调用返回 false 且不会再次增加 quota_used。
// 成功交付时会在同一事务内标记唯一 usage winner、写入结算快照并累加密钥额度。
func (r *GatewayUsageLogs) FinalizeRequest(input GatewayFinalizeRequestInput) (bool, error) {
	input.RequestID = strings.TrimSpace(input.RequestID)
	if input.RequestID == "" {
		return false, fmt.Errorf("request_id is required")
	}
	if input.GatewayKeyID == 0 {
		return false, fmt.Errorf("gateway_key_id is required")
	}
	if input.Delivered && input.WinnerAttempt <= 0 {
		return false, fmt.Errorf("winner_attempt is required for delivered request")
	}
	inserted := false
	err := r.db.Transaction(func(tx *gorm.DB) error {
		finalization := &GatewayRequestFinalization{
			RequestID:     input.RequestID,
			GatewayKeyID:  input.GatewayKeyID,
			Delivered:     input.Delivered,
			WinnerAttempt: input.WinnerAttempt,
			CreatedAt:     time.Now().UTC(),
		}
		res := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(finalization)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		inserted = true
		var gatewayKey GatewayKey
		if err := tx.Select("id").First(&gatewayKey, input.GatewayKeyID).Error; err != nil {
			return fmt.Errorf("load gateway key: %w", err)
		}
		if !input.Delivered {
			return nil
		}

		var usage GatewayUsageLog
		query := tx.Where("request_id = ? AND gateway_key_id = ?", input.RequestID, input.GatewayKeyID)
		if input.WinnerUsageLogID > 0 {
			query = query.Where("id = ?", input.WinnerUsageLogID)
		} else {
			query = query.Where("attempt = ?", input.WinnerAttempt).Order("id DESC")
		}
		if err := query.First(&usage).Error; err != nil {
			return fmt.Errorf("load winner usage log: %w", err)
		}
		if math.IsNaN(usage.ActualCost) || math.IsInf(usage.ActualCost, 0) || usage.ActualCost < 0 {
			return fmt.Errorf("winner actual cost must be a finite non-negative number")
		}
		billedCost := usage.ActualCost
		if input.BilledCostSet {
			billedCost = input.BilledCost
		}
		if math.IsNaN(billedCost) || math.IsInf(billedCost, 0) || billedCost < 0 {
			return fmt.Errorf("winner billed cost must be a finite non-negative number")
		}
		virtualReason := strings.TrimSpace(input.VirtualCacheReason)
		if virtualReason == "" && input.HedgeTriggered {
			// Backwards compatibility for callers created before the reason field.
			virtualReason = GatewayVirtualCacheReasonHedge
		}
		virtualRequested := input.VirtualCacheReadEnabled || input.VirtualCacheReadTokens > 0 ||
			input.VirtualCacheReadCost > 0 || virtualReason != ""
		if input.BilledCostSet && !virtualRequested {
			return fmt.Errorf("billed cost override requires virtual cache settlement")
		}
		if virtualRequested {
			if !input.BilledCostSet {
				return fmt.Errorf("virtual cache settlement requires billed cost")
			}
			if !input.VirtualCacheReadEnabled || input.VirtualCacheReadTokens <= 0 {
				return fmt.Errorf("virtual cache settlement requires positive virtual cache tokens")
			}
			if !usage.Success {
				return fmt.Errorf("virtual cache settlement requires a successful winner")
			}
			if gatewayUsageHasMediaOutput(usage) {
				return fmt.Errorf("virtual cache settlement is not available for media output")
			}
			switch virtualReason {
			case GatewayVirtualCacheReasonHedge:
				if !input.HedgeTriggered {
					return fmt.Errorf("virtual cache hedge settlement requires a real hedge")
				}
				if usage.AttemptKind != GatewayAttemptKindPrimary && usage.AttemptKind != GatewayAttemptKindHedge {
					return fmt.Errorf("virtual cache hedge settlement requires a hedge winner")
				}
				hasCompanion, err := gatewayUsageHasHedgeCompanion(tx, input.RequestID, input.GatewayKeyID, usage)
				if err != nil {
					return fmt.Errorf("check hedge companion: %w", err)
				}
				if !hasCompanion {
					return fmt.Errorf("virtual cache hedge settlement requires a recorded hedge attempt")
				}
			case GatewayVirtualCacheReasonResponseRuleFailover:
				if usage.AttemptKind != GatewayAttemptKindFailover && usage.AttemptKind != GatewayAttemptKindHedge {
					return fmt.Errorf("virtual cache response-rule settlement requires a failover or hedge winner")
				}
				hasCompanion, err := gatewayUsageHasResponseRuleCompanion(tx, input.RequestID, input.GatewayKeyID, usage)
				if err != nil {
					return fmt.Errorf("check response-rule companion: %w", err)
				}
				if !hasCompanion {
					return fmt.Errorf("virtual cache response-rule settlement requires a prior rejected route")
				}
			case GatewayVirtualCacheReasonProviderGlobal:
				if input.HedgeTriggered {
					return fmt.Errorf("virtual cache provider settlement cannot be marked as a hedge")
				}
				if usage.GatewayProviderID == 0 {
					return fmt.Errorf("virtual cache provider settlement requires a provider-backed winner")
				}
			default:
				return fmt.Errorf("unsupported virtual cache reason %q", virtualReason)
			}
			if input.VirtualCacheReadTokens > usage.InputTokens {
				return fmt.Errorf("virtual cache read tokens exceed fresh input tokens")
			}
			if billedCost > usage.ActualCost {
				return fmt.Errorf("virtual cache settlement cannot increase winner cost")
			}
		}
		if input.VirtualCacheReadTokens < 0 {
			return fmt.Errorf("virtual cache read tokens must be non-negative")
		}
		if math.IsNaN(input.VirtualCacheReadCost) || math.IsInf(input.VirtualCacheReadCost, 0) || input.VirtualCacheReadCost < 0 {
			return fmt.Errorf("virtual cache read cost must be a finite non-negative number")
		}
		if virtualRequested && input.VirtualCacheReadCost > billedCost {
			return fmt.Errorf("virtual cache read cost cannot exceed billed cost")
		}
		settlement := &GatewayWinnerSettlement{
			RequestID:              input.RequestID,
			GatewayKeyID:           input.GatewayKeyID,
			RouteID:                usage.RouteID,
			WinnerAttempt:          input.WinnerAttempt,
			GatewayUsageLogID:      usage.ID,
			ActualCost:             usage.ActualCost,
			BilledCost:             billedCost,
			VirtualCacheReadTokens: input.VirtualCacheReadTokens,
			VirtualCacheReadCost:   input.VirtualCacheReadCost,
			VirtualCacheReason:     virtualReason,
			CreatedAt:              time.Now().UTC(),
		}
		if err := tx.Create(settlement).Error; err != nil {
			return fmt.Errorf("create winner settlement: %w", err)
		}
		// At most one attempt for a request is billable. Clearing first also makes
		// a caller-provided pre-marked loser harmless under concurrent completion.
		if err := tx.Model(&GatewayUsageLog{}).Where("request_id = ? AND gateway_key_id = ? AND winner = ?", input.RequestID, input.GatewayKeyID, true).
			Update("winner", false).Error; err != nil {
			return err
		}
		if err := tx.Model(&GatewayUsageLog{}).Where("id = ?", usage.ID).Updates(map[string]any{
			"winner":                    true,
			"attempt_status":            GatewayAttemptStatusAccepted,
			"estimated_extra_cost":      0,
			"billed_cost":               billedCost,
			"virtual_cache_read_tokens": input.VirtualCacheReadTokens,
			"virtual_cache_read_cost":   input.VirtualCacheReadCost,
			"virtual_cache_reason":      virtualReason,
		}).Error; err != nil {
			return err
		}
		if billedCost > 0 {
			if err := tx.Model(&GatewayKey{}).Where("id = ?", input.GatewayKeyID).
				UpdateColumn("quota_used", gorm.Expr("quota_used + ?", billedCost)).Error; err != nil {
				return err
			}
		}
		return tx.Model(&GatewayRequestFinalization{}).Where("request_id = ?", input.RequestID).
			Updates(map[string]any{
				"winner_usage_log_id":       usage.ID,
				"actual_cost":               usage.ActualCost,
				"billed_cost":               billedCost,
				"virtual_cache_read_tokens": input.VirtualCacheReadTokens,
				"virtual_cache_read_cost":   input.VirtualCacheReadCost,
				"virtual_cache_reason":      virtualReason,
			}).Error
	})
	if err != nil {
		return false, err
	}
	if inserted && input.Delivered {
		r.markStatsChanged()
	}
	return inserted, nil
}

// gatewayUsageHasHedgeCompanion verifies that the request log contains the
// other side of the concurrent race. AttemptKind=hedge is only written after
// an auxiliary upstream has actually started, so this keeps the storage layer
// from trusting a caller-provided HedgeTriggered flag on its own.
func gatewayUsageHasHedgeCompanion(tx *gorm.DB, requestID string, gatewayKeyID uint, winner GatewayUsageLog) (bool, error) {
	if tx == nil || strings.TrimSpace(requestID) == "" || gatewayKeyID == 0 {
		return false, nil
	}
	query := tx.Model(&GatewayUsageLog{}).
		Where("request_id = ? AND gateway_key_id = ? AND id <> ?", requestID, gatewayKeyID, winner.ID)
	if winner.AttemptKind == GatewayAttemptKindPrimary {
		// A hedge loser that is rejected by a pre-commit response rule is
		// recorded as regex_reject for operator visibility, even though it was
		// launched by the concurrent hedge scheduler. The runtime's
		// HedgeTriggered flag still proves that this was a real concurrent run;
		// keep both log shapes eligible here.
		query = query.Where("attempt_kind IN ?", []string{GatewayAttemptKindHedge, GatewayAttemptKindRegexReject})
	} else {
		// The primary side can likewise be a regex_reject when it lost a
		// concurrent race before the client prefix was committed.
		query = query.Where("attempt_kind IN ?", []string{GatewayAttemptKindPrimary, GatewayAttemptKindRecovery, GatewayAttemptKindRegexReject})
	}
	var count int64
	if err := query.Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

func gatewayUsageHasResponseRuleCompanion(tx *gorm.DB, requestID string, gatewayKeyID uint, winner GatewayUsageLog) (bool, error) {
	if tx == nil || strings.TrimSpace(requestID) == "" || gatewayKeyID == 0 || winner.Attempt <= 1 {
		return false, nil
	}
	var count int64
	err := tx.Model(&GatewayUsageLog{}).
		Where("request_id = ? AND gateway_key_id = ?", requestID, gatewayKeyID).
		Where("attempt < ? AND route_id <> ?", winner.Attempt, winner.RouteID).
		Where("attempt_kind = ? AND attempt_status = ?", GatewayAttemptKindRegexReject, GatewayAttemptStatusRejected).
		Where("validation_post_commit = ?", false).
		Count(&count).Error
	return count > 0, err
}

// gatewayUsageHasMediaOutput covers both the normal runtime billing fields and
// endpoint/mode snapshots from older or provider-specific usage records where
// image/video output tokens were not parsed.
func gatewayUsageHasMediaOutput(usage GatewayUsageLog) bool {
	if usage.ImageOutputTokens != 0 || usage.ImageOutputCost != 0 {
		return true
	}
	mode := strings.ToLower(strings.TrimSpace(usage.BillingMode))
	mode = strings.ReplaceAll(mode, "-", "_")
	switch mode {
	case "image", "video", "image_generation", "video_generation":
		return true
	}
	for _, endpoint := range []string{usage.InboundEndpoint, usage.UpstreamEndpoint} {
		path := strings.ToLower(strings.TrimSpace(endpoint))
		for _, marker := range []string{
			"/images/generations", "/images/edits", "/images/batches",
			"/videos/generations", "/videos/edits", "/videos/extensions",
		} {
			if strings.Contains(path, marker) {
				return true
			}
		}
	}
	return false
}

// FinalizeFailedRequest 写入没有 winner 的终端失败标记。
func (r *GatewayUsageLogs) FinalizeFailedRequest(requestID string, gatewayKeyID uint) (bool, error) {
	return r.FinalizeRequest(GatewayFinalizeRequestInput{
		RequestID:    requestID,
		GatewayKeyID: gatewayKeyID,
		Delivered:    false,
	})
}

// FindFinalization 查询请求终态，供运行时处理客户端断开与重放。
func (r *GatewayUsageLogs) FindFinalization(requestID string) (*GatewayRequestFinalization, error) {
	var item GatewayRequestFinalization
	if err := r.db.First(&item, "request_id = ?", strings.TrimSpace(requestID)).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// CountBefore 统计 created_at < before 的记录数。
func (r *GatewayUsageLogs) CountBefore(before time.Time) (int64, error) {
	if before.IsZero() {
		return 0, fmt.Errorf("before time required")
	}
	var n int64
	q := r.db.Model(&GatewayUsageLog{})
	if isSQLite(r.db) {
		q = q.Where("CAST(strftime('%s', created_at) AS INTEGER) < ?", before.Unix())
	} else {
		q = q.Where("created_at < ?", before)
	}
	err := q.Count(&n).Error
	return n, err
}

// CountAll 统计全部使用记录数。
func (r *GatewayUsageLogs) CountAll() (int64, error) {
	var n int64
	err := r.db.Model(&GatewayUsageLog{}).Count(&n).Error
	return n, err
}

// DeleteBefore 删除 created_at < before 的使用记录，返回删除行数。
func (r *GatewayUsageLogs) DeleteBefore(before time.Time) (int64, error) {
	if before.IsZero() {
		return 0, fmt.Errorf("before time required")
	}
	var deleted int64
	err := r.db.Transaction(func(tx *gorm.DB) error {
		q := tx.Model(&GatewayUsageLog{})
		if isSQLite(tx) {
			q = q.Where("CAST(strftime('%s', created_at) AS INTEGER) < ?", before.Unix())
		} else {
			q = q.Where("created_at < ?", before)
		}
		res := q.Delete(&GatewayUsageLog{})
		if res.Error != nil {
			return res.Error
		}
		deleted = res.RowsAffected
		// Usage rows are the source of truth for retention. Remove settlement
		// snapshots only after their request has no remaining attempt rows.
		settled := tx.Model(&GatewayUsageLog{}).
			Select("1").
			Where("gateway_usage_logs.request_id = gateway_winner_settlements.request_id")
		if err := tx.Model(&GatewayWinnerSettlement{}).Where("NOT EXISTS (?)", settled).Delete(&GatewayWinnerSettlement{}).Error; err != nil {
			return err
		}
		finalized := tx.Model(&GatewayUsageLog{}).
			Select("1").
			Where("gateway_usage_logs.request_id = gateway_request_finalizations.request_id")
		if err := tx.Model(&GatewayRequestFinalization{}).Where("NOT EXISTS (?)", finalized).Delete(&GatewayRequestFinalization{}).Error; err != nil {
			return err
		}
		if deleted > 0 {
			// Cache-health rows are derived from usage logs. Retention changes can
			// alter the rolling denominator, so force a fresh evaluation rather
			// than serving stale statistics or pauses.
			if err := tx.Where("1 = 1").Delete(&GatewayChannelCacheHealth{}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && deleted > 0 {
		r.markStatsChanged()
	}
	return deleted, err
}

// DeleteAll 删除全部使用记录，返回删除行数。
// GORM 要求 Delete 带条件，故使用 1=1。
func (r *GatewayUsageLogs) DeleteAll() (int64, error) {
	var deleted int64
	err := r.db.Transaction(func(tx *gorm.DB) error {
		res := tx.Where("1 = 1").Delete(&GatewayUsageLog{})
		if res.Error != nil {
			return res.Error
		}
		deleted = res.RowsAffected
		if err := tx.Where("1 = 1").Delete(&GatewayWinnerSettlement{}).Error; err != nil {
			return err
		}
		if err := tx.Where("1 = 1").Delete(&GatewayRequestFinalization{}).Error; err != nil {
			return err
		}
		return tx.Where("1 = 1").Delete(&GatewayChannelCacheHealth{}).Error
	})
	if err == nil && deleted > 0 {
		r.markStatsChanged()
	}
	return deleted, err
}

type GatewayUsageQuery struct {
	GatewayGroupID uint
	GatewayKeyID   uint
	ChannelID      uint
	// GatewayProviderID filters direct-provider usage independently from
	// ChannelID, which is reserved for monitored channels.
	GatewayProviderID uint
	// SourceGroupID/Name identify the upstream channel's source group. The
	// optional ID is authoritative for new snapshots; name keeps old logs
	// searchable when they predate the ID snapshot.
	SourceGroupID   *int64
	SourceGroupName string
	// IncludeSum and IncludeEndpoints keep optional dashboard aggregates out of
	// latency-sensitive list/stat calls. The HTTP API enables both by default
	// for backwards compatibility; the bundled UI explicitly opts out.
	IncludeSum       bool
	IncludeEndpoints bool
	Model            string
	// RequestID 模糊匹配 request_id
	RequestID   string
	RequestType *int
	SuccessOnly *bool
	// ResultMode 结果筛选（优先于 SuccessOnly）：
	//   "" / all — 全部
	//   success / fail — 单条成功/失败（success 不含客户端断开）
	//   client / client_disconnect — 客户端主动断开（error_type=client）
	//   multi — 含重试/顺延（同 request_id 多条 或 attempt>1）
	//   multi_success — 最终成功且链路含重试/顺延（如 2/2·顺延）
	//   multi_fail — 含重试/顺延且最终失败
	//   model_mismatch — 上游响应模型不一致或流内声明发生变化
	ResultMode string
	From       *time.Time
	To         *time.Time
	Page       int
	PageSize   int
}

// GatewayUsageLogItem 列表展示用：原始日志 + 关联名称（非多租户用户字段）。
// 源分组 / 上游密钥名优先用日志快照字段（GatewayUsageLog.Source*）；
// 旧数据无快照时再按 route_id 回填。
type GatewayUsageLogItem struct {
	GatewayUsageLog
	GatewayKeyName   string `json:"gateway_key_name,omitempty"`
	GatewayGroupName string `json:"gateway_group_name,omitempty"`
	ChannelName      string `json:"channel_name,omitempty"`
	// ProviderName 直连渠道名：优先日志快照，否则 enrich 回填
}

type GatewayUsagePage struct {
	Items    []GatewayUsageLogItem `json:"items"`
	Total    int64                 `json:"total"`
	Page     int                   `json:"page"`
	PageSize int                   `json:"page_size"`
	Pages    int                   `json:"pages"`
	SumCost  float64               `json:"sum_cost"`
}

type GatewayUsageStats struct {
	TotalRequests            int64 `json:"total_requests"`
	AttemptCount             int64 `json:"attempt_count"`
	WinnerCount              int64 `json:"winner_count"`
	SuccessCount             int64 `json:"success_count"`
	ErrorCount               int64 `json:"error_count"`
	TotalInputTokens         int64 `json:"total_input_tokens"`
	TotalOutputTokens        int64 `json:"total_output_tokens"`
	TotalCacheCreationTokens int64 `json:"total_cache_creation_tokens"`
	// TotalCacheReadTokens includes actual upstream reads and winner virtual
	// cache credits; total token count remains unchanged by the reclassification.
	TotalCacheReadTokens int64 `json:"total_cache_read_tokens"`
	// CacheHitRate is based only on real upstream cache buckets; virtual cache
	// settlement credits never enter this ratio.
	CacheHitRate              float64 `json:"cache_hit_rate"`
	CacheHealthInputTokens    int64   `json:"cache_health_input_tokens"`
	CacheHealthReadTokens     int64   `json:"cache_health_read_tokens"`
	CacheHealthCreationTokens int64   `json:"cache_health_creation_tokens"`
	TotalTokens               int64   `json:"total_tokens"`
	TotalCost                 float64 `json:"total_cost"`
	TotalActualCost           float64 `json:"total_actual_cost"`
	TotalUpstreamCost         float64 `json:"total_upstream_cost"`
	WinnerCost                float64 `json:"winner_cost"`
	// VirtualCacheSubsidyCost is the amount absorbed by the gateway when a
	// virtual-cache winner's raw upstream cost exceeds the amount billed to
	// the gateway key. It is included in ExtraAttemptCost for the aggregate
	// "extra cost" total, but remains separate for accounting breakdowns.
	VirtualCacheSubsidyCost float64 `json:"virtual_cache_subsidy_cost"`
	// ExtraAttemptCost includes loser/rejected attempts and virtual-cache
	// subsidies. Keep the field name for API compatibility.
	ExtraAttemptCost  float64 `json:"extra_attempt_cost"`
	AverageDurationMS float64 `json:"average_duration_ms"`
	// RPM/TPM：近 5 分钟均值（对齐 sub2api），与筛选时间范围无关；TPM 仅 input+output
	RPM       int64                 `json:"rpm"`
	TPM       int64                 `json:"tpm"`
	Endpoints []GatewayEndpointStat `json:"endpoints"`
}

// GatewayUsageModelOption 使用记录模型下拉选项（按 requested_model 聚合）。
type GatewayUsageModelOption struct {
	Model string `json:"model"`
	Count int64  `json:"count"`
}

// GatewayUsageTimelinePoint is a compact time bucket used by the usage chart.
// Bucket is always returned in UTC so clients in different time zones render
// the same data without parsing database-specific timestamp strings.
type GatewayUsageTimelinePoint struct {
	Bucket   time.Time `json:"bucket"`
	Requests int64     `json:"requests"`
	Tokens   int64     `json:"tokens"`
	Cost     float64   `json:"cost"`
	Success  int64     `json:"success"`
	Errors   int64     `json:"errors"`
	// CacheHitRate uses successful attempts' real token buckets, excluding
	// virtual cache. Null means no input/cache tokens were reported.
	CacheHitRate *float64 `json:"cache_hit_rate"`
}

// GatewayUsageSourceOption identifies a monitored channel or direct provider
// which appears in the current usage filter scope.
type GatewayUsageSourceOption struct {
	SourceKind string `json:"source_kind"`
	SourceID   uint   `json:"source_id"`
	Name       string `json:"name"`
	Count      int64  `json:"count"`
}

// GatewayUsageSourceGroupOption identifies one upstream channel source group.
// GroupID is nullable for legacy rows which only stored the display name.
type GatewayUsageSourceGroupOption struct {
	SourceKind  string `json:"source_kind"`
	SourceID    uint   `json:"source_id"`
	GroupID     *int64 `json:"group_id,omitempty"`
	GroupName   string `json:"group_name"`
	ChannelName string `json:"channel_name,omitempty"`
	Count       int64  `json:"count"`
}

type GatewayUsageSourceOptions struct {
	Sources      []GatewayUsageSourceOption      `json:"sources"`
	SourceGroups []GatewayUsageSourceGroupOption `json:"source_groups"`
}

// GatewayGroupActiveSource is one currently schedulable source group in a
// gateway group, enriched with recent usage counters.
type GatewayGroupActiveSource struct {
	SourceKind      string `json:"source_kind"`
	SourceID        uint   `json:"source_id"`
	SourceGroupID   *int64 `json:"source_group_id,omitempty"`
	SourceGroupName string `json:"source_group_name,omitempty"`
	ChannelName     string `json:"channel_name,omitempty"`
	// UsageCount is the number of distinct gateway requests in the overview
	// window. RequestCount is retained as the compatibility alias used by older
	// clients.
	UsageCount   int64 `json:"usage_count"`
	RequestCount int64 `json:"request_count"`
	Tokens       int64 `json:"tokens"`
	// CacheHitRate uses only real upstream cache buckets; virtual-cache credits
	// are intentionally excluded, matching cache-health scheduling metrics.
	CacheHitRate          float64    `json:"cache_hit_rate"`
	LastUsedAt            *time.Time `json:"last_used_at,omitempty"`
	AccountRateMultiplier float64    `json:"account_rate_multiplier"`
	Active                bool       `json:"active"`
}

type GatewayGroupUsageOverview struct {
	GroupID            uint                       `json:"group_id"`
	ActiveSourceGroups []GatewayGroupActiveSource `json:"active_source_groups"`
	Totals             *GatewayUsageStats         `json:"totals"`
}

type GatewayEndpointStat struct {
	Endpoint string `json:"endpoint"`
	Requests int64  `json:"requests"`
}

// applyFilters 应用用量查询过滤。
func (r *GatewayUsageLogs) applyFilters(db *gorm.DB, q GatewayUsageQuery) *gorm.DB {
	if q.GatewayGroupID > 0 {
		db = db.Where("gateway_group_id = ?", q.GatewayGroupID)
	}
	if q.GatewayKeyID > 0 {
		db = db.Where("gateway_key_id = ?", q.GatewayKeyID)
	}
	if q.ChannelID > 0 {
		db = db.Where("channel_id = ?", q.ChannelID)
	}
	if q.GatewayProviderID > 0 {
		db = db.Where("gateway_provider_id = ?", q.GatewayProviderID)
	}
	if q.SourceGroupID != nil && *q.SourceGroupID > 0 {
		db = db.Where("source_group_id = ?", *q.SourceGroupID)
	}
	if name := strings.TrimSpace(q.SourceGroupName); name != "" {
		db = db.Where("source_group_name = ?", name)
	}
	if m := strings.TrimSpace(q.Model); m != "" {
		// 下拉精确匹配请求模型 / 上游模型（兼容历史模糊：含 * 或 % 时走 LIKE）
		if strings.ContainsAny(m, "*%") {
			like := strings.ReplaceAll(m, "*", "%")
			if !strings.Contains(like, "%") {
				like = "%" + like + "%"
			}
			db = db.Where("requested_model LIKE ? OR upstream_model LIKE ?", like, like)
		} else {
			db = db.Where("requested_model = ? OR upstream_model = ?", m, m)
		}
	}
	if rid := strings.TrimSpace(q.RequestID); rid != "" {
		db = db.Where("request_id LIKE ?", "%"+rid+"%")
	}
	if q.RequestType != nil {
		db = db.Where("request_type = ?", *q.RequestType)
	}
	mode := strings.ToLower(strings.TrimSpace(q.ResultMode))
	switch mode {
	case "model_mismatch":
		db = db.Where("upstream_model_mismatch = ? OR upstream_model_conflict = ?", true, true)
	case "success":
		// 纯成功：不含客户端断开（新逻辑 success=true + error_type=client）
		db = db.Where(
			"success = ? AND (error_type IS NULL OR error_type = '' OR error_type != ?)",
			true, "client",
		)
	case "fail", "false", "error":
		// 真失败：不含客户端断开（旧数据可能 success=false + client）
		db = db.Where(
			"success = ? AND (error_type IS NULL OR error_type = '' OR error_type != ?)",
			false, "client",
		)
	case "client", "client_disconnect", "disconnect":
		// 流式 commit 后客户端主动断开（新旧 success 取值都覆盖）
		db = db.Where("error_type = ?", "client")
	case "multi", "retry", "failover", "chain":
		// 含重试/顺延：返回整条链路的所有 attempt 行，便于前端「查看全部 N 次尝试」
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
				HAVING COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover','recovery') THEN 1 ELSE 0 END) > 0
			)`,
		)
	case "multi_success", "failover_success", "chain_success":
		// 最终成功且链路有多次尝试（展示上即「成功 2/2 · 顺延」一类）
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
				HAVING (COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover','recovery') THEN 1 ELSE 0 END) > 0)
				AND SUM(CASE WHEN success THEN 1 ELSE 0 END) > 0
			)`,
		)
	case "multi_fail", "chain_fail":
		db = db.Where(
			`request_id != '' AND request_id IN (
				SELECT request_id FROM gateway_usage_logs
				WHERE request_id != '' AND request_id IS NOT NULL
				GROUP BY request_id
					HAVING (COUNT(*) > 1 OR MAX(attempt) > 1
					OR SUM(CASE WHEN attempt_kind IN ('retry','failover','recovery') THEN 1 ELSE 0 END) > 0)
					AND SUM(CASE WHEN success THEN 1 ELSE 0 END) = 0
			)`,
		)
	default:
		// all 或空：兼容旧 SuccessOnly
		if q.SuccessOnly != nil {
			db = db.Where("success = ?", *q.SuccessOnly)
		}
	}
	// 时间过滤：SQLite 存的是带时区的文本（如 "2026-07-14 18:40:18+08:00"），
	// 若直接与 RFC3339（含 T 的 ISO）字符串比较会得到 0 行（"近1小时"失效）。
	// 统一用 unix 秒比较。注意：strftime('%s', …) 返回 TEXT，
	// 与整数绑定参数比较在 SQLite 下会得到 0 行，必须 CAST 成 INTEGER。
	if q.From != nil {
		if isSQLite(db) {
			db = db.Where("CAST(strftime('%s', created_at) AS INTEGER) >= ?", q.From.Unix())
		} else {
			db = db.Where("created_at >= ?", *q.From)
		}
	}
	if q.To != nil {
		if isSQLite(db) {
			db = db.Where("CAST(strftime('%s', created_at) AS INTEGER) <= ?", q.To.Unix())
		} else {
			db = db.Where("created_at <= ?", *q.To)
		}
	}
	return db
}

func isSQLite(db *gorm.DB) bool {
	if db == nil || db.Dialector == nil {
		return false
	}
	return strings.EqualFold(db.Dialector.Name(), "sqlite")
}

// List 分页列表。
func (r *GatewayUsageLogs) List(q GatewayUsageQuery) (*GatewayUsagePage, error) {
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 200 {
		q.PageSize = 200
	}
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	var total int64
	if err := db.Count(&total).Error; err != nil {
		return nil, err
	}
	var sum float64
	if q.IncludeSum {
		_ = db.Session(&gorm.Session{}).Select("COALESCE(SUM(actual_cost),0)").Scan(&sum).Error
	}

	var rows []GatewayUsageLog
	offset := (q.Page - 1) * q.PageSize
	if err := db.Order("id DESC").Offset(offset).Limit(q.PageSize).Find(&rows).Error; err != nil {
		return nil, err
	}
	items, err := r.enrichUsageItems(rows)
	if err != nil {
		return nil, err
	}
	pages := int(total) / q.PageSize
	if int(total)%q.PageSize != 0 {
		pages++
	}
	return &GatewayUsagePage{
		Items:    items,
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
		Pages:    pages,
		SumCost:  sum,
	}, nil
}

// enrichUsageItems 补全用量展示字段。
func (r *GatewayUsageLogs) enrichUsageItems(rows []GatewayUsageLog) ([]GatewayUsageLogItem, error) {
	if len(rows) == 0 {
		return []GatewayUsageLogItem{}, nil
	}
	keyIDs := map[uint]struct{}{}
	groupIDs := map[uint]struct{}{}
	channelIDs := map[uint]struct{}{}
	providerIDs := map[uint]struct{}{}
	routeIDs := map[uint]struct{}{}
	for _, row := range rows {
		if row.GatewayKeyID > 0 {
			keyIDs[row.GatewayKeyID] = struct{}{}
		}
		if row.GatewayGroupID > 0 {
			groupIDs[row.GatewayGroupID] = struct{}{}
		}
		if row.ChannelID > 0 {
			channelIDs[row.ChannelID] = struct{}{}
		}
		if row.GatewayProviderID > 0 {
			providerIDs[row.GatewayProviderID] = struct{}{}
		}
		if row.RouteID > 0 {
			routeIDs[row.RouteID] = struct{}{}
		}
	}

	keyNames := map[uint]string{}
	if len(keyIDs) > 0 {
		ids := uintKeys(keyIDs)
		var keys []GatewayKey
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&keys).Error; err != nil {
			return nil, err
		}
		for _, k := range keys {
			keyNames[k.ID] = k.Name
		}
	}
	groupNames := map[uint]string{}
	if len(groupIDs) > 0 {
		ids := uintKeys(groupIDs)
		var groups []GatewayGroup
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&groups).Error; err != nil {
			return nil, err
		}
		for _, g := range groups {
			groupNames[g.ID] = g.Name
		}
	}
	channelNames := map[uint]string{}
	if len(channelIDs) > 0 {
		ids := uintKeys(channelIDs)
		var channels []Channel
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&channels).Error; err != nil {
			return nil, err
		}
		for _, ch := range channels {
			channelNames[ch.ID] = ch.Name
		}
	}
	providerNames := map[uint]string{}
	if len(providerIDs) > 0 {
		ids := uintKeys(providerIDs)
		var providers []GatewayProvider
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&providers).Error; err != nil {
			return nil, err
		}
		for _, p := range providers {
			providerNames[p.ID] = p.Name
		}
	}
	// 仅对「快照为空 / 仅 id 占位」的旧日志按 route_id 回填
	needRouteLookup := false
	for _, row := range rows {
		sg := strings.TrimSpace(row.SourceGroupName)
		if strings.TrimSpace(row.SourceAPIKeyName) == "" ||
			sg == "" || isUsageSourceGroupIDPlaceholder(sg) ||
			(sg == "" && row.SourceGroupID == nil) {
			if row.RouteID > 0 {
				needRouteLookup = true
				break
			}
		}
	}
	routeMeta := map[uint]struct {
		SourceGroupName  string
		SourceGroupID    *int64
		SourceAPIKeyName string
		SourceAPIKeyID   int64
	}{}
	if needRouteLookup && len(routeIDs) > 0 {
		ids := uintKeys(routeIDs)
		var routes []GatewayRoute
		if err := r.db.Select(
			"id", "source_group_name", "source_group_id", "source_api_key_name", "source_api_key_id",
		).Where("id IN ?", ids).Find(&routes).Error; err != nil {
			return nil, err
		}
		for _, rt := range routes {
			sg := strings.TrimSpace(rt.SourceGroupName)
			// 路由上已是真实名则原样用；空名才回退 id:N
			if sg == "" && rt.SourceGroupID != nil {
				sg = fmt.Sprintf("id:%d", *rt.SourceGroupID)
			}
			routeMeta[rt.ID] = struct {
				SourceGroupName  string
				SourceGroupID    *int64
				SourceAPIKeyName string
				SourceAPIKeyID   int64
			}{
				SourceGroupName:  sg,
				SourceGroupID:    rt.SourceGroupID,
				SourceAPIKeyName: strings.TrimSpace(rt.SourceAPIKeyName),
				SourceAPIKeyID:   rt.SourceAPIKeyID,
			}
		}
	}

	out := make([]GatewayUsageLogItem, 0, len(rows))
	for _, row := range rows {
		// 规范化快照展示：有 id 无 name 时补 "id:N"
		if strings.TrimSpace(row.SourceGroupName) == "" && row.SourceGroupID != nil {
			row.SourceGroupName = fmt.Sprintf("id:%d", *row.SourceGroupID)
		}
		// 旧日志：无快照 / 仅 id 占位时，从仍存活的 route 回填真实分组名
		if m, ok := routeMeta[row.RouteID]; ok {
			if strings.TrimSpace(row.SourceAPIKeyName) == "" && m.SourceAPIKeyName != "" {
				row.SourceAPIKeyName = m.SourceAPIKeyName
			}
			if row.SourceAPIKeyID == 0 && m.SourceAPIKeyID != 0 {
				row.SourceAPIKeyID = m.SourceAPIKeyID
			}
			routeName := strings.TrimSpace(m.SourceGroupName)
			rowName := strings.TrimSpace(row.SourceGroupName)
			if routeName != "" && !isUsageSourceGroupIDPlaceholder(routeName) {
				if rowName == "" || isUsageSourceGroupIDPlaceholder(rowName) {
					row.SourceGroupName = routeName
				}
			} else if rowName == "" && routeName != "" {
				row.SourceGroupName = routeName
			}
			if row.SourceGroupID == nil && m.SourceGroupID != nil {
				row.SourceGroupID = m.SourceGroupID
			}
		}
		if strings.TrimSpace(row.ProviderName) == "" && row.GatewayProviderID > 0 {
			row.ProviderName = providerNames[row.GatewayProviderID]
		}
		// 直连渠道：无监控渠道名时用 provider 名填 channel_name，便于旧 UI 展示
		chName := channelNames[row.ChannelID]
		if chName == "" && row.ProviderName != "" {
			chName = row.ProviderName
		}
		out = append(out, GatewayUsageLogItem{
			GatewayUsageLog:  row,
			GatewayKeyName:   keyNames[row.GatewayKeyID],
			GatewayGroupName: groupNames[row.GatewayGroupID],
			ChannelName:      chName,
		})
	}
	return out, nil
}

func uintKeys(m map[uint]struct{}) []uint {
	ids := make([]uint, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	return ids
}

// isUsageSourceGroupIDPlaceholder 识别 usage 快照里「id:31」这类无真实分组名的占位。
func isUsageSourceGroupIDPlaceholder(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(s, " ", ""))
	lower = strings.ReplaceAll(lower, "：", ":")
	if strings.HasPrefix(lower, "id:") {
		rest := strings.TrimPrefix(lower, "id:")
		return rest != "" && isAllASCIIDigits(rest)
	}
	if strings.HasPrefix(lower, "源id:") {
		rest := strings.TrimPrefix(lower, "源id:")
		return rest != "" && isAllASCIIDigits(rest)
	}
	return false
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Stats 用量聚合统计。
func (r *GatewayUsageLogs) Stats(q GatewayUsageQuery) (*GatewayUsageStats, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	key := gatewayStatsCacheKey(q)
	r.statsMu.Lock()
	if r.statsCache == nil {
		r.statsCache = make(map[gatewayStatsQueryKey]gatewayStatsCacheEntry)
	}
	if ent, ok := r.statsCache[key]; ok && time.Since(ent.at) < gatewayStatsCacheTTL {
		lastWriteUnixNano := r.statsLastWrite.Load()
		changedSinceCache := lastWriteUnixNano > 0 && ent.at.UnixNano() < lastWriteUnixNano
		// A write starts a refresh interval. Serve the previous aggregate for
		// at most one interval, then let single-flight rebuild it once.
		if !changedSinceCache || time.Since(ent.at) < gatewayStatsRefreshInterval {
			value := cloneGatewayUsageStats(ent.value)
			r.statsMu.Unlock()
			return value, nil
		}
	}
	if r.statsInFlight == nil {
		r.statsInFlight = make(map[gatewayStatsQueryKey]*gatewayStatsCall)
	}
	if call, ok := r.statsInFlight[key]; ok {
		r.statsMu.Unlock()
		<-call.done
		return cloneGatewayUsageStats(call.value), call.err
	}
	queryStartedAt := time.Now()
	queryEpoch := r.statsEpoch
	call := &gatewayStatsCall{done: make(chan struct{})}
	r.statsInFlight[key] = call
	r.statsMu.Unlock()

	value, err := func() (*GatewayUsageStats, error) {
		r.statsQueryMu.Lock()
		defer r.statsQueryMu.Unlock()
		return r.statsUncached(q)
	}()
	r.statsMu.Lock()
	call.value = value
	call.err = err
	if err == nil && queryEpoch == r.statsEpoch {
		// Anchor freshness to the query start. If rows were appended while the
		// aggregate was running, the cache must become eligible for refresh
		// after the short coalescing window rather than receiving a new full TTL
		// from the query completion time.
		if len(r.statsCache) >= gatewayStatsCacheMaxEntries {
			var oldestKey gatewayStatsQueryKey
			var oldestAt time.Time
			for candidate, entry := range r.statsCache {
				if oldestAt.IsZero() || entry.at.Before(oldestAt) {
					oldestKey, oldestAt = candidate, entry.at
				}
			}
			if !oldestAt.IsZero() {
				delete(r.statsCache, oldestKey)
			}
		}
		r.statsCache[key] = gatewayStatsCacheEntry{at: queryStartedAt, value: value}
	}
	delete(r.statsInFlight, key)
	close(call.done)
	r.statsMu.Unlock()
	return cloneGatewayUsageStats(value), err
}

// markStatsChanged is intentionally lock-free because every upstream attempt
// writes a usage row. Stats anchors cached results to their query start and
// compares that timestamp with this marker, so a concurrent write makes the
// result refreshable after the short coalescing window without putting the
// request hot path behind the aggregate cache mutex.
func (r *GatewayUsageLogs) markStatsChanged() {
	if r == nil {
		return
	}
	r.statsLastWrite.Store(time.Now().UnixNano())
}

func (r *GatewayUsageLogs) statsUncached(q GatewayUsageQuery) (*GatewayUsageStats, error) {
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	type aggRow struct {
		TotalRequests             int64
		AttemptCount              int64
		WinnerCount               int64
		SuccessCount              int64
		ErrorCount                int64
		TotalInputTokens          int64
		TotalOutputTokens         int64
		TotalCacheCreationTokens  int64
		TotalCacheReadTokens      int64
		CacheHealthInputTokens    int64
		CacheHealthReadTokens     int64
		CacheHealthCreationTokens int64
		TotalCost                 float64
		TotalActualCost           float64
		TotalUpstreamCost         float64
		WinnerCost                float64
		VirtualCacheSubsidyCost   float64
		ExtraAttemptCost          float64
		AvgDurationMS             float64
	}
	var row aggRow
	if err := db.Session(&gorm.Session{}).Select(`
		COUNT(DISTINCT request_id) as total_requests,
		COUNT(*) as attempt_count,
		COUNT(DISTINCT CASE WHEN winner THEN request_id END) as winner_count,
		COUNT(DISTINCT CASE WHEN winner THEN request_id END) as success_count,
		COUNT(DISTINCT request_id) - COUNT(DISTINCT CASE WHEN winner THEN request_id END) as error_count,
		COALESCE(SUM(input_tokens - virtual_cache_read_tokens),0) as total_input_tokens,
		COALESCE(SUM(output_tokens),0) as total_output_tokens,
		COALESCE(SUM(cache_creation_tokens),0) as total_cache_creation_tokens,
		COALESCE(SUM(cache_read_tokens + virtual_cache_read_tokens),0) as total_cache_read_tokens,
		COALESCE(SUM(CASE WHEN success THEN input_tokens ELSE 0 END),0) as cache_health_input_tokens,
		COALESCE(SUM(CASE WHEN success THEN cache_read_tokens ELSE 0 END),0) as cache_health_read_tokens,
		COALESCE(SUM(CASE WHEN success THEN cache_creation_tokens ELSE 0 END),0) as cache_health_creation_tokens,
		COALESCE(SUM(total_cost),0) as total_cost,
		COALESCE(SUM(actual_cost),0) as total_actual_cost,
		COALESCE(SUM(actual_cost),0) as total_upstream_cost,
		COALESCE(SUM(CASE WHEN winner THEN
			CASE WHEN COALESCE(attempt_status, '') <> '' OR billed_cost > 0 OR virtual_cache_read_tokens > 0 OR actual_cost = 0
				THEN billed_cost ELSE actual_cost END
			ELSE 0 END),0) as winner_cost,
		COALESCE(SUM(CASE WHEN winner AND virtual_cache_read_tokens > 0 AND actual_cost > billed_cost
			THEN actual_cost - billed_cost ELSE 0 END),0) as virtual_cache_subsidy_cost,
		COALESCE(SUM(estimated_extra_cost),0) +
			COALESCE(SUM(CASE WHEN winner AND virtual_cache_read_tokens > 0 AND actual_cost > billed_cost
				THEN actual_cost - billed_cost ELSE 0 END),0) as extra_attempt_cost,
		COALESCE(AVG(duration_ms),0) as avg_duration_ms
	`).Scan(&row).Error; err != nil {
		return nil, err
	}
	var endpoints []GatewayEndpointStat
	if q.IncludeEndpoints {
		_ = r.applyFilters(r.db.Model(&GatewayUsageLog{}), q).
			Select("inbound_endpoint as endpoint, COUNT(DISTINCT request_id) as requests").
			Where("inbound_endpoint <> ''").
			Group("inbound_endpoint").
			Order("requests DESC").
			Limit(20).
			Scan(&endpoints).Error
	}

	totalTokens := row.TotalInputTokens + row.TotalOutputTokens + row.TotalCacheCreationTokens + row.TotalCacheReadTokens
	cacheHitRate := cacheHitRatePercent(row.CacheHealthInputTokens, row.CacheHealthReadTokens, row.CacheHealthCreationTokens)
	rpm, tpm := r.performanceRPMAndTPM(q)
	return &GatewayUsageStats{
		TotalRequests:             row.TotalRequests,
		AttemptCount:              row.AttemptCount,
		WinnerCount:               row.WinnerCount,
		SuccessCount:              row.SuccessCount,
		ErrorCount:                row.ErrorCount,
		TotalInputTokens:          row.TotalInputTokens,
		TotalOutputTokens:         row.TotalOutputTokens,
		TotalCacheCreationTokens:  row.TotalCacheCreationTokens,
		TotalCacheReadTokens:      row.TotalCacheReadTokens,
		CacheHitRate:              cacheHitRate,
		CacheHealthInputTokens:    row.CacheHealthInputTokens,
		CacheHealthReadTokens:     row.CacheHealthReadTokens,
		CacheHealthCreationTokens: row.CacheHealthCreationTokens,
		TotalTokens:               totalTokens,
		TotalCost:                 row.TotalCost,
		TotalActualCost:           row.TotalActualCost,
		TotalUpstreamCost:         row.TotalUpstreamCost,
		WinnerCost:                row.WinnerCost,
		VirtualCacheSubsidyCost:   row.VirtualCacheSubsidyCost,
		ExtraAttemptCost:          row.ExtraAttemptCost,
		AverageDurationMS:         row.AvgDurationMS,
		RPM:                       rpm,
		TPM:                       tpm,
		Endpoints:                 endpoints,
	}, nil
}

// ListModels 聚合使用记录中的 requested_model，供筛选下拉。
// 沿用组/密钥/时间筛选；忽略 model / result / request_id（避免自过滤）。
func gatewayStatsCacheKey(q GatewayUsageQuery) gatewayStatsQueryKey {
	key := gatewayStatsQueryKey{
		gatewayGroupID:   q.GatewayGroupID,
		gatewayKeyID:     q.GatewayKeyID,
		channelID:        q.ChannelID,
		providerID:       q.GatewayProviderID,
		sourceGroupName:  strings.TrimSpace(q.SourceGroupName),
		includeEndpoints: q.IncludeEndpoints,
		model:            strings.TrimSpace(q.Model),
		requestID:        strings.TrimSpace(q.RequestID),
		resultMode:       strings.ToLower(strings.TrimSpace(q.ResultMode)),
	}
	if q.SourceGroupID != nil {
		key.sourceGroupIDSet = true
		key.sourceGroupID = *q.SourceGroupID
	}
	if q.From != nil {
		key.fromSet = true
		key.fromUnixNano = q.From.UnixNano()
	}
	if q.To != nil {
		key.toSet = true
		key.toUnixNano = q.To.UnixNano()
	}
	if q.SuccessOnly != nil {
		key.successSet = true
		key.successOnly = *q.SuccessOnly
	}
	if q.RequestType != nil {
		key.requestTypeSet = true
		key.requestType = *q.RequestType
	}
	return key
}

func cloneGatewayUsageStats(value *GatewayUsageStats) *GatewayUsageStats {
	if value == nil {
		return nil
	}
	clone := *value
	if value.Endpoints != nil {
		clone.Endpoints = append([]GatewayEndpointStat(nil), value.Endpoints...)
	}
	return &clone
}

func (r *GatewayUsageLogs) ListModels(q GatewayUsageQuery) ([]GatewayUsageModelOption, error) {
	q.Model = ""
	q.RequestID = ""
	q.ResultMode = ""
	q.SuccessOnly = nil
	q.RequestType = nil

	type row struct {
		Model string
		Count int64
	}
	var rows []row
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	if err := db.Session(&gorm.Session{}).
		Select("requested_model as model, COUNT(*) as count").
		Where("requested_model IS NOT NULL AND requested_model != ''").
		Group("requested_model").
		Order("count DESC, requested_model ASC").
		Limit(500).
		Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]GatewayUsageModelOption, 0, len(rows))
	for _, row := range rows {
		m := strings.TrimSpace(row.Model)
		if m == "" {
			continue
		}
		out = append(out, GatewayUsageModelOption{Model: m, Count: row.Count})
	}
	return out, nil
}

// ListSourceOptions returns upstream channels and source groups visible under
// the supplied base filters. Source selectors themselves are ignored so a
// selected option does not disappear from its own dropdown.
func (r *GatewayUsageLogs) ListSourceOptions(q GatewayUsageQuery) (*GatewayUsageSourceOptions, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	q.ChannelID = 0
	q.GatewayProviderID = 0
	q.SourceGroupID = nil
	q.SourceGroupName = ""
	q.Model = ""
	q.RequestID = ""
	q.ResultMode = ""
	q.SuccessOnly = nil
	q.RequestType = nil
	base := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	type countRow struct {
		ID    uint
		Count int64
	}
	var channels, providers []countRow
	if err := base.Session(&gorm.Session{}).
		Select("channel_id as id, COUNT(DISTINCT request_id) as count").
		Where("channel_id > 0").Group("channel_id").Order("count DESC").Scan(&channels).Error; err != nil {
		return nil, err
	}
	if err := base.Session(&gorm.Session{}).
		Select("gateway_provider_id as id, COUNT(DISTINCT request_id) as count").
		Where("gateway_provider_id > 0").Group("gateway_provider_id").Order("count DESC").Scan(&providers).Error; err != nil {
		return nil, err
	}
	channelNames := map[uint]string{}
	if len(channels) > 0 {
		ids := make([]uint, 0, len(channels))
		for _, row := range channels {
			ids = append(ids, row.ID)
		}
		var items []Channel
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&items).Error; err != nil {
			return nil, err
		}
		for _, item := range items {
			channelNames[item.ID] = item.Name
		}
	}
	providerNames := map[uint]string{}
	if len(providers) > 0 {
		ids := make([]uint, 0, len(providers))
		for _, row := range providers {
			ids = append(ids, row.ID)
		}
		var items []GatewayProvider
		if err := r.db.Select("id", "name").Where("id IN ?", ids).Find(&items).Error; err != nil {
			return nil, err
		}
		for _, item := range items {
			providerNames[item.ID] = item.Name
		}
	}
	out := &GatewayUsageSourceOptions{
		Sources:      make([]GatewayUsageSourceOption, 0, len(channels)+len(providers)),
		SourceGroups: []GatewayUsageSourceGroupOption{},
	}
	for _, row := range channels {
		name := channelNames[row.ID]
		if strings.TrimSpace(name) == "" {
			name = fmt.Sprintf("渠道 #%d", row.ID)
		}
		out.Sources = append(out.Sources, GatewayUsageSourceOption{SourceKind: GatewayRouteSourceMonitor, SourceID: row.ID, Name: name, Count: row.Count})
	}
	for _, row := range providers {
		name := providerNames[row.ID]
		if strings.TrimSpace(name) == "" {
			name = fmt.Sprintf("直连 #%d", row.ID)
		}
		out.Sources = append(out.Sources, GatewayUsageSourceOption{SourceKind: GatewayRouteSourceProvider, SourceID: row.ID, Name: name, Count: row.Count})
	}

	type groupRow struct {
		ChannelID       uint   `gorm:"column:channel_id"`
		ProviderID      uint   `gorm:"column:gateway_provider_id"`
		GroupID         *int64 `gorm:"column:source_group_id"`
		LegacyGroupName string `gorm:"column:legacy_group_name"`
		Count           int64  `gorm:"column:count"`
		LatestID        uint   `gorm:"column:latest_id"`
	}
	var groups []groupRow
	// A stable source_group_id identifies the same upstream group across display
	// name changes. Legacy rows without an ID still use their snapshotted name.
	legacyNameExpr := "CASE WHEN source_group_id IS NOT NULL AND source_group_id > 0 THEN '' ELSE source_group_name END"
	if err := base.Session(&gorm.Session{}).
		Select(fmt.Sprintf("channel_id, gateway_provider_id, source_group_id, %s as legacy_group_name, COUNT(DISTINCT request_id) as count, MAX(id) as latest_id", legacyNameExpr)).
		Where("(source_group_id IS NOT NULL AND source_group_id > 0) OR TRIM(source_group_name) <> ''").
		Group("channel_id, gateway_provider_id, source_group_id, " + legacyNameExpr).
		Order("count DESC, latest_id DESC").Limit(1000).Scan(&groups).Error; err != nil {
		return nil, err
	}
	latestIDs := make([]uint, 0, len(groups))
	for _, row := range groups {
		if row.GroupID != nil && *row.GroupID > 0 && row.LatestID > 0 {
			latestIDs = append(latestIDs, row.LatestID)
		}
	}
	latestGroupNames := map[uint]string{}
	if len(latestIDs) > 0 {
		var snapshots []GatewayUsageLog
		if err := r.db.Select("id", "source_group_name").Where("id IN ?", latestIDs).Find(&snapshots).Error; err != nil {
			return nil, err
		}
		for _, snapshot := range snapshots {
			latestGroupNames[snapshot.ID] = strings.TrimSpace(snapshot.SourceGroupName)
		}
	}
	for _, row := range groups {
		kind := GatewayRouteSourceMonitor
		sourceID := row.ChannelID
		name := channelNames[row.ChannelID]
		if row.ProviderID > 0 {
			kind, sourceID, name = GatewayRouteSourceProvider, row.ProviderID, providerNames[row.ProviderID]
		}
		if name == "" {
			if kind == GatewayRouteSourceProvider {
				name = fmt.Sprintf("直连 #%d", sourceID)
			} else {
				name = fmt.Sprintf("渠道 #%d", sourceID)
			}
		}
		groupID := row.GroupID
		if groupID != nil && *groupID <= 0 {
			groupID = nil
		}
		groupName := strings.TrimSpace(row.LegacyGroupName)
		if groupID != nil {
			groupName = latestGroupNames[row.LatestID]
		}
		if groupName == "" && groupID != nil {
			groupName = fmt.Sprintf("源分组 #%d", *groupID)
		}
		if groupName == "" {
			groupName = "未命名源分组"
		}
		out.SourceGroups = append(out.SourceGroups, GatewayUsageSourceGroupOption{
			SourceKind: kind, SourceID: sourceID, GroupID: groupID,
			GroupName: groupName, ChannelName: name, Count: row.Count,
		})
	}
	return out, nil
}

// Timeline aggregates the same filtered usage rows used by the table/stats.
// The bucket size is selected from the requested time window and capped to a
// manageable number of points for the admin dashboard.
func (r *GatewayUsageLogs) Timeline(q GatewayUsageQuery) ([]GatewayUsageTimelinePoint, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	now := time.Now()
	if q.To == nil {
		q.To = &now
	}
	if q.From == nil {
		from := now.Add(-24 * time.Hour)
		q.From = &from
	}
	if q.To.Before(*q.From) {
		q.From, q.To = q.To, q.From
	}
	bucketSeconds := usageTimelineBucketSeconds(q.To.Sub(*q.From))
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), q)
	expr := usageTimelineBucketExpression(r.db, bucketSeconds)
	type row struct {
		Bucket             int64
		Requests           int64
		Tokens             int64
		Cost               float64
		Success            int64
		CacheHealthInput   int64
		CacheHealthRead    int64
		CacheHealthCreated int64
	}
	var rows []row
	selectSQL := fmt.Sprintf(`%s as bucket,
		COUNT(DISTINCT request_id) as requests,
		COALESCE(SUM(input_tokens + output_tokens + cache_creation_tokens + cache_read_tokens),0) as tokens,
		COALESCE(SUM(actual_cost),0) as cost,
		COUNT(DISTINCT CASE WHEN winner THEN request_id END) as success,
		COALESCE(SUM(CASE WHEN success THEN input_tokens ELSE 0 END),0) as cache_health_input,
		COALESCE(SUM(CASE WHEN success THEN cache_read_tokens ELSE 0 END),0) as cache_health_read,
		COALESCE(SUM(CASE WHEN success THEN cache_creation_tokens ELSE 0 END),0) as cache_health_created`, expr)
	if err := db.Session(&gorm.Session{}).Select(selectSQL).Group("bucket").Order("bucket ASC").Limit(400).Scan(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]GatewayUsageTimelinePoint, 0, len(rows))
	for _, item := range rows {
		if item.Bucket <= 0 {
			continue
		}
		success := item.Success
		if success > item.Requests {
			success = item.Requests
		}
		var cacheHitRate *float64
		if item.CacheHealthInput+item.CacheHealthRead+item.CacheHealthCreated > 0 {
			rate := cacheHitRatePercent(item.CacheHealthInput, item.CacheHealthRead, item.CacheHealthCreated)
			cacheHitRate = &rate
		}
		out = append(out, GatewayUsageTimelinePoint{
			Bucket: time.Unix(item.Bucket, 0).UTC(), Requests: item.Requests,
			Tokens: item.Tokens, Cost: item.Cost, Success: success,
			Errors: item.Requests - success, CacheHitRate: cacheHitRate,
		})
	}
	return out, nil
}

func usageTimelineBucketSeconds(d time.Duration) int64 {
	switch {
	case d <= time.Hour:
		return 60
	case d <= 6*time.Hour:
		return 5 * 60
	case d <= 48*time.Hour:
		return 60 * 60
	case d <= 14*24*time.Hour:
		return 6 * 60 * 60
	case d <= 120*24*time.Hour:
		return 24 * 60 * 60
	default:
		return 7 * 24 * 60 * 60
	}
}

func usageTimelineBucketExpression(db *gorm.DB, seconds int64) string {
	if seconds < 1 {
		seconds = 3600
	}
	s := fmt.Sprintf("%d", seconds)
	switch strings.ToLower(db.Dialector.Name()) {
	case "mysql":
		return fmt.Sprintf("CAST(FLOOR(UNIX_TIMESTAMP(created_at) / %s) * %s AS SIGNED)", s, s)
	case "postgres":
		return fmt.Sprintf("CAST(FLOOR(EXTRACT(EPOCH FROM created_at) / %s) * %s AS BIGINT)", s, s)
	default: // sqlite
		return fmt.Sprintf("CAST(CAST(strftime('%%s', created_at) AS INTEGER) / %s AS INTEGER) * %s", s, s)
	}
}

func usageCreatedAtUnixExpression(db *gorm.DB) string {
	switch strings.ToLower(db.Dialector.Name()) {
	case "mysql":
		return "CAST(UNIX_TIMESTAMP(created_at) AS SIGNED)"
	case "postgres":
		return "CAST(EXTRACT(EPOCH FROM created_at) AS BIGINT)"
	default:
		return "CAST(strftime('%s', created_at) AS INTEGER)"
	}
}

// GroupOverview combines currently schedulable routes with the last hour
// of usage. Routes which have been removed or disabled are intentionally not
// reported as active even if historical usage rows still exist.
func (r *GatewayUsageLogs) GroupOverview(groupID uint, routes []GatewayRoute) (*GatewayGroupUsageOverview, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("usage storage is unavailable")
	}
	if groupID == 0 {
		return nil, fmt.Errorf("gateway group id is required")
	}
	type sourceAggregate struct {
		RequestCount       int64
		Tokens             int64
		CacheHealthInput   int64
		CacheHealthRead    int64
		CacheHealthCreated int64
		Last               *time.Time
	}
	aggs := map[string]sourceAggregate{}
	keyFor := func(kind string, sourceID uint, groupID *int64, groupName string) string {
		// IDs survive a source-group rename; only legacy snapshots without an ID
		// fall back to the display name.
		if groupID != nil && *groupID > 0 {
			return fmt.Sprintf("%s:%d:id:%d", kind, sourceID, *groupID)
		}
		return fmt.Sprintf("%s:%d:name:%s", kind, sourceID, strings.TrimSpace(groupName))
	}
	active := map[string]GatewayGroupActiveSource{}
	now := time.Now()
	providerEnabled := map[uint]bool{}
	providerIDs := make([]uint, 0)
	providerSeen := map[uint]struct{}{}
	for _, route := range routes {
		if route.NormalizeSourceKind() != GatewayRouteSourceProvider || route.GatewayProviderID == 0 {
			continue
		}
		if _, ok := providerSeen[route.GatewayProviderID]; ok {
			continue
		}
		providerSeen[route.GatewayProviderID] = struct{}{}
		providerIDs = append(providerIDs, route.GatewayProviderID)
	}
	if len(providerIDs) > 0 {
		var enabledProviderIDs []uint
		if err := r.db.Model(&GatewayProvider{}).
			Where("id IN ? AND enabled = ?", providerIDs, true).
			Pluck("id", &enabledProviderIDs).Error; err != nil {
			return nil, err
		}
		for _, providerID := range enabledProviderIDs {
			providerEnabled[providerID] = true
		}
	}
	for _, route := range routes {
		kind := route.NormalizeSourceKind()
		sourceID := route.SourceChannelID
		if kind == GatewayRouteSourceProvider {
			sourceID = route.GatewayProviderID
			if !providerEnabled[sourceID] {
				continue
			}
		}
		if sourceID == 0 || !route.Enabled || route.RateLimitAutoDisabled {
			continue
		}
		if route.TempUnschedulableUntil != nil && route.TempUnschedulableUntil.After(now) {
			continue
		}
		if route.CacheHealthBlacklistedUntil != nil && route.CacheHealthBlacklistedUntil.After(now) {
			continue
		}
		name := strings.TrimSpace(route.SourceGroupName)
		key := keyFor(kind, sourceID, route.SourceGroupID, name)
		if _, ok := active[key]; !ok {
			active[key] = GatewayGroupActiveSource{SourceKind: kind, SourceID: sourceID, SourceGroupID: route.SourceGroupID, SourceGroupName: name, AccountRateMultiplier: route.BillingRateMultiplier, Active: true}
		}
	}
	from := now.Add(-time.Hour)
	type overviewRow struct {
		ChannelID          uint   `gorm:"column:channel_id"`
		ProviderID         uint   `gorm:"column:gateway_provider_id"`
		GroupID            *int64 `gorm:"column:source_group_id"`
		GroupName          string `gorm:"column:source_group_name"`
		RequestCount       int64  `gorm:"column:request_count"`
		Tokens             int64  `gorm:"column:tokens"`
		CacheHealthInput   int64  `gorm:"column:cache_health_input"`
		CacheHealthRead    int64  `gorm:"column:cache_health_read"`
		CacheHealthCreated int64  `gorm:"column:cache_health_created"`
		LastUsedUnix       int64  `gorm:"column:last_used_unix"`
	}
	var rows []overviewRow
	lastUsedExpr := usageCreatedAtUnixExpression(r.db)
	legacyGroupNameExpr := "CASE WHEN source_group_id IS NOT NULL AND source_group_id > 0 THEN '' ELSE source_group_name END"
	if err := r.applyFilters(r.db.Model(&GatewayUsageLog{}), GatewayUsageQuery{GatewayGroupID: groupID, From: &from, To: &now}).
		Select(fmt.Sprintf("channel_id, gateway_provider_id, source_group_id, %s as source_group_name, COUNT(DISTINCT request_id) as request_count, COALESCE(SUM(input_tokens + output_tokens + cache_creation_tokens + cache_read_tokens),0) as tokens, COALESCE(SUM(CASE WHEN success THEN input_tokens ELSE 0 END),0) as cache_health_input, COALESCE(SUM(CASE WHEN success THEN cache_read_tokens ELSE 0 END),0) as cache_health_read, COALESCE(SUM(CASE WHEN success THEN cache_creation_tokens ELSE 0 END),0) as cache_health_created, MAX(%s) as last_used_unix", legacyGroupNameExpr, lastUsedExpr)).
		Group("channel_id, gateway_provider_id, source_group_id, " + legacyGroupNameExpr).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		kind := GatewayRouteSourceMonitor
		sourceID := row.ChannelID
		if row.ProviderID > 0 {
			kind, sourceID = GatewayRouteSourceProvider, row.ProviderID
		}
		if sourceID == 0 {
			continue
		}
		key := keyFor(kind, sourceID, row.GroupID, row.GroupName)
		var last *time.Time
		if row.LastUsedUnix > 0 {
			t := time.Unix(row.LastUsedUnix, 0).UTC()
			last = &t
		}
		aggs[key] = sourceAggregate{
			RequestCount:       row.RequestCount,
			Tokens:             row.Tokens,
			CacheHealthInput:   row.CacheHealthInput,
			CacheHealthRead:    row.CacheHealthRead,
			CacheHealthCreated: row.CacheHealthCreated,
			Last:               last,
		}
	}
	items := make([]GatewayGroupActiveSource, 0, len(active))
	for key, item := range active {
		if agg, ok := aggs[key]; ok {
			item.UsageCount = agg.RequestCount
			item.RequestCount = agg.RequestCount
			item.Tokens = agg.Tokens
			item.CacheHitRate = cacheHitRatePercent(agg.CacheHealthInput, agg.CacheHealthRead, agg.CacheHealthCreated)
			item.LastUsedAt = agg.Last
		}
		items = append(items, item)
	}
	// Stable order follows source kind/id/group name, making refreshes easy to scan.
	sort.Slice(items, func(i, j int) bool {
		if items[i].SourceKind != items[j].SourceKind {
			return items[i].SourceKind < items[j].SourceKind
		}
		if items[i].SourceID != items[j].SourceID {
			return items[i].SourceID < items[j].SourceID
		}
		return items[i].SourceGroupName < items[j].SourceGroupName
	})
	stats, err := r.Stats(GatewayUsageQuery{GatewayGroupID: groupID, From: &from, To: &now, IncludeEndpoints: false})
	if err != nil {
		return nil, err
	}
	return &GatewayGroupUsageOverview{GroupID: groupID, ActiveSourceGroups: items, Totals: stats}, nil
}

// performanceRPMAndTPM 近 5 分钟平均：RPM = 请求数/5，TPM = (input+output)/5。
// 沿用组/密钥/模型等筛选，但忽略调用方传入的 From/To（实时吞吐与统计窗口无关）。
func (r *GatewayUsageLogs) performanceRPMAndTPM(q GatewayUsageQuery) (rpm, tpm int64) {
	const windowMinutes int64 = 5
	from := time.Now().Add(-time.Duration(windowMinutes) * time.Minute)
	qPerf := q
	qPerf.From = &from
	qPerf.To = nil
	type perfRow struct {
		RequestCount int64
		TokenCount   int64
	}
	var row perfRow
	db := r.applyFilters(r.db.Model(&GatewayUsageLog{}), qPerf)
	if err := db.Session(&gorm.Session{}).Select(`
		COUNT(DISTINCT request_id) as request_count,
		COALESCE(SUM(input_tokens + output_tokens), 0) as token_count
	`).Scan(&row).Error; err != nil {
		return 0, 0
	}
	return row.RequestCount / windowMinutes, row.TokenCount / windowMinutes
}

// ModelPriceOverrides 价格覆盖表。
type ModelPriceOverrides struct {
	db            *gorm.DB
	mu            sync.RWMutex
	cache         map[string]ModelPriceOverride
	cacheLoaded   bool
	cacheLoadedAt time.Time
}

const modelPriceOverrideCacheTTL = 30 * time.Second

// NewModelPriceOverrides 构造模型价目覆盖仓储。
func NewModelPriceOverrides(db *gorm.DB) *ModelPriceOverrides {
	return &ModelPriceOverrides{db: db}
}

// List 分页列表。
func (r *ModelPriceOverrides) List() ([]ModelPriceOverride, error) {
	var list []ModelPriceOverride
	if err := r.db.Order("model_name ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *ModelPriceOverrides) FindByModel(name string) (*ModelPriceOverride, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, gorm.ErrRecordNotFound
	}
	if err := r.ensureCache(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	item, ok := r.cache[name]
	if !ok {
		item, ok = r.cache[strings.ToLower(name)]
	}
	r.mu.RUnlock()
	if !ok {
		return nil, gorm.ErrRecordNotFound
	}
	return &item, nil
}

func (r *ModelPriceOverrides) ensureCache() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cacheLoaded && time.Since(r.cacheLoadedAt) < modelPriceOverrideCacheTTL {
		return nil
	}
	list, err := r.List()
	if err != nil {
		return err
	}
	cache := make(map[string]ModelPriceOverride, len(list)*2)
	for _, item := range list {
		cache[item.ModelName] = item
		cache[strings.ToLower(strings.TrimSpace(item.ModelName))] = item
	}
	r.cache = cache
	r.cacheLoaded = true
	r.cacheLoadedAt = time.Now()
	return nil
}

func (r *ModelPriceOverrides) invalidateCache() {
	r.mu.Lock()
	r.cacheLoaded = false
	r.cache = nil
	r.cacheLoadedAt = time.Time{}
	r.mu.Unlock()
}

// Upsert 按模型名插入或更新价目覆盖。
func (r *ModelPriceOverrides) Upsert(item *ModelPriceOverride) error {
	item.ModelName = strings.TrimSpace(item.ModelName)
	if item.ID == 0 {
		var existing ModelPriceOverride
		if err := r.db.Where("model_name = ?", item.ModelName).First(&existing).Error; err == nil {
			item.ID = existing.ID
			item.CreatedAt = existing.CreatedAt
		}
	}
	err := r.db.Save(item).Error
	if err == nil {
		r.invalidateCache()
	}
	return err
}

// Delete 按主键删除。
func (r *ModelPriceOverrides) Delete(id uint) error {
	err := r.db.Delete(&ModelPriceOverride{}, id).Error
	if err == nil {
		r.invalidateCache()
	}
	return err
}

// ListEnabledMap 返回启用中的价目覆盖 map。
func (r *ModelPriceOverrides) ListEnabledMap() (map[string]ModelPriceOverride, error) {
	list, err := r.List()
	if err != nil {
		return nil, err
	}
	out := make(map[string]ModelPriceOverride, len(list))
	for _, item := range list {
		if !item.Enabled {
			continue
		}
		out[item.ModelName] = item
	}
	return out, nil
}
