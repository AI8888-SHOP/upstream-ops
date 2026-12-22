// 管理面与鉴权相关输入输出 DTO。
package gateway

import (
	"bytes"
	"encoding/json"

	"github.com/bejix/upstream-ops/backend/storage"
)

// optionalInt and optionalFloat64 distinguish an omitted update field from an
// explicit JSON null. Null clears a group override and restores inheritance.
type optionalInt struct {
	Value *int
	Set   bool
}

func (o *optionalInt) UnmarshalJSON(data []byte) error {
	o.Set = true
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		o.Value = nil
		return nil
	}
	var value int
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	o.Value = &value
	return nil
}

type optionalFloat64 struct {
	Value *float64
	Set   bool
}

func (o *optionalFloat64) UnmarshalJSON(data []byte) error {
	o.Set = true
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		o.Value = nil
		return nil
	}
	var value float64
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	o.Value = &value
	return nil
}

// AuthResult 鉴权结果：命中的网关密钥及其所属分组。
type AuthResult struct {
	Key   *storage.GatewayKey
	Group *storage.GatewayGroup
}

// CreateGroupInput 创建网关分组。
type CreateGroupInput struct {
	SchedulingPolicyInput
	CandyCheckPolicyInput
	PersistentCapabilityPolicyInput
	StreamPreconnectPolicyInput
	SellRateMultiplier                    *float64 `json:"sell_rate_multiplier"`
	Name                                  string   `json:"name"`
	Description                           string   `json:"description"`
	RateSortDirection                     string   `json:"rate_sort_direction"`
	RateResortEnabled                     *bool    `json:"rate_resort_enabled"`
	MaxBillingRateMultiplier              *float64 `json:"max_billing_rate_multiplier"`
	LoadBalanceRouteCount                 *int     `json:"load_balance_route_count"`
	ModelMappingJSON                      string   `json:"model_mapping"`
	ModelsJSON                            string   `json:"models_json"`
	ModelsMode                            string   `json:"models_mode"`
	RetryEnabled                          *bool    `json:"retry_enabled"`
	RetryCount                            *int     `json:"retry_count"`
	ResponseValidationRetryCount          *int     `json:"response_validation_retry_count"`
	FailoverEnabled                       *bool    `json:"failover_enabled"`
	FailoverMax                           *int     `json:"failover_max"`
	FailoverOn4xx                         *bool    `json:"failover_on_4xx"`
	CooldownSeconds                       *int     `json:"cooldown_seconds"`
	FirstTokenTimeoutSec                  *int     `json:"first_token_timeout_sec"`
	RequestFirstTokenTimeoutSec           *int     `json:"request_first_token_timeout_sec"`
	RequestMaxAttempts                    *int     `json:"request_max_attempts"`
	FirstTokenTimeoutCooldownEnabled      *bool    `json:"first_token_timeout_cooldown_enabled"`
	HedgeEnabled                          *bool    `json:"hedge_enabled"`
	HedgeDelaySeconds                     *float64 `json:"hedge_delay_seconds"`
	HedgeMaxParallel                      *int     `json:"hedge_max_parallel"`
	HedgeMaxAttempts                      *int     `json:"hedge_max_attempts"`
	HedgeVirtualCacheEnabled              *bool    `json:"hedge_virtual_cache_enabled"`
	VirtualCachePercent                   *int     `json:"virtual_cache_percent"`
	CacheHitRateWindowMinutes             *int     `json:"cache_hit_rate_window_minutes"`
	CacheHitRateThresholdPercent          *float64 `json:"cache_hit_rate_threshold_percent"`
	CacheHitRateBlacklistMinutes          *int     `json:"cache_hit_rate_blacklist_minutes"`
	CacheHitRateMinimumRequests           *int     `json:"cache_hit_rate_minimum_requests"`
	CacheHitRatePriorityEnabled           *bool    `json:"cache_hit_rate_priority_enabled"`
	CacheHitRatePrioritySharePercent      *int     `json:"cache_hit_rate_priority_share_percent"`
	ResponseValidationEnabled             *bool    `json:"response_validation_enabled"`
	ResponseValidationVirtualCacheEnabled *bool    `json:"response_validation_virtual_cache_enabled"`
	ResponseValidationStreamMode          *string  `json:"response_validation_stream_mode"`
	ResponseValidationPrefixBytes         *int     `json:"response_validation_prefix_bytes"`
	ResponseValidationPrefixTimeoutMS     *int     `json:"response_validation_prefix_timeout_ms"`
	// UserAgent 组级统一 UA；路由 mode=group 时使用。
	UserAgent string `json:"user_agent"`
}

// UpdateGroupInput 更新网关分组（指针字段：nil 表示不改）。
type UpdateGroupInput struct {
	SchedulingPolicyInput
	CandyCheckPolicyInput
	PersistentCapabilityPolicyInput
	StreamPreconnectPolicyInput
	SellRateMultiplier                    optionalFloat64 `json:"sell_rate_multiplier"`
	Name                                  *string         `json:"name"`
	Description                           *string         `json:"description"`
	Status                                *string         `json:"status"`
	RateSortDirection                     *string         `json:"rate_sort_direction"`
	RateResortEnabled                     *bool           `json:"rate_resort_enabled"`
	MaxBillingRateMultiplier              *float64        `json:"max_billing_rate_multiplier"`
	LoadBalanceRouteCount                 *int            `json:"load_balance_route_count"`
	ModelMappingJSON                      *string         `json:"model_mapping"`
	ModelsJSON                            *string         `json:"models_json"`
	ModelsMode                            *string         `json:"models_mode"`
	RetryEnabled                          *bool           `json:"retry_enabled"`
	RetryCount                            *int            `json:"retry_count"`
	ResponseValidationRetryCount          *int            `json:"response_validation_retry_count"`
	FailoverEnabled                       *bool           `json:"failover_enabled"`
	FailoverMax                           *int            `json:"failover_max"`
	FailoverOn4xx                         *bool           `json:"failover_on_4xx"`
	CooldownSeconds                       *int            `json:"cooldown_seconds"`
	FirstTokenTimeoutSec                  *int            `json:"first_token_timeout_sec"`
	RequestFirstTokenTimeoutSec           *int            `json:"request_first_token_timeout_sec"`
	RequestMaxAttempts                    *int            `json:"request_max_attempts"`
	FirstTokenTimeoutCooldownEnabled      *bool           `json:"first_token_timeout_cooldown_enabled"`
	HedgeEnabled                          *bool           `json:"hedge_enabled"`
	HedgeDelaySeconds                     *float64        `json:"hedge_delay_seconds"`
	HedgeMaxParallel                      *int            `json:"hedge_max_parallel"`
	HedgeMaxAttempts                      *int            `json:"hedge_max_attempts"`
	HedgeVirtualCacheEnabled              *bool           `json:"hedge_virtual_cache_enabled"`
	VirtualCachePercent                   *int            `json:"virtual_cache_percent"`
	CacheHitRateWindowMinutes             optionalInt     `json:"cache_hit_rate_window_minutes"`
	CacheHitRateThresholdPercent          optionalFloat64 `json:"cache_hit_rate_threshold_percent"`
	CacheHitRateBlacklistMinutes          optionalInt     `json:"cache_hit_rate_blacklist_minutes"`
	CacheHitRateMinimumRequests           optionalInt     `json:"cache_hit_rate_minimum_requests"`
	CacheHitRatePriorityEnabled           *bool           `json:"cache_hit_rate_priority_enabled"`
	CacheHitRatePrioritySharePercent      *int            `json:"cache_hit_rate_priority_share_percent"`
	ResponseValidationEnabled             *bool           `json:"response_validation_enabled"`
	ResponseValidationVirtualCacheEnabled *bool           `json:"response_validation_virtual_cache_enabled"`
	ResponseValidationStreamMode          *string         `json:"response_validation_stream_mode"`
	ResponseValidationPrefixBytes         *int            `json:"response_validation_prefix_bytes"`
	ResponseValidationPrefixTimeoutMS     *int            `json:"response_validation_prefix_timeout_ms"`
	// UserAgent 空串=清除组级 UA。
	UserAgent *string `json:"user_agent"`
}

// CreateKeyInput 创建网关 API Key。
// CloneGroupInput controls the destination name for a complete gateway-group
// clone. An empty name defaults to "<source> (copy)"; conflicts are suffixed
// automatically by the storage transaction.
type CloneGroupInput struct {
	Name string `json:"name"`
}

// CloneGroupKeyResult exposes a newly generated client secret exactly once in
// the clone response. The persisted key itself never serializes its hash or
// encrypted credential fields.
type CloneGroupKeyResult struct {
	Key    storage.GatewayKey `json:"key"`
	Secret string             `json:"secret"`
}

// CloneGroupResult is returned by the clone endpoint. Secrets are only
// available in this response and are not retained in the database.
type CloneGroupResult struct {
	Group *storage.GatewayGroup `json:"group"`
	Keys  []CloneGroupKeyResult `json:"keys"`
}

type CreateKeyInput struct {
	GroupID         uint    `json:"group_id"`
	Name            string  `json:"name"`
	Quota           float64 `json:"quota"`
	IPWhitelistJSON string  `json:"ip_whitelist"`
	IPBlacklistJSON string  `json:"ip_blacklist"`
	CustomKey       string  `json:"custom_key"`
	// KeyLen 自动生成时 sk- 之后的字符长度：16/24/32/48/64（仅 custom_key 为空时生效；默认 48）
	KeyLen int `json:"key_len"`
}

// CreateKeyResult 创建密钥结果；Secret 仅创建时返回一次明文。
type CreateKeyResult struct {
	Key    storage.GatewayKey `json:"key"`
	Secret string             `json:"secret"`
}

// UpdateKeyInput 更新网关 API Key（指针字段：nil 表示不改）。
type UpdateKeyInput struct {
	Name            *string  `json:"name"`
	Status          *string  `json:"status"`
	Quota           *float64 `json:"quota"`
	IPWhitelistJSON *string  `json:"ip_whitelist"`
	IPBlacklistJSON *string  `json:"ip_blacklist"`
	ResetQuotaUsed  *bool    `json:"reset_quota_used"`
}

// CreateProviderInput 创建直连渠道（GatewayProvider）。
type CreateProviderInput struct {
	Name                      string  `json:"name"`
	BaseURL                   string  `json:"base_url"`
	APIKey                    string  `json:"api_key"`
	UpstreamProtocol          string  `json:"upstream_protocol"`
	ModelPolicy               string  `json:"model_policy"`
	AllowedModelsJSON         string  `json:"allowed_models_json"`
	ImageGenerationModelsJSON string  `json:"image_generation_models_json"`
	VideoUpstreamMode         string  `json:"video_upstream_mode"`
	ConcurrencyLimit          int     `json:"concurrency_limit"`
	VirtualCacheEnabled       *bool   `json:"virtual_cache_enabled"`
	VirtualCacheModelsJSON    string  `json:"virtual_cache_models_json"`
	VirtualCachePercent       *int    `json:"virtual_cache_percent"`
	DefaultBillingRate        float64 `json:"default_billing_rate"`
	AuthStyle                 string  `json:"auth_style"`
	Enabled                   *bool   `json:"enabled"`
	ProxyEnabled              *bool   `json:"proxy_enabled"`
	ExtraHeadersJSON          string  `json:"extra_headers"`
	Notes                     string  `json:"notes"`
}

// UpdateProviderInput 更新直连渠道（指针字段：nil 表示不改；APIKey 空或省略=不改）。
type UpdateProviderInput struct {
	Name                      *string  `json:"name"`
	BaseURL                   *string  `json:"base_url"`
	APIKey                    *string  `json:"api_key"`
	UpstreamProtocol          *string  `json:"upstream_protocol"`
	ModelPolicy               *string  `json:"model_policy"`
	AllowedModelsJSON         *string  `json:"allowed_models_json"`
	ImageGenerationModelsJSON *string  `json:"image_generation_models_json"`
	VideoUpstreamMode         *string  `json:"video_upstream_mode"`
	ConcurrencyLimit          *int     `json:"concurrency_limit"`
	VirtualCacheEnabled       *bool    `json:"virtual_cache_enabled"`
	VirtualCacheModelsJSON    *string  `json:"virtual_cache_models_json"`
	VirtualCachePercent       *int     `json:"virtual_cache_percent"`
	DefaultBillingRate        *float64 `json:"default_billing_rate"`
	AuthStyle                 *string  `json:"auth_style"`
	Enabled                   *bool    `json:"enabled"`
	ProxyEnabled              *bool    `json:"proxy_enabled"`
	ExtraHeadersJSON          *string  `json:"extra_headers"`
	Notes                     *string  `json:"notes"`
}

// ProviderModelsPreview 返回直连渠道实时模型与当前选择，不包含任何密钥信息。
type ProviderModelsPreview struct {
	ProviderID    uint     `json:"provider_id"`
	ModelPolicy   string   `json:"model_policy"`
	Available     []string `json:"available"`
	AllowedModels []string `json:"allowed_models"`
}

// RouteInput 保存路由时的单条输入。
type RouteInput struct {
	Priority                    int     `json:"priority"`
	FallbackOnly                bool    `json:"fallback_only"`
	FirstTokenCooldownExempt    bool    `json:"first_token_cooldown_exempt"`
	ID                          uint    `json:"id"`
	SourceKind                  string  `json:"source_kind"`
	SourceChannelID             uint    `json:"source_channel_id"`
	GatewayProviderID           uint    `json:"gateway_provider_id"`
	SourceGroupID               *int64  `json:"source_group_id"`
	SourceGroupName             string  `json:"source_group_name"`
	Weight                      int     `json:"weight"`
	RateConvertMode             string  `json:"rate_convert_mode"`
	RateConvertValue            float64 `json:"rate_convert_value"`
	BillingRateMultiplier       float64 `json:"billing_rate_multiplier"`
	Enabled                     bool    `json:"enabled"`
	RateLimitAutoDisabled       bool    `json:"rate_limit_auto_disabled"`
	RateLimitAutoDisabledReason string  `json:"rate_limit_auto_disabled_reason"`
	ModelMappingJSON            string  `json:"model_mapping"`
	ModelPolicy                 string  `json:"model_policy"`
	AllowedModelsJSON           string  `json:"allowed_models_json"`
	UpstreamProtocol            string  `json:"upstream_protocol"`
	Concurrency                 int     `json:"concurrency"`
	// UserAgentMode: passthrough | group | custom
	UserAgentMode   string `json:"user_agent_mode"`
	UserAgentCustom string `json:"user_agent_custom"`
}

// EnsureKeyRouteResult 单条路由 Ensure 上游密钥的结果。
type EnsureKeyRouteResult struct {
	RouteID      uint   `json:"route_id"`
	SourceKind   string `json:"source_kind"`
	ChannelID    uint   `json:"channel_id,omitempty"`
	ChannelName  string `json:"channel_name,omitempty"`
	ProviderID   uint   `json:"provider_id,omitempty"`
	ProviderName string `json:"provider_name,omitempty"`
	Label        string `json:"label"`
	KeyName      string `json:"key_name,omitempty"`
	OK           bool   `json:"ok"`
	Skipped      bool   `json:"skipped"`
	Error        string `json:"error,omitempty"`
	SkipReason   string `json:"skip_reason,omitempty"`
}

// EnsureKeysResult 组内全部路由 Ensure 密钥的汇总。
type EnsureKeysResult struct {
	Items     []storage.GatewayRoute `json:"items"`
	Routes    []EnsureKeyRouteResult `json:"routes"`
	OKCount   int                    `json:"ok_count"`
	FailCount int                    `json:"fail_count"`
	SkipCount int                    `json:"skip_count"`
}

// ModelSource 模型来源标注（某路由/渠道/源分组）。
type ModelSource struct {
	RouteID         uint   `json:"route_id,omitempty"`
	ChannelID       uint   `json:"channel_id"`
	ChannelName     string `json:"channel_name,omitempty"`
	SourceGroupID   *int64 `json:"source_group_id,omitempty"`
	SourceGroupName string `json:"source_group_name,omitempty"`
}

// ModelListItem 组内模型清单项（sync 来自上游，custom 为手工）。
type ModelListItem struct {
	ID         string        `json:"id"`
	Source     string        `json:"source"` // sync | custom
	ChannelIDs []uint        `json:"channel_ids,omitempty"`
	Sources    []ModelSource `json:"sources,omitempty"`
}

// ModelPreviewItem 模型预览项（尚未落库的合并结果）。
type ModelPreviewItem struct {
	ID         string        `json:"id"`
	ChannelIDs []uint        `json:"channel_ids"`
	Sources    []ModelSource `json:"sources"`
}

// ModelSyncRouteResult 单条路由同步模型结果（失败跳过，不中断整体）。
type ModelSyncRouteResult struct {
	RouteID      uint   `json:"route_id"`
	SourceKind   string `json:"source_kind"`
	ChannelID    uint   `json:"channel_id,omitempty"`
	ChannelName  string `json:"channel_name,omitempty"`
	ProviderID   uint   `json:"provider_id,omitempty"`
	ProviderName string `json:"provider_name,omitempty"`
	Label        string `json:"label"`
	OK           bool   `json:"ok"`
	Skipped      bool   `json:"skipped"`
	ModelCount   int    `json:"model_count"`
	Error        string `json:"error,omitempty"`
	SkipReason   string `json:"skip_reason,omitempty"`
}

// ModelSyncResult 组模型同步结果。
type ModelSyncResult struct {
	Group      *storage.GatewayGroup  `json:"group"`
	ModelCount int                    `json:"model_count"`
	Routes     []ModelSyncRouteResult `json:"routes"`
	OKCount    int                    `json:"ok_count"`
	FailCount  int                    `json:"fail_count"`
	SkipCount  int                    `json:"skip_count"`
}

// routeModelPull 单路由拉模型中间结果（并发拉取后主协程按路由序合并去重）。
type routeModelPull struct {
	rr     ModelSyncRouteResult
	models []string
	src    ModelSource
	merge  bool // true 时把 models/src 并入 byModel
}

// SyncGroupModelsInput 同步组模型时可附带前端本地尚未落库的自定义模型。
type SyncGroupModelsInput struct {
	// CustomModels 与库内 models_json 中 source=custom 的项合并保留。
	CustomModels []ModelListItem `json:"custom_models"`
}

// TestModelInput 模型可用性探测参数。
type TestModelInput struct {
	Model   string `json:"model"`
	RouteID *uint  `json:"route_id"` // 指定则只测该路由；省略则测所有可调度路由
}

// ModelTestResult 单条路由探测结果。
type ModelTestResult struct {
	RouteID           uint   `json:"route_id"`
	SourceKind        string `json:"source_kind,omitempty"`
	ChannelID         uint   `json:"channel_id"`
	ChannelName       string `json:"channel_name"`
	GatewayProviderID uint   `json:"gateway_provider_id,omitempty"`
	SourceGroupID     *int64 `json:"source_group_id,omitempty"`
	SourceGroupName   string `json:"source_group_name,omitempty"`
	Label             string `json:"label"` // 渠道-分组 或 直连渠道名
	RequestedModel    string `json:"requested_model"`
	UpstreamModel     string `json:"upstream_model"`
	UpstreamPath      string `json:"upstream_path,omitempty"`
	OK                bool   `json:"ok"`
	StatusCode        int    `json:"status_code"`
	LatencyMS         int64  `json:"latency_ms"`
	Error             string `json:"error,omitempty"`
}
