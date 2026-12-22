/**
 * API response shapes for UpstreamOps backend.
 * Keep in sync with backend/storage/*.go and backend/api/*.go.
 */

export type ChannelType = "newapi" | "sub2api"

export type CredentialMode = "password" | "token"

export type RechargeMultiplierMode = "divide" | "multiply"

export type NotificationChannelType =
  | "telegram"
  | "webhook"
  | "email"
  | "wecom"
  | "dingtalk"
  | "feishu"
  | "serverchan3"

export type CaptchaProviderType =
  | "capsolver"
  | "2captcha"
  | "anticaptcha"
  | "yescaptcha"

export type MonitorJob = "login" | "balance" | "rates"

export type NotificationEvent =
  | "balance_low"
  | "rate_changed"
  | "rate_structure_changed"
  | "rate_added"
  | "rate_removed"
  | "announcement"
  | "login_failed"
  | "captcha_failed"
  | "monitor_failed"
  | "subscription_daily_remaining_low"
  | "subscription_weekly_remaining_low"
  | "subscription_monthly_remaining_low"
  | "subscription_expiring"
  | "upstream_sync_group_changed"

export interface Channel {
  id: number
  name: string
  type: ChannelType
  site_url: string
  username: string
  sort_order: number
  user_id?: string
  credential_mode: CredentialMode
  login_extra_params: string
  turnstile_enabled: boolean
  ignore_announcements: boolean
  subscription_enabled: boolean
  proxy_enabled: boolean
  captcha_config_id?: number | null
  balance_threshold: number
  recharge_multiplier?: number | null
  recharge_multiplier_mode: RechargeMultiplierMode
  group_multiplier?: number | null
  group_multiplier_mode: RechargeMultiplierMode
  monitor_enabled: boolean
  concurrency_limit: number
  only_created_key_groups_enabled: boolean
  last_balance?: number | null
  last_balance_at?: string | null
  today_cost?: number | null
  total_cost?: number | null
  last_error?: string
  created_at: string
  updated_at: string
}

export interface ChannelPage {
  search?: string
  items: Channel[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface CaptchaConfig {
  id: number
  name: string
  type: CaptchaProviderType
  endpoint?: string
  extra?: string
  enabled: boolean
  proxy_enabled: boolean
  last_balance?: number | null
  balance_unit?: string
  balance_at?: string | null
  balance_error?: string
  created_at: string
  updated_at: string
}

export interface RateSnapshot {
  id: number
  channel_id: number
  remote_group_id?: number | null
  model_name: string
  description?: string
  ratio: number
  completion_ratio: number
  first_seen_at: string
  last_seen_at: string
}

export interface RateChangeLog {
  id: number
  channel_id: number
  model_name: string
  old_ratio: number | null
  new_ratio: number
  old_completion_ratio?: number | null
  new_completion_ratio?: number
  changed_at: string
}

export interface RateChangeLogPage {
  items: RateChangeLog[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface BalanceSnapshot {
  id: number
  channel_id: number
  balance: number
  sampled_at: string
}

export interface NotificationSubscription {
  channel_ids: number[]
  mode: "all" | "groups"
  groups?: string[]
  events?: NotificationEvent[]
}

export interface NotificationChannel {
  id: number
  name: string
  type: NotificationChannelType
  enabled: boolean
  proxy_enabled: boolean
  subscriptions?: string
  created_at: string
  updated_at: string
}

export interface NotificationLog {
  id: number
  channel_id: number
  upstream_channel_id?: number
  channel_name?: string
  channel_type?: string
  event: NotificationEvent
  subject: string
  body: string
  success: boolean
  error_message?: string
  sent_at: string
}

export interface UpstreamAnnouncement {
  id: number
  channel_id: number
  source_key: string
  title?: string
  content: string
  type?: string
  link?: string
  published_at?: string | null
  source_updated_at?: string | null
  first_seen_at: string
}

export interface MonitorLog {
  id: number
  channel_id: number
  job: MonitorJob
  success: boolean
  error_message?: string
  duration_ms: number
  started_at: string
  finished_at: string
}

export interface DashboardLowest {
  channel_id: number
  name: string
  balance: number | null
}

export interface DashboardChannelStat {
  id: number
  name: string
  type: string
  monitor_enabled: boolean
  last_balance?: number | null
  today_cost?: number | null
  total_cost?: number | null
  last_error?: string
}

export interface DashboardSummary {
  total_channels: number
  active_channels: number
  failed_channels: number
  total_balance: number
  today_total_cost: number
  total_cost: number
  lowest_balance: DashboardLowest | null
  channels: DashboardChannelStat[]
  recent_rate_changes: RateChangeLog[]
}

export interface BalanceTrendPoint {
  day: string
  balance: number
}

export interface CostTrendPoint {
  day: string
  cost: number
}

export interface SystemAuthConfig {
  enabled: boolean
  username: string
  password: string
  tokenSecret: string
  sessionTTLHours: number
}

export interface AppConfig {
  title: string
  notificationPrefix: string
}

export interface SystemSchedulerRetentionConfig {
  cron: string
  monitorLogsDays: number
  balanceSnapshotsDays: number
  notificationLogsDays: number
  announcementsDays: number
  gatewayUsageLogsDays: number
}

export interface SystemSchedulerConfig {
  balanceCron: string
  rateCron: string
  concurrency: number
  retention: SystemSchedulerRetentionConfig
}

export interface SystemNotificationsConfig {
  batchRateChanges: boolean
  minChangePct: number
  balanceLowCooldownMinutes: number
  subscriptionDailyRemainingThresholdPct: number
  subscriptionWeeklyRemainingThresholdPct: number
  subscriptionMonthlyRemainingThresholdPct: number
  subscriptionExpiryThresholdHours: number
  subscriptionAlertCooldownMinutes: number
  sendMaxAttempts: number
}

export interface SystemProxyConfig {
  enabled: boolean
  versionCheckEnabled: boolean
  protocol: "http" | "https" | "socks5"
  host: string
  port: number
  username: string
  password: string
}

export interface SystemUpstreamConfig {
  timeoutSeconds: number
  userAgent: string
}

/** 网关运行时参数（设置页可改，Apply 后立即生效） */
export interface SystemGatewayConfig {
  tempPauseSeconds: number
  forwardTimeoutSeconds: number
  modelsCacheTTLSeconds: number
  maxFailoverSwitches: number
  routeBatchConcurrency: number
  usageErrorBodyBytes: number
  usageErrorMsgRunes: number
  usageErrorHeaderValueRunes: number
  usageErrorHeadersJSONBytes: number
  cacheHitRateWindowMinutes: number
  cacheHitRateThresholdPercent: number
  cacheHitRateBlacklistMinutes: number
  cacheHitRateMinimumRequests: number
  modelCooldownProbeEnabled: boolean
  modelCooldownProbeIntervalMinutes: number
  modelCooldownProbeTimeoutSeconds: number
  modelCooldownProbeConcurrency: number
  modelCooldownProbeMaxBackoffMinutes: number
  hedge: {
    enabled: boolean
    delaySeconds: number
    maxParallel: number
    maxAttempts: number
  }
  responseValidation: {
    enabled: boolean
    streamMode: "prefix"
    prefixBytes: number
    prefixTimeoutMs: number
  }
}

export interface SystemConfig {
  app: AppConfig
  auth: SystemAuthConfig
  scheduler: SystemSchedulerConfig
  notifications: SystemNotificationsConfig
  proxy: SystemProxyConfig
  upstream: SystemUpstreamConfig
  gateway: SystemGatewayConfig
}

export interface SystemConfigResponse {
  config_path: string
  config: SystemConfig
}

export interface AppVersion {
  name: string
  title: string
  version: string
  latest_version?: string
  update_available?: boolean
  repo_url?: string
  release_url?: string
  update_error?: string
}

export interface ApplyConfigResult {
  applied_sections: string[]
  message: string
}

export interface ChannelRedeemResult {
  message: string
  type: string
  value: number
  new_balance?: number
  new_concurrency?: number
  group_name?: string
  validity_days?: number
}

export type RechargePaymentMethod = "alipay" | "wxpay"
export type SubscriptionPaymentMethod =
  | "balance"
  | "alipay"
  | "wxpay"
  | "stripe"
  | "creem"
  | "waffo_pancake"
  | string

export interface ChannelRechargeMethod {
  type: RechargePaymentMethod
  name: string
  min_amount: number
  max_amount: number
}

export interface ChannelRechargeInfo {
  amount_label: string
  amount_step: number
  min_amount: number
  max_amount: number
  preset_amounts: number[]
  help_text?: string
  help_image_url?: string
  alipay_force_qrcode: boolean
  methods: ChannelRechargeMethod[]
}

export interface ChannelRechargeLaunch {
  mode: "qrcode" | "redirect" | "form" | "success"
  qr_code?: string
  pay_url?: string
  form_action?: string
  form_fields?: Record<string, string>
  expires_at?: string
}

export interface ChannelSubscriptionMethod {
  type: SubscriptionPaymentMethod
  name: string
}

export interface ChannelSubscriptionPlan {
  id: string
  name: string
  description?: string
  price: number
  currency?: string
  validity?: string
  group_name?: string
  quota?: number
  daily_limit_usd?: number | null
  weekly_limit_usd?: number | null
  monthly_limit_usd?: number | null
  features?: string[]
  payment_methods?: string[]
}

export interface ChannelSubscriptionInfo {
  plans: ChannelSubscriptionPlan[]
  methods: ChannelSubscriptionMethod[]
}

export type ChannelSubscriptionLaunch = ChannelRechargeLaunch

export interface ChannelSubscriptionUsageWindow {
  limit_usd: number
  used_usd: number
  remaining_usd: number
  remaining_percent: number
  used_percent: number
  window_start?: string | null
  resets_at?: string | null
  resets_in_seconds: number
}

export interface ChannelSubscriptionUsage {
  id: number
  group_id: number
  group_name: string
  status: string
  starts_at?: string | null
  expires_at?: string | null
  expires_in_days: number
  daily?: ChannelSubscriptionUsageWindow | null
  weekly?: ChannelSubscriptionUsageWindow | null
  monthly?: ChannelSubscriptionUsageWindow | null
}

export interface ChannelSubscriptionUsageInfo {
  items: ChannelSubscriptionUsage[]
}

export type ChannelAPIKeyStatus = "active" | "disabled" | "expired" | "quota_exhausted" | "unknown"

export interface ChannelAPIKey {
  id: number
  key: string
  name: string
  status: ChannelAPIKeyStatus | string
  group?: string
  group_name?: string
  group_description?: string
  group_ratio: number
  group_id?: number | null
  quota: number
  quota_used: number
  unlimited_quota: boolean
  expired_time: number
  expires_at?: string | null
  created_at?: string | null
  updated_at?: string | null
  last_used_at?: string | null
  allow_ips?: string
  ip_whitelist?: string[]
  ip_blacklist?: string[]
  model_limits_enabled: boolean
  model_limits?: string
  cross_group_retry: boolean
  rate_limit_5h: number
  rate_limit_1d: number
  rate_limit_7d: number
  usage_5h: number
  usage_1d: number
  usage_7d: number
}

export interface ChannelAPIKeyPage {
  items: ChannelAPIKey[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface NotificationLogPage {
  items: NotificationLog[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface UpstreamAnnouncementPage {
  items: UpstreamAnnouncement[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface ChannelAPIKeyGroup {
  id?: number | null
  name: string
  description?: string
  ratio: number
}

export interface ChannelAPIKeyReveal {
  key: string
}

export interface UpstreamSyncTarget {
  id: number
  name: string
  base_url: string
  enabled: boolean
  last_check_status?: string
  last_check_at?: string | null
  last_check_error?: string
}

export interface UpstreamSyncTargetGroup {
  id: number
  target_id: number
  remote_group_id: number
  name: string
  platform?: string
  ratio: number
  status: string
  sort: number
  description?: string
  last_sync_at?: string | null
}

export interface UpstreamSyncTargetProxy {
  id: number
  name: string
  protocol: string
  host: string
  port: number
  status: string
}

export type UpstreamSyncRateConvertMode = "raw" | "multiply_100" | "divide_100" | "custom"

export interface UpstreamSyncAccount {
  id?: number
  source_channel_id: number
  source_group_id?: number | null
  source_group_name?: string
  proxy_id?: number | null
  concurrency: number
  weight: number
  rate_convert_mode: UpstreamSyncRateConvertMode
  rate_convert_value: number
  enabled: boolean
  test_enabled: boolean
  test_model?: string
}

export interface UpstreamSyncGroup {
  id: number
  display_name: string
  name_template: string
  name: string
  target_id: number
  target_group_ids: number[]
  platform: string
  model_limits_mode: string
  model_limits?: string
  pool_mode_enabled: boolean
  pool_mode_retry_count: number
  pool_mode_retry_status_codes?: string
  custom_error_codes_enabled: boolean
  custom_error_codes?: string
  rate_sort_direction: "asc" | "desc"
  accounts: UpstreamSyncAccount[]
  enabled: boolean
  apply_status?: string
  apply_error?: string
  last_applied_at?: string | null
}

export interface UpstreamSyncLog {
  id: number
  sync_group_id: number
  target_id: number
  action: string
  success: boolean
  message?: string
  created_at: string
}

export interface UpstreamSyncLogPage {
  items: UpstreamSyncLog[]
  total: number
  page: number
  page_size: number
  pages: number
}

// ---------- Gateway ----------

export type GatewayKeyStatus = "active" | "disabled"
export type GatewayGroupStatus = "active" | "disabled"
export type GatewayRateSortDirection = "asc" | "desc"
export type GatewayRateConvertMode = "raw" | "multiply_100" | "divide_100" | "custom"
export type GatewayModelsMode = "auto" | "manual" | "hybrid"
/** 上游协议：auto / OpenAI Chat / OpenAI Responses / Anthropic；openai 为 chat 历史别名 */
export type GatewayUpstreamProtocol =
  | "auto"
  | "openai"
  | "openai_chat"
  | "openai_responses"
  | "anthropic"

export interface GatewayGroup {
  /** Report-only selling multiplier; null/unset excludes revenue estimates. */
  sell_rate_multiplier?: number | null
  id: number
  name: string
  description?: string
  /** 侧栏排序，越小越靠前 */
  position?: number
  status: GatewayGroupStatus
  rate_sort_direction: GatewayRateSortDirection
  /**
   * 渠道分组价格倍率重排：开启后，倍率扫描结束时按源分组实时倍率
   * 重写路由顺序与账号计费倍率（对齐上游同步账号）。
   */
  rate_resort_enabled?: boolean
  /** 0 disables the guard; over-limit routes are excluded from scheduling. */
  max_billing_rate_multiplier?: number
  /** Number of highest-priority distinct channels used for normal request load balancing. */
  load_balance_route_count?: number
  scheduling_mode?: "cost" | "balanced" | "latency"
  scheduling_premium_percent?: number
  scheduling_window_minutes?: number
  scheduling_min_samples?: number
  scheduling_target_ttft_sec?: number
  model_mapping?: string
  models_json?: string
  models_mode: GatewayModelsMode
  /** 重试总开关：关闭则失败直接回显，不重试不顺延 */
  retry_enabled?: boolean
  /** 同一路由额外重试次数（不含首次） */
  retry_count?: number
  /** 正则响应规则拒绝后的同一路由额外重试次数；-1 表示继承 retry_count */
  response_validation_retry_count?: number
  /** 是否顺延下一条路由 */
  failover_enabled?: boolean
  /** 顺延次数（首条之后最多再换几条） */
  failover_max?: number
  /**
   * Legacy compatibility field. Upstream 4xx responses are now always
   * eligible for route failover; retry/failover switches still bound the
   * configured attempt budget.
   */
  failover_on_4xx?: boolean
  /** 失败冷却秒数，0=不冷却 */
  cooldown_seconds?: number
  /**
   * 首字/首字节超时（秒）。0=关闭；≥1 时超过该时间未收到首字节则主动断开并走重试/顺延。
   * 可能增加计费（上游已计费却换路由再请求）。
   */
  first_token_timeout_sec?: number
  /** 整个流式请求的首字预算，0 继承全局转发超时。 */
  request_first_token_timeout_sec?: number
  /** 总尝试上限，0 沿用各重试/顺延配置。 */
  request_max_attempts?: number
  /** 首字超时触发后是否冷却当前网关组内的路由/模型。 */
  first_token_timeout_cooldown_enabled?: boolean
  /** SSE 连接握手与保活，不是模型内容或真实首字；默认关闭。 */
  stream_preconnect_enabled?: boolean
  /** sub2api 首字统计兼容：无状态 Responses 前缀、Chat 角色 chunk、Claude 原生 ping；不改变真实首字或计费。 */
  stream_preconnect_sub2api_enabled?: boolean
  /** Responses/Chat 合成空格用于多层 sub2api 首响应；依赖前两个开关，Claude ping 无需此项。会影响下游首输出超时与换源。 */
  stream_preconnect_multihop_enabled?: boolean
  /** 握手随机延迟下限，0 到 60000 毫秒。 */
  stream_preconnect_min_delay_ms?: number
  /** 握手随机延迟上限，不小于下限且不超过 60000 毫秒。 */
  stream_preconnect_max_delay_ms?: number
  persistent_probe_enabled?: boolean
  persistent_probe_interval_minutes?: number
  candy_check_enabled?: boolean
  candy_check_model?: string
  candy_check_interval_minutes?: number
  candy_check_cooldown_minutes?: number
  candy_check_reasoning_effort?: "default" | "low" | "medium" | "high"
  /** 超过延迟仍无有效响应时，并发启动其它路由（媒体与 Realtime 请求自动排除） */
  hedge_enabled?: boolean
  /** 并发兜底启动延迟，支持小数秒 */
  hedge_delay_seconds?: number
  /** 同时在途请求上限，包含主请求 */
  hedge_max_parallel?: number
  /** 单个客户端请求允许启动的上游 attempt 总数 */
  hedge_max_attempts?: number
  hedge_virtual_cache_enabled?: boolean
  virtual_cache_percent?: number
  /** Null/undefined inherits the corresponding global gateway setting. */
  cache_hit_rate_window_minutes?: number | null
  cache_hit_rate_threshold_percent?: number | null
  cache_hit_rate_blacklist_minutes?: number | null
  cache_hit_rate_minimum_requests?: number | null
  /** 缓存命中率调度优先：同一层级内优先使用上游缓存命中率高的渠道 */
  cache_hit_rate_priority_enabled?: boolean
  /** 优先渠道允许占用的流量比例（1-100），0 或空表示不限制 */
  cache_hit_rate_priority_share_percent?: number | null
  /** 是否启用响应内容正则校验 */
  response_validation_enabled?: boolean
  /** 正则预提交拒绝并切换其它渠道后，将 winner 输入按虚拟缓存读取计费 */
  response_validation_virtual_cache_enabled?: boolean
  /** 流式校验模式；当前为 prefix */
  response_validation_stream_mode?: "prefix"
  /** 提交流给客户端前最多缓存的字节数 */
  response_validation_prefix_bytes?: number
  /** 流式前缀最长等待时间 */
  response_validation_prefix_timeout_ms?: number
  /**
   * 组级统一 User-Agent。路由 user_agent_mode=group 时使用；
   * 转发 / 模型测试 / 拉模型渠道共用。
   */
  user_agent?: string
  created_at: string
  updated_at: string
}

export interface GatewayRouteCandyCheck {
  error_streak?: number
  backoff_until?: string
  route_id: number
  model: string
  status: "pending" | "correct" | "incorrect" | "error" | "skipped" | "manual"
  active: boolean
  answer_preview?: string
  reason?: string
  status_code: number
  latency_ms: number
  checked_at?: string
  next_check_at?: string
  cooldown_until?: string
  lease_until?: string
  /** The result was shared from a matching source route rather than issuing a new call. */
  reused?: boolean
  source_route_id?: number | null
  source_request_id?: string | null
  observed_at?: string | null
}

export interface GatewayCandyCheckEvent {
  backoff_until?: string
  id: number
  status: string
  reason: string
  model: string
  manual: boolean
  created_at: string
  cooldown_until?: string
  reused?: boolean
  source_route_id?: number | null
  source_request_id?: string | null
  observed_at?: string | null
}

export interface GatewayGroupCloneKeyResult {
  key: GatewayKey
  secret: string
}

export interface GatewayGroupCloneResult {
  group: GatewayGroup
  keys: GatewayGroupCloneKeyResult[]
}

export interface GatewayKey {
  id: number
  group_id: number
  name: string
  key_prefix: string
  status: GatewayKeyStatus
  quota: number
  quota_used: number
  ip_whitelist?: string
  ip_blacklist?: string
  last_used_at?: string | null
  created_at: string
  updated_at: string
}

export interface GatewayKeyCreateResult {
  key: GatewayKey
  secret: string
}

/** monitor = 监控渠道；provider = 直连 BaseURL+Key */
export type GatewayRouteSourceKind = "monitor" | "provider"

export type GatewayProviderModelPolicy = "all" | "allowlist"
export type GatewayVideoUpstreamMode = "passthrough" | "videos"

export interface GatewayProvider {
  id: number
  name: string
  base_url: string
  api_key_hint: string
  upstream_protocol: GatewayUpstreamProtocol
  model_policy?: GatewayProviderModelPolicy
  allowed_models_json?: string
  image_generation_models_json?: string
  video_upstream_mode?: GatewayVideoUpstreamMode
  concurrency_limit?: number
  virtual_cache_enabled?: boolean
  virtual_cache_models_json?: string
  virtual_cache_percent?: number
  default_billing_rate: number
  auth_style?: string
  enabled: boolean
  /** 与监控渠道一致：全局代理开启且本开关打开时，转发走系统代理 */
  proxy_enabled?: boolean
  extra_headers?: string
  notes?: string
  cache_hit_rate?: number
  cache_health_request_count?: number
  cache_health_input_tokens?: number
  cache_health_read_tokens?: number
  cache_health_creation_tokens?: number
  cache_health_evaluated_at?: string
  cache_health_blacklisted_until?: string
  cache_health_blacklist_reason?: string
  cache_health_manual_clear_until?: string
  created_at: string
  updated_at: string
}

export interface GatewayCacheHealthStat {
  gateway_group_id: number
  route_id: number
  source_kind: GatewayRouteSourceKind
  source_id: number
  hit_rate: number
  request_count: number
  input_tokens: number
  cache_read_tokens: number
  cache_creation_tokens: number
  window_start: string
  evaluated_at?: string
  blacklisted_until?: string
  blacklist_reason?: string
  manual_clear_until?: string
}

export interface GatewayCacheHealthResponse {
  items: GatewayCacheHealthStat[]
  enabled: boolean
}

/** 路由 User-Agent：透传客户端 / 用组 UA / 路由自定义 */
export type GatewayUserAgentMode = "passthrough" | "group" | "custom"

export interface GatewayProviderPage {
  items: GatewayProvider[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface GatewayProviderOption {
  id: number
  name: string
  base_url: string
  api_key_hint: string
  upstream_protocol: GatewayUpstreamProtocol
  concurrency_limit?: number
  virtual_cache_enabled?: boolean
  virtual_cache_percent?: number
  default_billing_rate: number
  enabled: boolean
}

export interface GatewayProviderModelsPreview {
  provider_id: number
  model_policy: GatewayProviderModelPolicy
  available: string[]
  allowed_models: string[]
}

export interface GatewayRouteModelCooldown {
  id: number
  route_id: number
  model: string
  temp_unschedulable_until?: string | null
  temp_unschedulable_reason?: string
  temp_unschedulable_at?: string | null
  temp_unschedulable_request_id?: string
  recover_success_streak?: number
  next_probe_at?: string | null
  last_probe_at?: string | null
  probe_lease_until?: string | null
  probe_status?: string
  probe_failure_count?: number
  probe_request_id?: string
  probe_inbound_protocol?: string
  probe_last_status_code?: number
  probe_last_error?: string
}

export interface GatewayRoute {
  priority?: number
  fallback_only?: boolean
  /** 首字超时冷却白名单：勾选后该渠道不因首字超时进入冷却 */
  first_token_cooldown_exempt?: boolean
  id: number
  gateway_group_id: number
  position: number
  source_kind?: GatewayRouteSourceKind
  source_channel_id: number
  gateway_provider_id?: number
  source_group_id?: number | null
  source_group_name?: string
  weight: number
  rate_convert_mode: GatewayRateConvertMode
  rate_convert_value: number
  billing_rate_multiplier: number
  enabled: boolean
  rate_limit_auto_disabled?: boolean
  rate_limit_auto_disabled_reason?: string
  model_mapping?: string
  /** 限制映射后的上游模型；默认 all，allowlist 空列表不支持任何模型 */
  model_policy?: GatewayProviderModelPolicy
  allowed_models_json?: string
  upstream_protocol: GatewayUpstreamProtocol
  concurrency: number
  /** 透传 / 组 UA / 自定义；默认透传 */
  user_agent_mode?: GatewayUserAgentMode
  /** mode=custom 时的 User-Agent；转发/模型测试/拉模型共用 */
  user_agent_custom?: string
  source_api_key_id: number
  source_api_key_name: string
  temp_unschedulable_until?: string | null
  temp_unschedulable_reason?: string
  /** 最近一次触发暂停的失败请求时间 */
  temp_unschedulable_at?: string | null
  /** 最近一次触发暂停的网关 request_id（与使用记录关联） */
  temp_unschedulable_request_id?: string
  cache_health_hit_rate?: number
  cache_health_request_count?: number
  cache_health_evaluated_at?: string | null
  cache_health_blacklisted_until?: string | null
  cache_health_blacklist_reason?: string
  cache_health_manual_clear_until?: string | null
  model_cooldowns?: Record<string, GatewayRouteModelCooldown>
  candy_check?: GatewayRouteCandyCheck
  persistent_capability?: GatewayPersistentCapabilityResult | null
  created_at: string
  updated_at: string
}

export interface GatewayModelSource {
  route_id?: number
  channel_id: number
  channel_name?: string
  source_group_id?: number | null
  source_group_name?: string
}

export interface GatewayModelListItem {
  id: string
  source: "sync" | "custom"
  channel_ids?: number[]
  sources?: GatewayModelSource[]
}

export interface GatewayFilesCapabilityResult {
  route_id: number
  channel_id?: number
  provider_id?: number
  source_group_id?: number | null
  source_group_name?: string
  label: string
  enabled: boolean
  supported: boolean
  from_cache: boolean
  status_code: number
  checked_at: string
  reason?: string
}

export interface GatewayFilesCapabilityResponse {
  items: GatewayFilesCapabilityResult[]
  ok_count: number
  total: number
}

export interface GatewayPersistentCapabilityResult {
  route_id: number
  channel_id?: number
  provider_id?: number
  source_group_id?: number | null
  source_group_name?: string
  label: string
  enabled: boolean
  supported: boolean
  status: "supported" | "unsupported" | "unknown"
  probe_model?: string
  status_code: number
  checked_at?: string | null
  next_probe_at?: string | null
  reason?: string
  from_cache: boolean
}

export interface GatewayModelTestResult {
  route_id: number
  channel_id: number
  channel_name?: string
  source_group_id?: number | null
  source_group_name?: string
  label: string
  requested_model: string
  upstream_model: string
  upstream_path?: string
  ok: boolean
  status_code: number
  latency_ms: number
  error?: string
}

export interface GatewayModelSyncRouteResult {
  route_id: number
  source_kind: string
  channel_id?: number
  channel_name?: string
  provider_id?: number
  provider_name?: string
  label: string
  ok: boolean
  skipped: boolean
  model_count: number
  error?: string
  skip_reason?: string
}

export interface GatewayModelSyncResult {
  group: GatewayGroup
  model_count: number
  routes: GatewayModelSyncRouteResult[]
  ok_count: number
  fail_count: number
  skip_count: number
}

export interface GatewayEnsureKeyRouteResult {
  route_id: number
  source_kind: string
  channel_id?: number
  channel_name?: string
  provider_id?: number
  provider_name?: string
  label: string
  key_name?: string
  ok: boolean
  skipped: boolean
  error?: string
  skip_reason?: string
}

export interface GatewayEnsureKeysResult {
  items: GatewayRoute[]
  routes: GatewayEnsureKeyRouteResult[]
  ok_count: number
  fail_count: number
  skip_count: number
}

export interface GatewayModelTestResponse {
  items: GatewayModelTestResult[]
  ok_count: number
  total: number
  all_ok: boolean
}

export interface GatewayUsageLog {
  id: number
  gateway_group_id: number
  gateway_key_id: number
  route_id: number
  channel_id: number
  gateway_provider_id?: number
  provider_name?: string
  request_id: string
  /** 同一 request_id 下第几次尝试（从 1 起） */
  attempt?: number
  /** primary | retry | failover | hedge | regex_reject */
  attempt_kind?: string
  /** 该 attempt 是否为最终交付并结算给网关密钥的 winner */
  winner?: boolean
  /** 正则拒绝时命中的规则 */
  validation_rule_id?: number
  validation_rule_name?: string
  validation_reason?: string
  validation_post_commit?: boolean
  attempt_status?: "accepted" | "rejected" | "error" | "canceled" | "lost" | string
  estimated_cost?: number
  /** loser/rejected attempt 可能产生的上游成本 */
  estimated_extra_cost?: number
  /** 本条失败触发的冷却截止 */
  cooldown_until?: string | null
  requested_model: string
  upstream_model?: string
  /** 协议转换前，上游原始响应声明的模型；旧记录或上游未声明时为空。 */
  upstream_response_model?: string
  upstream_model_mismatch?: boolean | null
  upstream_model_conflict?: boolean
  model_mapping_chain?: string
  inbound_endpoint?: string
  upstream_endpoint?: string
  inbound_protocol?: string
  upstream_protocol?: string
  protocol_converted?: boolean
  request_type: number
  service_tier?: string
  reasoning_effort?: string
  billing_mode?: string
  /** 不含缓存的新鲜输入（sub2api 互斥桶） */
  input_tokens: number
  output_tokens: number
  cache_creation_tokens: number
  cache_read_tokens: number
  /** 网关为实际并发 hedge 提供的用户侧虚拟缓存读取 token */
  virtual_cache_read_tokens?: number
  /** hedge | response_rule_failover */
  virtual_cache_reason?: string
  cache_creation_5m_tokens?: number
  cache_creation_1h_tokens?: number
  image_output_tokens?: number
  /** 推理 token（含在 output 计费内，仅展示） */
  reasoning_tokens?: number
  input_cost: number
  output_cost: number
  cache_creation_cost: number
  cache_read_cost: number
  virtual_cache_read_cost?: number
  image_output_cost?: number
  total_cost: number
  actual_cost: number
  /** winner 终态向网关密钥实际扣除的金额；旧记录为空时回退 actual_cost */
  billed_cost?: number
  account_stats_cost?: number
  rate_multiplier: number
  billing_rate_multiplier: number
  account_rate_multiplier?: number
  stream: boolean
  status_code: number
  success: boolean
  /** 短摘要 */
  error_message?: string
  /** transport | http | config | internal */
  error_type?: string
  /** 人类可读详情（含 method/url/status） */
  error_detail?: string
  upstream_url?: string
  /** 上游原始错误 body（截断） */
  upstream_error_body?: string
  /** 上游响应头 JSON（脱敏） */
  upstream_error_headers?: string
  duration_ms: number
  first_token_ms?: number | null
  request_first_token_ms?: number | null
  request_duration_ms?: number | null
  scheduling_decision?: string
  ip_address?: string
  user_agent?: string
  created_at: string
  /** 列表 enrich 字段 */
  gateway_key_name?: string
  gateway_group_name?: string
  channel_name?: string
  source_group_id?: number | null
  source_group_name?: string
  source_api_key_name?: string
}

export type GatewayResponseValidationTarget =
  | "assistant_text"
  | "raw_body"
  | "error_message"
  | "response_model"
  | "zero_usage"

export interface GatewayResponseRule {
  id: number
  gateway_group_id: number
  name: string
  enabled: boolean
  priority: number
  pattern: string
  target: GatewayResponseValidationTarget
  /** JSON string array；空数组表示全部模型 */
  models_json?: string
  /** JSON string array；空数组表示全部协议 */
  protocols_json?: string
  created_at: string
  updated_at: string
}

export interface GatewayUsagePage {
  items: GatewayUsageLog[]
  total: number
  page: number
  page_size: number
  pages: number
  sum_cost: number
}

export interface GatewayUsageTimelinePoint {
  bucket: string
  requests: number
  tokens: number
  cost: number
  success: number
  errors: number
  /** 真实 Token 加权命中率（不含虚拟缓存）；无有效 Token 时为 null。 */
  cache_hit_rate: number | null
}

export interface GatewayUsageSourceOption {
  source_kind: GatewayRouteSourceKind
  source_id: number
  name: string
  count: number
}

export interface GatewayUsageSourceGroupOption {
  source_kind: GatewayRouteSourceKind
  source_id: number
  group_id?: number | null
  group_name: string
  channel_name?: string
  count: number
}

export interface GatewayUsageSourceOptions {
  sources: GatewayUsageSourceOption[]
  source_groups: GatewayUsageSourceGroupOption[]
}

export interface GatewayUsageStats {
  total_requests: number
  /** 物理上游 attempt 总数；total_requests 是唯一客户端请求数。 */
  attempt_count?: number
  /** 已实际交付并完成结算的请求数。 */
  winner_count?: number
  success_count: number
  error_count: number
  total_input_tokens: number
  total_output_tokens: number
  total_cache_creation_tokens: number
  /** Actual upstream cache reads plus gateway virtual hedge credits. */
  total_cache_read_tokens: number
  /** Real upstream cache hit rate; virtual cache credits are excluded. */
  cache_hit_rate?: number
  cache_health_input_tokens?: number
  cache_health_read_tokens?: number
  cache_health_creation_tokens?: number
  total_tokens: number
  total_cost: number
  total_actual_cost: number
  /** 所有上游 attempt 的实际成本合计。 */
  total_upstream_cost?: number
  /** 仅 winner 的网关结算成本。 */
  winner_cost?: number
  /** 虚拟缓存 winner 的 upstream actual - billed 补贴。 */
  virtual_cache_subsidy_cost?: number
  /** loser/rejected/canceled attempt + 虚拟缓存补贴。 */
  extra_attempt_cost?: number
  average_duration_ms: number
  /** 近 5 分钟平均每分钟请求数 */
  rpm?: number
  /** 近 5 分钟平均每分钟 Token 数（input+output） */
  tpm?: number
  endpoints: { endpoint: string; requests: number }[]
}

/** 程序出站调用审计状态；与客户网关用量/计费记录分开。 */
export type GatewayApiCallStatus = "pending" | "success" | "error" | "incomplete"

export type GatewayApiCallPurpose =
  | "gateway"
  | "candy_check"
  | "model_probe"
  | "admin_model_test"
  | "optimizer_explain"
  | "channel_api"
  | "sync_api"
  | string

export type GatewayApiCallTimestamp = string | number

export interface GatewayApiCall {
  id: number | string
  request_id: string
  /** Same logical gateway request across physical upstream attempts. */
  gateway_request_id: string
  purpose: GatewayApiCallPurpose
  method: string
  host: string
  endpoint: string
  model?: string | null
  gateway_group_id?: number | null
  route_id?: number | null
  channel_id?: number | null
  gateway_provider_id?: number | null
  source_group_id?: number | null
  source_api_key_id?: number | null
  source_api_key_name?: string | null
  upstream_request_id?: string | null
  status_code?: number | null
  status: GatewayApiCallStatus
  error_type?: string | null
  error_message?: string | null
  stream: boolean
  usage_known: boolean
  input_tokens: number
  output_tokens: number
  cache_read_tokens: number
  cache_creation_tokens: number
  /** null means that no estimate is available; it must not be rendered as zero. */
  estimated_cost?: number | null
  started_at: GatewayApiCallTimestamp
  finished_at?: GatewayApiCallTimestamp | null
  duration_ms: number
  first_token_ms?: number | null
  created_at: GatewayApiCallTimestamp
}

export interface GatewayApiCallFilters {
  purpose?: string
  channel_id?: number | string
  provider_id?: number | string
  source_group_id?: number | string
  source_api_key_name?: string
  model?: string
  status?: GatewayApiCallStatus | string
  since?: number
  until?: number
  page?: number
  page_size?: number
}

export interface GatewayApiCallPage {
  items: GatewayApiCall[]
  total: number
  page: number
  page_size: number
}

/** Independent audit aggregates; nullable costs stay nullable when no row has a cost. */
export interface GatewayApiCallStats {
  total_calls?: number
  total?: number
  total_real_calls?: number
  success_calls?: number
  success_count?: number
  error_calls?: number
  error_count?: number
  failed?: number
  pending_calls?: number
  pending?: number
  in_progress?: number
  incomplete_calls?: number
  total_input_tokens?: number
  total_output_tokens?: number
  total_cache_read_tokens?: number
  total_cache_creation_tokens?: number
  total_tokens?: number
  total_estimated_cost?: number | null
  known_estimated_cost?: number | null
  unknown_cost_calls?: number
  unknown_cost_count?: number
  usage_known_calls?: number
  unknown_usage?: number
  unknown_usage_count?: number
  [key: string]: number | null | undefined
}

/** 使用记录模型下拉：后端按 requested_model 聚合 */
export interface GatewayUsageModelOption {
  model: string
  count: number
}

export interface GatewayGroupActiveSource {
  source_kind: GatewayRouteSourceKind
  source_id: number
  source_group_id?: number | null
  source_group_name?: string
  channel_name?: string
  usage_count: number
  request_count: number
  tokens: number
  cache_hit_rate: number
  last_used_at?: string | null
  account_rate_multiplier: number
  active: boolean
}

export interface GatewayGroupUsageOverview {
  group_id: number
  active_source_groups: GatewayGroupActiveSource[]
  totals: GatewayUsageStats | null
}

export interface ModelPriceOverride {
  id: number
  model_name: string
  input_price_per_token: number
  output_price_per_token: number
  cache_creation_price_per_token: number
  cache_read_price_per_token: number
  cache_creation_1h_price_per_token?: number | null
  /** token（默认）| per_request：按次收费，token 单价不参与 */
  billing_mode?: "token" | "per_request"
  /** 按次单价（美元/次），仅 billing_mode=per_request 生效 */
  per_request_price?: number | null
  context_tiers_json?: string
  source?: "manual" | "sub2api"
  source_url?: string
  enabled: boolean
  created_at: string
  updated_at: string
}

/** 内置默认价（只读），字段与覆盖表 per-token 一致 */
export interface ModelDefaultPrice {
  model_name: string
  input_price_per_token: number
  output_price_per_token: number
  cache_creation_price_per_token: number
  cache_read_price_per_token: number
  cache_creation_1h_price_per_token?: number | null
  context_tiers_json?: string
}

export interface ModelPriceRepricingJob {
  status: "idle" | "pending" | "running" | "completed"
  generation: number
  last_id: number
  upper_id: number
  updated_rows: number
  skipped_rows: number
  error?: string
  started_at?: string
  completed_at?: string
}
