// Package gateway 实现 OpenAI / Anthropic / Responses 兼容的请求转发网关。
//
// 分层：
//   - Service：组装根，持有仓储与配置，对外 API 通过薄委托保持兼容；
//   - AdminService：管理面（分组 / 密钥 / 路由 / 直连渠道 / 模型同步）；
//   - Runtime：数据面（鉴权 / 转发 / 流式 / 公开端点 / 用量落库）。
//
// 协议互转见子包 protocol；运行时默认值见 config.DefaultGateway*，可由设置页 gateway 段覆盖。
package gateway

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
)

// 使用记录 attempt_kind
const (
	attemptKindPrimary  = "primary"
	attemptKindRetry    = "retry"
	attemptKindFailover = "failover"
	attemptKindHedge    = "hedge"
	attemptKindRecovery = storage.GatewayAttemptKindRecovery
)

// ChannelAPI 上游密钥管理能力（由 channel.Service 实现）。
type ChannelAPI interface {
	ListAPIKeys(ctx context.Context, channelID uint, query connector.APIKeyQuery) (*connector.APIKeyPage, error)
	ListAPIKeyGroups(ctx context.Context, channelID uint) ([]connector.APIKeyGroup, error)
	CreateAPIKey(ctx context.Context, channelID uint, req connector.APIKeyCreateRequest) (*connector.APIKey, error)
	UpdateAPIKey(ctx context.Context, channelID uint, keyID int64, req connector.APIKeyUpdateRequest) (*connector.APIKey, error)
	RevealAPIKey(ctx context.Context, channelID uint, keyID int64) (string, error)
}

// Service 网关领域服务组装根。
// 管理面操作见 Admin；数据面转发见 Runtime；公开方法多为委托以保持调用方兼容。
type Service struct {
	unsupported     modelExclusions
	Groups          *storage.GatewayGroups
	Keys            *storage.GatewayKeys
	Routes          *storage.GatewayRoutes
	ResponseRules   *storage.GatewayResponseRules
	Providers       *storage.GatewayProviders
	Usage           *storage.GatewayUsageLogs
	Prices          *storage.ModelPriceOverrides
	Channels        *storage.Channels
	ChannelAPI      ChannelAPI
	Cipher          *crypto.Cipher
	Pricing         *PricingCatalog
	priceWorkerOnce sync.Once
	priceWake       chan struct{}
	Log             *slog.Logger

	// Admin 管理面；嵌入 *Service 共享依赖。
	Admin *AdminService
	// Runtime 数据面；嵌入 *Service 共享依赖。
	Runtime *Runtime

	upstreamConcurrencyMu sync.Mutex
	schedulerStatsMu      sync.Mutex
	schedulerStats        *schedulerStatistics
	upstreamConcurrency   *upstreamConcurrencyRegistry
	// Forwarding pools share connections by effective proxy URL. Model catalog
	// queries use separate pools per origin, so a stalled generation cannot
	// block model discovery and one failed catalog cannot retire other sites.
	httpTransportsMu  sync.Mutex
	httpTransports    map[gatewayHTTPTransportKey]*http.Transport
	loadBalanceMu     sync.RWMutex
	loadBalanceStates map[loadBalancePoolKey]*loadBalancePoolState
	// cachePriorityRot 记录缓存命中率优先调度的轮转槽位，用于限制优先渠道占比。
	cachePriorityMu  sync.Mutex
	cachePriorityRot map[uint]uint64

	mu          sync.RWMutex
	proxyConfig config.ProxyConfig
	upstream    config.UpstreamConfig
	gatewayCfg  config.GatewayConfig
	// gatewayConfigInitialized separates the initial config load from a live
	// settings change, so startup does not discard valid persisted cooldowns.
	gatewayConfigInitialized bool

	modelsCacheMu sync.Mutex
	modelsCache   map[uint]modelsCacheEntry // keyed by group id

	// responseValidatorCache stores immutable, compiled response rules by group.
	// The cache is invalidated by response-rule CRUD and group policy changes.
	responseValidatorCacheMu sync.RWMutex
	responseValidatorCache   map[uint]responseValidatorCacheEntry

	// 源分组列表缓存（ListAPIKeyGroups 远程调用昂贵；列表接口不再实时拉，运行时/保存仍可复用缓存）
	channelGroupsCacheMu    sync.Mutex
	channelGroupsCache      map[uint]channelGroupsCacheEntry // keyed by channel id
	channelGroupsFetches    map[uint]*channelGroupsFetchCall
	channelGroupsCacheEpoch uint64

	// routeAffinities keeps short-lived session-to-route bindings so a cooled
	// route can receive one controlled recovery probe for its own conversation.
	routeAffinityMu          sync.Mutex
	routeAffinities          map[routeAffinityKey]routeAffinityEntry
	routeAffinityLastCleanup time.Time
	fileRouteBindings        map[fileRouteBindingKey]fileRouteBindingEntry
	fileCapabilities         filesCapabilityCache

	// requestRouteFailures keeps transient, hashed request/session fingerprints
	// mapped to failed sources so client retries can prefer a different route.
	requestRouteFailureMu sync.Mutex
	requestRouteFailures  map[routeAffinityKey]map[uint]time.Time

	// cacheHealthPending coalesces evaluator jobs so a burst of requests on a
	// channel never turns the usage write path into a query storm.
	cacheHealthMu      sync.Mutex
	cacheHealthPending map[cacheHealthSourceKey]time.Time

	// modelProbeMu serializes a scheduler tick inside one process. Database
	// leases still protect multiple processes/instances.
	modelProbeMu        sync.Mutex
	candyCheckMu        sync.Mutex
	persistentProbeMu   sync.Mutex
	candyCheckSlotsOnce sync.Once
	candyCheckSlots     chan struct{}

	// ensureKeyLocks serializes creation of a managed upstream key by its
	// stable channel/group name. It lives on Service rather than one admin
	// request so two gateway groups cannot both create the same key.
	ensureKeyLocks sync.Map // key name -> *sync.Mutex
}

type modelsCacheEntry struct {
	at   time.Time
	body []byte
}

type channelGroupsCacheEntry struct {
	at     time.Time
	groups []connector.APIKeyGroup
}

type channelGroupsFetchCall struct {
	done   chan struct{}
	epoch  uint64
	groups []connector.APIKeyGroup
	err    error
}

// NewService 构造网关服务并初始化 Admin / Runtime。
func NewService(
	groups *storage.GatewayGroups,
	keys *storage.GatewayKeys,
	routes *storage.GatewayRoutes,
	usage *storage.GatewayUsageLogs,
	prices *storage.ModelPriceOverrides,
	channels *storage.Channels,
	channelAPI ChannelAPI,
	cipher *crypto.Cipher,
	log *slog.Logger,
) *Service {
	s := &Service{
		Groups:                 groups,
		Keys:                   keys,
		Routes:                 routes,
		Usage:                  usage,
		Prices:                 prices,
		Channels:               channels,
		ChannelAPI:             channelAPI,
		Cipher:                 cipher,
		Pricing:                NewPricingCatalog(prices),
		Log:                    log,
		gatewayCfg:             config.GatewayConfig{}.WithDefaults(),
		modelsCache:            map[uint]modelsCacheEntry{},
		responseValidatorCache: map[uint]responseValidatorCacheEntry{},
		channelGroupsCache:     map[uint]channelGroupsCacheEntry{},
		channelGroupsFetches:   map[uint]*channelGroupsFetchCall{},
		routeAffinities:        map[routeAffinityKey]routeAffinityEntry{},
		requestRouteFailures:   map[routeAffinityKey]map[uint]time.Time{},
		fileRouteBindings:      map[fileRouteBindingKey]fileRouteBindingEntry{},
		cacheHealthPending:     map[cacheHealthSourceKey]time.Time{},
		upstreamConcurrency:    newUpstreamConcurrencyRegistry(),
		httpTransports:         map[gatewayHTTPTransportKey]*http.Transport{},
		loadBalanceStates:      map[loadBalancePoolKey]*loadBalancePoolState{},
	}
	s.Admin = &AdminService{Service: s}
	s.Runtime = &Runtime{Service: s}
	return s
}

func (s *Service) lockEnsureUpstreamKey(name string) func() {
	if s == nil {
		return func() {}
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return func() {}
	}
	v, _ := s.ensureKeyLocks.LoadOrStore(name, &sync.Mutex{})
	m := v.(*sync.Mutex)
	m.Lock()
	return m.Unlock
}

// SetProviders 注入直连渠道仓储（main 组装时调用，保持 NewService 签名兼容）。
func (s *Service) SetProviders(p *storage.GatewayProviders) {
	s.Providers = p
}

// SetResponseRules injects the group-level response validation repository.
// A setter keeps NewService source-compatible with existing integrations and tests.
func (s *Service) SetResponseRules(rules *storage.GatewayResponseRules) {
	s.ResponseRules = rules
	s.InvalidateAllResponseValidators()
}

// ListDefaultPrices 返回内置模型价目（管理端只读）。
func (s *Service) ListDefaultPrices(query string) []DefaultPriceItem {
	if s.Pricing == nil {
		return nil
	}
	return s.Pricing.ListDefaults(query)
}

func (s *Service) UpdateProxyConfig(cfg config.ProxyConfig) {
	if s == nil {
		return
	}
	s.mu.Lock()
	previous := effectiveProxyURL(s.proxyConfig)
	changed := previous != effectiveProxyURL(cfg)
	s.proxyConfig = cfg
	s.mu.Unlock()
	if changed {
		s.invalidateHTTPTransports()
		s.invalidateFilesCapabilities()
	}
}

func effectiveProxyURL(cfg config.ProxyConfig) string {
	proxy, err := cfg.ActiveURL()
	if err != nil {
		return ""
	}
	return proxy
}

// CloseIdleConnections releases pooled sockets without interrupting active
// requests. It is safe to call during shutdown or before replacing runtime
// dependencies.
func (s *Service) CloseIdleConnections() {
	if s == nil {
		return
	}
	s.invalidateHTTPTransports()
	s.invalidateFilesCapabilities()
}

func (s *Service) invalidateFilesCapabilities() {
	if s == nil {
		return
	}
	s.fileCapabilities.clear()
}

func (s *Service) UpdateUpstreamConfig(cfg config.UpstreamConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upstream = cfg.WithDefaults()
}

func (s *Service) UpdateGatewayConfig(cfg config.GatewayConfig) {
	s.mu.Lock()
	previous := s.gatewayCfg.WithDefaults()
	initialized := s.gatewayConfigInitialized
	s.gatewayCfg = cfg.WithDefaults()
	s.gatewayConfigInitialized = true
	updated := s.gatewayCfg
	s.mu.Unlock()
	if s.Routes != nil {
		if err := s.Routes.ConfigureModelCooldownProbes(updated.ModelCooldownProbeEnabled, time.Now()); err != nil && s.Log != nil {
			s.Log.Warn("synchronize gateway model probe scheduling failed", "err", err)
		}
	}
	if s.Usage == nil {
		return
	}
	if !initialized {
		s.reconcileInitialCacheHealthPolicies(updated)
		return
	}
	s.resetChangedCacheHealthPolicies(previous, updated)
}
