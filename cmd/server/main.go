package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bejix/upstream-ops/backend/api"
	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/gateway"
	"github.com/bejix/upstream-ops/backend/logger"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/bejix/upstream-ops/backend/syncer"
	"github.com/bejix/upstream-ops/backend/updater"
	"github.com/bejix/upstream-ops/web"
	"github.com/gin-gonic/gin"

	// 注册 connector 实现。
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	_ "github.com/bejix/upstream-ops/backend/connector/sub2api"
)

func main() {
	configPath := flag.String("config", "", "path to config.yaml (optional; env vars also supported)")
	updateAgent := flag.Bool("update-agent", false, "run the independent local update agent instead of the application")
	flag.Parse()
	if *updateAgent {
		if err := updater.RunAgent(); err != nil {
			fmt.Fprintf(os.Stderr, "update agent failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	cfg, usedConfigPath, err := config.LoadWithPath(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config failed: %v\n", err)
		os.Exit(1)
	}
	if err := cfg.Database.ValidateForServer(); err != nil {
		fmt.Fprintf(os.Stderr, "database configuration invalid: %v\n", err)
		fmt.Fprintln(os.Stderr, "migrate legacy SQLite data with upstream-ops-migrate, then set DATABASE_DRIVER=postgres")
		os.Exit(1)
	}
	resolvedConfigPath := config.ResolvePath(*configPath, usedConfigPath)

	log := logger.New(cfg.Log.Level, cfg.Log.Format)
	log.Info("starting UpstreamOps",
		"port", cfg.Server.Port,
		"mode", cfg.Server.Mode,
		"database_driver", cfg.Database.ToStorageConfig().Driver,
	)

	if _, err := os.Stat(resolvedConfigPath); errors.Is(err, os.ErrNotExist) {
		if err := config.Save(resolvedConfigPath, cfg); err != nil {
			log.Error("create config failed", "path", resolvedConfigPath, "err", err)
			os.Exit(1)
		}
		log.Info("config created", "path", resolvedConfigPath)
	}

	cipher, err := crypto.NewCipher(cfg.Security.AppSecret)
	if err != nil {
		log.Error("init cipher failed (set APP_SECRET)", "err", err)
		os.Exit(1)
	}

	// Auth：默认禁用（AUTH_ENABLED=false），所有 /api/* 免 token；
	// 显式开启时账号/密码必填，token secret 缺省回退到 AppSecret。
	var authSvc *auth.Service
	if cfg.Auth.Enabled {
		tokenSecret := cfg.Auth.TokenSecret
		if tokenSecret == "" {
			tokenSecret = cfg.Security.AppSecret
		}
		authSvc, err = auth.New(
			cfg.Auth.Username,
			cfg.Auth.Password,
			tokenSecret,
			time.Duration(cfg.Auth.SessionTTLHours)*time.Hour,
		)
		if err != nil {
			log.Error("init auth failed (set ADMIN_USERNAME / ADMIN_PASSWORD or AUTH_ENABLED=false)", "err", err)
			os.Exit(1)
		}
		log.Info("auth enabled", "username", cfg.Auth.Username)
	} else {
		log.Warn("auth disabled — all /api/* endpoints are open; set AUTH_ENABLED=true for production exposure")
	}

	db, err := storage.Open(cfg.Database.ToStorageConfig())
	if err != nil {
		log.Error("open database failed", "err", err)
		os.Exit(1)
	}
	if err := storage.AutoMigrate(db); err != nil {
		log.Error("auto migrate failed", "err", err)
		os.Exit(1)
	}
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	notifies := storage.NewNotifications(db)
	adminTOTPs := storage.NewAdminTOTPs(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monLogs := storage.NewMonitorLogs(db)
	syncTargets := storage.NewUpstreamSyncTargets(db)
	syncGroups := storage.NewUpstreamSyncTargetGroups(db)
	upstreamSyncGroups := storage.NewUpstreamSyncGroups(db)
	upstreamSyncAccounts := storage.NewUpstreamSyncAccounts(db)
	managedSyncAccounts := storage.NewUpstreamSyncManagedAccounts(db)
	syncLogs := storage.NewUpstreamSyncLogs(db)
	gatewayGroups := storage.NewGatewayGroups(db)
	gatewayKeys := storage.NewGatewayKeys(db)
	gatewayRoutes := storage.NewGatewayRoutes(db)
	gatewayResponseRules := storage.NewGatewayResponseRules(db)
	gatewayProviders := storage.NewGatewayProviders(db)
	gatewayUsage := storage.NewGatewayUsageLogs(db)
	modelPrices := storage.NewModelPriceOverrides(db)
	apiCalls := storage.NewGatewayAPICallLogs(db)

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monLogs, cipher)
	channelSvc.APICalls = apiCalls
	channelSvc.UpdateProxyConfig(cfg.Proxy)
	channelSvc.UpdateUpstreamConfig(cfg.Upstream)
	gatewaySvc := gateway.NewService(gatewayGroups, gatewayKeys, gatewayRoutes, gatewayUsage, modelPrices, channels, channelSvc, cipher, log)
	gatewaySvc.SetProviders(gatewayProviders)
	gatewaySvc.SetResponseRules(gatewayResponseRules)
	gatewaySvc.UpdateProxyConfig(cfg.Proxy)
	gatewaySvc.UpdateUpstreamConfig(cfg.Upstream)
	gatewaySvc.UpdateGatewayConfig(cfg.Gateway)
	priceWorkerCtx, stopPriceWorker := context.WithCancel(context.Background())
	defer stopPriceWorker()
	gatewaySvc.StartPriceRepricing(priceWorkerCtx)
	dispatcher := notify.NewDispatcher(notifies, cipher, log, notify.Policy{
		NotificationPrefix:                       cfg.App.NotificationPrefix,
		BatchRateChanges:                         cfg.Notifications.BatchRateChanges,
		MinChangePct:                             cfg.Notifications.MinChangePct,
		BalanceLowCooldown:                       time.Duration(cfg.Notifications.BalanceLowCooldownMinutes) * time.Minute,
		SubscriptionDailyRemainingThresholdPct:   cfg.Notifications.SubscriptionDailyRemainingThresholdPct,
		SubscriptionWeeklyRemainingThresholdPct:  cfg.Notifications.SubscriptionWeeklyRemainingThresholdPct,
		SubscriptionMonthlyRemainingThresholdPct: cfg.Notifications.SubscriptionMonthlyRemainingThresholdPct,
		SubscriptionExpiryThreshold:              time.Duration(cfg.Notifications.SubscriptionExpiryThresholdHours) * time.Hour,
		SubscriptionAlertCooldown:                time.Duration(cfg.Notifications.SubscriptionAlertCooldownMinutes) * time.Minute,
		SendMaxAttempts:                          cfg.Notifications.SendMaxAttempts,
	})
	dispatcher.UpdateProxyConfig(cfg.Proxy)
	monitorSvc := monitor.NewService(channels, announcements, rates, monLogs, channelSvc, dispatcher, log)
	syncSvc := syncer.New(channels, rates, cipher, channelSvc, log, syncTargets, syncGroups, upstreamSyncGroups, upstreamSyncAccounts, managedSyncAccounts, syncLogs)
	syncSvc.APICalls = apiCalls
	syncSvc.SetDispatcher(dispatcher)

	schedulerFactory := func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
		svc := scheduler.New(scfg, monitorSvc, monLogs, gatewayUsage, syncLogs, rates, notifies, announcements, captchas, cipher, syncSvc, gatewaySvc, pcfg, log)
		svc.SetGatewayModelCooldownProbe(gatewaySvc)
		svc.SetGatewayCandyCheck(gatewaySvc)
		svc.SetGatewayPersistentProbe(gatewaySvc)
		return svc
	}
	sch := schedulerFactory(cfg.Scheduler, cfg.Proxy)
	if err := sch.Start(); err != nil {
		log.Error("start scheduler failed", "err", err)
		os.Exit(1)
	}
	defer sch.Stop()

	runtimeMgr := runtimeconfig.New(
		resolvedConfigPath,
		cfg.Security.AppSecret,
		log,
		dispatcher,
		channelSvc,
		gatewaySvc,
		authSvc,
		sch,
		cfg.Proxy,
		cfg.Upstream,
		cfg.Gateway,
		schedulerFactory,
	)

	gin.SetMode(cfg.Server.Mode)
	router := gin.New()
	router.Use(gin.Recovery())
	if len(cfg.Server.TrustedProxies) > 0 {
		_ = router.SetTrustedProxies(cfg.Server.TrustedProxies)
	}

	// 仅在嵌入了真实前端产物时挂载静态 handler。
	// 本地 `go run` 跑出来的二进制 dist 是空占位，此时由 vite dev server 接管 :3010。
	var frontendFS fs.FS
	if web.HasFrontend() {
		frontendFS = web.DistFS()
		log.Info("frontend embedded, serving SPA on /")
	} else {
		log.Info("no embedded frontend, run vite dev server separately for UI")
	}

	api.Register(router, &api.Deps{
		DB:                   db,
		Cipher:               cipher,
		Runtime:              runtimeMgr,
		Channels:             channels,
		Sessions:             authSessions,
		Captchas:             captchas,
		Notifies:             notifies,
		AdminTOTPs:           adminTOTPs,
		Announcements:        announcements,
		Rates:                rates,
		MonLogs:              monLogs,
		ChannelSvc:           channelSvc,
		Monitor:              monitorSvc,
		Dispatcher:           dispatcher,
		UpstreamSync:         syncSvc,
		Gateway:              gatewaySvc,
		GatewayGroups:        gatewayGroups,
		GatewayKeys:          gatewayKeys,
		GatewayUsage:         gatewayUsage,
		GatewayResponseRules: gatewayResponseRules,
		ModelPrices:          modelPrices,
		Log:                  log,
		Frontend:             frontendFS,
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Server.Port),
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server error", "err", err)
			os.Exit(1)
		}
	}()
	log.Info("http server listening", "addr", srv.Addr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Info("shutdown signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Error("http shutdown error", "err", err)
	}
	log.Info("bye")
}
