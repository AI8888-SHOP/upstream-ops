package api

import (
	"net/http"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/gin-gonic/gin"
)

type settingsConfigView struct {
	App           config.AppConfig           `json:"app"`
	Auth          config.AuthConfig          `json:"auth"`
	Scheduler     config.SchedulerConfig     `json:"scheduler"`
	Notifications config.NotificationsConfig `json:"notifications"`
	Proxy         config.ProxyConfig         `json:"proxy"`
	Upstream      config.UpstreamConfig      `json:"upstream"`
	Gateway       config.GatewayConfig       `json:"gateway"`
}

type settingsConfigInput struct {
	App           config.AppConfig           `json:"app" binding:"required"`
	Auth          config.AuthConfig          `json:"auth" binding:"required"`
	Scheduler     config.SchedulerConfig     `json:"scheduler" binding:"required"`
	Notifications config.NotificationsConfig `json:"notifications" binding:"required"`
	Proxy         config.ProxyConfig         `json:"proxy"`
	Upstream      config.UpstreamConfig      `json:"upstream"`
	Gateway       config.GatewayConfig       `json:"gateway"`
}

func registerSettings(g *gin.RouterGroup, d *Deps) {
	gs := g.Group("/settings")
	gs.GET("/config", func(c *gin.Context) { getSettingsConfig(c, d) })
	gs.PUT("/config", func(c *gin.Context) { saveSettingsConfig(c, d) })
	gs.POST("/apply", func(c *gin.Context) { applySettingsConfig(c, d) })
	gs.POST("/proxy/test", func(c *gin.Context) { testProxy(c) })
}

func getSettingsConfig(c *gin.Context, d *Deps) {
	cfg, err := config.LoadFile(d.Runtime.ConfigPath())
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	// 密码与令牌签名密钥不回显明文：GET 只告诉前端"是否已设置"。
	// 直接回显会让任何能拿到 token 的人（或浏览器缓存）读走管理员凭据。
	authView := cfg.Auth
	authView.Password = ""
	authView.TokenSecret = ""
	proxyView := cfg.Proxy
	proxyView.Password = ""
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"config_path": d.Runtime.ConfigPath(),
			"config": settingsConfigView{
				App:           cfg.App,
				Auth:          authView,
				Scheduler:     cfg.Scheduler,
				Notifications: cfg.Notifications,
				Proxy:         proxyView,
				Upstream:      cfg.Upstream.WithDefaults(),
				Gateway:       cfg.Gateway.WithDefaults(),
			},
		},
	})
}

func saveSettingsConfig(c *gin.Context, d *Deps) {
	var in settingsConfigInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}

	path := d.Runtime.ConfigPath()
	cfg, err := config.LoadFile(path)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	cfg.App.Title = in.App.Title
	cfg.App.NotificationPrefix = in.App.NotificationPrefix
	// 空值表示"保持不变"，避免前端不回显导致的误清空。
	nextAuth := in.Auth
	if nextAuth.Password == "" {
		nextAuth.Password = cfg.Auth.Password
	}
	if nextAuth.TokenSecret == "" {
		nextAuth.TokenSecret = cfg.Auth.TokenSecret
	}
	cfg.Auth = nextAuth
	cfg.Scheduler = in.Scheduler
	cfg.Notifications = in.Notifications
	nextProxy := in.Proxy
	if nextProxy.Password == "" {
		nextProxy.Password = cfg.Proxy.Password
	}
	cfg.Proxy = nextProxy
	cfg.Upstream = in.Upstream.WithDefaults()
	cfg.Gateway = in.Gateway.WithDefaults()

	if err := config.Save(path, cfg); err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"config_path": path,
			"message":     "已写入配置文件",
		},
	})
}

func applySettingsConfig(c *gin.Context, d *Deps) {
	result, err := d.Runtime.ApplyFromFile()
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}
