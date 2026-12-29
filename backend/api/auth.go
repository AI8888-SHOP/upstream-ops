package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/gin-gonic/gin"
)

func registerAuth(g *gin.RouterGroup, d *Deps) {
	g.POST("/auth/login", func(c *gin.Context) { login(c, d) })
	g.POST("/auth/login/totp", func(c *gin.Context) { loginTOTP(c, d) })
	g.GET("/auth/me", func(c *gin.Context) { whoami(c, d) })
	g.POST("/auth/logout", func(c *gin.Context) {
		// 无状态 token，客户端丢弃即可；这个接口仅作语义存在。
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	registerTOTP(g, d, totpFor(d), currentAuthUsername(d), authEnabled)
}

// totpFor 返回两步验证服务；鉴权关闭或缺少依赖时返回 nil，接口按未启用处理。
func totpFor(d *Deps) *totpService {
	if d == nil || d.AdminTOTPs == nil || d.Cipher == nil {
		return nil
	}
	secret := d.CipherSecret()
	if secret == "" {
		return nil
	}
	return newTOTPService(d.AdminTOTPs, d.Cipher, secret)
}

// authEnabled 报告后台登录鉴权是否开启。两步验证只在开启鉴权时有意义。
func authEnabled(d *Deps) bool {
	return d != nil && d.Runtime != nil && d.Runtime.CurrentAuth() != nil
}

// currentAuthUsername 返回当前管理员账号；未启用鉴权时返回空串。
func currentAuthUsername(d *Deps) func() string {
	return func() string {
		if d == nil || d.Runtime == nil {
			return ""
		}
		if svc := d.Runtime.CurrentAuth(); svc != nil {
			return svc.Username()
		}
		return ""
	}
}

// loginThrottle 限制密码与验证码的尝试频率。管理员账号只有一个，没有限速时
// 在线爆破和验证码穷举都是现实威胁。
var loginThrottle = auth.NewLoginThrottle(8, 10*time.Minute)

// throttleKey 把限速键绑定到客户端 IP 与账号，避免单 IP 失败拖累其他来源，
// 同时防止换 IP 后对同一账号无限尝试。
func throttleKey(c *gin.Context, username string) string {
	return c.ClientIP() + "|" + strings.ToLower(strings.TrimSpace(username))
}

type loginInput struct {
	Username string `json:"username" binding:"required"`
	Password string `json:"password" binding:"required"`
}

func login(c *gin.Context, d *Deps) {
	// 鉴权关闭：任何登录请求都直接成功；前端在 /auth/me 已经知道无需登录。
	authSvc := d.Runtime.CurrentAuth()
	if authSvc == nil {
		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"auth_disabled": true,
				"username":      "anonymous",
			},
		})
		return
	}
	var in loginInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	key := throttleKey(c, in.Username)
	if ok, wait := loginThrottle.Allow(key); !ok {
		c.Header("Retry-After", fmt.Sprint(int(wait.Seconds())+1))
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "登录失败次数过多，请稍后再试"})
		return
	}
	if err := authSvc.CheckPassword(in.Username, in.Password); err != nil {
		loginThrottle.Fail(key)
		c.JSON(http.StatusUnauthorized, gin.H{"error": "账号或密码错误"})
		return
	}
	loginThrottle.Reset(key)
	// 已启用两步验证：先发挑战票据，token 必须等验证码通过后才有。
	if svc := totpFor(d); svc != nil {
		if st, err := svc.status(authSvc.Username()); err == nil && st.Enabled {
			ticket, expiresAt, err := authSvc.IssueChallenge(authSvc.Username(), svc.now())
			if err != nil {
				fail(c, http.StatusInternalServerError, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{
				"data": gin.H{
					"totp_required": true,
					"challenge":     ticket,
					"expires_at":    expiresAt.Unix(),
					"username":      authSvc.Username(),
				},
			})
			return
		}
	}
	token, exp, err := authSvc.IssueToken(svcNow(d))
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"token":      token,
			"expires_at": exp.Unix(),
			"username":   authSvc.Username(),
		},
	})
}

// loginTOTP 用挑战票据 + 验证码（或恢复码）换取正式 token。
func loginTOTP(c *gin.Context, d *Deps) {
	authSvc := d.Runtime.CurrentAuth()
	if authSvc == nil {
		fail(c, http.StatusBadRequest, errAuthDisabled())
		return
	}
	var in struct {
		Challenge    string `json:"challenge"`
		Code         string `json:"code"`
		RecoveryCode string `json:"recovery_code"`
	}
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if strings.TrimSpace(in.Challenge) == "" {
		fail(c, http.StatusBadRequest, errMissingChallenge())
		return
	}
	svc := totpFor(d)
	if svc == nil {
		fail(c, http.StatusServiceUnavailable, errTOTPUnavailable())
		return
	}
	subject, err := authSvc.VerifyChallenge(in.Challenge, svc.now())
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "登录校验已过期，请重新登录"})
		return
	}
	verifyKey := throttleKey(c, subject) + "|totp"
	if ok, wait := loginThrottle.Allow(verifyKey); !ok {
		c.Header("Retry-After", fmt.Sprint(int(wait.Seconds())+1))
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "验证码尝试次数过多，请稍后再试"})
		return
	}
	verified := false
	if code := strings.TrimSpace(in.Code); code != "" {
		if err := svc.verify(subject, code); err == nil {
			verified = true
		}
	}
	if !verified {
		if rc := strings.TrimSpace(in.RecoveryCode); rc != "" {
			if err := svc.useRecoveryCode(subject, rc); err == nil {
				verified = true
			}
		}
	}
	if !verified {
		loginThrottle.Fail(verifyKey)
		c.JSON(http.StatusUnauthorized, gin.H{"error": "验证码不正确"})
		return
	}
	loginThrottle.Reset(verifyKey)
	token, exp, err := authSvc.IssueToken(svc.now())
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"token":      token,
			"expires_at": exp.Unix(),
			"username":   authSvc.Username(),
		},
	})
}

func whoami(c *gin.Context, d *Deps) {
	if d.Runtime.CurrentAuth() == nil {
		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"auth_disabled": true,
				"username":      "anonymous",
			},
		})
		return
	}
	sub, _ := c.Get("authSubject")
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"username": sub}})
}

func svcNow(d *Deps) time.Time {
	if svc := totpFor(d); svc != nil {
		return svc.now()
	}
	return time.Now()
}

func errAuthDisabled() error { return errors.New("auth is disabled") }

func errMissingChallenge() error { return errors.New("challenge is required") }

func errTOTPUnavailable() error { return errors.New("totp is unavailable") }
