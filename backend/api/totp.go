package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// totpService 管理员两步验证业务逻辑：绑定、确认、校验、恢复码。
type totpService struct {
	repo   *storage.AdminTOTPs
	cipher *crypto.Cipher
	secret string
	now    func() time.Time
}

func newTOTPService(repo *storage.AdminTOTPs, cipher *crypto.Cipher, secret string) *totpService {
	return &totpService{repo: repo, cipher: cipher, secret: secret, now: time.Now}
}

// totpStatus 返回给设置页的状态，不含任何密钥材料。
type totpStatus struct {
	Enabled           bool       `json:"enabled"`
	ConfirmedAt       *time.Time `json:"confirmed_at,omitempty"`
	LastUsedAt        *time.Time `json:"last_used_at,omitempty"`
	RecoveryRemaining int        `json:"recovery_remaining"`
}

func (s *totpService) status(username string) (*totpStatus, error) {
	row, err := s.repo.Find(username)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return &totpStatus{}, nil
	}
	return &totpStatus{
		Enabled:           row.Enabled,
		ConfirmedAt:       row.ConfirmedAt,
		LastUsedAt:        row.LastUsedAt,
		RecoveryRemaining: row.RecoveryRemaining,
	}, nil
}

// beginBinding 生成新的 TOTP 密钥与 otpauth URI；此时尚未启用，必须提交一次
// 有效验证码确认绑定。
func (s *totpService) beginBinding(username string) (string, string, error) {
	secret, err := auth.GenerateTOTPSecret()
	if err != nil {
		return "", "", err
	}
	return secret, auth.TOTPURI("UpstreamOps", username, secret), nil
}

// confirmBinding 校验当前验证码并启用两步验证，同时生成一次性恢复码。
func (s *totpService) confirmBinding(username, secret, code string) ([]string, error) {
	confirmed, err := auth.VerifyTOTP(secret, code, s.now(), 0)
	if err != nil {
		return nil, err
	}
	codes, err := auth.GenerateRecoveryCodes()
	if err != nil {
		return nil, err
	}
	hashes := make([]string, 0, len(codes))
	for _, c := range codes {
		hashes = append(hashes, auth.HashRecoveryCode(s.secret, c))
	}
	blob, err := json.Marshal(hashes)
	if err != nil {
		return nil, err
	}
	cipherText, err := s.cipher.Encrypt(auth.NormalizeTOTPSecret(secret))
	if err != nil {
		return nil, err
	}
	now := s.now()
	row, err := s.repo.Find(username)
	if err != nil {
		return nil, err
	}
	if row == nil {
		row = &storage.GatewayAdminTOTP{Username: username}
	}
	row.SecretCipher = cipherText
	row.Enabled = true
	row.RecoveryCodesJSON = string(blob)
	row.RecoveryRemaining = len(codes)
	row.ConfirmedAt = &now
	row.LastStep = confirmed
	if err := s.repo.Save(row); err != nil {
		return nil, err
	}
	return codes, nil
}

// verify 校验已启用账号的验证码，成功后更新已用时间窗。
func (s *totpService) verify(username, code string) error {
	row, err := s.repo.Find(username)
	if err != nil {
		return err
	}
	if row == nil || !row.Enabled {
		return errors.New("totp is not enabled")
	}
	secret, err := s.cipher.Decrypt(row.SecretCipher)
	if err != nil {
		return errors.New("totp secret unavailable")
	}
	step, err := auth.VerifyTOTP(secret, code, s.now(), row.LastStep)
	if err != nil {
		return err
	}
	now := s.now()
	row.LastStep = step
	row.LastUsedAt = &now
	return s.repo.Save(row)
}

// useRecoveryCode 校验并消费一个一次性恢复码。
func (s *totpService) useRecoveryCode(username, code string) error {
	row, err := s.repo.Find(username)
	if err != nil {
		return err
	}
	if row == nil || !row.Enabled || row.RecoveryCodesJSON == "" {
		return errors.New("recovery code unavailable")
	}
	var hashes []string
	if err := json.Unmarshal([]byte(row.RecoveryCodesJSON), &hashes); err != nil {
		return errors.New("recovery codes unreadable")
	}
	want := auth.HashRecoveryCode(s.secret, code)
	idx := -1
	for i, h := range hashes {
		if subtle.ConstantTimeCompare([]byte(h), []byte(want)) == 1 {
			idx = i
			break
		}
	}
	if idx < 0 {
		return errors.New("invalid recovery code")
	}
	hashes = append(hashes[:idx], hashes[idx+1:]...)
	blob, err := json.Marshal(hashes)
	if err != nil {
		return err
	}
	now := s.now()
	row.RecoveryCodesJSON = string(blob)
	row.RecoveryRemaining = len(hashes)
	row.LastUsedAt = &now
	return s.repo.Save(row)
}

// disable 关闭两步验证并清除密钥材料，需当前有效验证码确认。
func (s *totpService) disable(username, code string) error {
	if err := s.verify(username, code); err != nil {
		return err
	}
	return s.repo.Delete(username)
}

func registerTOTP(g *gin.RouterGroup, d *Deps, svc *totpService, authUsername func() string, enabled func(*Deps) bool) {
	guard := func(c *gin.Context) bool {
		if !enabled(d) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "请先在系统设置中开启登录鉴权"})
			return false
		}
		return true
	}
	g.GET("/auth/totp", func(c *gin.Context) {
		if !guard(c) {
			return
		}
		if svc == nil {
			c.JSON(http.StatusOK, gin.H{"data": totpStatus{}})
			return
		}
		st, err := svc.status(authUsername())
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": st})
	})
	g.POST("/auth/totp/setup", func(c *gin.Context) {
		if !guard(c) {
			return
		}
		if svc == nil {
			fail(c, http.StatusServiceUnavailable, errors.New("totp is unavailable"))
			return
		}
		secret, uri, err := svc.beginBinding(authUsername())
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"secret": secret, "otpauth_uri": uri}})
	})
	g.POST("/auth/totp/confirm", func(c *gin.Context) {
		if !guard(c) {
			return
		}
		if svc == nil {
			fail(c, http.StatusServiceUnavailable, errors.New("totp is unavailable"))
			return
		}
		var in struct {
			Secret string `json:"secret"`
			Code   string `json:"code"`
		}
		if err := c.ShouldBindJSON(&in); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if strings.TrimSpace(in.Secret) == "" || strings.TrimSpace(in.Code) == "" {
			fail(c, http.StatusBadRequest, errors.New("secret and code are required"))
			return
		}
		codes, err := svc.confirmBinding(authUsername(), in.Secret, in.Code)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "验证码不正确"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"enabled": true, "recovery_codes": codes}})
	})
	g.POST("/auth/totp/disable", func(c *gin.Context) {
		if !guard(c) {
			return
		}
		if svc == nil {
			fail(c, http.StatusServiceUnavailable, errors.New("totp is unavailable"))
			return
		}
		var in struct {
			Code string `json:"code"`
		}
		if err := c.ShouldBindJSON(&in); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if err := svc.disable(authUsername(), in.Code); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "验证码不正确"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"enabled": false}})
	})
}
