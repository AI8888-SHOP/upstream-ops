package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	appauth "github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/config"
	appcrypto "github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func newTOTPTestRouter(t *testing.T) (*gin.Engine, *totpService) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	db, err := gorm.Open(sqlite.Open("file:"+t.TempDir()+"/totp.db"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&storage.GatewayAdminTOTP{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cipher, err := appcrypto.NewCipher("totp-test-app-secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	authSvc, err := appauth.New("admin", "secret", "totp-test-token-secret", time.Hour)
	if err != nil {
		t.Fatalf("auth: %v", err)
	}
	repo := storage.NewAdminTOTPs(db)
	svc := newTOTPService(repo, cipher, cipher.SecretFingerprint())
	mgr := runtimeconfig.New("", "", nil, nil, nil, nil, authSvc, nil, config.ProxyConfig{}, config.UpstreamConfig{}, config.GatewayConfig{}, nil)

	r := gin.New()
	d := &Deps{Cipher: cipher, Runtime: mgr, AdminTOTPs: repo}
	registerAuth(r.Group("/api"), d)
	loginThrottle = appauth.NewLoginThrottle(100, time.Minute)
	return r, svc
}

func postJSON(t *testing.T, r *gin.Engine, path string, payload any) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func dataMap(body map[string]any) map[string]any {
	d, _ := body["data"].(map[string]any)
	return d
}

func TestLoginRequiresTOTPOnceEnabled(t *testing.T) {
	r, svc := newTOTPTestRouter(t)

	// 未启用两步验证：直接拿 token。
	code, body := postJSON(t, r, "/api/auth/login", map[string]string{"username": "admin", "password": "secret"})
	if code != http.StatusOK {
		t.Fatalf("login status = %d body=%v", code, body)
	}
	if dataMap(body)["token"] == nil {
		t.Fatalf("expected token, got %v", dataMap(body))
	}

	// 绑定两步验证。
	secret, _, err := svc.beginBinding("admin")
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	confirmCode, err := appauth.TOTPCode(secret, appauth.TOTPStep(time.Now()))
	if err != nil {
		t.Fatalf("code: %v", err)
	}
	if _, err := svc.confirmBinding("admin", secret, confirmCode); err != nil {
		t.Fatalf("confirm: %v", err)
	}

	// 现在密码正确也不应立刻给 token，而是返回挑战票据。
	code, body = postJSON(t, r, "/api/auth/login", map[string]string{"username": "admin", "password": "secret"})
	if code != http.StatusOK {
		t.Fatalf("login status = %d body=%v", code, body)
	}
	data := dataMap(body)
	if data["token"] != nil {
		t.Fatal("token must not be issued before second factor")
	}
	if data["totp_required"] != true {
		t.Fatalf("expected totp_required, got %v", data)
	}
	challenge, _ := data["challenge"].(string)
	if challenge == "" {
		t.Fatal("missing challenge ticket")
	}

	// 错误验证码必须被拒绝。
	badCode, bad := postJSON(t, r, "/api/auth/login/totp", map[string]string{"challenge": challenge, "code": "000000"})
	if badCode != http.StatusUnauthorized {
		t.Fatalf("bad code status = %d body=%v", badCode, bad)
	}

	// 恢复码可用且只能使用一次。
	codes, err := svc.confirmBinding("admin", secret, confirmCodeAt(secret, time.Now().Add(30*time.Second)))
	if err != nil {
		t.Fatalf("rebind: %v", err)
	}
	code3, body3 := postJSON(t, r, "/api/auth/login/totp", map[string]string{"challenge": challenge, "recovery_code": codes[0]})
	if code3 != http.StatusOK {
		t.Fatalf("recovery login status = %d body=%v", code3, body3)
	}
	if dataMap(body3)["token"] == nil {
		t.Fatalf("expected token after recovery code, got %v", dataMap(body3))
	}
	code4, body4 := postJSON(t, r, "/api/auth/login/totp", map[string]string{"challenge": challenge, "recovery_code": codes[0]})
	if code4 == http.StatusOK {
		t.Fatalf("recovery code must be single use, got %v", body4)
	}
}

func confirmCodeAt(secret string, at time.Time) string {
	code, _ := appauth.TOTPCode(secret, appauth.TOTPStep(at))
	return code
}
