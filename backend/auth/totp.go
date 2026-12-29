// TOTP（RFC 6238）实现：后台管理员登录的第二因子。
//
// 参数取业界默认：SHA1 / 6 位 / 30 秒，与 Google Authenticator、1Password、
// Microsoft Authenticator 兼容。校验允许前后各一个时间窗以容忍时钟漂移，
// 并通过记录已用时间窗阻止同一验证码被重放。
package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	// TOTPPeriod 单个验证码有效期。
	TOTPPeriod = 30 * time.Second
	// TOTPDigits 验证码位数。
	TOTPDigits = 6
	// TOTPSkew 允许前后偏移的时间窗数量。
	TOTPSkew = 1
	// RecoveryCodeCount 一次性恢复码数量。
	RecoveryCodeCount = 8

	totpSecretBytes = 20
)

// ErrInvalidTOTP 表示验证码不匹配。
var ErrInvalidTOTP = errors.New("invalid verification code")

var totpBase32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// GenerateTOTPSecret 生成新的 base32 密钥（无填充，便于手抄与二维码编码）。
func GenerateTOTPSecret() (string, error) {
	raw := make([]byte, totpSecretBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return totpBase32.EncodeToString(raw), nil
}

// NormalizeTOTPSecret 归一化密钥输入：去空白、转大写、去填充。
func NormalizeTOTPSecret(secret string) string {
	s := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(secret), " ", ""))
	return strings.TrimRight(s, "=")
}

// TOTPURI 生成供 Authenticator 扫描的 otpauth URI。
func TOTPURI(issuer, account, secret string) string {
	label := url.PathEscape(issuer + ":" + account)
	q := url.Values{}
	q.Set("secret", NormalizeTOTPSecret(secret))
	q.Set("issuer", issuer)
	q.Set("algorithm", "SHA1")
	q.Set("digits", fmt.Sprint(TOTPDigits))
	q.Set("period", fmt.Sprint(int(TOTPPeriod.Seconds())))
	return "otpauth://totp/" + label + "?" + q.Encode()
}

// TOTPStep 返回给定时刻所属的时间窗序号。
func TOTPStep(t time.Time) int64 { return t.Unix() / int64(TOTPPeriod.Seconds()) }

func decodeTOTPSecret(secret string) ([]byte, error) {
	s := NormalizeTOTPSecret(secret)
	if s == "" {
		return nil, errors.New("empty totp secret")
	}
	if rem := len(s) % 8; rem != 0 {
		s += strings.Repeat("=", 8-rem)
	}
	key, err := base32.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("decode totp secret: %w", err)
	}
	if len(key) == 0 {
		return nil, errors.New("empty totp secret")
	}
	return key, nil
}

// TOTPCode 计算指定时间窗的验证码。
func TOTPCode(secret string, step int64) (string, error) {
	key, err := decodeTOTPSecret(secret)
	if err != nil {
		return "", err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(step))
	mac := hmac.New(sha1.New, key)
	mac.Write(buf[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	code := (int32(sum[offset]&0x7f) << 24) |
		(int32(sum[offset+1]) << 16) |
		(int32(sum[offset+2]) << 8) |
		int32(sum[offset+3])
	mod := int32(1)
	for i := 0; i < TOTPDigits; i++ {
		mod *= 10
	}
	return fmt.Sprintf("%0*d", TOTPDigits, code%mod), nil
}

// VerifyTOTP 校验验证码并返回命中的时间窗。lastStep > 0 时要求命中窗口大于
// lastStep，避免同一验证码重复使用。
func VerifyTOTP(secret, code string, now time.Time, lastStep int64) (int64, error) {
	code = strings.TrimSpace(code)
	if len(code) != TOTPDigits {
		return 0, ErrInvalidTOTP
	}
	for _, r := range code {
		if r < '0' || r > '9' {
			return 0, ErrInvalidTOTP
		}
	}
	base := TOTPStep(now)
	for delta := -TOTPSkew; delta <= TOTPSkew; delta++ {
		step := base + int64(delta)
		if step <= lastStep {
			continue
		}
		want, err := TOTPCode(secret, step)
		if err != nil {
			return 0, err
		}
		if subtle.ConstantTimeCompare([]byte(want), []byte(code)) == 1 {
			return step, nil
		}
	}
	return 0, ErrInvalidTOTP
}

// GenerateRecoveryCodes 生成一次性恢复码明文（调用方只应保存哈希）。
func GenerateRecoveryCodes() ([]string, error) {
	codes := make([]string, 0, RecoveryCodeCount)
	for i := 0; i < RecoveryCodeCount; i++ {
		raw := make([]byte, 5)
		if _, err := rand.Read(raw); err != nil {
			return nil, err
		}
		s := totpBase32.EncodeToString(raw)
		codes = append(codes, s[:5]+"-"+s[5:])
	}
	return codes, nil
}

// NormalizeRecoveryCode 归一化恢复码输入。
func NormalizeRecoveryCode(code string) string {
	s := strings.ToUpper(strings.TrimSpace(code))
	s = strings.ReplaceAll(s, "-", "")
	return strings.ReplaceAll(s, " ", "")
}

// HashRecoveryCode 用服务端 secret 做 HMAC-SHA256，避免明文落库。
func HashRecoveryCode(secretKey, code string) string {
	m := hmac.New(sha256.New, []byte(secretKey))
	m.Write([]byte(NormalizeRecoveryCode(code)))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}
