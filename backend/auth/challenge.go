// 登录两步验证挑战：密码通过后不直接发 token，而是发一张短期挑战票据，
// 客户端带上 TOTP 验证码换取真正的登录 token。
package auth

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// ChallengeTTL 二次验证挑战的有效期。给用户留出打开手机的时间，同时不让
// 票据长期可用。
const ChallengeTTL = 5 * time.Minute

type challengeClaims struct {
	Sub  string `json:"sub"`
	Exp  int64  `json:"exp"`
	Kind string `json:"kind"`
}

// IssueChallenge 为已通过密码校验的账号签发二次验证挑战票据。
func (s *Service) IssueChallenge(username string, now time.Time) (string, time.Time, error) {
	expiresAt := now.Add(ChallengeTTL)
	body, err := json.Marshal(challengeClaims{
		Sub:  username,
		Exp:  expiresAt.Unix(),
		Kind: "totp",
	})
	if err != nil {
		return "", time.Time{}, err
	}
	// 与登录 token 共用签名密钥，但加 domain 前缀避免票据被当成 token 使用。
	sig := s.mac([]byte("challenge\x00" + string(body)))
	return base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(sig), expiresAt, nil
}

// VerifyChallenge 校验挑战票据并返回账号。
func (s *Service) VerifyChallenge(ticket string, now time.Time) (string, error) {
	parts := strings.Split(ticket, ".")
	if len(parts) != 2 {
		return "", errors.New("malformed challenge")
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", errors.New("malformed challenge")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", errors.New("malformed challenge")
	}
	expected := s.mac([]byte("challenge\x00" + string(body)))
	if subtle.ConstantTimeCompare(sig, expected) != 1 {
		return "", errors.New("bad challenge signature")
	}
	var c challengeClaims
	if err := json.Unmarshal(body, &c); err != nil {
		return "", errors.New("malformed challenge")
	}
	if c.Kind != "totp" {
		return "", errors.New("wrong challenge kind")
	}
	if now.Unix() > c.Exp {
		return "", errors.New("challenge expired")
	}
	if c.Sub != s.username {
		return "", errors.New("unknown subject")
	}
	return c.Sub, nil
}

// CheckPassword 只校验账号密码，不签发 token。供两步验证流程的第一步使用。
func (s *Service) CheckPassword(username, password string) error {
	if subtle.ConstantTimeCompare([]byte(username), []byte(s.username)) != 1 ||
		subtle.ConstantTimeCompare([]byte(password), []byte(s.password)) != 1 {
		return errors.New("invalid username or password")
	}
	return nil
}

// IssueToken 为已通过全部校验的账号签发登录 token。
func (s *Service) IssueToken(now time.Time) (string, time.Time, error) {
	expiresAt := now.Add(s.tokenTTL)
	tok, err := s.sign(claims{Sub: s.username, Exp: expiresAt.Unix()})
	if err != nil {
		return "", time.Time{}, err
	}
	return tok, expiresAt, nil
}
