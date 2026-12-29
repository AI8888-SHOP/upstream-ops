package auth

import (
	"testing"
	"time"
)

func TestTOTPMatchesRFC6238Vector(t *testing.T) {
	// RFC 6238 附录 B 的 SHA1 测试向量（时间窗 1 = 59s），密钥为 ASCII
	// "12345678901234567890" 的 base32。
	secret := "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
	code, err := TOTPCode(secret, 1)
	if err != nil {
		t.Fatalf("totp code: %v", err)
	}
	if code != "287082" {
		t.Fatalf("code = %q, want 287082", code)
	}
}

func TestTOTPVerifyRejectsReplayAndOutOfWindow(t *testing.T) {
	secret, err := GenerateTOTPSecret()
	if err != nil {
		t.Fatalf("generate secret: %v", err)
	}
	now := time.Unix(1_800_000_000, 0)
	step := TOTPStep(now)
	code, err := TOTPCode(secret, step)
	if err != nil {
		t.Fatalf("code: %v", err)
	}
	got, err := VerifyTOTP(secret, code, now, 0)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if got != step {
		t.Fatalf("step = %d, want %d", got, step)
	}
	// 同一验证码不能重复使用。
	if _, err := VerifyTOTP(secret, code, now, got); err == nil {
		t.Fatal("replay should be rejected")
	}
	// 超出前后一个时间窗的验证码不可用。
	far := now.Add(5 * time.Minute)
	if _, err := VerifyTOTP(secret, code, far, 0); err == nil {
		t.Fatal("out-of-window code should be rejected")
	}
}

func TestTOTPVerifyAcceptsAdjacentWindow(t *testing.T) {
	secret, err := GenerateTOTPSecret()
	if err != nil {
		t.Fatalf("generate secret: %v", err)
	}
	now := time.Unix(1_800_000_000, 0)
	prev, err := TOTPCode(secret, TOTPStep(now)-1)
	if err != nil {
		t.Fatalf("code: %v", err)
	}
	if _, err := VerifyTOTP(secret, prev, now, 0); err != nil {
		t.Fatalf("previous window should be accepted: %v", err)
	}
}

func TestRecoveryCodesAreSingleUseHashes(t *testing.T) {
	codes, err := GenerateRecoveryCodes()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if len(codes) != RecoveryCodeCount {
		t.Fatalf("len = %d", len(codes))
	}
	seen := map[string]bool{}
	for _, c := range codes {
		h := HashRecoveryCode("server-secret", c)
		if seen[h] {
			t.Fatal("duplicate hash")
		}
		seen[h] = true
		if HashRecoveryCode("other-secret", c) == h {
			t.Fatal("hash must depend on server secret")
		}
	}
	// 归一化后大小写与分隔符不影响哈希。
	if HashRecoveryCode("s", " abcde-fghij ") != HashRecoveryCode("s", "ABCDEFGHIJ") {
		t.Fatal("normalization mismatch")
	}
}

func TestChallengeTicketIsNotAValidToken(t *testing.T) {
	svc, err := New("admin", "pw", "challenge-test-secret-0123456789ab", time.Hour)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	now := time.Now()
	ticket, _, err := svc.IssueChallenge("admin", now)
	if err != nil {
		t.Fatalf("issue: %v", err)
	}
	if _, err := svc.Verify(ticket); err == nil {
		t.Fatal("challenge must not verify as a login token")
	}
	sub, err := svc.VerifyChallenge(ticket, now)
	if err != nil || sub != "admin" {
		t.Fatalf("verify challenge: %v sub=%q", err, sub)
	}
	if _, err := svc.VerifyChallenge(ticket, now.Add(ChallengeTTL+time.Minute)); err == nil {
		t.Fatal("expired challenge must be rejected")
	}
}

func TestLoginThrottleBlocksAfterLimit(t *testing.T) {
	th := NewLoginThrottle(2, time.Minute)
	key := "1.2.3.4|admin"
	if ok, _ := th.Allow(key); !ok {
		t.Fatal("first attempt should pass")
	}
	th.Fail(key)
	th.Fail(key)
	if ok, wait := th.Allow(key); ok || wait <= 0 {
		t.Fatalf("should be blocked with wait, got ok=%v wait=%v", ok, wait)
	}
	th.Reset(key)
	if ok, _ := th.Allow(key); !ok {
		t.Fatal("reset should clear the counter")
	}
}
