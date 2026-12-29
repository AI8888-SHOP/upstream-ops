// 登录失败限速：密码和验证码都只有很短的熵，必须限制尝试频率。
//
// 以「客户端 IP + 账号」为键做滑动窗口计数：连续失败达到阈值后在窗口内
// 拒绝新的尝试，成功登录清零。进程内实现，重启即清空，对单实例部署足够，
// 多实例部署时每台各自限速仍然是有效的减速带。
package auth

import (
	"sync"
	"time"
)

// LoginThrottle 登录失败限速器。
type LoginThrottle struct {
	mu       sync.Mutex
	attempts map[string]*throttleEntry
	limit    int
	window   time.Duration
	now      func() time.Time
}

type throttleEntry struct {
	count int
	first time.Time
}

// NewLoginThrottle 构造限速器。limit <= 0 时使用默认 8 次 / 10 分钟。
func NewLoginThrottle(limit int, window time.Duration) *LoginThrottle {
	if limit <= 0 {
		limit = 8
	}
	if window <= 0 {
		window = 10 * time.Minute
	}
	return &LoginThrottle{attempts: map[string]*throttleEntry{}, limit: limit, window: window, now: time.Now}
}

// Allow 判断当前是否允许尝试；被锁定时返回剩余等待时间。
func (t *LoginThrottle) Allow(key string) (bool, time.Duration) {
	if t == nil {
		return true, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.attempts[key]
	if !ok {
		return true, 0
	}
	elapsed := t.now().Sub(e.first)
	if elapsed >= t.window {
		delete(t.attempts, key)
		return true, 0
	}
	if e.count < t.limit {
		return true, 0
	}
	return false, t.window - elapsed
}

// Fail 记录一次失败。
func (t *LoginThrottle) Fail(key string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	e, ok := t.attempts[key]
	if !ok || now.Sub(e.first) >= t.window {
		t.attempts[key] = &throttleEntry{count: 1, first: now}
		return
	}
	e.count++
}

// Reset 登录成功后清零。
func (t *LoginThrottle) Reset(key string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.attempts, key)
}
