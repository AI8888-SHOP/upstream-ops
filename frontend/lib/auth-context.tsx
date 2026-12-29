"use client"

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react"
import {
  apiFetch,
  setToken,
  setUnauthorizedHandler,
} from "@/lib/api"

type AuthStatus = "loading" | "anonymous" | "authenticated"

interface AuthContextValue {
  status: AuthStatus
  username: string | null
  /** 后端关闭了鉴权（AUTH_ENABLED=false），整套 UI 当作"已登录"渲染。 */
  authDisabled: boolean
  login: (username: string, password: string) => Promise<LoginOutcome>
  loginTOTP: (challenge: string, code: string, recoveryCode?: string) => Promise<void>
  logout: () => void
}

const AuthContext = createContext<AuthContextValue | null>(null)

interface LoginResponse {
  token?: string
  expires_at?: number
  username: string
  auth_disabled?: boolean
  /** 已启用两步验证：需要拿这张挑战票据去换 token。 */
  totp_required?: boolean
  challenge?: string
}

export type LoginOutcome = { totpRequired: true; challenge: string } | { totpRequired: false }

interface MeResponse {
  username: string
  auth_disabled?: boolean
}

export function AuthProvider({ children }: { children: ReactNode }) {
  // 启动时无论有没有 token 都先 /auth/me 探测一次，因为后端可能开了"无鉴权模式"。
  const [status, setStatus] = useState<AuthStatus>("loading")
  const [username, setUsername] = useState<string | null>(null)
  const [authDisabled, setAuthDisabled] = useState(false)

  useEffect(() => {
    let cancelled = false
    apiFetch<MeResponse>("/auth/me", { skipAuthErrorHandler: true })
      .then((me) => {
        if (cancelled) return
        if (me.auth_disabled) {
          // 后端关了鉴权：清掉本地任何遗留 token，避免下次开启时困惑
          setToken(null)
          setAuthDisabled(true)
          setUsername(me.username)
          setStatus("authenticated")
          return
        }
        // 后端开启鉴权：me 成功说明现有 token 仍有效
        setUsername(me.username)
        setStatus("authenticated")
      })
      .catch(() => {
        if (cancelled) return
        // me 失败：本地 token（如果有）已失效；显示登录页
        setToken(null)
        setUsername(null)
        setStatus("anonymous")
      })
    return () => {
      cancelled = true
    }
  }, [])

  // 注册全局 401 回调：让 apiFetch 在任何业务请求 401 时把我们打回登录页。
  // 鉴权关闭时不可能拿到 401，这里也无害。
  useEffect(() => {
    setUnauthorizedHandler(() => {
      setUsername(null)
      setStatus("anonymous")
    })
    return () => setUnauthorizedHandler(null)
  }, [])

  const login = useCallback(async (u: string, p: string): Promise<LoginOutcome> => {
    const res = await apiFetch<LoginResponse>("/auth/login", {
      method: "POST",
      body: JSON.stringify({ username: u, password: p }),
      skipAuthErrorHandler: true,
    })
    if (res.totp_required && res.challenge) {
      // 密码对但还需要验证码：此时不发 token，前端切到验证码输入。
      return { totpRequired: true, challenge: res.challenge }
    }
    if (res.token) {
      setToken(res.token)
    }
    if (res.auth_disabled) {
      setAuthDisabled(true)
    }
    setUsername(res.username)
    setStatus("authenticated")
    return { totpRequired: false }
  }, [])

  const loginTOTP = useCallback(
    async (challenge: string, code: string, recoveryCode?: string) => {
      const res = await apiFetch<LoginResponse>("/auth/login/totp", {
        method: "POST",
        body: JSON.stringify({
          challenge,
          code: code || undefined,
          recovery_code: recoveryCode || undefined,
        }),
        skipAuthErrorHandler: true,
      })
      if (res.token) setToken(res.token)
      setUsername(res.username)
      setStatus("authenticated")
    },
    [],
  )

  const logout = useCallback(() => {
    // 鉴权关闭时 logout 按钮在 UI 上不会展示，这里仍保留兜底逻辑
    apiFetch("/auth/logout", { method: "POST" }).catch(() => {})
    setToken(null)
    setUsername(null)
    setStatus("anonymous")
  }, [])

  const value = useMemo(
    () => ({ status, username, authDisabled, login, loginTOTP, logout }),
    [status, username, authDisabled, login, loginTOTP, logout],
  )
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext)
  if (!ctx) {
    throw new Error("useAuth must be used within AuthProvider")
  }
  return ctx
}
