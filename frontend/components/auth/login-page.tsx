"use client"

import { useEffect, useState, type FormEvent } from "react"
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Button } from "@/components/ui/button"
import { useAuth } from "@/lib/auth-context"
import { useAppVersion } from "@/lib/queries"
import type { ApiError } from "@/lib/api"

export function LoginPage() {
  const { login, loginTOTP } = useAuth()
  const appVersion = useAppVersion()
  const [username, setUsername] = useState("")
  const [password, setPassword] = useState("")
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [challenge, setChallenge] = useState<string | null>(null)
  const [code, setCode] = useState("")
  const [useRecovery, setUseRecovery] = useState(false)
  const appTitle = appVersion.data?.title?.trim() || "UpstreamOps"

  useEffect(() => {
    document.title = appTitle
  }, [appTitle])

  async function handleSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault()
    setError(null)
    setSubmitting(true)
    try {
      if (challenge) {
        try {
          await loginTOTP(challenge, useRecovery ? "" : code.trim(), useRecovery ? code.trim() : undefined)
          return
        } catch (err) {
          const e = err as ApiError
          if (e.status === 401) {
            setError("验证码不正确或已过期")
          } else {
            setError(e.message || "验证失败")
          }
          return
        }
      }
      const outcome = await login(username.trim(), password)
      if (outcome.totpRequired) {
        setChallenge(outcome.challenge)
        setCode("")
        setError(null)
      }
    } catch (err) {
      const e = err as ApiError
      if (e.status === 401) {
        setError("账号或密码错误")
      } else {
        setError(e.message || "登录失败")
      }
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="flex min-h-screen items-center justify-center bg-background px-4">
      <Card className="w-full max-w-sm py-6">
        <CardHeader className="space-y-1.5">
          <CardTitle className="text-2xl">{appTitle}</CardTitle>
          <CardDescription>登录后台，监控渠道余额和倍率。</CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleSubmit} className="space-y-4">
            <div className="space-y-2">
              <Label htmlFor="username">账号</Label>
              <Input
                id="username"
                name="username"
                autoComplete="username"
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                required
                disabled={submitting}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="password">密码</Label>
              <Input
                id="password"
                name="password"
                type="password"
                autoComplete="current-password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                required
                disabled={submitting}
              />
            </div>
            {challenge ? (
              <div className="space-y-2">
                <Label htmlFor="totp-code">
                  {useRecovery ? "恢复码" : "两步验证码"}
                </Label>
                <Input
                  id="totp-code"
                  name="totp-code"
                  inputMode={useRecovery ? "text" : "numeric"}
                  autoComplete={useRecovery ? "one-time-code" : "one-time-code"}
                  placeholder={useRecovery ? "XXXXX-XXXXX" : "6 位数字"}
                  value={code}
                  onChange={(e) => setCode(e.target.value)}
                  required
                  disabled={submitting}
                />
                <button
                  type="button"
                  className="text-xs text-muted-foreground underline"
                  onClick={() => { setUseRecovery((v) => !v); setCode(""); setError(null) }}
                >
                  {useRecovery ? "改用验证器验证码" : "使用恢复码"}
                </button>
              </div>
            ) : null}
            {error ? (
              <p className="text-sm text-destructive" role="alert">
                {error}
              </p>
            ) : null}
            <Button type="submit" className="w-full" disabled={submitting}>
              {submitting ? "验证中…" : challenge ? "验证" : "登录"}
            </Button>
            {challenge ? (
              <button
                type="button"
                className="w-full text-xs text-muted-foreground underline"
                onClick={() => { setChallenge(null); setCode(""); setPassword(""); setError(null) }}
              >
                返回重新输入账号密码
              </button>
            ) : null}
          </form>
        </CardContent>
      </Card>
    </div>
  )
}
