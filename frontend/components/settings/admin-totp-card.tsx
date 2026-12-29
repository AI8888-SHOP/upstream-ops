"use client"

import { useCallback, useEffect, useState } from "react"
import QRCode from "qrcode"
import { ShieldCheck, ShieldOff, Copy, KeyRound } from "lucide-react"
import { toast } from "sonner"
import { Button } from "@/components/ui/button"
import { Badge } from "@/components/ui/badge"
import { Input } from "@/components/ui/input"
import { apiFetch } from "@/lib/api"

interface TOTPStatus {
  enabled: boolean
  confirmed_at?: string
  last_used_at?: string
  recovery_remaining: number
}

interface SetupResponse {
  secret: string
  otpauth_uri: string
}

/**
 * 系统设置里的两步验证卡片。
 *
 * 绑定流程刻意做成两步：先拿到密钥并扫码，再提交一次有效验证码才算启用。
 * 这样即使中途放弃也不会把自己锁在门外。恢复码只在确认成功后显示一次。
 */
export function AdminTOTPCard() {
  const [status, setStatus] = useState<TOTPStatus | null>(null)
  const [setup, setSetup] = useState<SetupResponse | null>(null)
  const [qr, setQr] = useState<string | null>(null)
  const [code, setCode] = useState("")
  const [disableCode, setDisableCode] = useState("")
  const [disabling, setDisabling] = useState(false)
  const [recoveryCodes, setRecoveryCodes] = useState<string[] | null>(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(async () => {
    try {
      const res = await apiFetch<TOTPStatus>("/auth/totp")
      setStatus(res)
    } catch {
      setStatus(null)
    }
  }, [])

  useEffect(() => {
    void load()
  }, [load])

  useEffect(() => {
    if (!setup) {
      setQr(null)
      return
    }
    let cancelled = false
    QRCode.toDataURL(setup.otpauth_uri, { margin: 1, width: 192 })
      .then((url) => {
        if (!cancelled) setQr(url)
      })
      .catch(() => {
        if (!cancelled) setQr(null)
      })
    return () => {
      cancelled = true
    }
  }, [setup])

  async function beginSetup() {
    setBusy(true)
    setError(null)
    try {
      const res = await apiFetch<SetupResponse>("/auth/totp/setup", { method: "POST" })
      setSetup(res)
      setCode("")
      setRecoveryCodes(null)
    } catch (err) {
      setError(err instanceof Error ? err.message : "生成密钥失败")
    } finally {
      setBusy(false)
    }
  }

  async function confirmSetup() {
    if (!setup) return
    setBusy(true)
    setError(null)
    try {
      const res = await apiFetch<{ enabled: boolean; recovery_codes: string[] }>(
        "/auth/totp/confirm",
        {
          method: "POST",
          body: JSON.stringify({ secret: setup.secret, code: code.trim() }),
        },
      )
      setRecoveryCodes(res.recovery_codes ?? [])
      setSetup(null)
      setCode("")
      toast.success("两步验证已启用")
      await load()
    } catch (err) {
      setError(err instanceof Error ? err.message : "验证码不正确")
    } finally {
      setBusy(false)
    }
  }

  async function disable() {
    setBusy(true)
    setError(null)
    try {
      await apiFetch("/auth/totp/disable", {
        method: "POST",
        body: JSON.stringify({ code: disableCode.trim() }),
      })
      setDisableCode("")
      setDisabling(false)
      setRecoveryCodes(null)
      toast.success("两步验证已关闭")
      await load()
    } catch (err) {
      setError(err instanceof Error ? err.message : "验证码不正确")
    } finally {
      setBusy(false)
    }
  }

  async function copy(text: string, label: string) {
    try {
      await navigator.clipboard.writeText(text)
      toast.success(label + "已复制")
    } catch {
      toast.error("复制失败，请手动选择文本")
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-2">
        {status?.enabled ? (
          <Badge className="border-emerald-200 bg-emerald-50 text-emerald-700">
            <ShieldCheck className="mr-1 size-3" />
            已启用
          </Badge>
        ) : (
          <Badge variant="outline" className="text-muted-foreground">
            <ShieldOff className="mr-1 size-3" />
            未启用
          </Badge>
        )}
        {status?.enabled ? (
          <span className="text-xs text-muted-foreground">
            剩余恢复码 {status.recovery_remaining} 个
          </span>
        ) : null}
      </div>

      {!status?.enabled && !setup ? (
        <>
          <p className="text-sm text-muted-foreground">
            启用后登录需要额外输入验证器生成的 6 位验证码，即使密码泄露也无法直接进入后台。
          </p>
          <Button onClick={beginSetup} disabled={busy}>
            <KeyRound className="mr-2 size-4" />
            绑定验证器
          </Button>
        </>
      ) : null}

      {setup ? (
        <div className="space-y-4 rounded-xl border border-border p-4">
          <p className="text-sm text-muted-foreground">
            用 Google Authenticator、1Password 或 Microsoft Authenticator 扫描二维码，然后输入它显示的 6 位验证码完成绑定。
          </p>
          <div className="flex flex-wrap items-start gap-4">
            {qr ? (
              <img src={qr} alt="两步验证二维码" className="size-48 rounded-lg border border-border bg-white p-2" />
            ) : (
              <div className="flex size-48 items-center justify-center rounded-lg border border-dashed border-border text-xs text-muted-foreground">
                二维码生成中…
              </div>
            )}
            <div className="min-w-[220px] flex-1 space-y-2">
              <p className="text-xs text-muted-foreground">无法扫码时手动输入密钥：</p>
              <div className="flex items-center gap-2">
                <code className="flex-1 break-all rounded-md bg-muted px-2 py-1 font-mono text-xs">
                  {setup.secret}
                </code>
                <Button size="sm" variant="outline" onClick={() => copy(setup.secret, "密钥")}>
                  <Copy className="size-3.5" />
                </Button>
              </div>
              <div className="space-y-2 pt-2">
                <Input
                  value={code}
                  onChange={(e) => setCode(e.target.value)}
                  placeholder="输入 6 位验证码"
                  inputMode="numeric"
                  autoComplete="one-time-code"
                />
                <div className="flex gap-2">
                  <Button onClick={confirmSetup} disabled={busy || code.trim().length !== 6}>
                    确认启用
                  </Button>
                  <Button variant="ghost" onClick={() => { setSetup(null); setCode(""); setError(null) }} disabled={busy}>
                    取消
                  </Button>
                </div>
              </div>
            </div>
          </div>
        </div>
      ) : null}

      {recoveryCodes ? (
        <div className="space-y-2 rounded-xl border border-amber-200 bg-amber-50 p-4">
          <p className="text-sm font-medium text-amber-900">
            恢复码只显示这一次，请立刻保存到安全的地方
          </p>
          <p className="text-xs text-amber-800">
            丢失验证器时可以各用一次。每个恢复码用掉后即失效，剩余数量会显示在上方。
          </p>
          <div className="grid grid-cols-2 gap-1 font-mono text-xs sm:grid-cols-4">
            {recoveryCodes.map((c) => (
              <span key={c} className="rounded bg-white/70 px-1.5 py-1">{c}</span>
            ))}
          </div>
          <Button size="sm" variant="outline" onClick={() => copy(recoveryCodes.join("\n"), "恢复码")}>
            <Copy className="mr-1 size-3.5" />
            复制全部
          </Button>
        </div>
      ) : null}

      {status?.enabled ? (
        <div className="space-y-2 rounded-xl border border-border p-4">
          <p className="text-sm text-muted-foreground">
            关闭两步验证需要输入当前验证码确认。
          </p>
          {disabling ? (
            <div className="flex flex-wrap gap-2">
              <Input
                className="max-w-[200px]"
                value={disableCode}
                onChange={(e) => setDisableCode(e.target.value)}
                placeholder="当前验证码"
                inputMode="numeric"
                autoComplete="one-time-code"
              />
              <Button variant="destructive" onClick={disable} disabled={busy || disableCode.trim().length !== 6}>
                确认关闭
              </Button>
              <Button variant="ghost" onClick={() => { setDisabling(false); setDisableCode(""); setError(null) }} disabled={busy}>
                取消
              </Button>
            </div>
          ) : (
            <Button variant="outline" onClick={() => setDisabling(true)}>
              <ShieldOff className="mr-2 size-4" />
              关闭两步验证
            </Button>
          )}
        </div>
      ) : null}

      {error ? (
        <p className="text-sm text-destructive" role="alert">{error}</p>
      ) : null}
    </div>
  )
}
