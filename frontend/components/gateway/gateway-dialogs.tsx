import { toast } from "sonner"
import { CandyCheckSettings } from "./candy-check-settings"
import {
  CheckCircle2,
  Copy,
  FlaskConical,
  Loader2,
  Play,
  Search,
  Unlock,
  XCircle,
} from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { Textarea } from "@/components/ui/textarea"
import { copyText } from "@/lib/clipboard"
import { cn } from "@/lib/utils"
import type {
  GatewayEnsureKeysResult,
  GatewayGroup,
  GatewayKey,
  GatewayModelListItem,
  GatewayModelSyncResult,
  GatewayModelTestResult,
  GatewayRoute,
  GatewayRouteSourceKind,
  ModelDefaultPrice,
} from "@/lib/api-types"
import {
  API_KEY_LENS,
  type APIKeyLen,
  findSourceTest,
  isRouteTempPaused,
  isCacheHealthBlacklisted,
  isModelCooldownActive,
  modelProbeProtocolLabel,
  modelProbeStatusLabel,
  perTokenToMTok,
  resolveModelSources,
  routeModelCooldownEntries,
  routeSourceKind,
  sourceTagTone,
  testBusyKey,
  type GroupFormState,
  type KeyFormState,
} from "./gateway-utils"

export function ModelTestDialog({
  open,
  onOpenChange,
  modelTestTarget,
  modelTestDialogResults,
  modelTesting,
  routeDrafts,
  channelNameByID,
  providerNameByID,
  onRunModelTest,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  modelTestTarget: GatewayModelListItem | null
  modelTestDialogResults: GatewayModelTestResult[]
  modelTesting: string | null
  routeDrafts: Partial<GatewayRoute>[]
  channelNameByID: Map<number, string>
  providerNameByID?: Map<number, string>
  onRunModelTest: (routeID?: number) => void
}) {
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        onOpenChange(next)
      }}
    >
      <DialogContent className="flex max-h-[min(85dvh,720px)] w-[calc(100vw-1.5rem)] max-w-2xl min-w-0 flex-col gap-3 overflow-hidden">
        <DialogHeader className="min-w-0 shrink-0 space-y-1.5">
          <DialogTitle className="flex items-center gap-2">
            <FlaskConical className="size-4 shrink-0" />
            测试模型
          </DialogTitle>
          <DialogDescription className="min-w-0 break-words">
            {modelTestTarget ? (
              <>
                向各渠道发送最小探测，验证{" "}
                <code className="inline-block max-w-full break-all rounded bg-muted px-1 text-xs">
                  {modelTestTarget.id}
                </code>{" "}
                是否可用。多路由可批量或逐条测试。
              </>
            ) : (
              "选择模型后测试可用性"
            )}
          </DialogDescription>
        </DialogHeader>

        {modelTestTarget ? (
          (() => {
            const sources = resolveModelSources(
              modelTestTarget,
              routeDrafts,
              channelNameByID,
              providerNameByID,
            )
            const results = modelTestDialogResults
            const okN = results.filter((t) => t.ok).length
            const batchBusy =
              modelTesting === testBusyKey(modelTestTarget.id)
            return (
              <>
                <div className="flex min-w-0 shrink-0 flex-wrap items-center justify-between gap-2">
                  <div className="min-w-0 text-xs text-muted-foreground">
                    {sources.length} 个来源
                    {results.length > 0 ? (
                      <span
                        className={cn(
                          "ml-2 font-medium",
                          okN === results.length
                            ? "text-emerald-600 dark:text-emerald-400"
                            : okN > 0
                              ? "text-amber-600 dark:text-amber-400"
                              : "text-destructive",
                        )}
                      >
                        最近 {okN}/{results.length} 可用
                      </span>
                    ) : null}
                  </div>
                  <Button
                    size="sm"
                    className="shrink-0"
                    disabled={!!modelTesting || sources.length === 0}
                    onClick={() => void onRunModelTest()}
                  >
                    {batchBusy ? (
                      <Loader2 className="size-3.5 animate-spin" />
                    ) : (
                      <FlaskConical className="size-3.5" />
                    )}
                    {sources.length > 1 ? "批量测试全部" : "开始测试"}
                  </Button>
                </div>

                <div className="min-h-0 min-w-0 flex-1 overflow-y-auto overflow-x-hidden">
                  {sources.length === 0 ? (
                    <div className="rounded-md border px-4 py-10 text-center text-sm text-muted-foreground">
                      暂无关联路由。请先在「路由」中配置渠道/直连并启用，自定义模型会自动关联全部启用路由。
                    </div>
                  ) : (
                    <ul className="space-y-2">
                      {sources.map((s) => {
                        const tr = findSourceTest(s, results)
                        const tone = sourceTagTone(tr)
                        const singleBusy =
                          s.route_id != null &&
                          modelTesting ===
                            testBusyKey(modelTestTarget.id, s.route_id)
                        return (
                          <li
                            key={s.key}
                            className="min-w-0 rounded-lg border border-border bg-card p-3"
                          >
                            <div className="flex min-w-0 items-start justify-between gap-2">
                              <div className="min-w-0 flex-1 space-y-1">
                                <Badge
                                  variant="outline"
                                  className={cn(
                                    "max-w-full whitespace-normal break-all px-1.5 py-0.5 text-[11px] font-normal",
                                    tone.className,
                                  )}
                                >
                                  {s.label}
                                </Badge>
                                {tr?.upstream_model &&
                                tr.upstream_model !== modelTestTarget.id ? (
                                  <div className="break-all text-[11px] text-muted-foreground">
                                    上游 {tr.upstream_model}
                                  </div>
                                ) : null}
                              </div>
                              <Button
                                size="sm"
                                variant="outline"
                                className="shrink-0"
                                disabled={!!modelTesting || s.route_id == null}
                                title={
                                  s.route_id == null
                                    ? "缺少路由 ID，请重新同步模型"
                                    : undefined
                                }
                                onClick={() =>
                                  s.route_id != null && void onRunModelTest(s.route_id)
                                }
                              >
                                {singleBusy ? (
                                  <Loader2 className="size-3.5 animate-spin" />
                                ) : (
                                  <FlaskConical className="size-3.5" />
                                )}
                                测试
                              </Button>
                            </div>

                            <div className="mt-2 min-w-0">
                              {!tr ? (
                                <span className="text-xs text-muted-foreground">未测试</span>
                              ) : tr.ok ? (
                                <div className="space-y-0.5 text-xs">
                                  <div className="inline-flex items-center gap-1 font-medium text-emerald-600 dark:text-emerald-400">
                                    <CheckCircle2 className="size-3.5 shrink-0" />
                                    可用 · {tr.latency_ms}ms
                                    {tr.status_code ? ` · HTTP ${tr.status_code}` : ""}
                                  </div>
                                </div>
                              ) : (
                                <div className="min-w-0 space-y-1.5 text-xs">
                                  <div className="inline-flex items-center gap-1 font-medium text-destructive">
                                    <XCircle className="size-3.5 shrink-0" />
                                    失败
                                    {tr.status_code ? ` · ${tr.status_code}` : ""}
                                  </div>
                                  {tr.error ? (
                                    <pre
                                      className="max-h-28 w-full max-w-full overflow-x-hidden overflow-y-auto whitespace-pre-wrap break-words rounded-md border border-destructive/20 bg-destructive/5 px-2.5 py-2 font-mono text-[11px] leading-relaxed text-muted-foreground [overflow-wrap:anywhere]"
                                      title={tr.error}
                                    >
                                      {tr.error}
                                    </pre>
                                  ) : null}
                                </div>
                              )}
                            </div>
                          </li>
                        )
                      })}
                    </ul>
                  )}
                </div>
              </>
            )
          })()
        ) : null}

        <DialogFooter className="shrink-0">
          <Button
            variant="outline"
            onClick={() => onOpenChange(false)}
            disabled={!!modelTesting}
          >
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
export function RoutePauseErrorDialog({
  pauseErrorRoute,
  onClose,
  onClearPause,
  onProbeModelCooldown,
  onClearCacheHealth,
}: {
  pauseErrorRoute: Partial<GatewayRoute> | null
  onClose: () => void
  onClearPause: (id: number) => void
  onProbeModelCooldown?: (routeID: number, model: string) => void
  onClearCacheHealth?: (sourceKind: GatewayRouteSourceKind, sourceID: number, gatewayGroupID?: number, routeID?: number) => void
}) {
  const modelCooldowns = pauseErrorRoute
    ? routeModelCooldownEntries(pauseErrorRoute)
    : []
  const cacheHealthBlacklisted = pauseErrorRoute
    ? isCacheHealthBlacklisted(pauseErrorRoute)
    : false
  const cacheHealthSourceKind = pauseErrorRoute
    ? routeSourceKind(pauseErrorRoute)
    : "monitor"
  const cacheHealthSourceID = pauseErrorRoute
    ? cacheHealthSourceKind === "provider"
      ? Number(pauseErrorRoute.gateway_provider_id) || 0
      : Number(pauseErrorRoute.source_channel_id) || 0
    : 0
  return (
    <Dialog
      open={!!pauseErrorRoute}
      onOpenChange={(next) => {
        if (!next) onClose()
      }}
    >
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>路由限制详情</DialogTitle>
          <DialogDescription>
            展示上游失败冷却和缓存健康限制。失败详情会保留到手动清除、连续 3 次成功自动清除，或下次失败覆盖。
          </DialogDescription>
        </DialogHeader>
        {pauseErrorRoute ? (
          <div className="space-y-3 text-sm">
            <div className="grid gap-2 sm:grid-cols-2">
              <div>
                <div className="text-[11px] text-muted-foreground">上游 Key</div>
                <div className="break-all font-medium">
                  {pauseErrorRoute.source_api_key_name || "—"}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">Route ID</div>
                <div className="font-mono tabular-nums">
                  {pauseErrorRoute.id ?? "—"}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">请求时间</div>
                <div className="font-mono text-xs">
                  {pauseErrorRoute.temp_unschedulable_at
                    ? new Date(pauseErrorRoute.temp_unschedulable_at).toLocaleString(
                        "zh-CN",
                      )
                    : "—"}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">请求 ID</div>
                <div className="break-all font-mono text-xs">
                  {pauseErrorRoute.temp_unschedulable_request_id?.trim() || "—"}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">调度状态</div>
                <div>
                  {isRouteTempPaused(pauseErrorRoute.temp_unschedulable_until)
                    ? "暂停中（不参与调度）"
                    : "已恢复（可调度）"}
                </div>
              </div>
              <div>
                <div className="text-[11px] text-muted-foreground">暂停至</div>
                <div className="font-mono text-xs">
                  {pauseErrorRoute.temp_unschedulable_until
                    ? new Date(pauseErrorRoute.temp_unschedulable_until).toLocaleString(
                        "zh-CN",
                      )
                    : "—"}
                </div>
              </div>
            </div>
            {modelCooldowns.length > 0 ? (
              <div className="space-y-1 rounded-md border bg-muted/20 p-3">
                <div className="text-[11px] text-muted-foreground">模型级冷却</div>
                <div className="space-y-2">
                  {modelCooldowns.map((cooldown) => {
                    const active = isModelCooldownActive(cooldown)
                    const timedPause = isRouteTempPaused(cooldown.temp_unschedulable_until)
                    return (
                      <div
                        key={`${cooldown.route_id}-${cooldown.model}`}
                        className="rounded border bg-background/60 p-2"
                      >
                        <div className="flex flex-wrap items-center gap-2">
                          <Badge
                            variant={active ? "destructive" : "secondary"}
                            className="px-1.5 text-[10px]"
                          >
                            {cooldown.probe_status === "probing"
                              ? "探测中"
                              : timedPause
                                ? "冷却中"
                                : active
                                  ? "等待探测"
                                  : "已恢复"}
                          </Badge>
                          <span className="font-medium break-all">{cooldown.model}</span>
                          {timedPause && cooldown.temp_unschedulable_until ? (
                            <span className="font-mono text-[11px] text-muted-foreground">
                              冷却至 {new Date(cooldown.temp_unschedulable_until).toLocaleString("zh-CN")}
                            </span>
                          ) : null}
                          {active && onProbeModelCooldown && pauseErrorRoute.id ? (
                            <Button
                              type="button"
                              size="sm"
                              variant="ghost"
                              className="h-6 gap-1 px-1.5 text-[10px]"
                              title="立即探测该模型"
                              onClick={() => {
                                onClose()
                                onProbeModelCooldown(pauseErrorRoute.id as number, cooldown.model)
                              }}
                            >
                              <Play className="size-3" /> 探测
                            </Button>
                          ) : null}
                        </div>
                        {cooldown.temp_unschedulable_reason ? (
                          <div className="mt-1 break-all text-[11px] text-muted-foreground">
                            {cooldown.temp_unschedulable_reason}
                          </div>
                        ) : null}
                        {cooldown.temp_unschedulable_request_id ? (
                          <div className="mt-1 break-all font-mono text-[10px] text-muted-foreground">
                            request_id: {cooldown.temp_unschedulable_request_id}
                          </div>
                        ) : null}
                        {cooldown.probe_status || cooldown.next_probe_at || cooldown.last_probe_at ? (
                          <div className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-[10px] text-muted-foreground">
                            <span>探测状态：{modelProbeStatusLabel(cooldown.probe_status)}</span>
                            {cooldown.probe_inbound_protocol ? (
                              <span>协议：{modelProbeProtocolLabel(cooldown.probe_inbound_protocol)}</span>
                            ) : null}
                            {cooldown.next_probe_at ? (
                              <span>下次：{new Date(cooldown.next_probe_at).toLocaleString("zh-CN")}</span>
                            ) : null}
                            {cooldown.last_probe_at ? (
                              <span>最近：{new Date(cooldown.last_probe_at).toLocaleString("zh-CN")}</span>
                            ) : null}
                          </div>
                        ) : null}
                        {cooldown.probe_last_error ? (
                          <div className="mt-1 break-all text-[11px] text-red-600 dark:text-red-400">
                            探测错误：{cooldown.probe_last_error}
                          </div>
                        ) : null}
                      </div>
                    )
                  })}
                </div>
              </div>
            ) : null}
            {pauseErrorRoute.cache_health_blacklisted_until ? (
              <div className="rounded-md border bg-muted/20 p-3 text-[11px]">
                <div className="flex flex-wrap items-center gap-2">
                  <Badge
                    variant={cacheHealthBlacklisted ? "destructive" : "secondary"}
                    className="px-1.5 text-[10px]"
                  >
                    {cacheHealthBlacklisted ? "缓存限制中" : "缓存限制已恢复"}
                  </Badge>
                  <span className="font-mono text-muted-foreground">
                    截止 {new Date(pauseErrorRoute.cache_health_blacklisted_until).toLocaleString("zh-CN")}
                  </span>
                  {cacheHealthBlacklisted &&
                  onClearCacheHealth &&
                  cacheHealthSourceID > 0 ? (
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      className="h-6 gap-1 px-1.5 text-xs"
                      onClick={() => {
                        onClose()
                        onClearCacheHealth(
                          cacheHealthSourceKind,
                          cacheHealthSourceID,
                          Number(pauseErrorRoute.gateway_group_id) || 0,
                          Number(pauseErrorRoute.id) || 0,
                        )
                      }}
                    >
                      <Unlock className="size-3" /> 解除缓存限制
                    </Button>
                  ) : null}
                </div>
                {pauseErrorRoute.cache_health_blacklist_reason ? (
                  <div className="mt-1 break-all text-muted-foreground">
                    {pauseErrorRoute.cache_health_blacklist_reason}
                  </div>
                ) : null}
              </div>
            ) : null}
            <div>
              <div className="mb-1 flex items-center justify-between gap-2">
                <div className="text-[11px] text-muted-foreground">错误信息</div>
                {pauseErrorRoute.temp_unschedulable_reason ? (
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    className="h-6 px-2 text-xs"
                    onClick={() => {
                      const meta = [
                        `request_time: ${
                          pauseErrorRoute.temp_unschedulable_at
                            ? new Date(
                                pauseErrorRoute.temp_unschedulable_at,
                              ).toLocaleString("zh-CN")
                            : "—"
                        }`,
                        `request_id: ${
                          pauseErrorRoute.temp_unschedulable_request_id?.trim() ||
                          "—"
                        }`,
                        `route_id: ${pauseErrorRoute.id ?? "—"}`,
                        `source_key: ${
                          pauseErrorRoute.source_api_key_name || "—"
                        }`,
                        "",
                        pauseErrorRoute.temp_unschedulable_reason || "",
                      ].join("\n")
                      void copyText(meta)
                        .then(() => toast.success("已复制错误信息"))
                        .catch(() => toast.error("复制失败"))
                    }}
                  >
                    <Copy className="size-3" /> 复制
                  </Button>
                ) : null}
              </div>
              <pre className="max-h-64 overflow-auto whitespace-pre-wrap break-all rounded-md border bg-muted/30 p-3 font-mono text-[12px] leading-5 text-red-700 dark:text-red-300">
                {pauseErrorRoute.temp_unschedulable_reason?.trim() ||
                  "（无错误详情；若此前已自动清空，请看「使用记录」失败行）"}
              </pre>
            </div>
          </div>
        ) : null}
        <DialogFooter className="gap-2 sm:justify-between">
          <Button
            type="button"
            variant="outline"
            disabled={!pauseErrorRoute?.id}
            onClick={() => {
              const id = pauseErrorRoute?.id
              if (!id) return
              onClose()
              void onClearPause(id)
            }}
          >
            解除全部冷却
          </Button>
          <Button type="button" onClick={onClose}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function EnsureKeysResultDialog({
  open,
  onOpenChange,
  ensureKeysResult,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  ensureKeysResult: GatewayEnsureKeysResult | null
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="flex max-h-[min(85dvh,640px)] w-full max-w-lg flex-col gap-3 overflow-hidden sm:max-w-xl">
        <DialogHeader className="shrink-0">
          <DialogTitle>确保上游密钥</DialogTitle>
          <DialogDescription>
            单条失败已跳过，不影响其它路由。Key 名按「渠道 + 源分组」统一，跨网关组可复用。
          </DialogDescription>
        </DialogHeader>
        {ensureKeysResult ? (
          <div className="min-h-0 flex-1 space-y-3 overflow-y-auto">
            <div className="flex flex-wrap gap-2 text-xs">
              <span className="rounded-md bg-emerald-100 px-2 py-1 text-emerald-800 dark:bg-emerald-900/40 dark:text-emerald-200">
                成功 {ensureKeysResult.ok_count}
              </span>
              <span className="rounded-md bg-red-100 px-2 py-1 text-red-800 dark:bg-red-900/40 dark:text-red-200">
                失败 {ensureKeysResult.fail_count}
              </span>
              <span className="rounded-md bg-muted px-2 py-1 text-muted-foreground">
                跳过 {ensureKeysResult.skip_count}
              </span>
            </div>
            <div className="overflow-x-auto rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>来源</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead>Key 名</TableHead>
                    <TableHead>说明</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {(ensureKeysResult.routes ?? []).map((r) => (
                    <TableRow key={r.route_id}>
                      <TableCell className="text-sm">
                        <div className="font-medium">
                          {r.label || `route#${r.route_id}`}
                        </div>
                        <div className="text-[11px] text-muted-foreground">
                          {r.source_kind === "provider" ? "直连" : "监控"}
                          {r.route_id ? ` · #${r.route_id}` : ""}
                        </div>
                      </TableCell>
                      <TableCell>
                        {r.skipped ? (
                          <Badge variant="secondary">跳过</Badge>
                        ) : r.ok ? (
                          <Badge className="bg-emerald-600 hover:bg-emerald-600">
                            成功
                          </Badge>
                        ) : (
                          <Badge variant="destructive">失败</Badge>
                        )}
                      </TableCell>
                      <TableCell className="max-w-[10rem] font-mono text-[11px]">
                        <span className="line-clamp-2 break-all" title={r.key_name}>
                          {r.key_name || "—"}
                        </span>
                      </TableCell>
                      <TableCell className="max-w-[12rem] text-xs text-muted-foreground">
                        <span
                          className="line-clamp-3 break-all"
                          title={r.error || r.skip_reason}
                        >
                          {r.error || r.skip_reason || (r.ok ? "已写入路由" : "—")}
                        </span>
                      </TableCell>
                    </TableRow>
                  ))}
                  {(ensureKeysResult.routes ?? []).length === 0 && (
                    <TableRow>
                      <TableCell
                        colSpan={4}
                        className="text-center text-muted-foreground"
                      >
                        组内无路由
                      </TableCell>
                    </TableRow>
                  )}
                </TableBody>
              </Table>
            </div>
          </div>
        ) : null}
        <DialogFooter className="shrink-0">
          <Button onClick={() => onOpenChange(false)}>关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function ModelSyncResultDialog({
  open,
  onOpenChange,
  modelSyncResult,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  modelSyncResult: GatewayModelSyncResult | null
}) {
  const failedRoutes = (modelSyncResult?.routes ?? []).filter(
    (r) => !r.ok && !r.skipped && (r.error || "").trim(),
  )

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="flex max-h-[min(90dvh,720px)] w-full max-w-lg flex-col gap-3 overflow-hidden sm:max-w-2xl">
        <DialogHeader className="shrink-0">
          <DialogTitle>模型同步结果</DialogTitle>
          <DialogDescription>
            失败渠道已跳过，不影响其它渠道。合并后共{" "}
            {modelSyncResult?.model_count ?? 0} 个模型（已去重，自定义项保留）。
          </DialogDescription>
        </DialogHeader>
        {modelSyncResult ? (
          <div className="min-h-0 flex-1 space-y-3 overflow-y-auto">
            <div className="flex flex-wrap gap-2 text-xs">
              <span className="rounded-md bg-emerald-100 px-2 py-1 text-emerald-800 dark:bg-emerald-900/40 dark:text-emerald-200">
                成功 {modelSyncResult.ok_count}
              </span>
              <span className="rounded-md bg-red-100 px-2 py-1 text-red-800 dark:bg-red-900/40 dark:text-red-200">
                失败 {modelSyncResult.fail_count}
              </span>
              <span className="rounded-md bg-muted px-2 py-1 text-muted-foreground">
                跳过 {modelSyncResult.skip_count}
              </span>
            </div>
            <div className="overflow-x-auto rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>来源</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead className="text-right">模型数</TableHead>
                    <TableHead>说明</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {(modelSyncResult.routes ?? []).map((r) => {
                    const note = r.error || r.skip_reason || (r.ok ? "已合并" : "—")
                    return (
                      <TableRow key={r.route_id}>
                        <TableCell className="text-sm">
                          <div className="font-medium">{r.label || `route#${r.route_id}`}</div>
                          <div className="text-[11px] text-muted-foreground">
                            {r.source_kind === "provider" ? "直连" : "监控"}
                            {r.route_id ? ` · #${r.route_id}` : ""}
                          </div>
                        </TableCell>
                        <TableCell>
                          {r.skipped ? (
                            <Badge variant="secondary">跳过</Badge>
                          ) : r.ok ? (
                            <Badge className="bg-emerald-600 hover:bg-emerald-600">成功</Badge>
                          ) : (
                            <Badge variant="destructive">失败</Badge>
                          )}
                        </TableCell>
                        <TableCell className="text-right tabular-nums text-sm">
                          {r.ok ? r.model_count : "—"}
                        </TableCell>
                        <TableCell className="max-w-[20rem] text-xs text-muted-foreground">
                          <span
                            className={cn(
                              "break-all",
                              !r.ok && !r.skipped ? "whitespace-pre-wrap text-red-700 dark:text-red-300" : "line-clamp-3",
                            )}
                            title={note}
                          >
                            {note}
                          </span>
                        </TableCell>
                      </TableRow>
                    )
                  })}
                  {(modelSyncResult.routes ?? []).length === 0 && (
                    <TableRow>
                      <TableCell colSpan={4} className="text-center text-muted-foreground">
                        组内无启用路由
                      </TableCell>
                    </TableRow>
                  )}
                </TableBody>
              </Table>
            </div>

            {failedRoutes.length > 0 ? (
              <div className="space-y-2">
                <div className="text-sm font-medium text-foreground">失败详情</div>
                {failedRoutes.map((r) => {
                  const detail = (r.error || "").trim()
                  const title = r.label || `route#${r.route_id}`
                  return (
                    <div
                      key={`fail-${r.route_id}`}
                      className="rounded-md border border-red-200 bg-red-50/70 p-3 dark:border-red-900/50 dark:bg-red-950/30"
                    >
                      <div className="mb-1.5 flex items-start justify-between gap-2">
                        <div className="min-w-0">
                          <div className="truncate text-sm font-medium text-foreground">{title}</div>
                          <div className="text-[11px] text-muted-foreground">
                            {r.source_kind === "provider" ? "直连" : "监控"}
                            {r.route_id ? ` · route #${r.route_id}` : ""}
                          </div>
                        </div>
                        <Button
                          type="button"
                          variant="outline"
                          size="sm"
                          className="h-7 shrink-0 gap-1 px-2 text-xs"
                          onClick={() => {
                            void copyText(detail)
                              .then(() => toast.success("已复制错误详情"))
                              .catch(() => toast.error("复制失败"))
                          }}
                        >
                          <Copy className="size-3.5" />
                          复制
                        </Button>
                      </div>
                      <pre className="max-h-40 overflow-auto whitespace-pre-wrap break-all rounded-md bg-background/80 p-2 font-mono text-[11px] leading-relaxed text-red-800 dark:text-red-200">
                        {detail}
                      </pre>
                    </div>
                  )
                })}
              </div>
            ) : null}
          </div>
        ) : null}
        <DialogFooter className="shrink-0">
          <Button onClick={() => onOpenChange(false)}>关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function GroupFormDialog({
  open,
  onOpenChange,
  editingGroup,
  groupForm,
  setGroupForm,
  busy,
  onSubmit,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingGroup: GatewayGroup | null
  groupForm: GroupFormState
  setGroupForm: (form: GroupFormState) => void
  busy: boolean
  onSubmit: () => void
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="flex max-h-[min(90dvh,800px)] w-[calc(100vw-1.5rem)] max-w-lg min-w-0 flex-col gap-3 overflow-hidden sm:max-w-lg">
        <DialogHeader className="shrink-0">
          <DialogTitle>{editingGroup ? "编辑网关组" : "新建网关组"}</DialogTitle>
          <DialogDescription>
            组是配置单元：路由、密钥、重试与冷却策略归属组。
          </DialogDescription>
        </DialogHeader>
        <div className="min-h-0 flex-1 space-y-3 overflow-y-auto overscroll-contain pr-0.5">
          <div className="space-y-1">
            <Label>名称</Label>
            <Input
              value={groupForm.name}
              onChange={(e) => setGroupForm({ ...groupForm, name: e.target.value })}
              placeholder="例如 production"
            />
          </div>
          <div className="space-y-1">
            <Label>描述</Label>
            <Textarea
              value={groupForm.description}
              onChange={(e) => setGroupForm({ ...groupForm, description: e.target.value })}
              placeholder="可选备注"
              rows={2}
            />
          </div>
          {editingGroup && (
            <div className="flex items-center gap-2">
              <Switch
                checked={groupForm.status === "active"}
                onCheckedChange={(v) =>
                  setGroupForm({ ...groupForm, status: v ? "active" : "disabled" })
                }
              />
              <Label>启用组</Label>
            </div>
          )}

          <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
            <Label htmlFor="gateway-group-sell-rate">卖出倍率（利润报表）</Label>
            <Input
              id="gateway-group-sell-rate"
              type="number"
              min={0}
              max={1_000_000}
              step="any"
              value={groupForm.sell_rate_multiplier}
              onChange={(e) => setGroupForm({ ...groupForm, sell_rate_multiplier: e.target.value })}
              placeholder="未设置"
            />
            <p className="text-[11px] leading-5 text-muted-foreground">
              收入估算 = 成功交付请求的标准结算费用 × 卖出倍率；按实际结算模型计算，去除上游倍率并包含虚拟缓存调整。渠道利润扣除全部上游尝试成本，仅用于报表，不改变密钥扣费或路由。
            </p>
            <p className="text-[11px] leading-5 text-muted-foreground">
              可填写 0 到 1,000,000，留空表示未设置，0 表示免费。保存后，历史报表也按当前倍率重新估算；不是实际收款或上游账单。
            </p>
          </div>
          <div className="space-y-2 rounded-lg border border-border bg-muted/20 p-3">
            <div className="flex items-center justify-between gap-2">
              <div className="min-w-0 flex-1">
                <Label htmlFor="persistent-probe-enabled">GPT-6.3 Persistent 能力定时探测</Label>
                <p className="text-[11px] leading-5 text-muted-foreground">
                  每周期对启用路由发送最小 GPT-6.3 Astra Persistent 流式请求；后续 Persistent 请求优先使用探测为支持的路由，未知或不支持的路由保留为后备。会消耗少量上游 Token。
                </p>
              </div>
              <Switch id="persistent-probe-enabled" className="shrink-0" checked={groupForm.persistent_probe_enabled} onCheckedChange={(v) => setGroupForm({ ...groupForm, persistent_probe_enabled: v })} />
            </div>
            {groupForm.persistent_probe_enabled && (
              <div className="space-y-1">
                <Label htmlFor="persistent-probe-interval">自动探测间隔（分钟）</Label>
                <Input id="persistent-probe-interval" type="number" min={1} max={1440} step={1} value={groupForm.persistent_probe_interval_minutes} onChange={(e) => setGroupForm({ ...groupForm, persistent_probe_interval_minutes: e.target.value })} />
              </div>
            )}
          </div>
          <CandyCheckSettings form={groupForm} onChange={setGroupForm} />
          <div className="flex items-center justify-between gap-2 rounded-lg border border-border bg-muted/20 p-3">
            <div className="min-w-0 flex-1">
              <Label>渠道分组价格倍率重排</Label>
              <p className="text-[11px] leading-5 text-muted-foreground">
                开启后，倍率扫描结束时按源分组实时倍率重写路由顺序与账号计费倍率（对齐上游同步账号）。
              </p>
            </div>
            <Switch
              className="shrink-0"
              checked={groupForm.rate_resort_enabled}
              onCheckedChange={(v) =>
                setGroupForm({ ...groupForm, rate_resort_enabled: v })
              }
            />
          </div>

          <div className="space-y-1 rounded-lg border border-border bg-muted/20 p-3">
            <Label>最大计费倍率</Label>
            <Input
              type="number"
              min={0}
              step="0.0001"
              value={groupForm.max_billing_rate_multiplier}
              onChange={(e) =>
                setGroupForm({
                  ...groupForm,
                  max_billing_rate_multiplier: e.target.value,
                })
              }
              placeholder="0"
            />
            <p className="text-[11px] leading-5 text-muted-foreground">
              0 表示关闭。路由有效倍率超过此值时自动停用调度；倍率恢复后自动恢复，用户手动禁用状态不变。
            </p>
          </div>

          <div className="space-y-1 rounded-lg border border-border bg-muted/20 p-3">
            <Label>选路策略</Label>
            <Select
              value={groupForm.scheduling_mode}
              onValueChange={(value) => {
                if (value === "cost" || value === "balanced" || value === "latency") {
                  setGroupForm({ ...groupForm, scheduling_mode: value })
                }
              }}
            >
              <SelectTrigger><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="cost">倍率优先（原有策略）</SelectItem>
                <SelectItem value="balanced">均衡：倍率限制内优先缓存命中率，再比首字延迟和倍率</SelectItem>
                <SelectItem value="latency">首字优先：倍率范围内优选速度</SelectItem>
              </SelectContent>
            </Select>
            <p className="text-[11px] leading-5 text-muted-foreground">
              动态策略适用于流式文本请求，结合近期有效首字、完整请求失败率、失败耗时和当前负载，避免优选首字快但经常失败的渠道。表现接近时保留会话渠道。
              图片、实时和非流式请求沿用原策略。
            </p>
            {groupForm.scheduling_mode !== "cost" && (
              <div className="grid grid-cols-2 gap-3 pt-2">
                <div className="space-y-1">
                  <Label>允许溢价（%）</Label>
                  <Input type="number" min={0} max={1000} step="0.1" value={groupForm.scheduling_premium_percent}
                    onChange={(e) => setGroupForm({ ...groupForm, scheduling_premium_percent: e.target.value })} />
                </div>
                <div className="space-y-1">
                  <Label>统计窗口（分钟）</Label>
                  <Input type="number" min={1} max={60} step={1} value={groupForm.scheduling_window_minutes}
                    onChange={(e) => setGroupForm({ ...groupForm, scheduling_window_minutes: e.target.value })} />
                </div>
                <div className="space-y-1">
                  <Label>最少样本数</Label>
                  <Input type="number" min={1} max={1000} step={1} value={groupForm.scheduling_min_samples}
                    onChange={(e) => setGroupForm({ ...groupForm, scheduling_min_samples: e.target.value })} />
                </div>
                <div className="space-y-1">
                  <Label>首字目标（秒）</Label>
                  <Input type="number" min={1} max={300} step={1} value={groupForm.scheduling_target_ttft_sec}
                    onChange={(e) => setGroupForm({ ...groupForm, scheduling_target_ttft_sec: e.target.value })} />
                </div>
                <p className="col-span-2 text-[11px] leading-5 text-muted-foreground">
                  例如最低倍率 0.05、允许溢价 20%，则主请求、重试及并发备选都不超过 0.06，且受最大计费倍率约束。
                  首字与成功率分别判断样本是否充足，不足时参考最近 60 分钟；近期失败样本充足时不会被旧成功记录冲淡。约 5% 的首选机会用于范围内的低样本渠道。重启后重新积累统计。
                </p>
              </div>
            )}
          </div>

          <div className="space-y-1 rounded-lg border border-border bg-muted/20 p-3">
            <Label>原有策略负载均衡渠道数</Label>
            <Input
              type="number"
              min={1}
              max={64}
              step={1}
              value={groupForm.load_balance_route_count}
              onChange={(e) =>
                setGroupForm({
                  ...groupForm,
                  load_balance_route_count: e.target.value,
                })
              }
            />
            <p className="text-[11px] leading-5 text-muted-foreground">
              普通请求会在当前优先级最高的 X 个不同渠道之间分流；同一会话仍优先沿用原渠道。设为
              1 可保持原有调度方式。动态策略使用倍率范围内全部候选，此项仅影响使用原有策略的请求。
            </p>
          </div>

          <div className="space-y-1 rounded-lg border border-border bg-muted/20 p-3">
            <Label>User-Agent</Label>
            <Input
              value={groupForm.user_agent}
              onChange={(e) =>
                setGroupForm({ ...groupForm, user_agent: e.target.value })
              }
              placeholder="例如 Mozilla/5.0 …（可选）"
            />
            <p className="text-[11px] leading-5 text-muted-foreground">
              路由 User-Agent 选「网关组」时使用。留空表示未配置组级
              UA：转发时透传客户端；模型测试与拉取模型列表无客户端时可回落系统默认
              User-Agent（设置页上游 UA）。
            </p>
          </div>

          <div className="space-y-1 rounded-lg border border-border bg-muted/20 p-3">
            <Label>虚拟缓存比例（%）</Label>
            <Input
              type="number"
              min={0}
              max={100}
              step={1}
              value={groupForm.virtual_cache_percent}
              onChange={(e) =>
                setGroupForm({ ...groupForm, virtual_cache_percent: e.target.value })
              }
            />
            <p className="text-[11px] leading-5 text-muted-foreground">
              限制网关组对新鲜输入进行虚拟缓存读取重分类的最高比例。0 表示关闭，100 保持原有行为；直连渠道自身比例仍会作为更严格上限。
            </p>
          </div>

          <div className="space-y-3 rounded-lg border border-border bg-muted/20 p-3">
            <div>
              <div className="text-sm font-medium">缓存命中率限制</div>
              <p className="text-[11px] leading-5 text-muted-foreground">
                每项留空时使用系统设置中的全局值。窗口、最低命中率或拉黑时长设为 0 时，该组不会触发缓存命中率拉黑。
              </p>
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <Label>统计窗口（分钟）</Label>
                <Input
                  type="number"
                  min={0}
                  max={10080}
                  step={1}
                  value={groupForm.cache_hit_rate_window_minutes}
                  onChange={(e) =>
                    setGroupForm({
                      ...groupForm,
                      cache_hit_rate_window_minutes: e.target.value,
                    })
                  }
                  placeholder="继承全局"
                />
              </div>
              <div className="space-y-1">
                <Label>最低命中率（%）</Label>
                <Input
                  type="number"
                  min={0}
                  max={100}
                  step={0.01}
                  value={groupForm.cache_hit_rate_threshold_percent}
                  onChange={(e) =>
                    setGroupForm({
                      ...groupForm,
                      cache_hit_rate_threshold_percent: e.target.value,
                    })
                  }
                  placeholder="继承全局"
                />
              </div>
              <div className="space-y-1">
                <Label>拉黑时长（分钟）</Label>
                <Input
                  type="number"
                  min={0}
                  max={43200}
                  step={1}
                  value={groupForm.cache_hit_rate_blacklist_minutes}
                  onChange={(e) =>
                    setGroupForm({
                      ...groupForm,
                      cache_hit_rate_blacklist_minutes: e.target.value,
                    })
                  }
                  placeholder="继承全局"
                />
              </div>
              <div className="space-y-1">
                <Label>最少成功请求数</Label>
                <Input
                  type="number"
                  min={10}
                  max={100000}
                  step={1}
                  value={groupForm.cache_hit_rate_minimum_requests}
                  onChange={(e) =>
                    setGroupForm({
                      ...groupForm,
                      cache_hit_rate_minimum_requests: e.target.value,
                    })
                  }
                  placeholder="继承全局"
                />
              </div>
            </div>
            <div className="flex items-center justify-between gap-2 border-t border-border pt-2">
              <div className="min-w-0 flex-1">
                <Label>缓存命中率调度优先</Label>
                <p className="text-[11px] leading-5 text-muted-foreground">
                  开启后，同一层级内优先使用上游缓存命中率高的渠道；样本不足的渠道按中性处理，兜底渠道仍排在最后。价格上限与冷却过滤不受影响。
                </p>
              </div>
              <Switch
                className="shrink-0"
                checked={groupForm.cache_hit_rate_priority_enabled}
                onCheckedChange={(v) =>
                  setGroupForm({ ...groupForm, cache_hit_rate_priority_enabled: v })
                }
              />
            </div>
            {groupForm.cache_hit_rate_priority_enabled ? (
              <div className="space-y-1">
                <Label>优先渠道流量上限（%）</Label>
                <Input
                  type="number"
                  min={0}
                  max={100}
                  step={1}
                  value={groupForm.cache_hit_rate_priority_share_percent}
                  onChange={(e) =>
                    setGroupForm({
                      ...groupForm,
                      cache_hit_rate_priority_share_percent: e.target.value,
                    })
                  }
                  placeholder="留空或 0 表示不限制"
                />
                <p className="text-[11px] leading-5 text-muted-foreground">
                  例如填 70，命中率最高的渠道最多承担 70% 的请求，其余请求按顺序轮转给后面的渠道，避免其它渠道完全没有流量。
                </p>
              </div>
            ) : null}
          </div>

          <div className="space-y-3 rounded-lg border border-border bg-muted/20 p-3">
            <div className="text-sm font-medium">重试与顺延</div>
            <div className="flex items-center justify-between gap-2">
              <div className="min-w-0 flex-1">
                <Label>开启重试</Label>
                <p className="text-[11px] leading-5 text-muted-foreground">
                  关闭后上游失败直接回显错误，不重试、不顺延。
                </p>
              </div>
              <Switch
                className="shrink-0"
                checked={groupForm.retry_enabled}
                onCheckedChange={(v) =>
                  setGroupForm({ ...groupForm, retry_enabled: v })
                }
              />
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1">
                <Label>重试次数</Label>
                <Input
                  type="number"
                  min={0}
                  max={10}
                  disabled={!groupForm.retry_enabled}
                  value={groupForm.retry_count}
                  onChange={(e) =>
                    setGroupForm({ ...groupForm, retry_count: e.target.value })
                  }
                />
                <p className="text-[11px] text-muted-foreground">
                  同一路由额外尝试上限（不含首次）；允许顺延且仍有其它候选时优先换源，避免重复失败耗光总尝试数。
                </p>
              </div>
              <div className="space-y-1">
                <Label>失败冷却（秒）</Label>
                <Input
                  type="number"
                  min={0}
                  max={86400}
                  disabled={!groupForm.retry_enabled}
                  value={groupForm.cooldown_seconds}
                  onChange={(e) =>
                    setGroupForm({ ...groupForm, cooldown_seconds: e.target.value })
                  }
                />
                <p className="text-[11px] text-muted-foreground">
                  路由失败后暂停调度时长，0 表示不冷却
                </p>
              </div>
            </div>
            <div className="space-y-1 border-t border-border/60 pt-3">
              <Label>正则拒绝重试次数</Label>
              <Input
                type="number"
                min={-1}
                max={10}
                disabled={!groupForm.retry_enabled || !groupForm.response_validation_enabled}
                value={groupForm.response_validation_retry_count}
                onChange={(e) =>
                  setGroupForm({
                    ...groupForm,
                    response_validation_retry_count: e.target.value,
                  })
                }
              />
              <p className="text-[11px] text-muted-foreground">
                -1 跟随通用重试次数；0 表示命中正则后不在当前渠道重试；最多 10 次。开启普通顺延且有其它候选时直接换源，不再返回该失败渠道重试。
              </p>
            </div>
            <div className="flex items-center justify-between gap-2">
              <div className="min-w-0 flex-1">
                <Label>顺延下一个接口</Label>
                <p className="text-[11px] leading-5 text-muted-foreground">
                  上游失败后优先切换其它候选。动态策略按速度、成功率与负载排序，倍率优先策略沿用原排序；始终受倍率和请求总预算限制。
                </p>
              </div>
              <Switch
                className="shrink-0"
                checked={groupForm.failover_enabled}
                disabled={!groupForm.retry_enabled}
                onCheckedChange={(v) =>
                  setGroupForm({ ...groupForm, failover_enabled: v })
                }
              />
            </div>
            <div className="space-y-1">
              <Label>顺延次数</Label>
              <Input
                type="number"
                min={0}
                max={32}
                disabled={!groupForm.retry_enabled || !groupForm.failover_enabled}
                value={groupForm.failover_max}
                onChange={(e) =>
                  setGroupForm({ ...groupForm, failover_max: e.target.value })
                }
              />
              <p className="text-[11px] text-muted-foreground">
                首条之后最多再换几条路由（例如 8 表示最多共 9 条）
              </p>
            </div>
            <div className="flex items-center justify-between gap-2">
              <div className="min-w-0 flex-1">
                <Label>上游 4xx 自动换源</Label>
                <p className="text-[11px] leading-5 text-muted-foreground">
                  上游 400/401/403/404 等错误会在响应提交前自动尝试其它可用渠道；重试/顺延开关和次数仍决定最多尝试几条路由。
                  所有候选都失败时才返回网关错误，避免把单一渠道的错误直接传给下游。
                </p>
              </div>
              <Switch
                className="shrink-0"
                checked
                disabled
              />
            </div>
            <p className="rounded-md border border-amber-200/80 bg-amber-50/80 px-2 py-1.5 text-[11px] leading-5 text-amber-900 dark:border-amber-900/50 dark:bg-amber-950/30 dark:text-amber-200">
              注意：顺延到其他渠道时，上游 prompt cache 通常无法命中，可能按全量输入重新计费；
              次数越多、触发越频繁，
              <strong>额外费用风险越高</strong>
              。4xx 顺延还可能把错误请求打到更多上游。
            </p>
            <div className="space-y-3 border-t border-border/60 pt-3">
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <Label>提前建立流并保活（非真实首字）</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    仅对当前网关组的流式文本请求生效。等待上游期间，在指定随机延迟后发送 HTTP 200 与 SSE 保活；默认仅发送注释，不生成回答内容，不改变本程序真实首字、TPS 或计费。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.stream_preconnect_enabled}
                  onCheckedChange={(v) => setGroupForm({ ...groupForm, stream_preconnect_enabled: v })}
                />
              </div>
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <Label>sub2api 首字统计兼容（Responses / Chat Completions / Claude）</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    Responses 请求需明确设置 store:false 且不使用续接、会话或后台模式，提前发送生命周期事件与空 reasoning 项；未开启多层模式时，下游需使用 semantic 统计，visible 口径仍等待真实输出。Chat Completions 提前发送仅含 assistant 角色与空正文的 chunk，多层模式再加入一个空格。
                  </p>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    Claude /v1/messages 使用标准 ping 数据事件。已核对的 sub2api 原生 Claude 透传路径会计入首字并逐帧转发，可用于多层转发，无需开启下方合成空格选项；不会添加回答文字或改写消息 ID、模型、用量。其他代理版本及协议转换路径需单独验证。
                  </p>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    Responses 兼容前缀使用网关响应 ID 和额外 reasoning 项，不能用于 previous_response_id 续接。兼容模式不改变本程序真实首字、上游失败换源、Token 用量或计费；下游展示的是提前建流时间，仍包含网络与代理耗时，不保证等于设置的毫秒数。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.stream_preconnect_sub2api_enabled}
                  disabled={!groupForm.stream_preconnect_enabled}
                  onCheckedChange={(v) => setGroupForm({ ...groupForm, stream_preconnect_sub2api_enabled: v })}
                />
              </div>
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <Label>合成首响应（多层 sub2api 兼容）</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    在上述兼容模式基础上，Responses 额外发送一个 reasoning summary 空格 delta，Chat Completions 首帧加入一个正文空格，促使下游向下一层转发。Responses 仍需满足 store:false 等条件；Claude 使用标准 ping，不依赖此选项。不保证任意代理或协议转换路径都有效。
                  </p>
                  <p className="text-[11px] leading-5 text-amber-700 dark:text-amber-300">
                    这不是零内容保活或真实提速：下游会认为已经输出，解除各层首输出超时保护，并可能影响失败换源。会额外产生一个合成推理空格；本程序仍按真实上游输出计算 TTFT、执行真实首字预算、校验与计费。默认关闭，旧组不会自动启用。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.stream_preconnect_multihop_enabled}
                  disabled={!groupForm.stream_preconnect_enabled || !groupForm.stream_preconnect_sub2api_enabled}
                  onCheckedChange={(v) => setGroupForm({ ...groupForm, stream_preconnect_multihop_enabled: v })}
                />
              </div>
              <div className="grid grid-cols-2 gap-3">
                <div className="space-y-1">
                  <Label>随机延迟下限（毫秒）</Label>
                  <Input type="number" min={0} max={60000} step={1}
                    disabled={!groupForm.stream_preconnect_enabled}
                    value={groupForm.stream_preconnect_min_delay_ms}
                    onChange={(e) => setGroupForm({ ...groupForm, stream_preconnect_min_delay_ms: e.target.value })} />
                </div>
                <div className="space-y-1">
                  <Label>随机延迟上限（毫秒）</Label>
                  <Input type="number" min={0} max={60000} step={1}
                    disabled={!groupForm.stream_preconnect_enabled}
                    value={groupForm.stream_preconnect_max_delay_ms}
                    onChange={(e) => setGroupForm({ ...groupForm, stream_preconnect_max_delay_ms: e.target.value })} />
                </div>
              </div>
              <p className="text-[11px] leading-5 text-muted-foreground">
                范围为 0–60000 毫秒；两端相同表示固定延迟，均为 0 表示尽快建流。真实响应更早就绪时不会为了等待该延迟而阻塞。
              </p>
              <p className="rounded-md border border-amber-200/80 bg-amber-50/80 px-2 py-1.5 text-[11px] leading-5 text-amber-900 dark:border-amber-900/50 dark:bg-amber-950/30 dark:text-amber-200">
                HTTP 200 仅表示流连接已建立，不代表请求成功。建流后若所有上游尝试失败，只能通过流内错误事件返回；部分下游不会因此自动重试。保活不会缩短模型真实首字时间，也不会延长首字超时或请求总预算。
              </p>
            </div>
            <div className="space-y-1 border-t border-border/60 pt-3">
              <Label>首字超时（秒）</Label>
              <Input
                type="number"
                min={0}
                max={300}
                step={1}
                value={groupForm.first_token_timeout_sec}
                onChange={(e) =>
                  setGroupForm({
                    ...groupForm,
                    first_token_timeout_sec: e.target.value,
                  })
                }
                placeholder="0"
              />
              <div className="space-y-1 text-[11px] leading-5 text-muted-foreground">
                <p>
                  <strong className="text-foreground/80">0</strong>
                  ＝关闭（默认）。填写
                  <strong className="text-foreground/80"> ≥1 </strong>
                  时：每条渠道各自独立计时，从<strong>发起上游请求起</strong>
                  到收到<strong>有效首字节/首字</strong>（含等响应头；SSE 注释/ping
                  不算）超过该秒数则主动断开，并按上方策略顺延下一条。
                </p>
                <p>
                  每次尝试都受此限制，包含最后一条候选、保底渠道和关闭重试的请求；
                  同时受下方「请求首字总预算」约束。超时后跳过同渠道重试，按策略换源。
                </p>
                <p className="rounded-md border border-amber-200/80 bg-amber-50/80 px-2 py-1.5 text-amber-900 dark:border-amber-900/50 dark:bg-amber-950/30 dark:text-amber-200">
                  注意：中间渠道超时断开后仍会顺延，上游可能已对中断请求计费，
                  <strong>可能造成重复请求与费用增加</strong>
                  。请仅在能接受额外成本时开启。
                </p>
              </div>
              <div className="mt-3 flex items-center justify-between gap-2 border-t border-border/60 pt-3">
                <div className="min-w-0 flex-1">
                  <Label>首字超时冷却</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    首字超时后，将当前网关组中的该路由/模型暂停上方设置的失败冷却时长；不会影响其它网关组。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.first_token_timeout_cooldown_enabled}
                  disabled={!groupForm.first_token_timeout_sec || Number(groupForm.first_token_timeout_sec) <= 0}
                  onCheckedChange={(v) =>
                    setGroupForm({ ...groupForm, first_token_timeout_cooldown_enabled: v })
                  }
                />
              </div>
            </div>
            <div className="space-y-2 border-t border-border/60 pt-3">
              <Label>请求首字总预算（秒）</Label>
              <Input type="number" min={0} max={1800} step={1}
                value={groupForm.request_first_token_timeout_sec}
                onChange={(e) => setGroupForm({ ...groupForm, request_first_token_timeout_sec: e.target.value })} />
              <p className="text-[11px] leading-5 text-muted-foreground">
                0 继承全局转发超时。流式请求从进入网关开始计时，准备、排队、重试和响应校验共享同一预算，最后一个候选也受限制。
                首个有效内容写出后停止计时，不限制后续正常生成；预算耗尽不触发渠道冷却。该值是用户等待首字的上限，不是每条渠道各有一份预算。
              </p>
              <Label>每个请求最多尝试次数</Label>
              <Input type="number" min={0} max={64} step={1}
                value={groupForm.request_max_attempts}
                onChange={(e) => setGroupForm({ ...groupForm, request_max_attempts: e.target.value })} />
              <p className="text-[11px] leading-5 text-muted-foreground">
                0 沿用原有重试、顺延和并发兜底次数。填写后限制总尝试数，包含首次请求、同路由重试及换源；已发出的并发请求可继续竞争结果。
                限流、过载优先换源，不进行同路由重复重试。
              </p>
              {groupForm.retry_enabled && groupForm.failover_enabled &&
                Number(groupForm.failover_max) > 0 && Number(groupForm.request_max_attempts) > 0 &&
                Number(groupForm.request_max_attempts) < 1 + Number(groupForm.failover_max) && (
                <p className="rounded-md border border-amber-200/80 bg-amber-50/80 px-2 py-1.5 text-[11px] leading-5 text-amber-900 dark:border-amber-900/50 dark:bg-amber-950/30 dark:text-amber-200">
                  当前总尝试上限为 {groupForm.request_max_attempts} 次（包含首次），低于顺延允许的 {1 + Number(groupForm.failover_max)} 条。
                  即使还有可用候选，也会在总次数耗尽时停止；并发、正则拒绝和同源重试共用该上限。
                </p>
              )}
            </div>
            <div className="space-y-3 border-t border-border/60 pt-3">
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <Label>并发兜底</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    主请求超过延迟仍无有效结果时，并发启动其它路由；首个通过校验的响应获胜。
                    图片、视频生成和 Realtime 请求自动排除。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.hedge_enabled}
                  onCheckedChange={(v) =>
                    setGroupForm({ ...groupForm, hedge_enabled: v })
                  }
                />
              </div>
              <div className="grid gap-3 sm:grid-cols-3">
                <div className="space-y-1">
                  <Label>启动延迟（秒）</Label>
                  <Input
                    type="number"
                    min={0.1}
                    max={300}
                    step={0.1}
                    disabled={!groupForm.hedge_enabled}
                    value={groupForm.hedge_delay_seconds}
                    onChange={(e) =>
                      setGroupForm({ ...groupForm, hedge_delay_seconds: e.target.value })
                    }
                  />
                </div>
                <div className="space-y-1">
                  <Label>最大并发</Label>
                  <Input
                    type="number"
                    min={1}
                    max={32}
                    disabled={!groupForm.hedge_enabled}
                    value={groupForm.hedge_max_parallel}
                    onChange={(e) =>
                      setGroupForm({ ...groupForm, hedge_max_parallel: e.target.value })
                    }
                  />
                </div>
                <div className="space-y-1">
                  <Label>最大尝试</Label>
                  <Input
                    type="number"
                    min={1}
                    max={64}
                    disabled={!groupForm.hedge_enabled}
                    value={groupForm.hedge_max_attempts}
                    onChange={(e) =>
                      setGroupForm({ ...groupForm, hedge_max_attempts: e.target.value })
                    }
                  />
                </div>
              </div>
              <div className="flex items-center justify-between gap-2 border-t border-border/60 pt-3">
                <div className="min-w-0 flex-1">
                  <Label>并发兜底虚拟缓存</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    并发兜底获胜时，将用户侧输入按缓存读取计费；所有上游 attempt 与真实成本仍保留。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  disabled={!groupForm.hedge_enabled}
                  checked={groupForm.hedge_virtual_cache_enabled}
                  onCheckedChange={(v) =>
                    setGroupForm({ ...groupForm, hedge_virtual_cache_enabled: v })
                  }
                />
              </div>
              <p className="rounded-md border border-amber-200/80 bg-amber-50/80 px-2 py-1.5 text-[11px] leading-5 text-amber-900 dark:border-amber-900/50 dark:bg-amber-950/30 dark:text-amber-200">
                网关配额仅结算获胜请求，但所有 attempt 及可能产生的额外上游成本都会保留在使用记录中。
              </p>
            </div>
            <div className="space-y-3 border-t border-border/60 pt-3">
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <Label>正则响应校验</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    命中规则后先按重试次数重试当前路由，再切换其它路由。非流式检查完整响应；流式在提交前检查前缀。
                    可在“响应规则”选择“上游响应模型”，按请求模型与异常响应模型的组合拦截替换。已输出后的命中仅作审计。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  checked={groupForm.response_validation_enabled}
                  onCheckedChange={(v) =>
                    setGroupForm({ ...groupForm, response_validation_enabled: v })
                  }
                />
              </div>
              <div className="flex items-center justify-between gap-2 border-t border-border/60 pt-3">
                <div className="min-w-0 flex-1">
                  <Label>正则顺延虚拟缓存</Label>
                  <p className="text-[11px] leading-5 text-muted-foreground">
                    响应在提交前命中规则并切换其它渠道时，将获胜响应的输入按缓存读取计费。
                  </p>
                </div>
                <Switch
                  className="shrink-0"
                  disabled={!groupForm.response_validation_enabled}
                  checked={groupForm.response_validation_virtual_cache_enabled}
                  onCheckedChange={(v) =>
                    setGroupForm({ ...groupForm, response_validation_virtual_cache_enabled: v })
                  }
                />
              </div>
              <div className="grid gap-3 sm:grid-cols-2">
                <div className="space-y-1">
                  <Label>流式前缀（字节）</Label>
                  <Input
                    type="number"
                    min={1024}
                    max={1048576}
                    disabled={!groupForm.response_validation_enabled}
                    value={groupForm.response_validation_prefix_bytes}
                    onChange={(e) =>
                      setGroupForm({
                        ...groupForm,
                        response_validation_prefix_bytes: e.target.value,
                      })
                    }
                  />
                </div>
                <div className="space-y-1">
                  <Label>前缀等待（毫秒）</Label>
                  <Input
                    type="number"
                    min={100}
                    max={30000}
                    disabled={!groupForm.response_validation_enabled}
                    value={groupForm.response_validation_prefix_timeout_ms}
                    onChange={(e) =>
                      setGroupForm({
                        ...groupForm,
                        response_validation_prefix_timeout_ms: e.target.value,
                      })
                    }
                  />
                </div>
              </div>
            </div>
          </div>
        </div>
        <DialogFooter className="shrink-0">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button onClick={() => void onSubmit()} disabled={busy}>
            保存
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function KeyFormDialog({
  open,
  onOpenChange,
  editingKey,
  keyForm,
  setKeyForm,
  busy,
  onSubmit,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingKey: GatewayKey | null
  keyForm: KeyFormState
  setKeyForm: (form: KeyFormState) => void
  busy: boolean
  onSubmit: () => void
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="w-[calc(100vw-1.5rem)] max-w-lg min-w-0">
        <DialogHeader>
          <DialogTitle>{editingKey ? "编辑密钥" : "创建密钥"}</DialogTitle>
          <DialogDescription>
            配额为 0 表示不限制。IP 名单每行一个 IP 或 CIDR，保存为 JSON 数组。
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-3">
          <div className="space-y-1">
            <Label>名称</Label>
            <Input
              value={keyForm.name}
              onChange={(e) => setKeyForm({ ...keyForm, name: e.target.value })}
            />
          </div>
          <div className="space-y-1">
            <Label>配额（USD，0=无限）</Label>
            <Input
              type="number"
              step="0.01"
              value={keyForm.quota}
              onChange={(e) => setKeyForm({ ...keyForm, quota: e.target.value })}
            />
          </div>
          {editingKey && (
            <>
              <div className="flex items-center gap-2">
                <Switch
                  checked={keyForm.status === "active"}
                  onCheckedChange={(v) =>
                    setKeyForm({ ...keyForm, status: v ? "active" : "disabled" })
                  }
                />
                <Label>启用</Label>
              </div>
              <div className="flex items-center gap-2">
                <Checkbox
                  id="reset-quota"
                  checked={keyForm.reset_quota_used}
                  onCheckedChange={(v) =>
                    setKeyForm({ ...keyForm, reset_quota_used: v === true })
                  }
                />
                <Label htmlFor="reset-quota">重置已用配额</Label>
              </div>
            </>
          )}
          {!editingKey && (
            <div className="space-y-3">
              <div className="flex items-start gap-2.5">
                <Checkbox
                  id="use-custom-key"
                  className="mt-0.5"
                  checked={keyForm.use_custom_key}
                  onCheckedChange={(v) => {
                    const useCustom = v === true
                    setKeyForm({
                      ...keyForm,
                      use_custom_key: useCustom,
                      custom_key: useCustom ? keyForm.custom_key : "",
                    })
                  }}
                />
                <div className="min-w-0 space-y-0.5">
                  <Label htmlFor="use-custom-key" className="cursor-pointer">
                    自定义密钥
                  </Label>
                  <p className="text-[11px] leading-4 text-muted-foreground">
                    {keyForm.use_custom_key
                      ? "使用下方完整密钥字符串"
                      : "未勾选时按所选长度自动生成 sk-…"}
                  </p>
                </div>
              </div>

              {keyForm.use_custom_key ? (
                <div className="space-y-1.5 pl-6">
                  <Label htmlFor="custom-key-input" className="text-xs text-muted-foreground">
                    密钥内容
                  </Label>
                  <Input
                    id="custom-key-input"
                    value={keyForm.custom_key}
                    onChange={(e) =>
                      setKeyForm({ ...keyForm, custom_key: e.target.value })
                    }
                    placeholder="必填，例如 sk-xxxxxxxx"
                    className="h-9 font-mono text-sm"
                    spellCheck={false}
                    autoComplete="off"
                  />
                </div>
              ) : (
                <div className="space-y-1.5 pl-6">
                  <div className="flex flex-wrap items-baseline justify-between gap-x-2 gap-y-0.5">
                    <Label className="text-xs text-muted-foreground">
                      自动生成长度
                    </Label>
                    <span className="font-mono text-[11px] tabular-nums text-muted-foreground">
                      sk- + {keyForm.key_len} · 总长 {3 + keyForm.key_len}
                    </span>
                  </div>
                  <div
                    role="radiogroup"
                    aria-label="自动生成长度"
                    className="flex flex-wrap gap-1.5"
                  >
                    {API_KEY_LENS.map((n) => {
                      const active = keyForm.key_len === n
                      return (
                        <button
                          key={n}
                          type="button"
                          role="radio"
                          aria-checked={active}
                          title={`sk- + ${n} 字符，总长 ${3 + n}`}
                          onClick={() =>
                            setKeyForm({
                              ...keyForm,
                              key_len: n as APIKeyLen,
                            })
                          }
                          className={cn(
                            "inline-flex h-8 min-w-11 items-center justify-center rounded-md border px-2.5 text-sm font-medium tabular-nums transition-colors",
                            "outline-none focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50",
                            active
                              ? "border-primary bg-primary text-primary-foreground shadow-xs"
                              : "border-border bg-background text-foreground hover:bg-muted",
                          )}
                        >
                          {n}
                        </button>
                      )
                    })}
                  </div>
                </div>
              )}
            </div>
          )}
          <div className="space-y-1">
            <Label>IP 白名单</Label>
            <Textarea
              rows={2}
              value={keyForm.ip_whitelist}
              onChange={(e) => setKeyForm({ ...keyForm, ip_whitelist: e.target.value })}
              placeholder="每行一个 IP 或 CIDR；空=不限制"
            />
          </div>
          <div className="space-y-1">
            <Label>IP 黑名单</Label>
            <Textarea
              rows={2}
              value={keyForm.ip_blacklist}
              onChange={(e) => setKeyForm({ ...keyForm, ip_blacklist: e.target.value })}
              placeholder="每行一个 IP 或 CIDR"
            />
          </div>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button onClick={() => void onSubmit()} disabled={busy}>
            保存
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function DefaultsPriceDialog({
  open,
  onOpenChange,
  defaultsQuery,
  setDefaultsQuery,
  defaultPrices,
  defaultsLoading,
  onSearch,
  onLoadIfEmpty,
  onApplyDefault,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  defaultsQuery: string
  setDefaultsQuery: (v: string) => void
  defaultPrices: ModelDefaultPrice[]
  defaultsLoading: boolean
  onSearch: () => void
  onLoadIfEmpty: () => void
  onApplyDefault: (p: ModelDefaultPrice) => void
}) {
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        onOpenChange(next)
        if (next) onLoadIfEmpty()
      }}
    >
      <DialogContent className="flex max-h-[min(85dvh,720px)] w-full max-w-5xl flex-col gap-3 overflow-hidden sm:max-w-5xl">
        <DialogHeader className="shrink-0">
          <DialogTitle>系统默认价</DialogTitle>
          <DialogDescription>
            内置价目表（LiteLLM + 硬编码回退，只读）。可将一行「用作覆盖」填入表单后保存。
            {!defaultsLoading && defaultPrices.length > 0
              ? ` 当前 ${defaultPrices.length} 条。`
              : null}
          </DialogDescription>
        </DialogHeader>
        <div className="flex shrink-0 gap-2">
          <Input
            placeholder="搜索模型名，如 grok / claude"
            value={defaultsQuery}
            onChange={(e) => setDefaultsQuery(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && void onSearch()}
          />
          <Button
            variant="outline"
            onClick={() => void onSearch()}
            disabled={defaultsLoading}
          >
            <Search className="size-3.5" /> 搜索
          </Button>
        </div>
        <div className="min-h-[240px] max-h-[min(55dvh,480px)] shrink-0 overflow-auto rounded-md border">
          {defaultsLoading ? (
            <div className="flex h-40 items-center justify-center text-sm text-muted-foreground">
              加载中…
            </div>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>模型</TableHead>
                  <TableHead>In $/MTok</TableHead>
                  <TableHead>Out $/MTok</TableHead>
                  <TableHead>Cache C/R</TableHead>
                  <TableHead />
                </TableRow>
              </TableHeader>
              <TableBody>
                {defaultPrices.map((p) => (
                  <TableRow key={p.model_name}>
                    <TableCell className="text-xs font-medium">{p.model_name}</TableCell>
                    <TableCell className="text-xs tabular-nums">
                      {perTokenToMTok(p.input_price_per_token)}
                    </TableCell>
                    <TableCell className="text-xs tabular-nums">
                      {perTokenToMTok(p.output_price_per_token)}
                    </TableCell>
                    <TableCell className="text-xs tabular-nums">
                      {perTokenToMTok(p.cache_creation_price_per_token)} /{" "}
                      {perTokenToMTok(p.cache_read_price_per_token)}
                    </TableCell>
                    <TableCell>
                      <Button
                        size="sm"
                        variant="outline"
                        onClick={() => onApplyDefault(p)}
                      >
                        用作覆盖
                      </Button>
                    </TableCell>
                  </TableRow>
                ))}
                {defaultPrices.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={5} className="text-center text-muted-foreground">
                      无匹配模型（可清空搜索后重试）
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          )}
        </div>
        <DialogFooter className="shrink-0">
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export function CreatedSecretDialog({
  createdSecret,
  onClose,
}: {
  createdSecret: string | null
  onClose: () => void
}) {
  return (
    <Dialog open={!!createdSecret} onOpenChange={() => onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>网关密钥</DialogTitle>
          <DialogDescription>请妥善保存。关闭后仍可通过「查看」再次获取。</DialogDescription>
        </DialogHeader>
        <div className="flex items-center gap-2">
          <code className="flex-1 break-all rounded bg-muted p-2 text-sm select-all">
            {createdSecret}
          </code>
          <Button
            size="icon"
            variant="outline"
            title="复制密钥"
            onClick={() => {
              if (!createdSecret) return
              void copyText(createdSecret)
                .then(() => toast.success("已复制"))
                .catch(() => toast.error("复制失败，请手动选中密钥复制"))
            }}
          >
            <Copy className="size-4" />
          </Button>
        </div>
        <DialogFooter>
          <Button onClick={onClose}>关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
