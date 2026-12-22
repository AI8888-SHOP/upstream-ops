import { useState, type Dispatch, type SetStateAction } from "react"
import { Check, ChevronDown, Play, Plus, Unlock } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import { cn } from "@/lib/utils"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { formatRatio } from "@/lib/format"
import { RouteModelsSelect, routeModelSourceKey } from "./route-models-select"
import { RouteCandyCheckStatus } from "./route-candy-check-status"
import { ApplyComparisonStrategy } from "./apply-comparison-strategy"
import type {
  GatewayProviderOption,
  GatewayRateConvertMode,
  GatewayRoute,
  GatewayRouteSourceKind,
  GatewayUpstreamProtocol,
  GatewayUserAgentMode,
  RateSnapshot,
} from "@/lib/api-types"
import {
  emptyRoute,
  formatRate,
  hasRoutePauseError,
  isCacheHealthBlacklisted,
  isModelCooldownActive,
  isRouteTempPaused,
  routeAccountRate,
  routeModelCooldownEntries,
  routeSourceKind,
  sourceGroupOptionValue,
  sourceGroupSelectValue,
} from "./gateway-utils"

type ChannelOption = { id: number; name: string }

type SortedRouteRow = {
  route: Partial<GatewayRoute>
  index: number
  rate: number
}

const SOURCE_COLUMN_CLASS = "w-44 min-w-44 max-w-44"
const SOURCE_SELECT_CLASS = "w-40 min-w-0 *:data-[slot=select-value]:min-w-0 *:data-[slot=select-value]:flex-1"

const UA_MODE_OPTIONS: {
  value: GatewayUserAgentMode
  label: string
  description: string
}[] = [
  {
    value: "passthrough",
    label: "透传",
    description: "原样转发客户端 UA",
  },
  {
    value: "group",
    label: "网关组",
    description: "使用组级 User-Agent；组未填写则透传",
  },
  {
    value: "custom",
    label: "自定义",
    description: "本路由自定义 User-Agent，留空则透传",
  },
]

/**
 * 路由 User-Agent：外观像 Select；用 Popover 承载选项，
 * 选「自定义」后在选项下方展开输入框（Radix Select 内嵌 input 无法可靠聚焦输入）。
 */
function RouteUserAgentSelect({
  mode,
  custom,
  onModeChange,
  onCustomChange,
}: {
  mode: GatewayUserAgentMode
  custom: string
  onModeChange: (mode: GatewayUserAgentMode) => void
  onCustomChange: (value: string) => void
}) {
  const [open, setOpen] = useState(false)
  const customTrim = custom.trim()
  const modeLabel =
    UA_MODE_OPTIONS.find((o) => o.value === mode)?.label ?? "透传"
  const triggerTitle =
    mode === "custom" && customTrim ? `自定义：${customTrim}` : modeLabel

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <button
          type="button"
          title={triggerTitle}
          className={cn(
            "border-input bg-transparent shadow-xs dark:bg-input/30 dark:hover:bg-input/50",
            "focus-visible:border-ring focus-visible:ring-ring/50",
            "flex h-9 w-[6.5rem] items-center justify-between gap-1 rounded-md border px-3 py-2 text-sm whitespace-nowrap outline-none focus-visible:ring-[3px]",
          )}
        >
          <span className="min-w-0 flex-1 truncate text-left">{modeLabel}</span>
          <ChevronDown className="size-4 shrink-0 opacity-50" />
        </button>
      </PopoverTrigger>
      <PopoverContent
        align="start"
        className="w-64 p-1"
        // 选「自定义」时由 input autoFocus 接管，避免 Popover 抢焦点到触发器
        onOpenAutoFocus={(e) => {
          if (mode === "custom") e.preventDefault()
        }}
      >
        <div
          className="flex flex-col gap-0.5"
          role="listbox"
          aria-label="User-Agent 策略"
        >
          {UA_MODE_OPTIONS.map((opt) => {
            const selected = mode === opt.value
            return (
              <button
                key={opt.value}
                type="button"
                role="option"
                aria-selected={selected}
                className={cn(
                  "hover:bg-accent hover:text-accent-foreground relative flex w-full cursor-default flex-col items-start rounded-sm py-1.5 pr-8 pl-2 text-left text-sm outline-hidden",
                  selected && "bg-accent/60",
                )}
                onClick={() => {
                  onModeChange(opt.value)
                  if (opt.value !== "custom") {
                    setOpen(false)
                  }
                }}
              >
                <span className="font-medium leading-none">{opt.label}</span>
                <span className="mt-0.5 text-[11px] leading-snug font-normal text-muted-foreground">
                  {opt.description}
                </span>
                {selected ? (
                  <Check className="absolute top-2 right-2 size-4" />
                ) : null}
              </button>
            )
          })}
        </div>
        {mode === "custom" ? (
          <div className="mt-1 border-t border-border px-2 pt-2 pb-2">
            <Input
              key="ua-custom-input"
              autoFocus
              className="h-8 w-full text-xs"
              value={custom}
              placeholder="自定义 User-Agent，留空则透传"
              onChange={(e) => onCustomChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault()
                  setOpen(false)
                }
                e.stopPropagation()
              }}
            />
            <p className="mt-1 text-[10px] leading-4 text-muted-foreground">
              回车或点击外部关闭
            </p>
          </div>
        ) : null}
      </PopoverContent>
    </Popover>
  )
}

type RoutesPanelProps = {
  candyCheckEnabled: boolean
  candyCheckModel: string
  candyCheckDisabledReason?: string
  onRunCandyCheck: (routeID: number) => Promise<void>
  onClearCandyCheck: (routeID: number) => Promise<void>
  groupID: number
  busy: boolean
  rateSort: string
  onRateSortChange: (v: string) => void
  /** 组级开关状态（编辑组对话框配置）；仅用于说明文案，路由栏不提供开关 */
  rateResortEnabled: boolean
  onSaveSort: () => void
  routeDrafts: Partial<GatewayRoute>[]
  setRouteDrafts: Dispatch<SetStateAction<Partial<GatewayRoute>[]>>
  sortedRouteRows: SortedRouteRow[]
  channelList: ChannelOption[]
  providerOptions: GatewayProviderOption[]
  sourceGroupsByChannel: Record<number, RateSnapshot[]>
  onLoadSourceGroups: (channelID: number) => void
  onLoadProviderOptions: () => void
  onSaveRoutes: () => void
  onEnsureKeys: () => void
  onClearRoutePause: (routeID?: number) => void
  onProbeModelCooldown: (routeID: number, model: string) => void
  filesCapability?: Record<number, import("@/lib/api-types").GatewayFilesCapabilityResult>
  filesCapabilityBusy?: boolean
  persistentCapability?: Record<number, import("@/lib/api-types").GatewayPersistentCapabilityResult>
  persistentCapabilityBusy?: boolean
  onProbePersistentCapabilities?: (force?: boolean) => void
  onProbeFilesCapabilities?: (force?: boolean) => void
  onClearCacheHealth: (sourceKind: GatewayRouteSourceKind, sourceID: number, gatewayGroupID?: number, routeID?: number) => void
  onShowPauseError: (route: Partial<GatewayRoute>) => void
}

export function RoutesPanel({
  candyCheckEnabled,
  candyCheckModel,
  candyCheckDisabledReason,
  onRunCandyCheck,
  onClearCandyCheck,
  groupID,
  busy,
  rateSort,
  onRateSortChange,
  rateResortEnabled,
  onSaveSort,
  routeDrafts,
  setRouteDrafts,
  sortedRouteRows,
  channelList,
  providerOptions,
  sourceGroupsByChannel,
  onLoadSourceGroups,
  onLoadProviderOptions,
  onSaveRoutes,
  onEnsureKeys,
  onClearRoutePause,
  onProbeModelCooldown,
  filesCapability,
  filesCapabilityBusy,
  persistentCapability,
  persistentCapabilityBusy,
  onProbePersistentCapabilities,
  onProbeFilesCapabilities,
  onClearCacheHealth,
  onShowPauseError,
}: RoutesPanelProps) {
  return (
    <div className="space-y-4">
<Card className="overflow-hidden border-border shadow-none">
  <CardContent className="space-y-3 p-4 sm:p-5">
    <div className="flex flex-wrap items-center gap-2">
      <div className="flex flex-wrap items-center gap-2">
        <Label className="shrink-0 whitespace-nowrap text-sm">
          倍率排序
        </Label>
        <Select value={rateSort} onValueChange={onRateSortChange}>
          <SelectTrigger className="h-9 w-[6.5rem]">
            <SelectValue placeholder="排序" />
          </SelectTrigger>
          <SelectContent className="min-w-[11rem]">
            <SelectItem value="asc" description="低倍率先试">
              升序
            </SelectItem>
            <SelectItem value="desc" description="高倍率先试">
              降序
            </SelectItem>
          </SelectContent>
        </Select>
        <Button
          size="sm"
          variant="outline"
          className="h-9"
          disabled={busy}
          onClick={() => void onSaveSort()}
        >
          保存排序
        </Button>
      </div>
      <div className="flex-1" />
      <ApplyComparisonStrategy key={groupID} disabled={busy} setRoutes={setRouteDrafts} loadGroups={onLoadSourceGroups} />
      {routeDrafts.some((route) => (route.priority ?? 0) > 0) && <Button size="sm" variant="outline" disabled={busy} onClick={() => setRouteDrafts((prev) => prev.map((route) => ({ ...route, priority: 0 })))}>清除比价优先级</Button>}
      <Button
        size="sm"
        variant="outline"
        className="h-9"
        onClick={() => setRouteDrafts([...routeDrafts, emptyRoute()])}
      >
        <Plus className="size-3.5" /> 添加路由
      </Button>
      <Button
        size="sm"
        className="h-9"
        onClick={() => void onSaveRoutes()}
        disabled={busy}
      >
        保存路由
      </Button>
      <Button
        size="sm"
        variant="outline"
        className="h-9"
        onClick={() => onProbeFilesCapabilities?.()}
        disabled={busy || filesCapabilityBusy}
        title="用无效 MP4 探测每条启用路由的 /v1/files 支持情况（不调用模型、不保存文件）"
      >
        {filesCapabilityBusy ? "探测中…" : "探测临时文件能力"}
      </Button>
      <Button
        size="sm"
        variant="outline"
        className="h-9"
        onClick={() => onProbePersistentCapabilities?.()}
        disabled={busy || persistentCapabilityBusy}
        title="用 GPT-6.3 Astra persistent 最小流式请求探测每条启用路由"
      >
        {persistentCapabilityBusy ? "探测中…" : "探测 Persistent 能力"}
      </Button>
      <Button
        size="sm"
        variant="secondary"
        className="h-9"
        onClick={() => void onEnsureKeys()}
        disabled={busy}
      >
        <Play className="size-3.5" /> 确保上游密钥
      </Button>
    </div>
    <p className="text-[11px] leading-5 text-muted-foreground">
      优先采用比价优先级（数值越小越先；0 表示自动，排在指定优先级之后），同优先级保留速度和缓存调度；并发打满时让位，恢复探测与备用路由规则不变，限价仍生效。未设置优先级时按账号计费倍率
      {rateSort === "desc" ? "从高到低" : "从低到高"}
      排列；同倍率时权重大优先。
      {rateResortEnabled
        ? "已在编辑组中开启「渠道分组价格倍率重排」：倍率扫描结束后会按源分组实时倍率自动重写顺序与计费倍率。"
        : "未开启价格倍率重排时，仅保存路由 / 改排序方向会落库顺序；可在编辑组中开启。"}
      点「保存排序」写入组配置；「保存路由」也会按当前排序写回 position。
    </p>
    <div className="overflow-x-auto">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>类型</TableHead>
            <TableHead className={SOURCE_COLUMN_CLASS}>来源</TableHead>
            <TableHead className={SOURCE_COLUMN_CLASS}>源分组</TableHead>
            <TableHead>支持模型</TableHead>
            <TableHead>上游协议</TableHead>
            <TableHead>User-Agent</TableHead>
            <TableHead>权重</TableHead>
            <TableHead>比价优先级</TableHead>
            <TableHead className="min-w-28">倍率换算</TableHead>
            <TableHead className="min-w-32">账号计费倍率</TableHead>
            <TableHead>启用</TableHead>
            <TableHead>上游 Key</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {sortedRouteRows.map(({ route: r, index: idx }) => {
            const kind = routeSourceKind(r)
            const chId = Number(r.source_channel_id) || 0
            const providerID = Number(r.gateway_provider_id) || 0
            const sgs = sourceGroupsByChannel[chId] ?? []
            const provider = providerOptions.find((p) => p.id === providerID)
            const channel = channelList.find((ch) => ch.id === chId)
            const selectedSourceGroup = sgs.find(
              (g) => sourceGroupOptionValue(g) === sourceGroupSelectValue(r),
            )
            const sourceGroupLabel = selectedSourceGroup
              ? `${selectedSourceGroup.model_name} · ${formatRatio(selectedSourceGroup.ratio)}`
              : r.source_group_name?.trim() || (sourceGroupSelectValue(r) === "none" ? "不绑定分组" : "源分组")
            const modelCooldowns = routeModelCooldownEntries(r)
            const cacheHealthBlacklisted = isCacheHealthBlacklisted(r)
            const cacheHealthManualClear =
              r.cache_health_manual_clear_until &&
              new Date(r.cache_health_manual_clear_until).getTime() > Date.now()
            const cacheHealthSourceID = kind === "provider" ? providerID : chId
            const hasCacheHealthStats = (r.cache_health_request_count ?? 0) > 0
            const calculatedRate =
              kind === "provider"
                ? (r.rate_convert_mode as string) === "custom"
                  ? Number(r.rate_convert_value) ||
                    provider?.default_billing_rate ||
                    1
                  : provider?.default_billing_rate || 1
                : routeAccountRate(r, sgs)
            const uaMode: GatewayUserAgentMode =
              r.user_agent_mode === "group" || r.user_agent_mode === "custom"
                ? r.user_agent_mode
                : "passthrough"
            return (
              <TableRow key={r.id ?? `new-${idx}`}>
                <TableCell>
                  <Select
                    value={kind}
                    onValueChange={(v) => {
                      const nextKind = v as GatewayRouteSourceKind
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        if (nextKind === "provider") {
                          next[idx] = {
                            ...next[idx],
                            source_kind: "provider",
                            source_channel_id: 0,
                            source_group_id: null,
                            source_group_name: "",
                            rate_convert_mode: "custom",
                            rate_convert_value:
                              next[idx].rate_convert_value ?? 1,
                          }
                        } else {
                          next[idx] = {
                            ...next[idx],
                            source_kind: "monitor",
                            gateway_provider_id: 0,
                            rate_convert_mode: "raw",
                          }
                        }
                        return next
                      })
                      if (nextKind === "provider") void onLoadProviderOptions()
                    }}
                  >
                    <SelectTrigger className="w-28">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="monitor">监控渠道</SelectItem>
                      <SelectItem value="provider">直连渠道</SelectItem>
                    </SelectContent>
                  </Select>
                </TableCell>
                <TableCell className={SOURCE_COLUMN_CLASS}>
                  {kind === "provider" ? (
                    <Select
                      value={providerID ? String(providerID) : ""}
                      onValueChange={(v) => {
                        const id = Number(v)
                        const p = providerOptions.find((x) => x.id === id)
                        setRouteDrafts((prev) => {
                          const next = [...prev]
                          next[idx] = {
                            ...next[idx],
                            source_kind: "provider",
                            gateway_provider_id: id,
                            source_channel_id: 0,
                            rate_convert_mode: "custom",
                            rate_convert_value:
                              p?.default_billing_rate ?? 1,
                            upstream_protocol:
                              (p?.upstream_protocol as GatewayUpstreamProtocol) ||
                              next[idx].upstream_protocol ||
                              "auto",
                          }
                          return next
                        })
                      }}
                    >
                      <SelectTrigger className={SOURCE_SELECT_CLASS} title={provider?.name}>
                        <SelectValue placeholder="选择直连渠道">
                          <span className="truncate">{provider?.name}</span>
                        </SelectValue>
                      </SelectTrigger>
                      <SelectContent>
                        {providerOptions.map((p) => (
                          <SelectItem key={p.id} value={String(p.id)}>
                            {p.name}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  ) : (
                    <Select
                      value={chId ? String(chId) : ""}
                      onValueChange={(v) => {
                        const id = Number(v)
                        void onLoadSourceGroups(id)
                        setRouteDrafts((prev) => {
                          const next = [...prev]
                          next[idx] = {
                            ...next[idx],
                            source_kind: "monitor",
                            source_channel_id: id,
                            gateway_provider_id: 0,
                            source_group_id: null,
                            source_group_name: "",
                          }
                          return next
                        })
                      }}
                    >
                      <SelectTrigger className={SOURCE_SELECT_CLASS} title={channel?.name}>
                        <SelectValue placeholder="选择监控渠道">
                          <span className="truncate">{channel?.name}</span>
                        </SelectValue>
                      </SelectTrigger>
                      <SelectContent>
                        {channelList.map((ch) => (
                          <SelectItem key={ch.id} value={String(ch.id)}>
                            {ch.name}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                </TableCell>
                <TableCell className={SOURCE_COLUMN_CLASS}>
                  {kind === "provider" ? (
                    <span className="text-xs text-muted-foreground">—</span>
                  ) : (
                  <Select
                    value={sourceGroupSelectValue(r)}
                    onValueChange={(value) => {
                      if (value === "none") {
                        setRouteDrafts((prev) => {
                          const next = [...prev]
                          next[idx] = {
                            ...next[idx],
                            source_group_id: null,
                            source_group_name: "",
                          }
                          return next
                        })
                        return
                      }
                      const sg = sgs.find(
                        (g) => sourceGroupOptionValue(g) === value,
                      )
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          // sub2api 有 remote_group_id，newapi 常仅有名称；两者都要落库名称便于展示
                          source_group_id:
                            sg?.remote_group_id != null
                              ? sg.remote_group_id
                              : null,
                          source_group_name: (sg?.model_name ?? "").trim(),
                        }
                        return next
                      })
                    }}
                  >
                    <SelectTrigger className={SOURCE_SELECT_CLASS} title={sourceGroupLabel}>
                      <SelectValue placeholder="源分组">
                        <span className="truncate">{sourceGroupLabel}</span>
                      </SelectValue>
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="none">不绑定分组</SelectItem>
                      {sgs.map((g) => (
                        <SelectItem
                          key={sourceGroupOptionValue(g)}
                          value={sourceGroupOptionValue(g)}
                        >
                          <span className="flex flex-col items-start">
                            <span>
                              {g.model_name} · {formatRatio(g.ratio)}
                            </span>
                            {g.description ? (
                              <span className="max-w-96 whitespace-normal break-words text-[11px] text-muted-foreground">
                                {g.description}
                              </span>
                            ) : null}
                          </span>
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                  )}
                </TableCell>
                <TableCell>
                  <RouteModelsSelect
                    key={`${groupID}:${r.id ?? idx}:${routeModelSourceKey(r)}`}
                    groupID={groupID}
                    route={r}
                    disabled={busy}
                    onChange={(policy, modelsJSON, modelMapping) => setRouteDrafts((prev) => {
                      const next = [...prev]
                      next[idx] = {
                        ...next[idx],
                        model_policy: policy,
                        allowed_models_json: modelsJSON,
                        model_mapping: modelMapping,
                      }
                      return next
                    })}
                  />
                </TableCell>
                <TableCell>
                  <Select
                    value={(r.upstream_protocol as string) || "auto"}
                    onValueChange={(v) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          upstream_protocol: v as GatewayUpstreamProtocol,
                        }
                        return next
                      })
                    }}
                  >
                    <SelectTrigger className="w-36">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent className="min-w-[14rem]">
                      <SelectItem value="auto" description="入站协议 + 模型启发">
                        自动
                      </SelectItem>
                      <SelectItem
                        value="openai_chat"
                        description="/v1/chat/completions"
                      >
                        OpenAI Chat
                      </SelectItem>
                      <SelectItem
                        value="openai_responses"
                        description="/v1/responses"
                      >
                        OpenAI Responses
                      </SelectItem>
                      <SelectItem value="anthropic" description="/v1/messages">
                        Anthropic
                      </SelectItem>
                      <SelectItem value="openai" description="兼容，等同 Chat">
                        openai
                      </SelectItem>
                    </SelectContent>
                  </Select>
                </TableCell>
                <TableCell>
                  <RouteUserAgentSelect
                    mode={uaMode}
                    custom={r.user_agent_custom ?? ""}
                    onModeChange={(mode) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          user_agent_mode: mode,
                          // 切走自定义时保留草稿，避免来回切换丢内容；保存时仍按 mode 清空
                          user_agent_custom: next[idx].user_agent_custom ?? "",
                        }
                        return next
                      })
                    }}
                    onCustomChange={(value) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          user_agent_custom: value,
                        }
                        return next
                      })
                    }}
                  />
                </TableCell>
                <TableCell>
                  <Input
                    className="w-16"
                    type="number"
                    value={r.weight ?? 1}
                    onChange={(e) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          weight: Number(e.target.value) || 1,
                        }
                        return next
                      })
                    }}
                  />
                </TableCell>
                <TableCell>
                  <Input className="w-24" type="number" min={0} max={1000000} step={1} aria-label="比价优先级"
                    title="数值越小越先；0 表示自动，排在指定优先级之后"
                    value={r.priority ?? 0}
                    onChange={(e) => setRouteDrafts((prev) => prev.map((route, i) => i === idx ? { ...route, priority: Math.max(0, Math.min(1000000, Math.trunc(Number(e.target.value) || 0))) } : route))} />
                </TableCell>
                <TableCell>
                  <Select
                    value={(r.rate_convert_mode as string) || "raw"}
                    onValueChange={(v) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          rate_convert_mode: v as GatewayRateConvertMode,
                        }
                        return next
                      })
                    }}
                  >
                    <SelectTrigger className="w-28">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="raw">原值</SelectItem>
                      <SelectItem value="multiply_100">x100</SelectItem>
                      <SelectItem value="divide_100">/100</SelectItem>
                      <SelectItem value="custom">自定义</SelectItem>
                    </SelectContent>
                  </Select>
                </TableCell>
                <TableCell>
                  <Input
                    className="w-32"
                    type="number"
                    step="0.01"
                    title="账号计费倍率（与上游同步一致：原值显示源分组倍率）"
                    value={
                      (r.rate_convert_mode as string) === "custom"
                        ? String(r.rate_convert_value ?? 0)
                        : formatRate(calculatedRate)
                    }
                    disabled={(r.rate_convert_mode as string) !== "custom"}
                    onChange={(e) => {
                      setRouteDrafts((prev) => {
                        const next = [...prev]
                        next[idx] = {
                          ...next[idx],
                          rate_convert_value: Number(e.target.value || 0),
                        }
                        return next
                      })
                    }}
                  />
                </TableCell>
                <TableCell>
                  <div className="flex flex-col items-start gap-1">
                    <Switch
                      checked={r.enabled !== false && !r.rate_limit_auto_disabled}
                      disabled={!!r.rate_limit_auto_disabled}
                      title={
                        r.rate_limit_auto_disabled
                          ? r.rate_limit_auto_disabled_reason || "倍率超过网关组上限"
                          : undefined
                      }
                      onCheckedChange={(v) => {
                        setRouteDrafts((prev) => {
                          const next = [...prev]
                          next[idx] = { ...next[idx], enabled: v }
                          return next
                        })
                      }}
                    />
                    {r.rate_limit_auto_disabled ? (
                      <Badge variant="destructive" className="px-1.5 text-[10px]">
                        倍率超限
                      </Badge>
                    ) : null}
                    <label className="flex items-center gap-1 text-[11px] text-muted-foreground" title="普通渠道无候选或失败后使用；对冲开启时可作为后续备选。仍遵守组倍率上限、支持模型及质量限制，不受普通渠道相对溢价限制。保存后生效。">
                      <Switch checked={r.fallback_only === true} aria-label="保底渠道"
                        onCheckedChange={(v) => setRouteDrafts((prev) => prev.map((route, i) => i === idx ? { ...route, fallback_only: v, first_token_cooldown_exempt: v ? true : route.first_token_cooldown_exempt === true } : route))} />
                      保底
                    </label>
                    <label className="flex items-center gap-1 text-[11px] text-muted-foreground" title="勾选后该渠道不会因首字超时/首字预算失败被冷却（兜底渠道建议勾选）；其它错误照常冷却。保存后生效。">
                      <Switch checked={r.first_token_cooldown_exempt === true} aria-label="首字超时免冷却"
                        onCheckedChange={(v) => setRouteDrafts((prev) => prev.map((route, i) => i === idx ? { ...route, first_token_cooldown_exempt: v } : route))} />
                      免冷却
                    </label>
                  </div>
                </TableCell>
                <TableCell className="text-xs max-w-36">
                  <div className="truncate">
                    {kind === "provider" ? (
                      provider ? (
                        <span title={provider.base_url}>
                          {provider.name}
                          {provider.api_key_hint
                            ? ` · ${provider.api_key_hint}`
                            : ""}
                        </span>
                      ) : (
                        <span className="text-muted-foreground">
                          未选直连渠道
                        </span>
                      )
                    ) : (
                      r.source_api_key_name || (
                        <span className="text-muted-foreground">未确保</span>
                      )
                    )}
                  </div>
                  {hasCacheHealthStats || cacheHealthBlacklisted || cacheHealthManualClear ? (
                    <div className="mt-1 flex flex-wrap items-center gap-1">
                      <span className="text-[10px] text-muted-foreground">
                        缓存 {(r.cache_health_hit_rate ?? 0).toFixed(2)}% · {r.cache_health_request_count ?? 0} 次
                      </span>
                      {cacheHealthManualClear ? (
                        <span className="text-[10px] text-emerald-600 dark:text-emerald-400">
                          人工放行至 {new Date(r.cache_health_manual_clear_until as string).toLocaleString("zh-CN")}
                        </span>
                      ) : null}
                      {cacheHealthBlacklisted ? (
                        <>
                          <Badge
                            variant="destructive"
                            className="px-1.5 text-[10px]"
                            title={r.cache_health_blacklist_reason || "缓存命中率过低"}
                          >
                            拉黑至 {new Date(r.cache_health_blacklisted_until as string).toLocaleString("zh-CN")}
                          </Badge>
                          {cacheHealthSourceID > 0 ? (
                            <Button
                              size="sm"
                              variant="outline"
                              className="h-6 gap-1 px-1.5 text-xs"
                              title="立即解除该来源的缓存健康限制"
                              onClick={() =>
                                onClearCacheHealth(
                                  kind,
                                  cacheHealthSourceID,
                                  Number(r.gateway_group_id) || 0,
                                  Number(r.id) || 0,
                                )
                              }
                            >
                              <Unlock className="size-3" /> 解除缓存限制
                            </Button>
                          ) : null}
                        </>
                      ) : null}
                    </div>
                  ) : null}
                  {r.id ? (() => {
                    const pcap = persistentCapability?.[r.id] ?? r.persistent_capability ?? undefined
                    if (!pcap) return <div className="mt-1 text-[10px] text-muted-foreground">Persistent：未探测</div>
                    return (
                      <Badge
                        variant={pcap.supported ? "secondary" : "outline"}
                        className="mt-1 mr-1 px-1.5 text-[10px]"
                        title={`${pcap.label} · HTTP ${pcap.status_code}${pcap.reason ? ` · ${pcap.reason}` : ""}${pcap.probe_model ? ` · ${pcap.probe_model}` : ""}${pcap.from_cache ? " · 缓存" : ""}`}
                      >
                        Persistent：{pcap.supported ? "支持" : pcap.status === "unsupported" ? "不支持" : "未知"}
                      </Badge>
                    )
                  })() : null}
                  {r.id ? (() => {
                    const cap = filesCapability?.[r.id]
                    if (!cap) return <div className="mt-1 text-[10px] text-muted-foreground">临时文件：未探测</div>
                    return (
                      <Badge
                        variant={cap.supported ? "secondary" : "outline"}
                        className="mt-1 px-1.5 text-[10px]"
                        title={`${cap.label} · HTTP ${cap.status_code}${cap.reason ? ` · ${cap.reason}` : ""}${cap.from_cache ? " · 缓存" : ""}`}
                      >
                        临时文件：{cap.supported ? "支持" : "不支持"}
                      </Badge>
                    )
                  })() : null}
                  <RouteCandyCheckStatus
                    routeID={r.id}
                    enabled={candyCheckEnabled}
                    state={r.candy_check}
                    disabledReason={!r.id ? "请先保存渠道路由" : candyCheckDisabledReason || (!r.enabled || r.rate_limit_auto_disabled ? "请先启用并保存渠道路由" : !candyCheckModel.trim() ? "请在编辑组中填写并保存检测模型" : busy ? "请等待当前操作完成" : undefined)}
                    onRun={() => onRunCandyCheck(r.id as number)}
                    onClear={() => onClearCandyCheck(r.id as number)}
                  />
                  {hasRoutePauseError(r) && (
                    <div className="mt-1 flex flex-wrap items-center gap-1">
                      {isRouteTempPaused(r.temp_unschedulable_until) ? (
                        <Badge
                          variant="destructive"
                          title={
                            r.temp_unschedulable_until
                              ? `冷却至 ${new Date(r.temp_unschedulable_until).toLocaleString("zh-CN")}`
                              : undefined
                          }
                        >
                          路由暂停
                          {r.temp_unschedulable_until
                            ? ` · ${new Date(r.temp_unschedulable_until).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit", second: "2-digit" })}`
                            : ""}
                        </Badge>
                      ) : null}
                      {modelCooldowns.map((cooldown) => {
                        const active = isModelCooldownActive(cooldown)
                        const timedPause = isRouteTempPaused(cooldown.temp_unschedulable_until)
                        return (
                          <span
                            key={`${cooldown.route_id}-${cooldown.model}`}
                            className="inline-flex max-w-full items-center gap-1"
                          >
                            <Badge
                              variant={active ? "destructive" : "secondary"}
                              className="max-w-full px-1.5 text-[10px]"
                              title={cooldown.probe_last_error || cooldown.temp_unschedulable_reason || undefined}
                            >
                              模型 {cooldown.model} {cooldown.probe_status === "probing" ? "探测中" : timedPause ? "冷却至" : active ? "等待探测" : "已恢复"}
                              {timedPause && cooldown.temp_unschedulable_until
                                ? ` ${new Date(cooldown.temp_unschedulable_until).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit", second: "2-digit" })}`
                                : ""}
                            </Badge>
                            {active && r.id ? (
                              <Button
                                type="button"
                                size="sm"
                                variant="ghost"
                                className="h-6 px-1.5 text-[10px]"
                                title="立即探测该模型"
                                onClick={() => onProbeModelCooldown(r.id as number, cooldown.model)}
                              >
                                <Play className="size-3" />
                              </Button>
                            ) : null}
                          </span>
                        )
                      })}
                      {!isRouteTempPaused(r.temp_unschedulable_until) &&
                      modelCooldowns.length === 0 ? (
                        <Badge variant="secondary">已恢复</Badge>
                      ) : null}
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 px-1.5 text-xs"
                        onClick={() => onShowPauseError(r)}
                      >
                        详情
                      </Button>
                      {r.id ? (
                        <Button
                          size="sm"
                          variant="outline"
                          className="h-6 gap-1 px-1.5 text-xs"
                          title="解除该路由的全部模型冷却"
                          onClick={() => void onClearRoutePause(r.id)}
                        >
                          <Unlock className="size-3" /> 解除冷却
                        </Button>
                      ) : null}
                    </div>
                  )}
                </TableCell>
                <TableCell className="text-right">
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={() =>
                      setRouteDrafts((prev) => prev.filter((_, i) => i !== idx))
                    }
                  >
                    删除
                  </Button>
                </TableCell>
              </TableRow>
            )
          })}
          {routeDrafts.length === 0 && (
            <TableRow>
              <TableCell colSpan={13} className="text-center text-muted-foreground">
                添加路由后保存。监控渠道需「确保上游密钥」；直连渠道使用已配置的 Key
              </TableCell>
            </TableRow>
          )}
        </TableBody>
      </Table>
    </div>
  </CardContent>
</Card>

    </div>
  )
}
