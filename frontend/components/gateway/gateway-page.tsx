import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { toast } from "sonner"
import {
  Activity,
  DollarSign,
  Layers,
  Loader2,
  Pencil,
  RefreshCw,
  Route,
  ScrollText,
  KeyRound,
  Sparkles,
} from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent } from "@/components/ui/card"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { apiFetch } from "@/lib/api"
import { OptimizerDialog } from "@/components/gateway/optimizer-dialog"
import { useChannels, useSystemConfig } from "@/lib/queries"
import { cn } from "@/lib/utils"
import type {
  GatewayEnsureKeysResult,
  GatewayGroup,
  GatewayGroupCloneResult,
  GatewayKey,
  GatewayKeyCreateResult,
  GatewayModelListItem,
  GatewayModelSyncResult,
  GatewayModelTestResponse,
  GatewayModelTestResult,
  GatewayFilesCapabilityResult,
  GatewayPersistentCapabilityResult,
  GatewayProviderOption,
  GatewayRoute,
  GatewayRouteSourceKind,
  GatewayUsageModelOption,
  GatewayUsageSourceGroupOption,
  GatewayUsageSourceOption,
  GatewayUsageSourceOptions,
  GatewayUsageTimelinePoint,
  GatewayGroupUsageOverview,
  GatewayUsagePage,
  GatewayUsageStats,
  ModelDefaultPrice,
  ModelPriceOverride,
  RateSnapshot,
} from "@/lib/api-types"
import {
  parseMappingJSON,
  serializeMappingJSON,
  type MappingRow,
} from "./model-mapping-editor"
import { GatewayProvidersPanel } from "./gateway-providers-panel"
import { GroupsSidebar } from "./groups-sidebar"
import { KeysPanel } from "./keys-panel"
import { RoutesPanel } from "./routes-panel"
import { ModelsPanel } from "./models-panel"
import { ResponseRulesPanel } from "./response-rules-panel"
import { UsagePanel } from "./usage-panel"
import { ApiCallsPanel } from "./api-calls-panel"
import { PricesPanel } from "./prices-panel"
import {
  CreatedSecretDialog,
  DefaultsPriceDialog,
  EnsureKeysResultDialog,
  GroupFormDialog,
  KeyFormDialog,
  ModelSyncResultDialog,
  ModelTestDialog,
  RoutePauseErrorDialog,
} from "./gateway-dialogs"
import {
  emptyGroupForm,
  emptyKeyForm,
  emptyPriceForm,
  ipListToText,
  mTokToPerToken,
  priceTiersFromJSON,
  priceTiersToJSON,
  parseModelsJSON,
  perTokenToMTok,
  routeAccountRate,
  routeSourceKind,
  sortGatewayRouteRows,
  testBusyKey,
  textToIPListJSON,
  type ConfigTab,
  type GroupFormState,
  type KeyFormState,
  type MainTab,
  type PriceFormState,
} from "./gateway-utils"

export function GatewayPage() {
  const { confirm, dialog: confirmDialog } = useConfirm()
  const channels = useChannels()
  const systemConfig = useSystemConfig()
  const channelList = channels.data ?? []

  const [groups, setGroups] = useState<GatewayGroup[]>([])
  const [selectedGroupID, setSelectedGroupID] = useState<number | null>(null)
  const [mainTab, setMainTab] = useState<MainTab>("gateway")
  /** 一键优化面板：只出方案，确认后才落配置 */
  const [optimizerOpen, setOptimizerOpen] = useState(false)
  const [configTab, setConfigTab] = useState<ConfigTab>("keys")
  const [loading, setLoading] = useState(false)
  const [busy, setBusy] = useState(false)
  /** 切换网关组时右侧配置区 loading */
  const [groupLoading, setGroupLoading] = useState(false)
  /** 切换组时递增，丢弃过期请求结果，避免旧组数据覆盖新组 */
  const loadSeqRef = useRef(0)

  const [groupDialogOpen, setGroupDialogOpen] = useState(false)
  const [editingGroup, setEditingGroup] = useState<GatewayGroup | null>(null)
  const [groupForm, setGroupForm] = useState<GroupFormState>(emptyGroupForm)

  const [keys, setKeys] = useState<GatewayKey[]>([])
  /** key id → 明文密钥（列表内联展示/复制） */
  const [keySecrets, setKeySecrets] = useState<Record<number, string>>({})
  /** 克隆接口返回的新密钥；自动 reveal 失败时仍保留这次响应中的明文。 */
  const pendingCloneSecretsRef = useRef<{
    groupID: number
    secrets: Record<number, string>
  } | null>(null)
  const [keysRefreshing, setKeysRefreshing] = useState(false)
  const [keyDialogOpen, setKeyDialogOpen] = useState(false)
  const [editingKey, setEditingKey] = useState<GatewayKey | null>(null)
  const [keyForm, setKeyForm] = useState<KeyFormState>(emptyKeyForm)
  const [createdSecret, setCreatedSecret] = useState<string | null>(null)

  const [routeDrafts, setRouteDrafts] = useState<Partial<GatewayRoute>[]>([])
  const [providerOptions, setProviderOptions] = useState<GatewayProviderOption[]>([])
  const [sourceGroupsByChannel, setSourceGroupsByChannel] = useState<
    Record<number, RateSnapshot[]>
  >({})

  const [mappingRows, setMappingRows] = useState<MappingRow[]>([])
  const [modelsMode, setModelsMode] = useState<string>("auto")
  const [modelItems, setModelItems] = useState<GatewayModelListItem[]>([])
  const [customModel, setCustomModel] = useState("")
  const [rateSort, setRateSort] = useState<string>("asc")

  const [usage, setUsage] = useState<GatewayUsagePage | null>(null)
  const [usageStats, setUsageStats] = useState<GatewayUsageStats | null>(null)
  /** 使用记录独立筛选，不跟左侧网关组；默认全部 */
  const [usageGroupFilter, setUsageGroupFilter] = useState<string>("all")
  const [usageKeys, setUsageKeys] = useState<GatewayKey[]>([])
  const [usageKeyFilter, setUsageKeyFilter] = useState("all")
  /** 模型下拉：all = 全部；其它为后端聚合的 requested_model */
  const [usageModelFilter, setUsageModelFilter] = useState("all")
  const [usageModelOptions, setUsageModelOptions] = useState<
    GatewayUsageModelOption[]
  >([])
  const [usageSourceOptions, setUsageSourceOptions] = useState<GatewayUsageSourceOption[]>([])
  const [usageSourceGroupOptions, setUsageSourceGroupOptions] = useState<GatewayUsageSourceGroupOption[]>([])
  const [usageSourceFilter, setUsageSourceFilter] = useState("all")
  const [usageSourceGroupFilter, setUsageSourceGroupFilter] = useState("all")
  const [usageTimeline, setUsageTimeline] = useState<GatewayUsageTimelinePoint[]>([])
  const [groupOverview, setGroupOverview] = useState<GatewayGroupUsageOverview | null>(null)
  const [overviewTime, setOverviewTime] = useState("")
  const [overviewStale, setOverviewStale] = useState(false)
  const [groupOverviewNonce, setGroupOverviewNonce] = useState(0)
  const [usageRequestIDFilter, setUsageRequestIDFilter] = useState("")
  /** all | success | client | fail | multi | multi_success | multi_fail */
  const [usageSuccessFilter, setUsageSuccessFilter] = useState<string>("all")
  const [usageFrom, setUsageFrom] = useState("")
  const [usageTo, setUsageTo] = useState("")
  const [usagePage, setUsagePage] = useState(1)
  const [usagePageSize, setUsagePageSize] = useState(50)
  const [usageLoading, setUsageLoading] = useState(false)
  /** 使用记录请求序号，与网关组 loadSeq 解耦 */
  const usageSeqRef = useRef(0)

  const [prices, setPrices] = useState<ModelPriceOverride[]>([])
  const [priceForm, setPriceForm] = useState<PriceFormState>(emptyPriceForm)
  const [defaultsOpen, setDefaultsOpen] = useState(false)
  const [defaultsQuery, setDefaultsQuery] = useState("")
  const [defaultPrices, setDefaultPrices] = useState<ModelDefaultPrice[]>([])
  const [defaultsLoading, setDefaultsLoading] = useState(false)

  /** model id → 最近一次探测结果（列表摘要用） */
  const [modelTestResults, setModelTestResults] = useState<
    Record<string, GatewayModelTestResult[]>
  >({})
  const [modelTestOpen, setModelTestOpen] = useState(false)
  const [filesCapability, setFilesCapability] = useState<Record<number, GatewayFilesCapabilityResult>>({})
  const [filesCapabilityBusy, setFilesCapabilityBusy] = useState(false)
  const [persistentCapability, setPersistentCapability] = useState<Record<number, GatewayPersistentCapabilityResult>>({})
  const [persistentCapabilityBusy, setPersistentCapabilityBusy] = useState(false)
  const [modelSyncOpen, setModelSyncOpen] = useState(false)
  const [modelSyncResult, setModelSyncResult] = useState<GatewayModelSyncResult | null>(
    null,
  )
  const [ensureKeysOpen, setEnsureKeysOpen] = useState(false)
  const [ensureKeysResult, setEnsureKeysResult] =
    useState<GatewayEnsureKeysResult | null>(null)
  const [modelTestTarget, setModelTestTarget] = useState<GatewayModelListItem | null>(null)
  /** null 空闲；`modelId` 批量；`modelId#routeId` 单条（列表 tag / 弹窗共用） */
  const [modelTesting, setModelTesting] = useState<string | null>(null)
  const [modelTestDialogResults, setModelTestDialogResults] = useState<
    GatewayModelTestResult[]
  >([])
  /** 路由临时暂停错误详情弹窗 */
  const [pauseErrorRoute, setPauseErrorRoute] = useState<Partial<GatewayRoute> | null>(null)
  const modelTestTargetRef = useRef<GatewayModelListItem | null>(null)
  modelTestTargetRef.current = modelTestTarget
  const modelTestOpenRef = useRef(false)
  modelTestOpenRef.current = modelTestOpen

  const selectedGroup = useMemo(
    () => groups.find((g) => g.id === selectedGroupID) ?? null,
    [groups, selectedGroupID],
  )

  const channelNameByID = useMemo(() => {
    const m = new Map<number, string>()
    for (const c of channelList) m.set(c.id, c.name)
    return m
  }, [channelList])

  const providerNameByID = useMemo(() => {
    const m = new Map<number, string>()
    for (const p of providerOptions) m.set(p.id, p.name)
    return m
  }, [providerOptions])

  /** 拉取网关组列表；返回 items，便于刷新时继续拉密钥/路由 */
  const fetchGroups = useCallback(async (): Promise<GatewayGroup[]> => {
    const res = await apiFetch<{ items: GatewayGroup[] }>("/gateway/groups")
    return res.items ?? []
  }, [])

  const overviewGroupRef = useRef<number | null>(null)
  useEffect(() => {
    if (overviewGroupRef.current !== selectedGroupID) {
      overviewGroupRef.current = selectedGroupID
      setGroupOverview(null)
      setOverviewTime("")
      setOverviewStale(false)
    }
    if (!selectedGroupID) {
      return
    }
    let cancelled = false
    let loading = false
    let activeController: AbortController | null = null
    let timeoutID: number | undefined
    const refreshOverview = async () => {
      if (document.hidden || cancelled || loading) return
      loading = true
      const controller = new AbortController()
      activeController = controller
      timeoutID = window.setTimeout(() => controller.abort(), 8000)
      try {
        const value = await apiFetch<GatewayGroupUsageOverview>(`/gateway/groups/${selectedGroupID}/overview`, { signal: controller.signal })
        if (!cancelled) {
          setGroupOverview(value)
          setOverviewTime(new Date().toLocaleTimeString())
          setOverviewStale(false)
        }
      } catch {
        if (!cancelled && !document.hidden) setOverviewStale(true)
      } finally {
        if (timeoutID !== undefined) window.clearTimeout(timeoutID)
        if (activeController === controller) activeController = null
        loading = false
      }
    }
    void refreshOverview()
    const timer = window.setInterval(refreshOverview, 10000)
    const onVisibilityChange = () => {
      if (document.hidden) {
        activeController?.abort()
      } else {
        void refreshOverview()
      }
    }
    document.addEventListener('visibilitychange', onVisibilityChange)
    return () => {
      cancelled = true
      activeController?.abort()
      if (timeoutID !== undefined) window.clearTimeout(timeoutID)
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', onVisibilityChange)
    }
  }, [selectedGroupID, groupOverviewNonce])

  const loadGroups = useCallback(async () => {
    setLoading(true)
    try {
      const items = await fetchGroups()
      setGroups(items)
      setSelectedGroupID((prev) => {
        if (prev && items.some((g) => g.id === prev)) return prev
        return items[0]?.id ?? null
      })
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "加载网关组失败")
    } finally {
      setLoading(false)
    }
  }, [fetchGroups])

  const loadKeys = useCallback(async (groupID: number, seq?: number): Promise<boolean> => {
    try {
      const res = await apiFetch<{ items: GatewayKey[] }>(
        `/gateway/groups/${groupID}/keys`,
      )
      if (seq != null && seq !== loadSeqRef.current) return false
      const items = res.items ?? []
      setKeys(items)
      // 先清空旧明文，避免短暂显示上一组密钥；reveal 后台并行，不阻塞切换
      setKeySecrets({})
      void Promise.all(
        items.map(async (k) => {
          try {
            const r = await apiFetch<{ secret: string }>(`/gateway/keys/${k.id}/reveal`, {
              method: "POST",
            })
            if (seq != null && seq !== loadSeqRef.current) return
            if (r.secret) {
              setKeySecrets((prev) => ({ ...prev, [k.id]: r.secret }))
            }
          } catch {
            /* 单条 reveal 失败不阻塞列表 */
          }
        }),
      )
      return true
    } catch (e) {
      if (seq != null && seq !== loadSeqRef.current) return false
      toast.error(e instanceof Error ? e.message : "加载密钥失败")
      return false
    }
  }, [])

  async function refreshKeys() {
    if (!selectedGroup) return
    setKeysRefreshing(true)
    try {
      const ok = await loadKeys(selectedGroup.id)
      if (ok) toast.success("密钥列表已刷新")
    } finally {
      setKeysRefreshing(false)
    }
  }

  const loadSourceGroups = useCallback(async (channelID: number) => {
    if (!channelID) return
    try {
      const list = await apiFetch<RateSnapshot[]>(`/channels/${channelID}/rates`)
      setSourceGroupsByChannel((prev) => ({ ...prev, [channelID]: list }))
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "加载源分组失败")
    }
  }, [])

  const loadRoutes = useCallback(
    async (groupID: number, seq?: number) => {
      try {
        const res = await apiFetch<{ items: GatewayRoute[] }>(
          `/gateway/groups/${groupID}/routes`,
        )
        if (seq != null && seq !== loadSeqRef.current) return
        const items = res.items ?? []
        setRouteDrafts(items.map((r) => ({ ...r })))
        const pcaps: Record<number, GatewayPersistentCapabilityResult> = {}
        for (const r of items) {
          if (r.id && r.persistent_capability) pcaps[r.id] = r.persistent_capability
        }
        if (Object.keys(pcaps).length > 0) setPersistentCapability(pcaps)
        for (const r of items) {
          if (r.source_channel_id) void loadSourceGroups(r.source_channel_id)
        }
      } catch (e) {
        if (seq != null && seq !== loadSeqRef.current) return
        toast.error(e instanceof Error ? e.message : "加载路由失败")
      }
    },
    [loadSourceGroups],
  )

  /** 将组配置同步到右侧本地草稿（映射 / 模型 / 倍率方向） */
  const applyGroupConfigLocal = useCallback((g: GatewayGroup) => {
    setRateSort(g.rate_sort_direction || "asc")
    setModelsMode(g.models_mode || "auto")
    setMappingRows(parseMappingJSON(g.model_mapping))
    setModelItems(parseModelsJSON(g.models_json))
  }, [])

  /**
   * 重载当前组的密钥 + 路由 + 组配置草稿。
   * 顶部「刷新」与切换组共用；seq 用于丢弃过期响应。
   */
  const reloadGroupDetail = useCallback(
    async (
      group: GatewayGroup,
      opts?: {
        showLoading?: boolean
        fallbackKeySecrets?: Record<number, string>
      },
    ) => {
      const seq = ++loadSeqRef.current
      if (opts?.showLoading !== false) setGroupLoading(true)
      applyGroupConfigLocal(group)
      setKeys([])
      setKeySecrets({})
      setRouteDrafts([])
      setModelTestResults({})
      setModelTesting(null)
      setModelTestOpen(false)
      setModelTestTarget(null)
      setModelTestDialogResults([])
      await Promise.all([loadKeys(group.id, seq), loadRoutes(group.id, seq)])
      if (seq === loadSeqRef.current) {
        if (opts?.fallbackKeySecrets && Object.keys(opts.fallbackKeySecrets).length > 0) {
          setKeySecrets((prev) => ({ ...opts.fallbackKeySecrets, ...prev }))
        }
        setGroupLoading(false)
      }
    },
    [applyGroupConfigLocal, loadKeys, loadRoutes],
  )

  // 时间：兼容 datetime-local（无时区）与 ISO；统一成 RFC3339（含毫秒）
  const usageTimeToRFC3339 = useCallback((raw: string) => {
    const s = raw.trim()
    if (!s) return null
    const localMatch = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(
      s,
    )
    let d: Date
    if (localMatch) {
      const [, y, mo, day, h, mi, sec] = localMatch
      d = new Date(
        Number(y),
        Number(mo) - 1,
        Number(day),
        Number(h),
        Number(mi),
        Number(sec ?? 0),
        0,
      )
    } else {
      d = new Date(s)
    }
    if (Number.isNaN(d.getTime())) return null
    return d.toISOString()
  }, [])

  const loadUsageModels = useCallback(
    async (opts?: {
      groupID?: string | number | null
      keyID?: string
      source?: string
      sourceGroup?: string
      from?: string
      to?: string
    }) => {
      try {
        const qs = new URLSearchParams()
        const gid = opts?.groupID
        if (gid != null && gid !== "" && gid !== "all" && Number(gid) > 0) {
          qs.set("group_id", String(gid))
        }
        if (opts?.keyID && opts.keyID !== "all") {
          qs.set("gateway_key_id", opts.keyID)
        }
        const source = (opts?.source ?? "all").trim()
        if (source && source !== "all") {
          const [kind, rawID] = source.split(":", 2)
          const sourceID = Number(rawID)
          if (kind === "monitor" && sourceID > 0) qs.set("channel_id", String(sourceID))
          if (kind === "provider" && sourceID > 0) qs.set("provider_id", String(sourceID))
        }
        const sourceGroup = (opts?.sourceGroup ?? "all").trim()
        if ((source === "" || source === "all") && sourceGroup && sourceGroup !== "all") {
          const [groupKind, groupSourceID] = sourceGroup.split(":", 2)
          const sourceID = Number(groupSourceID)
          if (groupKind === "monitor" && sourceID > 0) qs.set("channel_id", String(sourceID))
          if (groupKind === "provider" && sourceID > 0) qs.set("provider_id", String(sourceID))
        }
        const groupIDMarker = sourceGroup.indexOf(":id:")
        const groupNameMarker = sourceGroup.indexOf(":name:")
        if (groupIDMarker >= 0) qs.set("source_group_id", sourceGroup.slice(groupIDMarker + 4))
        if (groupNameMarker >= 0) {
          try { qs.set("source_group_name", decodeURIComponent(sourceGroup.slice(groupNameMarker + 6))) } catch { /* ignore */ }
        }
        if (opts?.from?.trim()) {
          const iso = usageTimeToRFC3339(opts.from)
          if (iso) qs.set("from", iso)
        }
        if (opts?.to?.trim()) {
          const iso = usageTimeToRFC3339(opts.to)
          if (iso) qs.set("to", iso)
        }
        const res = await apiFetch<{ items: GatewayUsageModelOption[] }>(
          `/gateway/usage/models?${qs}`,
        )
        const items = res.items ?? []
        setUsageModelOptions(items)
        // 当前选中模型不在列表中时回退到全部
        setUsageModelFilter((cur) => {
          if (!cur || cur === "all") return "all"
          return items.some((m) => m.model === cur) ? cur : "all"
        })
      } catch {
        /* 下拉失败不阻断列表 */
      }
    },
    [usageTimeToRFC3339],
  )

  const loadUsage = useCallback(
    async (opts?: {
      /** 省略或 "all" 表示全部网关组 */
      groupID?: string | number | null
      keyID?: string
      model?: string
      requestID?: string
      /** all | success | client | fail | multi | multi_success | multi_fail；兼容 true/false */
      success?: string
      from?: string
      to?: string
      source?: string
      sourceGroup?: string
      aggregates?: boolean
      page?: number
      pageSize?: number
    }) => {
      const seq = ++usageSeqRef.current
      setUsageLoading(true)
      try {
        // 分页参数必须由调用方传入当前筛选态，避免闭包依赖 page 导致 effect 循环
        const pageNum = opts?.page ?? 1
        let size = opts?.pageSize ?? 50
        if (!Number.isFinite(size) || size <= 0) size = 50
        if (size > 200) size = 200
        const qs = new URLSearchParams({
          page: String(pageNum),
          page_size: String(size),
        })
        // The page renders aggregate stats separately; avoid a duplicate full
        // SUM(actual_cost) scan in the list endpoint.
        qs.set("include_sum", "0")
        const gid = opts?.groupID
        if (gid != null && gid !== "" && gid !== "all" && Number(gid) > 0) {
          qs.set("group_id", String(gid))
        }
        if (opts?.keyID && opts.keyID !== "all") qs.set("gateway_key_id", opts.keyID)
        const source = (opts?.source ?? "all").trim()
        if (source && source !== "all") {
          const [kind, rawID] = source.split(":", 2)
          const sourceID = Number(rawID)
          if (sourceID > 0 && kind === "monitor") qs.set("channel_id", String(sourceID))
          if (sourceID > 0 && kind === "provider") qs.set("provider_id", String(sourceID))
        }
        const sourceGroup = (opts?.sourceGroup ?? "all").trim()
        if ((source === "" || source === "all") && sourceGroup && sourceGroup !== "all") {
          const [groupKind, groupSourceID] = sourceGroup.split(":", 2)
          const sourceID = Number(groupSourceID)
          if (groupKind === "monitor" && sourceID > 0) qs.set("channel_id", String(sourceID))
          if (groupKind === "provider" && sourceID > 0) qs.set("provider_id", String(sourceID))
        }
        if (sourceGroup && sourceGroup !== "all") {
          const marker = sourceGroup.indexOf(":id:")
          const nameMarker = sourceGroup.indexOf(":name:")
          if (marker >= 0) {
            const groupID = Number(sourceGroup.slice(marker + 4))
            if (groupID > 0) qs.set("source_group_id", String(groupID))
          } else if (nameMarker >= 0) {
            try { qs.set("source_group_name", decodeURIComponent(sourceGroup.slice(nameMarker + 6))) } catch { /* ignore malformed option */ }
          }
        }
        const model = (opts?.model ?? "").trim()
        if (model && model !== "all") qs.set("model", model)
        if (opts?.requestID?.trim()) qs.set("request_id", opts.requestID.trim())
        const result = (opts?.success ?? "all").trim()
        if (result && result !== "all") {
          // 统一走 result；兼容旧 true/false
          if (result === "true") qs.set("result", "success")
          else if (result === "false") qs.set("result", "fail")
          else qs.set("result", result)
        }
        if (opts?.from?.trim()) {
          const iso = usageTimeToRFC3339(opts.from)
          if (iso) qs.set("from", iso)
        }
        if (opts?.to?.trim()) {
          const iso = usageTimeToRFC3339(opts.to)
          if (iso) qs.set("to", iso)
        }
        const statsQS = new URLSearchParams(qs)
        statsQS.set("include_endpoints", "0")
        const aggregateRequest = opts?.aggregates === false
          ? Promise.resolve(null)
          : Promise.all([
              apiFetch<GatewayUsageStats>(`/gateway/usage/stats?${statsQS}`),
              apiFetch<{ items: GatewayUsageTimelinePoint[] }>(`/gateway/usage/timeline?${statsQS}`),
              apiFetch<GatewayUsageSourceOptions>(`/gateway/usage/source-groups?${qs}`),
            ])
        const [page, aggregate] = await Promise.all([
          apiFetch<GatewayUsagePage>(`/gateway/usage?${qs}`),
          aggregateRequest,
        ])
        if (seq !== usageSeqRef.current) return
        setUsage(page)
        if (aggregate) {
          const [stats, timeline, sourceOptions] = aggregate
          setUsageStats(stats)
          setUsageTimeline(timeline.items ?? [])
          setUsageSourceOptions(sourceOptions.sources ?? [])
          setUsageSourceGroupOptions(sourceOptions.source_groups ?? [])
        }
        setUsagePage(page.page || pageNum)
        if (page.page_size > 0) setUsagePageSize(page.page_size)
      } catch (e) {
        if (seq !== usageSeqRef.current) return
        toast.error(e instanceof Error ? e.message : "加载使用记录失败")
      } finally {
        if (seq === usageSeqRef.current) setUsageLoading(false)
      }
    },
    [usageTimeToRFC3339],
  )

  const loadPrices = useCallback(async () => {
    try {
      const res = await apiFetch<{ items: ModelPriceOverride[] }>("/gateway/prices")
      setPrices(res.items ?? [])
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "加载价格失败")
    }
  }, [])

  const loadProviderOptions = useCallback(async () => {
    try {
      const res = await apiFetch<{ items: GatewayProviderOption[] }>(
        "/gateway/providers/options",
      )
      setProviderOptions(res.items ?? [])
    } catch {
      /* 下拉失败不阻断主流程 */
    }
  }, [])

  // Refresh only runtime test state, preserving any unsaved route edits.
  useEffect(() => {
    if (!selectedGroup || !selectedGroup.persistent_probe_enabled) return
    const groupID = selectedGroup.id
    let stopped = false
    let fetching = false
    const refresh = async () => {
      if (fetching || document.hidden) return
      fetching = true
      try {
        const res = await apiFetch<{ items: GatewayRoute[] }>(`/gateway/groups/${groupID}/routes`)
        if (stopped) return
        const next: Record<number, GatewayPersistentCapabilityResult> = {}
        for (const r of res.items ?? []) {
          if (r.id && r.persistent_capability) next[r.id] = r.persistent_capability
        }
        setPersistentCapability(next)
      } catch {
        // Preserve the latest badge on polling failures.
      } finally {
        fetching = false
      }
    }
    void refresh()
    const timer = window.setInterval(() => void refresh(), 15000)
    return () => { stopped = true; window.clearInterval(timer) }
  }, [selectedGroup?.id, selectedGroup?.persistent_probe_enabled])

  useEffect(() => {
    if (!selectedGroup || (!selectedGroup.candy_check_enabled && !selectedGroup.candy_check_model)) return
    const groupID = selectedGroup.id
    let stopped = false
    let fetching = false
    const refresh = async () => {
      if (fetching || document.hidden) return
      fetching = true
      try {
        const res = await apiFetch<{ items: { route_id: number; candy_check?: GatewayRoute["candy_check"] | null }[] }>(`/gateway/groups/${groupID}/candy-checks`)
        if (stopped) return
        const states = new Map((res.items ?? []).map((route) => [route.route_id, route.candy_check ?? undefined]))
        setRouteDrafts((drafts) => drafts.map((route) => route.id && states.has(route.id) ? { ...route, candy_check: states.get(route.id) } : route))
      } catch {
        // Preserve the last result; the normal refresh action reports errors.
      } finally { fetching = false }
    }
    const timer = window.setInterval(() => void refresh(), 15000)
    return () => { stopped = true; window.clearInterval(timer) }
  }, [selectedGroup?.id, selectedGroup?.candy_check_enabled, selectedGroup?.candy_check_model])

  useEffect(() => {
    void loadGroups()
    void loadPrices()
    void loadProviderOptions()
    // 使用记录默认加载全部网关组，与左侧选中组无关
    void loadUsage({ groupID: "all", page: 1, pageSize: 50 })
  }, [loadGroups, loadPrices, loadProviderOptions, loadUsage])

  // 模型下拉随组 / 密钥 / 时间范围变化重新聚合（不含模型自身筛选）
  useEffect(() => {
    void loadUsageModels({
      groupID: usageGroupFilter,
      keyID: usageKeyFilter,
      source: usageSourceFilter,
      sourceGroup: usageSourceGroupFilter,
      from: usageFrom,
      to: usageTo,
    })
  }, [
    usageGroupFilter,
    usageKeyFilter,
    usageSourceFilter,
    usageSourceGroupFilter,
    usageFrom,
    usageTo,
    loadUsageModels,
  ])

  const usageQueryOpts = useCallback(
    (page = usagePage, pageSize = usagePageSize) => ({
      groupID: usageGroupFilter,
      keyID: usageKeyFilter,
      model: usageModelFilter,
      source: usageSourceFilter,
      sourceGroup: usageSourceGroupFilter,
      requestID: usageRequestIDFilter,
      success: usageSuccessFilter,
      from: usageFrom,
      to: usageTo,
      page,
      pageSize,
    }),
    [
      usageGroupFilter,
      usageKeyFilter,
      usageModelFilter,
      usageSourceFilter,
      usageSourceGroupFilter,
      usageRequestIDFilter,
      usageSuccessFilter,
      usageFrom,
      usageTo,
      usagePage,
      usagePageSize,
    ],
  )

  // 密钥列表：全部组时聚合各组密钥；选中组时只保留该组（排除其它组）
  const refreshUsageKeys = useCallback(
    async (groupID: string, groupList: GatewayGroup[] = groups) => {
      try {
        if (groupID === "all" || !groupID) {
          if (groupList.length === 0) {
            setUsageKeys([])
            setUsageKeyFilter("all")
            return
          }
          const pages = await Promise.all(
            groupList.map((g) =>
              apiFetch<{ items: GatewayKey[] }>(
                `/gateway/groups/${g.id}/keys`,
              ).catch(() => ({ items: [] as GatewayKey[] })),
            ),
          )
          const byID = new Map<number, GatewayKey>()
          for (const p of pages) {
            for (const k of p.items ?? []) byID.set(k.id, k)
          }
          const items = Array.from(byID.values()).sort((a, b) => b.id - a.id)
          setUsageKeys(items)
          setUsageKeyFilter((cur) => {
            if (!cur || cur === "all") return "all"
            return items.some((k) => String(k.id) === cur) ? cur : "all"
          })
          return
        }
        const gid = Number(groupID)
        if (!gid) {
          setUsageKeys([])
          setUsageKeyFilter("all")
          return
        }
        const res = await apiFetch<{ items: GatewayKey[] }>(
          `/gateway/groups/${gid}/keys`,
        )
        const items = res.items ?? []
        setUsageKeys(items)
        // 当前选中密钥不属于该组时回退「全部密钥」
        setUsageKeyFilter((cur) => {
          if (!cur || cur === "all") return "all"
          return items.some((k) => String(k.id) === cur) ? cur : "all"
        })
      } catch {
        setUsageKeys([])
        setUsageKeyFilter("all")
      }
    },
    [groups],
  )

  const refreshUsage = useCallback(
    (page = usagePage) => {
      const opts = usageQueryOpts(page)
      void loadUsage(opts)
      // 刷新时同步重拉模型聚合下拉（随当前组/密钥/时间）
      void loadUsageModels({
        groupID: opts.groupID,
        keyID: opts.keyID,
        source: opts.source,
        sourceGroup: opts.sourceGroup,
        from: opts.from,
        to: opts.to,
      })
      // 刷新时重拉密钥列表（按当前组过滤）
      void refreshUsageKeys(String(opts.groupID ?? "all"))
    },
    [loadUsage, loadUsageModels, refreshUsageKeys, usagePage, usageQueryOpts],
  )

  /** 顶部刷新：组列表 + 当前组密钥/路由/配置 + 直连选项 + 价格 + 使用记录 */
  const refreshAll = useCallback(async () => {
    setLoading(true)
    try {
      const [items] = await Promise.all([
        fetchGroups(),
        loadProviderOptions(),
        loadPrices(),
      ])
      setGroups(items)

      const prevID = selectedGroupID
      const nextID =
        prevID && items.some((g) => g.id === prevID)
          ? prevID
          : (items[0]?.id ?? null)
      setSelectedGroupID(nextID)

      if (nextID) {
        const g = items.find((x) => x.id === nextID)
        if (g) {
          // 同组 id 时切换组 useEffect 不会触发，必须主动重拉密钥/路由
          await reloadGroupDetail(g)
          setGroupOverviewNonce((value) => value + 1)
        }
      } else {
        loadSeqRef.current += 1
        setGroupLoading(false)
        setKeys([])
        setKeySecrets({})
        setRouteDrafts([])
        setMappingRows([])
        setModelItems([])
      }

      const opts = usageQueryOpts(usagePage, usagePageSize)
      void loadUsage(opts)
      void loadUsageModels({
        groupID: opts.groupID,
        keyID: opts.keyID,
        source: opts.source,
        sourceGroup: opts.sourceGroup,
        from: opts.from,
        to: opts.to,
      })
      void refreshUsageKeys(String(opts.groupID ?? "all"), items)

      toast.success("已刷新")
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "刷新失败")
    } finally {
      setLoading(false)
    }
  }, [
    fetchGroups,
    loadPrices,
    loadProviderOptions,
    loadUsage,
    loadUsageModels,
    refreshUsageKeys,
    reloadGroupDetail,
    selectedGroupID,
    usagePage,
    usagePageSize,
    usageQueryOpts,
  ])

  function goUsagePage(p: number) {
    const pages = Math.max(1, usage?.pages ?? 1)
    const next = Math.max(1, Math.min(pages, p))
    setUsagePage(next)
    void loadUsage({ ...usageQueryOpts(next, usagePageSize), aggregates: false })
  }

  // 使用记录：网关组变更时刷新密钥选项（选组=排除非本组；全部=全部密钥可选）
  useEffect(() => {
    void refreshUsageKeys(usageGroupFilter, groups)
  }, [usageGroupFilter, groups, refreshUsageKeys])

  useEffect(() => {
    if (!selectedGroup) {
      loadSeqRef.current += 1
      setGroupLoading(false)
      setKeys([])
      setKeySecrets({})
      setRouteDrafts([])
      setMappingRows([])
      setModelItems([])
      return
    }
    const pendingClone = pendingCloneSecretsRef.current
    const fallbackKeySecrets =
      pendingClone?.groupID === selectedGroup.id ? pendingClone.secrets : undefined
    if (fallbackKeySecrets) pendingCloneSecretsRef.current = null
    void reloadGroupDetail(
      selectedGroup,
      fallbackKeySecrets ? { fallbackKeySecrets } : undefined,
    )
    setFilesCapability({})
    setPersistentCapability({})
    // 仅在切换组时重载密钥/路由；使用记录独立，不受网关组影响
  }, [selectedGroup?.id, reloadGroupDetail])

  function openCreateGroup() {
    const formDefaults = emptyGroupForm()
    const hedgeDefaults = systemConfig.data?.config.gateway?.hedge
    const validationDefaults = systemConfig.data?.config.gateway?.responseValidation
    setEditingGroup(null)
    setGroupForm({
      ...formDefaults,
      hedge_enabled: hedgeDefaults?.enabled ?? formDefaults.hedge_enabled,
      hedge_delay_seconds: String(
        hedgeDefaults?.delaySeconds ?? formDefaults.hedge_delay_seconds,
      ),
      hedge_max_parallel: String(
        hedgeDefaults?.maxParallel ?? formDefaults.hedge_max_parallel,
      ),
      hedge_max_attempts: String(
        hedgeDefaults?.maxAttempts ?? formDefaults.hedge_max_attempts,
      ),
      hedge_virtual_cache_enabled: formDefaults.hedge_virtual_cache_enabled,
      response_validation_enabled:
        validationDefaults?.enabled ?? formDefaults.response_validation_enabled,
      response_validation_virtual_cache_enabled:
        formDefaults.response_validation_virtual_cache_enabled,
      response_validation_prefix_bytes: String(
        validationDefaults?.prefixBytes ??
          formDefaults.response_validation_prefix_bytes,
      ),
      response_validation_prefix_timeout_ms: String(
        validationDefaults?.prefixTimeoutMs ??
          formDefaults.response_validation_prefix_timeout_ms,
      ),
    })
    setGroupDialogOpen(true)
  }

  function openEditGroup(g: GatewayGroup) {
    setEditingGroup(g)
    setGroupForm({
      name: g.name,
      description: g.description ?? "",
      sell_rate_multiplier: g.sell_rate_multiplier == null ? "" : String(g.sell_rate_multiplier),
      status: g.status === "disabled" ? "disabled" : "active",
      rate_resort_enabled: !!g.rate_resort_enabled,
      max_billing_rate_multiplier: String(g.max_billing_rate_multiplier ?? 0),
      load_balance_route_count: String(g.load_balance_route_count ?? 1),
      scheduling_mode: g.scheduling_mode ?? "cost",
      scheduling_premium_percent: String(g.scheduling_premium_percent ?? 20),
      scheduling_window_minutes: String(g.scheduling_window_minutes ?? 5),
      scheduling_min_samples: String(g.scheduling_min_samples ?? 10),
      scheduling_target_ttft_sec: String(g.scheduling_target_ttft_sec ?? 10),
      retry_enabled: g.retry_enabled !== false,
      retry_count: String(g.retry_count ?? 0),
      response_validation_retry_count: String(g.response_validation_retry_count ?? -1),
      failover_enabled: g.failover_enabled !== false,
      failover_max: String(g.failover_max ?? 8),
      failover_on_4xx: true,
      cooldown_seconds: String(g.cooldown_seconds ?? 30),
      first_token_timeout_sec: String(g.first_token_timeout_sec ?? 0),
      request_first_token_timeout_sec: String(g.request_first_token_timeout_sec ?? 0),
      request_max_attempts: String(g.request_max_attempts ?? 0),
      first_token_timeout_cooldown_enabled:
        g.first_token_timeout_cooldown_enabled !== false,
      stream_preconnect_enabled: !!g.stream_preconnect_enabled,
      stream_preconnect_sub2api_enabled: !!g.stream_preconnect_sub2api_enabled,
      stream_preconnect_multihop_enabled: !!g.stream_preconnect_multihop_enabled,
      stream_preconnect_min_delay_ms: String(g.stream_preconnect_min_delay_ms ?? 0),
      stream_preconnect_max_delay_ms: String(g.stream_preconnect_max_delay_ms ?? 0),
      candy_check_enabled: !!g.candy_check_enabled,
      persistent_probe_enabled: !!g.persistent_probe_enabled,
      persistent_probe_interval_minutes: String(g.persistent_probe_interval_minutes ?? 10),
      candy_check_model: g.candy_check_model ?? "",
      candy_check_interval_minutes: String(g.candy_check_interval_minutes ?? 5),
      candy_check_cooldown_minutes: String(g.candy_check_cooldown_minutes ?? 10),
      candy_check_reasoning_effort: g.candy_check_reasoning_effort ?? "medium",
      hedge_enabled: !!g.hedge_enabled,
      hedge_delay_seconds: String(g.hedge_delay_seconds ?? 10),
      hedge_max_parallel: String(g.hedge_max_parallel ?? 2),
      hedge_max_attempts: String(g.hedge_max_attempts ?? 4),
      hedge_virtual_cache_enabled: !!g.hedge_virtual_cache_enabled,
      virtual_cache_percent: String(g.virtual_cache_percent ?? 100),
      cache_hit_rate_window_minutes:
        g.cache_hit_rate_window_minutes == null
          ? ""
          : String(g.cache_hit_rate_window_minutes),
      cache_hit_rate_threshold_percent:
        g.cache_hit_rate_threshold_percent == null
          ? ""
          : String(g.cache_hit_rate_threshold_percent),
      cache_hit_rate_blacklist_minutes:
        g.cache_hit_rate_blacklist_minutes == null
          ? ""
          : String(g.cache_hit_rate_blacklist_minutes),
      cache_hit_rate_minimum_requests:
        g.cache_hit_rate_minimum_requests == null
          ? ""
          : String(g.cache_hit_rate_minimum_requests),
      cache_hit_rate_priority_enabled: g.cache_hit_rate_priority_enabled === true,
      cache_hit_rate_priority_share_percent:
        g.cache_hit_rate_priority_share_percent == null
          ? ""
          : String(g.cache_hit_rate_priority_share_percent),
      response_validation_enabled: !!g.response_validation_enabled,
      response_validation_virtual_cache_enabled:
        !!g.response_validation_virtual_cache_enabled,
      response_validation_prefix_bytes: String(
        g.response_validation_prefix_bytes ?? 8192,
      ),
      response_validation_prefix_timeout_ms: String(
        g.response_validation_prefix_timeout_ms ?? 2000,
      ),
      user_agent: g.user_agent ?? "",
    })
    setGroupDialogOpen(true)
  }

  async function submitGroupForm() {
    const name = groupForm.name.trim()
    if (!name) {
      toast.error("请填写组名称")
      return
    }
    if (groupForm.candy_check_enabled && !groupForm.candy_check_model.trim()) {
      toast.error("开启不降智检测时请填写检测模型")
      return
    }
    for (const field of [
      { value: groupForm.candy_check_interval_minutes, max: 1440, name: "检测间隔" },
      { value: groupForm.candy_check_cooldown_minutes, max: 43200, name: "检测失败冷却时长" },
    ]) {
      const value = Number(field.value)
      if (!field.value.trim() || !Number.isInteger(value) || value < 1 || value > field.max) {
        toast.error(`${field.name}必须是 1 到 ${field.max} 分钟的整数`)
        return
      }
    }
    const persistentProbeInterval = Number(groupForm.persistent_probe_interval_minutes)
    if (!groupForm.persistent_probe_interval_minutes.trim() || !Number.isInteger(persistentProbeInterval) || persistentProbeInterval < 1 || persistentProbeInterval > 1440) {
      toast.error("Persistent 自动探测间隔必须是 1 到 1440 分钟的整数")
      return
    }
    const retryCount = Math.max(0, Math.min(10, Number(groupForm.retry_count) || 0))
    const responseValidationRetryInput = Number(groupForm.response_validation_retry_count)
    const responseValidationRetryCount = Number.isFinite(responseValidationRetryInput)
      ? Math.max(-1, Math.min(10, Math.floor(responseValidationRetryInput)))
      : -1
    const failoverMax = Math.max(0, Math.min(32, Number(groupForm.failover_max) || 0))
    const cooldownSeconds = Math.max(
      0,
      Math.min(86400, Number(groupForm.cooldown_seconds) || 0),
    )
    let firstTokenTimeout = Math.floor(Number(groupForm.first_token_timeout_sec) || 0)
    if (firstTokenTimeout < 0) firstTokenTimeout = 0
    if (firstTokenTimeout > 0 && firstTokenTimeout < 1) firstTokenTimeout = 1
    if (firstTokenTimeout > 300) firstTokenTimeout = 300
    const hedgeDelaySeconds = Math.max(
      0.1,
      Math.min(300, Number(groupForm.hedge_delay_seconds) || 10),
    )
    const hedgeMaxParallel = Math.max(
      1,
      Math.min(32, Math.floor(Number(groupForm.hedge_max_parallel) || 2)),
    )
    const hedgeMaxAttempts = Math.max(
      hedgeMaxParallel,
      Math.min(64, Math.floor(Number(groupForm.hedge_max_attempts) || 4)),
    )
    const prefixBytes = Math.max(
      1024,
      Math.min(1024 * 1024, Math.floor(Number(groupForm.response_validation_prefix_bytes) || 8192)),
    )
    const prefixTimeoutMS = Math.max(
      100,
      Math.min(30000, Math.floor(Number(groupForm.response_validation_prefix_timeout_ms) || 2000)),
    )
    const sellRateText = groupForm.sell_rate_multiplier.trim()
    const sellRateMultiplier = sellRateText === "" ? null : Number(sellRateText)
    if (sellRateMultiplier != null && (!Number.isFinite(sellRateMultiplier) || sellRateMultiplier < 0 || sellRateMultiplier > 1_000_000)) {
      toast.error("卖出倍率必须是 0 到 1,000,000 之间的有效数字，留空表示未设置")
      return
    }
    const maxBillingRateInput = Number(groupForm.max_billing_rate_multiplier)
    const maxBillingRateMultiplier =
      Number.isFinite(maxBillingRateInput) && maxBillingRateInput > 0
        ? Math.min(1_000_000, maxBillingRateInput)
        : 0
    const loadBalanceRouteCount = Math.max(
      1,
      Math.min(64, Math.floor(Number(groupForm.load_balance_route_count) || 1)),
    )
    const virtualCachePercent = Math.max(
      0,
      Math.min(100, Math.floor(Number(groupForm.virtual_cache_percent) || 0)),
    )
    const cacheWindowText = groupForm.cache_hit_rate_window_minutes.trim()
    const cacheThresholdText = groupForm.cache_hit_rate_threshold_percent.trim()
    const cacheBlacklistText = groupForm.cache_hit_rate_blacklist_minutes.trim()
    const cacheMinimumText = groupForm.cache_hit_rate_minimum_requests.trim()
    const cacheHitRateWindowMinutes = cacheWindowText === "" ? null : Number(cacheWindowText)
    const cacheHitRateThresholdPercent =
      cacheThresholdText === "" ? null : Number(cacheThresholdText)
    const cacheHitRateBlacklistMinutes =
      cacheBlacklistText === "" ? null : Number(cacheBlacklistText)
    const cacheHitRateMinimumRequests =
      cacheMinimumText === "" ? null : Number(cacheMinimumText)
    const cachePriorityShareText =
      groupForm.cache_hit_rate_priority_share_percent.trim()
    const cacheHitRatePrioritySharePercent =
      cachePriorityShareText === "" ? null : Number(cachePriorityShareText)
    if (
      cacheHitRatePrioritySharePercent != null &&
      (!Number.isInteger(cacheHitRatePrioritySharePercent) ||
        cacheHitRatePrioritySharePercent < 0 ||
        cacheHitRatePrioritySharePercent > 100)
    ) {
      toast.error("缓存优先占比必须是 0 到 100 的整数")
      return
    }
    if (
      cacheHitRateWindowMinutes != null &&
      (!Number.isInteger(cacheHitRateWindowMinutes) ||
        cacheHitRateWindowMinutes < 0 ||
        cacheHitRateWindowMinutes > 10080)
    ) {
      toast.error("缓存统计窗口必须是 0 到 10080 的整数")
      return
    }
    if (
      cacheHitRateThresholdPercent != null &&
      (!Number.isFinite(cacheHitRateThresholdPercent) ||
        cacheHitRateThresholdPercent < 0 ||
        cacheHitRateThresholdPercent > 100)
    ) {
      toast.error("缓存命中率限制必须在 0% 到 100% 之间")
      return
    }
    if (
      cacheHitRateBlacklistMinutes != null &&
      (!Number.isInteger(cacheHitRateBlacklistMinutes) ||
        cacheHitRateBlacklistMinutes < 0 ||
        cacheHitRateBlacklistMinutes > 43200)
    ) {
      toast.error("缓存拉黑时长必须是 0 到 43200 的整数")
      return
    }
    if (
      cacheHitRateMinimumRequests != null &&
      (!Number.isInteger(cacheHitRateMinimumRequests) ||
        cacheHitRateMinimumRequests < 10 ||
        cacheHitRateMinimumRequests > 100000)
    ) {
      toast.error("最少成功请求数必须是 10 到 100000 的整数")
      return
    }
    const schedulingFields = [
      { value: groupForm.scheduling_premium_percent, min: 0, max: 1000, integer: false, label: "允许溢价" },
      { value: groupForm.scheduling_window_minutes, min: 1, max: 60, integer: true, label: "调度统计窗口" },
      { value: groupForm.scheduling_min_samples, min: 1, max: 1000, integer: true, label: "调度最少样本数" },
      { value: groupForm.scheduling_target_ttft_sec, min: 1, max: 300, integer: true, label: "首字目标" },
    ]
    for (const field of schedulingFields) {
      const value = Number(field.value)
      if (!field.value.trim() || !Number.isFinite(value) || value < field.min || value > field.max || (field.integer && !Number.isInteger(value))) {
        toast.error(`${field.label}必须在 ${field.min} 到 ${field.max} 之间${field.integer ? "，且为整数" : ""}`)
        return
      }
    }
    const preconnectMinDelay = Number(groupForm.stream_preconnect_min_delay_ms)
    const preconnectMaxDelay = Number(groupForm.stream_preconnect_max_delay_ms)
    if (
      !groupForm.stream_preconnect_min_delay_ms.trim() ||
      !groupForm.stream_preconnect_max_delay_ms.trim() ||
      !Number.isInteger(preconnectMinDelay) ||
      !Number.isInteger(preconnectMaxDelay) ||
      preconnectMinDelay < 0 ||
      preconnectMaxDelay > 60000 ||
      preconnectMinDelay > preconnectMaxDelay
    ) {
      toast.error("提前建流延迟必须满足 0 ≤ 下限 ≤ 上限 ≤ 60000 毫秒，且为整数")
      return
    }
    const policy = {
      sell_rate_multiplier: sellRateMultiplier,
      stream_preconnect_enabled: groupForm.stream_preconnect_enabled,
      stream_preconnect_sub2api_enabled: groupForm.stream_preconnect_sub2api_enabled,
      stream_preconnect_multihop_enabled: groupForm.stream_preconnect_multihop_enabled,
      stream_preconnect_min_delay_ms: preconnectMinDelay,
      stream_preconnect_max_delay_ms: preconnectMaxDelay,
      persistent_probe_enabled: groupForm.persistent_probe_enabled,
      persistent_probe_interval_minutes: persistentProbeInterval,
      candy_check_enabled: groupForm.candy_check_enabled,
      candy_check_model: groupForm.candy_check_model.trim(),
      candy_check_interval_minutes: Number(groupForm.candy_check_interval_minutes),
      candy_check_cooldown_minutes: Number(groupForm.candy_check_cooldown_minutes),
      candy_check_reasoning_effort: groupForm.candy_check_reasoning_effort,
      scheduling_mode: groupForm.scheduling_mode,
      scheduling_premium_percent: Number(groupForm.scheduling_premium_percent),
      scheduling_window_minutes: Number(groupForm.scheduling_window_minutes),
      scheduling_min_samples: Number(groupForm.scheduling_min_samples),
      scheduling_target_ttft_sec: Number(groupForm.scheduling_target_ttft_sec),
      rate_resort_enabled: groupForm.rate_resort_enabled,
      max_billing_rate_multiplier: maxBillingRateMultiplier,
      load_balance_route_count: loadBalanceRouteCount,
      retry_enabled: groupForm.retry_enabled,
      retry_count: retryCount,
      response_validation_retry_count: responseValidationRetryCount,
      failover_enabled: groupForm.failover_enabled,
      failover_max: failoverMax,
      failover_on_4xx: groupForm.failover_on_4xx,
      cooldown_seconds: cooldownSeconds,
      first_token_timeout_sec: firstTokenTimeout,
      request_first_token_timeout_sec: Math.max(0, Math.min(1800, Math.floor(Number(groupForm.request_first_token_timeout_sec) || 0))),
      request_max_attempts: Math.max(0, Math.min(64, Math.floor(Number(groupForm.request_max_attempts) || 0))),
      first_token_timeout_cooldown_enabled:
        groupForm.first_token_timeout_cooldown_enabled,
      hedge_enabled: groupForm.hedge_enabled,
      hedge_delay_seconds: hedgeDelaySeconds,
      hedge_max_parallel: hedgeMaxParallel,
      hedge_max_attempts: hedgeMaxAttempts,
      hedge_virtual_cache_enabled: groupForm.hedge_virtual_cache_enabled,
      virtual_cache_percent: virtualCachePercent,
      cache_hit_rate_window_minutes: cacheHitRateWindowMinutes,
      cache_hit_rate_threshold_percent: cacheHitRateThresholdPercent,
      cache_hit_rate_blacklist_minutes: cacheHitRateBlacklistMinutes,
      cache_hit_rate_minimum_requests: cacheHitRateMinimumRequests,
      cache_hit_rate_priority_enabled: groupForm.cache_hit_rate_priority_enabled,
      cache_hit_rate_priority_share_percent: cacheHitRatePrioritySharePercent,
      response_validation_enabled: groupForm.response_validation_enabled,
      response_validation_virtual_cache_enabled:
        groupForm.response_validation_virtual_cache_enabled,
      response_validation_stream_mode: "prefix",
      response_validation_prefix_bytes: prefixBytes,
      response_validation_prefix_timeout_ms: prefixTimeoutMS,
      user_agent: groupForm.user_agent.trim(),
    }
    setBusy(true)
    try {
      if (editingGroup) {
        await apiFetch(`/gateway/groups/${editingGroup.id}`, {
          method: "PUT",
          body: JSON.stringify({
            name,
            description: groupForm.description.trim(),
            status: groupForm.status,
            ...policy,
          }),
        })
        toast.success("组已更新")
      } else {
        const g = await apiFetch<GatewayGroup>("/gateway/groups", {
          method: "POST",
          body: JSON.stringify({
            name,
            description: groupForm.description.trim(),
            ...policy,
          }),
        })
        setSelectedGroupID(g.id)
        toast.success("已创建网关组")
      }
      setGroupDialogOpen(false)
      await loadGroups()
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "保存失败")
    } finally {
      setBusy(false)
    }
  }

  async function deleteGroup(id: number) {
    const ok = await confirm({
      title: "删除网关组",
      description: "将删除组内所有密钥与路由，且不可恢复。",
    })
    if (!ok) return
    try {
      await apiFetch(`/gateway/groups/${id}`, { method: "DELETE" })
      toast.success("已删除")
      await loadGroups()
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "删除失败")
    }
  }

  async function cloneGroup(id: number) {
    const source = groups.find((g) => g.id === id)
    if (!source) return
    const ok = await confirm({
      title: "复制网关组",
      description:
        `将复制“${source.name}”的组策略、路由、模型映射和响应规则。组内客户端密钥会生成新的密钥，原组不受影响。`,
    })
    if (!ok) return
    setBusy(true)
    try {
      const result = await apiFetch<GatewayGroupCloneResult>(
        `/gateway/groups/${id}/clone`,
        { method: "POST", body: JSON.stringify({}) },
      )
      const clonedSecrets = Object.fromEntries(
        (result.keys ?? [])
          .filter((item) => item.key?.id && item.secret)
          .map((item) => [item.key.id, item.secret]),
      ) as Record<number, string>
      pendingCloneSecretsRef.current = {
        groupID: result.group.id,
        secrets: clonedSecrets,
      }
      await loadGroups()
      setSelectedGroupID(result.group.id)
      const keyCount = result.keys?.length ?? 0
      toast.success(
        keyCount > 0
          ? `已复制为“${result.group.name}”，并生成 ${keyCount} 把新客户端密钥`
          : `已复制为“${result.group.name}”`,
      )
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "复制网关组失败")
    } finally {
      setBusy(false)
    }
  }

  async function reorderGroups(orderedIDs: number[]) {
    if (orderedIDs.length === 0) return
    const prev = groups
    // 乐观更新，避免拖拽后闪回
    const byID = new Map(groups.map((g) => [g.id, g]))
    const optimistic: GatewayGroup[] = []
    orderedIDs.forEach((id, i) => {
      const g = byID.get(id)
      if (g) optimistic.push({ ...g, position: i })
    })
    setGroups(optimistic)
    try {
      const res = await apiFetch<{ items: GatewayGroup[] }>("/gateway/groups/reorder", {
        method: "PUT",
        body: JSON.stringify({ ids: orderedIDs }),
      })
      setGroups(res.items ?? optimistic)
    } catch (e) {
      setGroups(prev)
      toast.error(e instanceof Error ? e.message : "排序失败")
    }
  }

  async function saveGroupConfig() {
    if (!selectedGroup) return
    setBusy(true)
    try {
      await apiFetch(`/gateway/groups/${selectedGroup.id}`, {
        method: "PUT",
        body: JSON.stringify({
          rate_sort_direction: rateSort,
          model_mapping: serializeMappingJSON(mappingRows),
          models_mode: modelsMode,
          models_json: JSON.stringify(modelItems),
        }),
      })
      // 后端在排序方向变更时会重排路由 position；前端同步草稿
      const res = await apiFetch<{ items: GatewayRoute[] }>(
        `/gateway/groups/${selectedGroup.id}/routes`,
      )
      setRouteDrafts((res.items ?? []).map((r) => ({ ...r })))
      toast.success("组配置已保存，路由已按倍率重排")
      await loadGroups()
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "保存失败")
    } finally {
      setBusy(false)
    }
  }

  function openCreateKey() {
    setEditingKey(null)
    setKeyForm(emptyKeyForm())
    setKeyDialogOpen(true)
  }

  function openEditKey(k: GatewayKey) {
    setEditingKey(k)
    setKeyForm({
      name: k.name,
      status: k.status === "disabled" ? "disabled" : "active",
      quota: String(k.quota ?? 0),
      ip_whitelist: ipListToText(k.ip_whitelist),
      ip_blacklist: ipListToText(k.ip_blacklist),
      use_custom_key: false,
      custom_key: "",
      key_len: 48,
      reset_quota_used: false,
    })
    setKeyDialogOpen(true)
  }

  async function submitKeyForm() {
    if (!selectedGroup) return
    const name = keyForm.name.trim()
    if (!name) {
      toast.error("请填写密钥名称")
      return
    }
    const customKey = keyForm.use_custom_key ? keyForm.custom_key.trim() : ""
    if (!editingKey && keyForm.use_custom_key && !customKey) {
      toast.error("请填写自定义密钥")
      return
    }
    setBusy(true)
    try {
      if (editingKey) {
        await apiFetch(`/gateway/keys/${editingKey.id}`, {
          method: "PUT",
          body: JSON.stringify({
            name,
            status: keyForm.status,
            quota: Number(keyForm.quota) || 0,
            ip_whitelist: textToIPListJSON(keyForm.ip_whitelist),
            ip_blacklist: textToIPListJSON(keyForm.ip_blacklist),
            reset_quota_used: keyForm.reset_quota_used || undefined,
          }),
        })
        toast.success("密钥已更新")
      } else {
        const body: Record<string, unknown> = {
          name,
          quota: Number(keyForm.quota) || 0,
          ip_whitelist: textToIPListJSON(keyForm.ip_whitelist),
          ip_blacklist: textToIPListJSON(keyForm.ip_blacklist),
        }
        if (keyForm.use_custom_key) {
          body.custom_key = customKey
        } else {
          body.key_len = keyForm.key_len
        }
        const res = await apiFetch<GatewayKeyCreateResult>(
          `/gateway/groups/${selectedGroup.id}/keys`,
          { method: "POST", body: JSON.stringify(body) },
        )
        if (res.secret) {
          setKeySecrets((prev) => ({ ...prev, [res.key.id]: res.secret }))
          setCreatedSecret(res.secret)
        }
        toast.success("密钥已创建")
      }
      setKeyDialogOpen(false)
      await loadKeys(selectedGroup.id)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "保存失败")
    } finally {
      setBusy(false)
    }
  }

  async function toggleKey(k: GatewayKey) {
    const status = k.status === "active" ? "disabled" : "active"
    try {
      await apiFetch(`/gateway/keys/${k.id}`, {
        method: "PUT",
        body: JSON.stringify({ status }),
      })
      if (selectedGroup) await loadKeys(selectedGroup.id)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "更新失败")
    }
  }

  async function deleteKey(id: number) {
    const ok = await confirm({ title: "删除密钥", description: "删除后客户端将无法使用该密钥。" })
    if (!ok) return
    try {
      await apiFetch(`/gateway/keys/${id}`, { method: "DELETE" })
      if (selectedGroup) await loadKeys(selectedGroup.id)
      toast.success("已删除")
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "删除失败")
    }
  }

  async function saveRoutes() {
    if (!selectedGroup) return
    setBusy(true)
    try {
      // 按当前倍率排序后提交，与同步账号 / 运行时尝试顺序一致
      const ordered = sortGatewayRouteRows(
        routeDrafts,
        sourceGroupsByChannel,
        providerOptions,
        rateSort,
      ).map(({ route }) => route)
      const routes = ordered.map((r) => {
        const kind = routeSourceKind(r)
        if (kind === "provider") {
          const pid = Number(r.gateway_provider_id) || 0
          const p = providerOptions.find((x) => x.id === pid)
          const mode = (r.rate_convert_mode as string) || "raw"
          const providerDefault =
            p?.default_billing_rate && p.default_billing_rate > 0
              ? p.default_billing_rate
              : 1
          // custom：用自定义值；raw 等非 custom：账号计费倍率用 provider 默认，
          // 勿写死 1（否则升序调度会把直连当成最贵）。
          const isCustom = mode === "custom"
          const value = isCustom
            ? Number(r.rate_convert_value) || providerDefault
            : providerDefault
          const uaMode =
            r.user_agent_mode === "group" || r.user_agent_mode === "custom"
              ? r.user_agent_mode
              : "passthrough"
          return {
            id: r.id,
            priority: r.priority ?? 0,
            source_kind: "provider",
            source_channel_id: 0,
            gateway_provider_id: pid,
            source_group_id: null,
            source_group_name: "",
            weight: r.weight ?? 1,
            rate_convert_mode: isCustom ? "custom" : mode,
            // raw 等与监控一致：convert_value 占位 1；计费倍率单独落 provider 默认
            rate_convert_value: isCustom ? value : 1,
            billing_rate_multiplier: value > 0 ? value : 1,
            enabled: r.enabled !== false,
            fallback_only: r.fallback_only === true,
            first_token_cooldown_exempt: r.first_token_cooldown_exempt === true,
            model_mapping: r.model_mapping ?? "",
            model_policy: r.model_policy ?? "all",
            allowed_models_json: r.allowed_models_json ?? "[]",
            upstream_protocol: r.upstream_protocol ?? "auto",
            concurrency: r.concurrency ?? 10,
            user_agent_mode: uaMode,
            user_agent_custom:
              uaMode === "custom" ? (r.user_agent_custom ?? "").trim() : "",
          }
        }
        const chId = Number(r.source_channel_id) || 0
        const groups = sourceGroupsByChannel[chId] ?? []
        const accountRate = routeAccountRate(r, groups)
        const uaMode =
          r.user_agent_mode === "group" || r.user_agent_mode === "custom"
            ? r.user_agent_mode
            : "passthrough"
        return {
          id: r.id,
          priority: r.priority ?? 0,
          source_kind: "monitor",
          source_channel_id: r.source_channel_id,
          gateway_provider_id: 0,
          source_group_id: r.source_group_id ?? null,
          source_group_name: r.source_group_name ?? "",
          weight: r.weight ?? 1,
          rate_convert_mode: r.rate_convert_mode ?? "raw",
          rate_convert_value:
            (r.rate_convert_mode as string) === "custom"
              ? (r.rate_convert_value ?? 0)
              : 1,
          // 与上游同步一致：持久化换算后的账号计费倍率（原值=源 ratio）
          billing_rate_multiplier: accountRate > 0 ? accountRate : 1,
          enabled: r.enabled !== false,
          fallback_only: r.fallback_only === true,
          first_token_cooldown_exempt: r.first_token_cooldown_exempt === true,
          model_mapping: r.model_mapping ?? "",
          model_policy: r.model_policy ?? "all",
          allowed_models_json: r.allowed_models_json ?? "[]",
          upstream_protocol: r.upstream_protocol ?? "auto",
          concurrency: r.concurrency ?? 10,
          user_agent_mode: uaMode,
          user_agent_custom:
            uaMode === "custom" ? (r.user_agent_custom ?? "").trim() : "",
        }
      })
      const res = await apiFetch<{ items: GatewayRoute[] }>(
        `/gateway/groups/${selectedGroup.id}/routes`,
        { method: "PUT", body: JSON.stringify({ routes }) },
      )
      setRouteDrafts((res.items ?? []).map((r) => ({ ...r })))
      setGroupOverviewNonce((value) => value + 1)
      toast.success("路由已保存")
      const missing = (res.items ?? []).some(
        (r) => routeSourceKind(r) === "monitor" && !r.source_api_key_name,
      )
      if (missing) {
        toast.message("部分路由尚未确保上游密钥，可点击「确保上游密钥」")
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "保存失败")
    } finally {
      setBusy(false)
    }
  }

  async function probeFilesCapabilities(force = false) {
    if (!selectedGroup || filesCapabilityBusy) return
    setFilesCapabilityBusy(true)
    try {
      const res = await apiFetch<{ items: GatewayFilesCapabilityResult[]; ok_count: number; total: number }>(
        `/gateway/groups/${selectedGroup.id}/files-capabilities/probe`,
        { method: "POST", body: JSON.stringify({ force }) },
      )
      const next: Record<number, GatewayFilesCapabilityResult> = {}
      for (const item of res.items ?? []) next[item.route_id] = item
      setFilesCapability(next)
      toast.success(`临时文件能力：支持 ${res.ok_count ?? 0} / ${res.total ?? 0}`)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "临时文件能力探测失败")
    } finally {
      setFilesCapabilityBusy(false)
    }
  }

  async function probePersistentCapabilities(force = false) {
    if (!selectedGroup || persistentCapabilityBusy) return
    setPersistentCapabilityBusy(true)
    try {
      const res = await apiFetch<{ items: GatewayPersistentCapabilityResult[]; ok_count: number; total: number }>(
        `/gateway/groups/${selectedGroup.id}/persistent-capabilities/probe`,
        { method: "POST", body: JSON.stringify({ force }) },
      )
      const next: Record<number, GatewayPersistentCapabilityResult> = {}
      for (const item of res.items ?? []) next[item.route_id] = item
      setPersistentCapability(next)
      toast.success(`Persistent 能力：支持 ${res.ok_count ?? 0} / ${res.total ?? 0}`)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "Persistent 能力探测失败")
    } finally {
      setPersistentCapabilityBusy(false)
    }
  }

  async function ensureKeys() {
    if (!selectedGroup) return
    setBusy(true)
    try {
      const res = await apiFetch<GatewayEnsureKeysResult>(
        `/gateway/groups/${selectedGroup.id}/routes/ensure-keys`,
        { method: "POST" },
      )
      setRouteDrafts((res.items ?? []).map((r) => ({ ...r })))
      setEnsureKeysResult(res)
      setEnsureKeysOpen(true)
      const parts = [`成功 ${res.ok_count ?? 0}`]
      if ((res.fail_count ?? 0) > 0) parts.push(`失败 ${res.fail_count}`)
      if ((res.skip_count ?? 0) > 0) parts.push(`跳过 ${res.skip_count}`)
      if ((res.fail_count ?? 0) > 0) {
        toast.message("确保完成（部分失败已跳过）", {
          description: parts.join(" · "),
        })
      } else {
        toast.success(parts.join(" · "))
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "确保密钥失败")
    } finally {
      setBusy(false)
    }
  }

  async function clearRoutePause(routeID?: number) {
    if (!routeID || !selectedGroup) return
    try {
      await apiFetch(`/gateway/routes/${routeID}/clear-pause`, { method: "POST" })
      toast.success("已解除冷却")
      await loadRoutes(selectedGroup.id)
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "解除冷却失败")
    }
  }

  async function clearCandyCheck(routeID: number) {
    if (!selectedGroup) return
    try {
      await apiFetch(`/gateway/routes/${routeID}/candy-check/clear`, { method: "POST" })
      toast.success("已解除本组内该渠道的不降智检测冷却，下个检测周期再测")
      await refreshRouteCandyCheck(routeID, selectedGroup.id)
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "解除检测冷却失败")
    }
  }

  async function refreshRouteCandyCheck(routeID: number, groupID: number) {
    const res = await apiFetch<{ items: { route_id: number; candy_check?: GatewayRoute["candy_check"] | null }[] }>(`/gateway/groups/${groupID}/candy-checks`)
    const state = res.items.find((item) => item.route_id === routeID)?.candy_check ?? undefined
    setRouteDrafts((drafts) => drafts.map((route) => route.id === routeID ? { ...route, candy_check: state } : route))
  }

  async function runCandyCheck(routeID: number) {
    if (!selectedGroup) return
    const groupID = selectedGroup.id
    try {
      const response = await apiFetch<{ result: GatewayRoute["candy_check"] }>(`/gateway/routes/${routeID}/candy-check/run`, { method: "POST" })
      const result = response.result
      setRouteDrafts((drafts) => drafts.map((route) => route.id === routeID ? { ...route, candy_check: result } : route))
      if (result?.status === "correct") {
        toast.success("智商测试通过，糖果题答案正确")
      } else if (result?.status === "skipped") {
        toast.warning(result.reason || "该渠道未执行智商测试")
      } else {
        toast.error(result?.reason || "智商测试未通过")
      }
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "智商测试失败")
      try { await refreshRouteCandyCheck(routeID, groupID) } catch { /* 保留下次轮询重试 */ }
    }
  }

  async function probeModelCooldown(routeID: number, model: string) {
    if (!routeID || !model.trim() || !selectedGroup) return
    try {
      const response = await apiFetch<{ result: GatewayModelTestResult }>(
        `/gateway/routes/${routeID}/probe-model`,
        { method: "POST", body: JSON.stringify({ model }) },
      )
      if (response.result?.ok) {
        toast.success(`模型 ${model} 探测成功，冷却已解除`)
      } else {
        toast.error(response.result?.error || `模型 ${model} 探测失败`)
      }
      await loadRoutes(selectedGroup.id)
      setGroupOverviewNonce((value) => value + 1)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "主动探测失败")
    }
  }

  async function clearCacheHealth(
    sourceKind: GatewayRouteSourceKind,
    sourceID: number,
    gatewayGroupID = 0,
    routeID = 0,
  ) {
    if (!sourceID) return
    const sourceLabel = sourceKind === "provider" ? "直连渠道" : "监控渠道"
    const ok = await confirm({
      title: "解除缓存限制",
      description:
        routeID > 0
          ? `确定立即解除该${sourceLabel}当前渠道分组的缓存健康拉黑？同一渠道下的其它分组不受影响，命中率统计会保留。`
          : gatewayGroupID > 0
          ? `确定立即解除该${sourceLabel}在当前网关分组中的缓存健康拉黑？其它网关分组不受影响，命中率统计会保留。`
          : `确定立即解除该${sourceLabel}的缓存健康拉黑？命中率统计会保留，来源下的全部路由都会恢复调度，并在统计窗口内暂不重复拉黑。`,
      confirmLabel: "解除限制",
    })
    if (!ok) return
    try {
      await apiFetch("/gateway/cache-health/clear", {
        method: "POST",
        body: JSON.stringify({
          source_kind: sourceKind,
          source_id: sourceID,
          ...(gatewayGroupID > 0 ? { gateway_group_id: gatewayGroupID } : {}),
          ...(routeID > 0 ? { route_id: routeID } : {}),
        }),
      })
      toast.success("已解除缓存限制")
      if (selectedGroup) {
        await loadRoutes(selectedGroup.id)
        setGroupOverviewNonce((value) => value + 1)
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "解除缓存限制失败")
    }
  }

  async function loadDefaultPrices(query = defaultsQuery) {
    setDefaultsLoading(true)
    try {
      const qs = query.trim() ? `?q=${encodeURIComponent(query.trim())}` : ""
      const res = await apiFetch<{ items: ModelDefaultPrice[] }>(
        `/gateway/prices/defaults${qs}`,
      )
      const items = Array.isArray(res?.items) ? res.items : Array.isArray(res) ? res : []
      setDefaultPrices(items)
    } catch (e) {
      setDefaultPrices([])
      toast.error(e instanceof Error ? e.message : "加载默认价失败")
    } finally {
      setDefaultsLoading(false)
    }
  }

  async function openDefaultsModal() {
    setDefaultsOpen(true)
    // 打开时拉全量；搜索框保留用户输入，由「搜索」再过滤
    await loadDefaultPrices(defaultsQuery)
  }

  async function searchDefaults() {
    await loadDefaultPrices(defaultsQuery)
  }

  function applyDefaultAsOverride(p: ModelDefaultPrice) {
    setPriceForm({
      model_name: p.model_name,
      billing_mode: "token",
      per_request_price: "",
      input_mtok: perTokenToMTok(p.input_price_per_token),
      output_mtok: perTokenToMTok(p.output_price_per_token),
      cache_create_mtok: perTokenToMTok(p.cache_creation_price_per_token),
      cache_read_mtok: perTokenToMTok(p.cache_read_price_per_token),
      cache_create_1h_mtok: p.cache_creation_1h_price_per_token == null ? "" : perTokenToMTok(p.cache_creation_1h_price_per_token),
      context_tiers: priceTiersFromJSON(p.context_tiers_json),
      enabled: true,
    })
    setDefaultsOpen(false)
    toast.message("已填入表单，确认后点击保存")
  }

  function fillPriceFormFromOverride(p: ModelPriceOverride) {
    setPriceForm({
      model_name: p.model_name,
      billing_mode: p.billing_mode === "per_request" ? "per_request" : "token",
      per_request_price: p.per_request_price == null ? "" : String(p.per_request_price),
      input_mtok: perTokenToMTok(p.input_price_per_token),
      output_mtok: perTokenToMTok(p.output_price_per_token),
      cache_create_mtok: perTokenToMTok(p.cache_creation_price_per_token),
      cache_read_mtok: perTokenToMTok(p.cache_read_price_per_token),
      cache_create_1h_mtok: p.cache_creation_1h_price_per_token == null ? "" : perTokenToMTok(p.cache_creation_1h_price_per_token),
      context_tiers: priceTiersFromJSON(p.context_tiers_json),
      enabled: p.enabled !== false,
    })
  }

  async function syncModels() {
    if (!selectedGroup) return
    setBusy(true)
    // 未点「保存」的自定义模型也要带上，避免同步结果覆盖后丢失
    const localCustom = modelItems
      .filter((m) => m.source === "custom" && m.id.trim())
      .map((m) => ({ id: m.id.trim(), source: "custom" as const }))
    // 输入框里尚未点「添加自定义」的 ID，一并保留
    const pendingID = customModel.trim()
    if (
      pendingID &&
      !localCustom.some((m) => m.id === pendingID) &&
      !modelItems.some((m) => m.id === pendingID)
    ) {
      localCustom.push({ id: pendingID, source: "custom" })
    }
    try {
      const res = await apiFetch<GatewayModelSyncResult>(
        `/gateway/groups/${selectedGroup.id}/models/sync`,
        {
          method: "POST",
          body: JSON.stringify({ custom_models: localCustom }),
        },
      )
      const synced = parseModelsJSON(res.group?.models_json)
      // 兼容旧后端未回写 custom 时，本地再并一次
      const seen = new Set(synced.map((m) => m.id))
      const merged = [...synced]
      for (const c of localCustom) {
        if (!seen.has(c.id)) {
          merged.push(c)
          seen.add(c.id)
        }
      }
      setModelItems(merged)
      if (pendingID) setCustomModel("")
      setModelSyncResult(res)
      setModelSyncOpen(true)
      const parts = [
        `合并 ${res.model_count ?? 0} 个模型`,
        `成功 ${res.ok_count ?? 0}`,
      ]
      if ((res.fail_count ?? 0) > 0) parts.push(`失败 ${res.fail_count}`)
      if ((res.skip_count ?? 0) > 0) parts.push(`跳过 ${res.skip_count}`)
      if (localCustom.length > 0) {
        parts.push(`保留自定义 ${localCustom.length}`)
      }
      if ((res.fail_count ?? 0) > 0) {
        toast.message("同步完成（部分渠道失败已跳过）", {
          description: parts.join(" · "),
        })
      } else {
        toast.success(parts.join(" · "))
      }
      await loadGroups()
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "同步失败")
    } finally {
      setBusy(false)
    }
  }

  function addCustomModel() {
    const id = customModel.trim()
    if (!id) return
    if (modelItems.some((m) => m.id === id)) {
      toast.error("模型已存在")
      return
    }
    setModelItems([...modelItems, { id, source: "custom" }])
    setCustomModel("")
  }

  function openModelTest(m: GatewayModelListItem) {
    setModelTestTarget(m)
    setModelTestDialogResults(modelTestResults[m.id] ?? [])
    setModelTestOpen(true)
  }

  async function runModelTestFor(modelID: string, routeID?: number) {
    if (!selectedGroup) return
    if (modelTesting) return
    const busyKey = testBusyKey(modelID, routeID)
    setModelTesting(busyKey)
    try {
      const body: { model: string; route_id?: number } = { model: modelID }
      if (routeID != null) body.route_id = routeID
      const res = await apiFetch<GatewayModelTestResponse>(
        `/gateway/groups/${selectedGroup.id}/models/test`,
        { method: "POST", body: JSON.stringify(body) },
      )
      const items = res.items ?? []
      setModelTestResults((prev) => {
        const next = { ...prev }
        if (routeID == null) {
          next[modelID] = items
        } else {
          const existing = [...(prev[modelID] ?? [])]
          for (const r of items) {
            const idx = existing.findIndex((x) => x.route_id === r.route_id)
            if (idx >= 0) existing[idx] = r
            else existing.push(r)
          }
          next[modelID] = existing
        }
        return next
      })
      if (modelTestOpenRef.current && modelTestTargetRef.current?.id === modelID) {
        if (routeID == null) {
          setModelTestDialogResults(items)
        } else {
          setModelTestDialogResults((prev) => {
            const merged = [...prev]
            for (const r of items) {
              const idx = merged.findIndex((x) => x.route_id === r.route_id)
              if (idx >= 0) merged[idx] = r
              else merged.push(r)
            }
            return merged
          })
        }
      }
      if (items.length === 0) {
        toast.message("无可测试路由（请先确保上游密钥并启用路由）")
      } else if (res.all_ok) {
        toast.success(
          routeID != null
            ? `可用 · ${items[0]?.label ?? ""} · ${items[0]?.latency_ms ?? 0}ms`
            : `全部可用 ${res.ok_count}/${res.total}`,
        )
      } else {
        toast.error(
          routeID != null
            ? `不可用 · ${items[0]?.error || items[0]?.status_code || "失败"}`
            : `部分失败 ${res.ok_count}/${res.total}`,
        )
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "测试失败")
    } finally {
      setModelTesting(null)
    }
  }

  async function runModelTest(routeID?: number) {
    if (!modelTestTarget) return
    await runModelTestFor(modelTestTarget.id, routeID)
  }

  async function savePrice() {
    const model = priceForm.model_name.trim()
    if (!model) {
      toast.error("请填写模型名")
      return
    }
    setBusy(true)
    try {
      for (const value of [priceForm.input_mtok, priceForm.output_mtok, priceForm.cache_create_mtok, priceForm.cache_create_1h_mtok, priceForm.cache_read_mtok]) {
        if (!Number.isFinite(Number(value)) || Number(value) < 0) throw new Error("价格必须是有效非负数")
      }
      const perRequest = priceForm.billing_mode === "per_request"
      if (perRequest) {
        const price = Number(priceForm.per_request_price)
        if (!Number.isFinite(price) || price < 0) throw new Error("按次单价必须是有效非负数")
      }
      await apiFetch("/gateway/prices", {
        method: "PUT",
        body: JSON.stringify({
          model_name: model,
          billing_mode: perRequest ? "per_request" : "token",
          per_request_price: perRequest ? Number(priceForm.per_request_price) : null,
          input_price_per_token: mTokToPerToken(priceForm.input_mtok),
          output_price_per_token: mTokToPerToken(priceForm.output_mtok),
          cache_creation_price_per_token: mTokToPerToken(priceForm.cache_create_mtok),
          cache_read_price_per_token: mTokToPerToken(priceForm.cache_read_mtok),
          cache_creation_1h_price_per_token: priceForm.cache_create_1h_mtok.trim() === "" ? null : mTokToPerToken(priceForm.cache_create_1h_mtok),
          context_tiers_json: priceTiersToJSON(priceForm.context_tiers),
          enabled: priceForm.enabled,
        }),
      })
      toast.success("价格已保存，历史参考费用正在后台重算")
      setPriceForm(emptyPriceForm())
      await loadPrices()
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "保存失败")
    } finally {
      setBusy(false)
    }
  }

  const modelSuggestions = modelItems.map((m) => m.id)

  /** 路由列表按倍率排序展示（与同步账号、运行时尝试顺序一致） */
  const sortedRouteRows = useMemo(
    () =>
      sortGatewayRouteRows(
        routeDrafts,
        sourceGroupsByChannel,
        providerOptions,
        rateSort,
      ),
    [routeDrafts, sourceGroupsByChannel, providerOptions, rateSort],
  )

  return (
    <section className="space-y-4">
      {confirmDialog}

      <header className="space-y-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <h1 className="text-lg font-semibold text-foreground">请求网关</h1>
            <Badge
              variant="outline"
              className="border-border bg-muted/40 text-muted-foreground"
            >
              组 · 密钥 · 路由
            </Badge>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => setOptimizerOpen(true)}>
              <Sparkles className="size-3.5" />
              一键优化
            </Button>
            <Button variant="outline" size="sm" onClick={() => void refreshAll()} disabled={loading}>
              <RefreshCw className={cn("size-3.5", loading && "animate-spin")} />
              刷新
            </Button>
          </div>
        </div>
        <div className="max-w-3xl space-y-1.5 text-sm leading-6 text-muted-foreground">
          <p>
            按网关组配置密钥、路由与模型映射，并查看用量。
          </p>
          <div className="flex min-w-0 flex-wrap items-center gap-1.5">
            <span className="shrink-0">兼容接口</span>
            {[
              "/v1/chat/completions",
              "/v1/responses",
              "/v1/messages",
              "/v1/models",
            ].map((path) => (
              <code
                key={path}
                className="max-w-full break-all rounded bg-muted px-1.5 py-0.5 font-mono text-[11px] leading-relaxed text-foreground/80"
              >
                {path}
              </code>
            ))}
          </div>
        </div>
      </header>

      <Tabs
        value={mainTab}
        onValueChange={(v) => setMainTab(v as MainTab)}
        className="space-y-4"
      >
        <TabsList className="h-auto w-full justify-start rounded-2xl border border-border bg-muted/40 p-1">
          <TabsTrigger value="gateway" className="gap-1.5 px-4 py-2">
            <Layers className="size-3.5" /> 网关
          </TabsTrigger>
          <TabsTrigger
            value="providers"
            className="gap-1.5 px-4 py-2"
            onClick={() => void loadProviderOptions()}
          >
            <Route className="size-3.5" /> 直连渠道
          </TabsTrigger>
          <TabsTrigger value="usage" className="gap-1.5 px-4 py-2">
            <ScrollText className="size-3.5" /> 使用记录
          </TabsTrigger>
          <TabsTrigger value="api-calls" className="gap-1.5 px-4 py-2">
            <Activity className="size-3.5" /> API调用记录
          </TabsTrigger>
          <TabsTrigger value="prices" className="gap-1.5 px-4 py-2">
            <DollarSign className="size-3.5" /> 价格覆盖
          </TabsTrigger>
        </TabsList>

        {/* ── 网关：左组列表 + 右配置 ── */}
        <TabsContent value="gateway" className="mt-0">
          <div className="grid gap-4 lg:grid-cols-[240px_minmax(0,1fr)]">
            <GroupsSidebar
              groups={groups}
              selectedGroupID={selectedGroupID}
              groupLoading={groupLoading}
              busy={busy}
              onSelect={setSelectedGroupID}
              onCreate={openCreateGroup}
              onClone={(id) => void cloneGroup(id)}
              onEdit={openEditGroup}
              onDelete={(id) => void deleteGroup(id)}
              onReorder={(ids) => void reorderGroups(ids)}
            />

            <div className="min-w-0">
              {!selectedGroup ? (
                <Card className="overflow-hidden border-border shadow-none">
                  <CardContent className="py-16 text-center text-sm text-muted-foreground">
                    请选择或创建一个网关组
                  </CardContent>
                </Card>
              ) : (
                <div
                  key={selectedGroup.id}
                  className={cn(
                    "relative space-y-3 transition-opacity duration-200",
                    groupLoading ? "opacity-60" : "opacity-100",
                  )}
                >
                  {groupLoading ? (
                    <div className="pointer-events-none absolute inset-0 z-10 flex items-start justify-center rounded-xl bg-background/40 pt-24 backdrop-blur-[1px]">
                      <div className="flex items-center gap-2 rounded-full border border-border bg-background/95 px-3 py-1.5 text-xs text-muted-foreground shadow-sm">
                        <Loader2 className="size-3.5 animate-spin text-primary" />
                        加载 {selectedGroup.name}…
                      </div>
                    </div>
                  ) : null}

                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <h2 className="truncate text-base font-semibold">{selectedGroup.name}</h2>
                        {groupLoading ? (
                          <Loader2 className="size-3.5 animate-spin text-muted-foreground" />
                        ) : (
                          <Badge
                            variant={selectedGroup.status === "active" ? "default" : "secondary"}
                            className="h-5 px-1.5 text-[10px]"
                          >
                            {selectedGroup.status === "active" ? "启用" : "禁用"}
                          </Badge>
                        )}
                      </div>
                      {selectedGroup.description ? (
                        <p className="mt-0.5 text-xs text-muted-foreground">
                          {selectedGroup.description}
                        </p>
                      ) : null}
                    </div>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={groupLoading}
                      onClick={() => openEditGroup(selectedGroup)}
                    >
                      <Pencil className="size-3.5" /> 编辑组
                    </Button>
                  </div>

                  {overviewStale && !groupOverview ? (
                    <div className="rounded-md border border-dashed px-3 py-3 text-xs text-muted-foreground">
                      近 1 小时统计暂时加载失败，系统会继续重试。
                    </div>
                  ) : null}
                  {groupOverview ? (
                    <Card className="border-border shadow-none">
                      <CardContent className="space-y-3 p-3 sm:p-4">
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <div className="text-sm font-medium">当前有效分组 <span className="text-xs font-normal text-muted-foreground">（近 1 小时） · 上次刷新 {overviewTime}{overviewStale ? " · 刷新失败，显示上次结果" : ""}</span></div>
                          <div className="flex flex-wrap gap-3 text-xs text-muted-foreground">
                            <span>有效分组 {groupOverview.active_source_groups?.length ?? 0}</span>
                            <span>近 1 小时请求 {groupOverview.totals?.total_requests ?? 0}</span>
                            <span>近 1 小时 Token {(groupOverview.totals?.total_tokens ?? 0).toLocaleString()}</span>
                          </div>
                        </div>
                        {(groupOverview.active_source_groups?.length ?? 0) === 0 ? (
                          <div className="rounded-md border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">暂无有效激活的上游分组</div>
                        ) : (
                          <div className="overflow-x-auto rounded-md border border-border/70">
                            <table className="w-full min-w-[760px] text-xs">
                              <thead className="bg-muted/30 text-left text-muted-foreground">
                                <tr>
                                  <th className="px-3 py-2 font-medium">渠道</th>
                                  <th className="px-3 py-2 font-medium">源分组</th>
                                  <th className="px-3 py-2 font-medium">使用次数</th>
                                  <th className="px-3 py-2 font-medium">缓存命中率</th>
                                  <th className="px-3 py-2 font-medium">Token</th>
                                  <th className="px-3 py-2 font-medium">渠道分组倍率</th>
                                  <th className="px-3 py-2 font-medium">最近使用</th>
                                </tr>
                              </thead>
                              <tbody>
                                {groupOverview.active_source_groups.map((item) => (
                                  <tr key={`${item.source_kind}:${item.source_id}:${item.source_group_id ?? item.source_group_name}`} className="border-t border-border/60">
                                    <td className="px-3 py-2 font-medium">{item.channel_name || `${item.source_kind} #${item.source_id}`}</td>
                                    <td className="px-3 py-2">{item.source_group_name || "直连渠道"}</td>
                                    <td className="px-3 py-2 tabular-nums">{(item.usage_count ?? item.request_count ?? 0).toLocaleString()}</td>
                                    <td className="px-3 py-2 tabular-nums">{(item.cache_hit_rate ?? 0).toFixed(2)}%</td>
                                    <td className="px-3 py-2 tabular-nums">{item.tokens.toLocaleString()}</td>
                                    <td className="px-3 py-2 tabular-nums">{(item.account_rate_multiplier || 1).toFixed(4)}x</td>
                                    <td className="px-3 py-2 text-muted-foreground">{item.last_used_at ? new Date(item.last_used_at).toLocaleString() : "暂无"}</td>
                                  </tr>
                                ))}
                              </tbody>
                            </table>
                          </div>
                        )}
                      </CardContent>
                    </Card>
                  ) : null}

                  <Tabs
                    value={configTab}
                    onValueChange={(v) => setConfigTab(v as ConfigTab)}
                    className={cn(
                      "space-y-3 transition-all duration-200",
                      groupLoading
                        ? "pointer-events-none translate-y-0.5"
                        : "translate-y-0 animate-in fade-in-0 duration-200",
                    )}
                  >
                    <TabsList className="h-auto w-fit justify-start rounded-xl border border-border bg-muted/30 p-1">
                      <TabsTrigger value="keys" className="flex-none gap-1.5 px-3 py-1.5">
                        <KeyRound className="size-3.5" /> 密钥
                      </TabsTrigger>
                      <TabsTrigger value="routes" className="flex-none gap-1.5 px-3 py-1.5">
                        <Route className="size-3.5" /> 渠道路由
                      </TabsTrigger>
                      <TabsTrigger value="models" className="flex-none gap-1.5 px-3 py-1.5">
                        <Layers className="size-3.5" /> 模型映射
                      </TabsTrigger>
                      <TabsTrigger value="response-rules" className="flex-none gap-1.5 px-3 py-1.5">
                        <ScrollText className="size-3.5" /> 响应规则
                      </TabsTrigger>
                    </TabsList>

                    <TabsContent value="keys" className="mt-0 space-y-4">
                      <KeysPanel
                        keys={keys}
                        keySecrets={keySecrets}
                        busy={busy}
                        refreshing={keysRefreshing}
                        onRefresh={() => void refreshKeys()}
                        onCreate={openCreateKey}
                        onEdit={openEditKey}
                        onToggle={(k) => void toggleKey(k)}
                        onDelete={(id) => void deleteKey(id)}
                      />
                    </TabsContent>

                    <TabsContent value="routes" className="mt-0 space-y-4">
                      <RoutesPanel
                        groupID={selectedGroup.id}
                        busy={busy}
                        rateSort={rateSort}
                        onRateSortChange={setRateSort}
                        rateResortEnabled={!!selectedGroup.rate_resort_enabled}
                        onSaveSort={() => void saveGroupConfig()}
                        routeDrafts={routeDrafts}
                        setRouteDrafts={setRouteDrafts}
                        sortedRouteRows={sortedRouteRows}
                        channelList={channelList}
                        providerOptions={providerOptions}
                        sourceGroupsByChannel={sourceGroupsByChannel}
                        onLoadSourceGroups={(id) => void loadSourceGroups(id)}
                        onLoadProviderOptions={() => void loadProviderOptions()}
                        onSaveRoutes={() => void saveRoutes()}
                        onEnsureKeys={() => void ensureKeys()}
                        onClearRoutePause={(id) => void clearRoutePause(id)}
                        candyCheckEnabled={!!selectedGroup.candy_check_enabled}
                        candyCheckModel={selectedGroup.candy_check_model ?? ""}
                        candyCheckDisabledReason={selectedGroup.status !== "active" ? "请先启用网关组" : undefined}
                        onRunCandyCheck={runCandyCheck}
                        onClearCandyCheck={clearCandyCheck}
                        onProbeModelCooldown={(routeID, model) =>
                          void probeModelCooldown(routeID, model)
                        }
                        filesCapability={filesCapability}
                        filesCapabilityBusy={filesCapabilityBusy}
                        persistentCapability={persistentCapability}
                        persistentCapabilityBusy={persistentCapabilityBusy}
                        onProbePersistentCapabilities={(force) => void probePersistentCapabilities(force)}
                        onProbeFilesCapabilities={(force) => void probeFilesCapabilities(force)}
                        onClearCacheHealth={(kind, id, groupID, routeID) =>
						  void clearCacheHealth(kind, id, groupID, routeID)
                        }
                        onShowPauseError={setPauseErrorRoute}
                      />
                    </TabsContent>

                    <TabsContent value="models" className="mt-0 space-y-4">
                      <ModelsPanel
                        busy={busy}
                        modelsMode={modelsMode}
                        onModelsModeChange={setModelsMode}
                        onSyncModels={() => void syncModels()}
                        onSave={() => void saveGroupConfig()}
                        customModel={customModel}
                        onCustomModelChange={setCustomModel}
                        onAddCustomModel={addCustomModel}
                        modelItems={modelItems}
                        setModelItems={setModelItems}
                        routeDrafts={routeDrafts}
                        channelNameByID={channelNameByID}
                        providerNameByID={providerNameByID}
                        modelTestResults={modelTestResults}
                        modelTesting={modelTesting}
                        onRunModelTestFor={(id, rid) => void runModelTestFor(id, rid)}
                        onOpenModelTest={openModelTest}
                        mappingRows={mappingRows}
                        onMappingRowsChange={setMappingRows}
                        modelSuggestions={modelSuggestions}
                      />
                    </TabsContent>

                    <TabsContent value="response-rules" className="mt-0 space-y-4">
                      <ResponseRulesPanel
                        groupID={selectedGroup.id}
                        enabled={!!selectedGroup.response_validation_enabled}
                      />
                    </TabsContent>
                  </Tabs>
                </div>
              )}
            </div>
          </div>
        </TabsContent>

        <TabsContent value="providers" className="mt-0">
          <GatewayProvidersPanel />
        </TabsContent>

        <TabsContent value="usage" className="mt-0 space-y-4">
          <UsagePanel
            usage={usage}
            usageStats={usageStats}
            usageLoading={usageLoading}
            groups={groups}
            usageKeys={usageKeys}
            usageGroupFilter={usageGroupFilter}
            setUsageGroupFilter={setUsageGroupFilter}
            usageKeyFilter={usageKeyFilter}
            setUsageKeyFilter={setUsageKeyFilter}
            usageModelFilter={usageModelFilter}
            setUsageModelFilter={setUsageModelFilter}
            usageModelOptions={usageModelOptions}
            usageSourceOptions={usageSourceOptions}
            usageSourceGroupOptions={usageSourceGroupOptions}
            usageSourceFilter={usageSourceFilter}
            setUsageSourceFilter={setUsageSourceFilter}
            usageSourceGroupFilter={usageSourceGroupFilter}
            setUsageSourceGroupFilter={setUsageSourceGroupFilter}
            usageTimeline={usageTimeline}
            usageRequestIDFilter={usageRequestIDFilter}
            setUsageRequestIDFilter={setUsageRequestIDFilter}
            usageSuccessFilter={usageSuccessFilter}
            setUsageSuccessFilter={setUsageSuccessFilter}
            usageFrom={usageFrom}
            setUsageFrom={setUsageFrom}
            usageTo={usageTo}
            setUsageTo={setUsageTo}
            setUsagePage={setUsagePage}
            usagePageSize={usagePageSize}
            setUsagePageSize={setUsagePageSize}
            usageQueryOpts={usageQueryOpts}
            loadUsage={(opts) => void loadUsage(opts)}
            refreshUsage={refreshUsage}
            goUsagePage={goUsagePage}
          />
        </TabsContent>

        <TabsContent value="api-calls" className="mt-0 space-y-4">
          <ApiCallsPanel />
        </TabsContent>

        <TabsContent value="prices" className="mt-0 space-y-4">
          <PricesPanel
            busy={busy}
            prices={prices}
            priceForm={priceForm}
            setPriceForm={setPriceForm}
            onSavePrice={() => void savePrice()}
            onOpenDefaults={() => void openDefaultsModal()}
            onFillFromOverride={fillPriceFormFromOverride}
            onLoadPrices={loadPrices}
          />
        </TabsContent>
      </Tabs>

      <ModelTestDialog
        open={modelTestOpen}
        onOpenChange={(open) => {
          setModelTestOpen(open)
          if (!open) {
            setModelTestTarget(null)
            setModelTesting(null)
          }
        }}
        modelTestTarget={modelTestTarget}
        modelTestDialogResults={modelTestDialogResults}
        modelTesting={modelTesting}
        routeDrafts={routeDrafts}
        channelNameByID={channelNameByID}
        providerNameByID={providerNameByID}
        onRunModelTest={(routeID) => void runModelTest(routeID)}
      />

      <RoutePauseErrorDialog
        pauseErrorRoute={pauseErrorRoute}
        onClose={() => setPauseErrorRoute(null)}
        onClearPause={(id) => void clearRoutePause(id)}
        onProbeModelCooldown={(routeID, model) =>
          void probeModelCooldown(routeID, model)
        }
        onClearCacheHealth={(kind, id, groupID, routeID) =>
		  void clearCacheHealth(kind, id, groupID, routeID)
        }
      />

      <EnsureKeysResultDialog
        open={ensureKeysOpen}
        onOpenChange={setEnsureKeysOpen}
        ensureKeysResult={ensureKeysResult}
      />

      <ModelSyncResultDialog
        open={modelSyncOpen}
        onOpenChange={setModelSyncOpen}
        modelSyncResult={modelSyncResult}
      />

      <GroupFormDialog
        open={groupDialogOpen}
        onOpenChange={setGroupDialogOpen}
        editingGroup={editingGroup}
        groupForm={groupForm}
        setGroupForm={setGroupForm}
        busy={busy}
        onSubmit={() => void submitGroupForm()}
      />

      <KeyFormDialog
        open={keyDialogOpen}
        onOpenChange={setKeyDialogOpen}
        editingKey={editingKey}
        keyForm={keyForm}
        setKeyForm={setKeyForm}
        busy={busy}
        onSubmit={() => void submitKeyForm()}
      />

      <DefaultsPriceDialog
        open={defaultsOpen}
        onOpenChange={setDefaultsOpen}
        defaultsQuery={defaultsQuery}
        setDefaultsQuery={setDefaultsQuery}
        defaultPrices={defaultPrices}
        defaultsLoading={defaultsLoading}
        onSearch={() => void searchDefaults()}
        onLoadIfEmpty={() => {
          if (defaultPrices.length === 0 && !defaultsLoading) {
            void loadDefaultPrices(defaultsQuery)
          }
        }}
        onApplyDefault={applyDefaultAsOverride}
      />

      <CreatedSecretDialog
        createdSecret={createdSecret}
        onClose={() => setCreatedSecret(null)}
      />

      <OptimizerDialog
        open={optimizerOpen}
        onOpenChange={setOptimizerOpen}
        onApplied={() => void refreshAll()}
      />
    </section>
  )
}
