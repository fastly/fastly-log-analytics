'use client'

import { useState, useEffect, useMemo, useCallback } from 'react'
import { useQuery } from '@tanstack/react-query'
import { useSSE, type SSELine } from '@/hooks/useSSE'
import { adminFetch, adminJsonResult, getPageLoadId, queryKeys } from '@/lib/api'
import { getRealtimeCursor, setRealtimeCursor } from '@/lib/cloud-engine/control-room-cursors'
import { IS_CLOUD_MODE } from '@/lib/cloud-engine/mode'
import { useServiceStore } from '@/stores/filterStore'

export interface MetricsData {
  requests_per_second: number | null
  error_rate: number | null
  cache_hit_ratio: number | null
  bandwidth_mbps: number | null
  total_requests?: number
  total_hits?: number
  total_miss?: number
  total_pass?: number
  total_errors?: number
  status_breakdown?: Record<string, number>
  estimated_cost_usd?: number
  origin_requests_per_second?: number
  origin_bandwidth_mbps?: number
  origin_offload?: number
  shield_requests?: number
  shield_hit_ratio?: number | null
  pass_requests?: number
  synth_requests?: number
  waf_blocked?: number
  waf_logged?: number
  waf_passed?: number
  pop_count?: number
  degraded_pops?: string[]
  hit_latency_ms?: number
  miss_latency_ms?: number
  pass_latency_ms?: number
  http2?: number
  http3?: number
  ipv6?: number
  tls_v12?: number
  tls_v13?: number
  h2_pct?: number
  h3_pct?: number
  ipv6_pct?: number
  tls12_pct?: number
  tls13_pct?: number
  ddos_action_blackhole?: number
  ddos_action_tarpit?: number
  ddos_action_close?: number
  ddos_action_downgrade?: number
  ddos_detect?: number
  ddos_mitigate?: number
  status_detail?: Record<string, number>
  object_size_distribution?: Record<string, number>
  miss_histogram?: Record<string, number>
  origin_fetches?: number
  origin_revalidations?: number
  origin_cache_fetches?: number
  shield_hit_requests?: number
  shield_miss_requests?: number
  shield_revalidations?: number
  shield_fetch_body_bytes?: number
  request_collapse_usable?: number
  request_collapse_unusable?: number
  segblock_origin_fetches?: number
  segblock_shield_fetches?: number
  bot_challenge_starts?: number
  bot_challenges_issued?: number
  bot_challenges_succeeded?: number
  bot_challenges_failed?: number
  bot_detected?: number
  bot_verified?: number
  bot_ai_crawlers?: number
  compute_exec_time_ms?: number
  compute_req_time_ms?: number
  compute_ram_used?: number
  compute_bereq_errors?: number
  compute_guest_errors?: number
  compute_resource_exceeded?: number
  restarts?: number
  vcl_recv_count?: number
  vcl_recv_time_ms?: number
  vcl_fetch_count?: number
  vcl_fetch_time_ms?: number
  vcl_deliver_count?: number
  vcl_deliver_time_ms?: number
  vcl_error_count?: number
  vcl_error_time_ms?: number
  top_pops?: Array<{
    name: string
    requests: number
    errors: number
    hits: number
    miss: number
    hit_ratio: number | null
    error_rate: number | null
  }>
  all_pops?: Record<string, { r: number; e: number }>
}

export interface MetricsTick {
  event: string
  event_schema_version: number
  timestamp: string
  status: 'ok' | 'rt_down'
  data: MetricsData
  aggregate_delay?: number
}

interface TickEntry {
  timestamp: number
  data: MetricsData
}

const MAX_ENTRIES = 60
const EMPTY_DATA: MetricsData = {
  requests_per_second: 0,
  error_rate: 0,
  cache_hit_ratio: 0,
  bandwidth_mbps: 0,
}

export function useTickHistory(allTicks: MetricsTick[]) {
  const history = useMemo<TickEntry[]>(() => {
    const entries = (allTicks.length > MAX_ENTRIES ? allTicks.slice(-MAX_ENTRIES) : allTicks).map((t) => ({
      timestamp: t.status === 'rt_down' ? 0 : new Date(t.timestamp).getTime(),
      data: t.data,
    }))
    return entries.length < MAX_ENTRIES
      ? [...Array.from({ length: MAX_ENTRIES - entries.length }, () => ({ timestamp: 0, data: EMPTY_DATA })), ...entries]
      : entries
  }, [allTicks])

  const prevTick = allTicks.length >= 2 ? allTicks[allTicks.length - 2] : null
  const series = useCallback<SeriesFn>(
    (extractor) => history.map((entry) => {
      const value = entry.timestamp > 0 ? extractor(entry.data) : null
      return value != null && Number.isFinite(value) ? value : null
    }),
    [history],
  )
  const rollingAvg = useCallback(
    (extractor: (d: MetricsData) => number | null | undefined, windowSize: number): number | null => {
      const window = history.slice(-windowSize).filter((e) => e.timestamp > 0)
      const values = window
        .map((e) => extractor(e.data))
        .filter((v): v is number => v != null && Number.isFinite(v))
      return values.length === 0 ? null : values.reduce((sum, v) => sum + v, 0) / values.length
    },
    [history],
  )
  return { history, prevTick, series, rollingAvg }
}

export interface RealtimeStreamState {
  connected: boolean
  lastTickTime: Date | null
  latestTick: MetricsTick | null
  allTicks: MetricsTick[]
  rtDown: boolean
}

export interface ErrorEvent {
  event_id: string
  timestamp: string
  status: number
  url: string
  pop: string
  client_ip: string
}

function parseErrorEvent(line: SSELine): ErrorEvent | null {
  if (line.event !== 'error_event' && line.type !== 'error_event') return null
  const v = (line.data && typeof line.data === 'object' ? line.data : line) as Partial<ErrorEvent>
  if (typeof v.event_id !== 'string' || typeof v.timestamp !== 'string' || typeof v.status !== 'number') {
    return null
  }
  return {
    event_id: v.event_id,
    timestamp: v.timestamp,
    status: v.status,
    url: typeof v.url === 'string' ? v.url : '',
    pop: typeof v.pop === 'string' ? v.pop : '',
    client_ip: typeof v.client_ip === 'string' ? v.client_ip : '',
  }
}

export interface ErrorStreamState {
  connected: boolean
  events: ErrorEvent[]
  lagSeconds?: number | null
  latestLogAt?: string | null
  piiRestricted?: boolean
  budgetExceeded?: boolean
}

export function cloudErrorsConnected(state: {
  isError: boolean
  isSuccess: boolean
  isFetching: boolean
}): boolean {
  return !state.isError && (state.isSuccess || state.isFetching)
}

interface CloudRecentErrorsPayload {
  errors?: ErrorEvent[]
  latest_log_at?: string | null
  lag_seconds?: number | null
  pii_restricted?: boolean
  budget_exceeded?: boolean
}

export function useErrorStream(): ErrorStreamState {
  const { lines, status, start, reset } = useSSE<ErrorEvent>({
    reconnect: true,
    maxLines: 500,
    transform: parseErrorEvent,
  })
  const activeServiceId = useServiceStore((s) => s.activeServiceId)

  useEffect(() => {
    if (IS_CLOUD_MODE || !activeServiceId) return
    const pageLoadId = getPageLoadId()
    start(
      `/api/services/${activeServiceId}/control-room/error-stream`,
      undefined,
      pageLoadId ? { 'X-Page-Load-ID': pageLoadId } : undefined,
    )
    return () => reset()
  }, [activeServiceId, start, reset])

  const cloudErrorsQuery = useQuery<CloudRecentErrorsPayload | null>({
    queryKey: ['control-room', 'recent-errors', activeServiceId],
    queryFn: async ({ signal }) => {
      const res = await adminFetch(
        `/api/services/${activeServiceId}/control-room/recent-errors`,
        { signal },
      )
      if (!res.ok) {
        throw new Error(`Recent errors request failed with HTTP ${res.status}`)
      }
      return (await res.json()) as CloudRecentErrorsPayload
    },
    enabled: IS_CLOUD_MODE && !!activeServiceId,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  })

  const { refetch } = cloudErrorsQuery
  useEffect(() => {
    if (!IS_CLOUD_MODE || !activeServiceId) return
    let cancelled = false
    let unsubscribe: (() => void) | undefined
    void import('@/lib/cloud-engine/dashboard/client').then(({ subscribeCatalogCommit }) => {
      if (cancelled) return
      unsubscribe = subscribeCatalogCommit(() => {
        void refetch()
      })
    })
    return () => {
      cancelled = true
      unsubscribe?.()
    }
  }, [activeServiceId, refetch])

  const events = useMemo(() => {
    if (IS_CLOUD_MODE) return cloudErrorsQuery.data?.errors ?? []
    const seen = new Set<string>()
    return lines
      .filter((e) => !seen.has(e.event_id) && !!seen.add(e.event_id))
      .slice(-20)
      .reverse()
  }, [lines, cloudErrorsQuery.data])

  if (IS_CLOUD_MODE) {
    return {
      connected: cloudErrorsConnected(cloudErrorsQuery) && !cloudErrorsQuery.data?.budget_exceeded,
      events,
      lagSeconds: cloudErrorsQuery.data?.lag_seconds ?? null,
      latestLogAt: cloudErrorsQuery.data?.latest_log_at ?? null,
      piiRestricted: Boolean(cloudErrorsQuery.data?.pii_restricted),
      budgetExceeded: Boolean(cloudErrorsQuery.data?.budget_exceeded),
    }
  }

  return { connected: status === 'streaming', events }
}

function parseMetricsTick(line: SSELine): MetricsTick | null {
  if (line.event !== 'metrics_tick' && line.type !== 'metrics_tick') return null
  const metricsData = line.data as MetricsData | undefined
  if (!metricsData || typeof metricsData !== 'object') return null
  return {
    event: 'metrics_tick',
    event_schema_version: (line.event_schema_version as number) ?? 1,
    timestamp: (line.timestamp as string) ?? new Date().toISOString(),
    status: (line.status as 'ok' | 'rt_down') ?? 'ok',
    data: metricsData,
    aggregate_delay: line.aggregate_delay as number | undefined,
  }
}

function epochSecondKey(ts: string): string {
  const ms = Date.parse(ts)
  return Number.isFinite(ms) ? String(Math.floor(ms / 1000)) : ts
}

function isGapTick(tick: MetricsTick): boolean {
  return tick.status === 'ok' && Object.values(tick.data).every((v) => v == null)
}

export function mergeCloudTicks(prevTicks: MetricsTick[], incoming: MetricsTick[], limit = 120): MetricsTick[] {
  const bySec = new Map<string, MetricsTick>()
  for (const tick of prevTicks) {
    if (!isGapTick(tick)) bySec.set(epochSecondKey(tick.timestamp), tick)
  }
  for (const tick of incoming) {
    if (isGapTick(tick)) continue
    const key = epochSecondKey(tick.timestamp)
    const existing = bySec.get(key)
    if (!existing || tick.status === 'ok' || existing.status === 'rt_down') {
      bySec.set(key, tick)
    }
  }
  const merged = [...bySec.entries()]
    .sort((a, b) => {
      const an = Number(a[0])
      const bn = Number(b[0])
      return Number.isFinite(an) && Number.isFinite(bn) ? an - bn : a[0].localeCompare(b[0])
    })
    .map(([, tick]) => tick)
  return merged.length > limit ? merged.slice(-limit) : merged
}

function isTick(t: unknown): t is MetricsTick {
  return (
    !!t &&
    typeof t === 'object' &&
    (t as Record<string, unknown>).event === 'metrics_tick' &&
    !!(t as Record<string, unknown>).data
  )
}

export function useRealtimeStream(): RealtimeStreamState {
  const { lines, status, start, reset } = useSSE<MetricsTick>({
    reconnect: true,
    maxLines: 600,
    transform: parseMetricsTick,
  })
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const [cloudStream, setCloudStream] = useState<{
    serviceId: string | null
    ticks: MetricsTick[]
    connected: boolean
  }>({ serviceId: null, ticks: [], connected: false })
  const cloudTicks = cloudStream.serviceId === activeServiceId ? cloudStream.ticks : []
  const cloudConnected = cloudStream.serviceId === activeServiceId ? cloudStream.connected : false

  const { data: seed, isFetched: seedSettled } = useQuery({
    queryKey: queryKeys.realtimeSeed(activeServiceId),
    queryFn: async ({ signal }) => {
      let seedTicks: MetricsTick[] = []
      try {
        const res = await adminJsonResult(
          '/api/services/{service_id}/realtime-seed',
          `/api/services/${activeServiceId}/realtime-seed`,
          { signal },
        )
        if (res.ok) seedTicks = ((res.data.ticks ?? []) as unknown[]).filter(isTick)
      } catch {
      }
      return { ticks: seedTicks }
    },
    enabled: !!activeServiceId,
    staleTime: Infinity,
  })

  useEffect(() => {
    if (IS_CLOUD_MODE || !activeServiceId) return
    const pageLoadId = getPageLoadId()
    start(
      `/api/services/${activeServiceId}/realtime-stream`,
      undefined,
      pageLoadId ? { 'X-Page-Load-ID': pageLoadId } : undefined,
    )
    return () => reset()
  }, [activeServiceId, start, reset])

  useEffect(() => {
    if (!IS_CLOUD_MODE || !activeServiceId || !seedSettled) return
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout> | null = null
    let inFlight = false
    let delayMs = 1_000

    const pollTick = async () => {
      if (inFlight || controller.signal.aborted) return
      if (typeof document !== 'undefined' && document.hidden) return
      inFlight = true
      try {
        const cursor = getRealtimeCursor(activeServiceId)
        const res = await globalThis.fetch(
          `/api/realtime/tick?service_id=${encodeURIComponent(activeServiceId)}&cursor=${encodeURIComponent(String(cursor))}`,
          {
            method: 'GET',
            credentials: 'include',
            cache: 'no-store',
            signal: controller.signal,
          },
        )
        if (controller.signal.aborted) return
        if (res.status === 401 || res.status === 403) {
          controller.abort()
          setCloudStream((prev) => ({
            serviceId: activeServiceId,
            ticks: prev.serviceId === activeServiceId ? prev.ticks : [],
            connected: false,
          }))
          if (typeof window !== 'undefined') {
            window.location.assign('/share-login')
          }
          return
        }
        if (res.ok) {
          const payload = (await res.json()) as { tick?: unknown; ticks?: unknown[]; cursor?: unknown }
          if (
            typeof payload.cursor === 'number' &&
            Number.isFinite(payload.cursor) &&
            payload.cursor > getRealtimeCursor(activeServiceId)
          ) {
            setRealtimeCursor(activeServiceId, payload.cursor)
          }
          delayMs = 1_000
          const incoming = Array.isArray(payload.ticks)
            ? payload.ticks.filter(isTick)
            : isTick(payload.tick)
              ? [payload.tick]
              : []
          setCloudStream((prev) => {
            const prevTicks = prev.serviceId === activeServiceId ? prev.ticks : []
            if (incoming.length === 0) {
              return { serviceId: activeServiceId, ticks: prevTicks, connected: true }
            }
            const nextTicks = mergeCloudTicks(prevTicks, incoming, 120)
            return {
              serviceId: activeServiceId,
              ticks: nextTicks,
              connected: true,
            }
          })
        } else {
          setCloudStream((prev) => ({
            serviceId: activeServiceId,
            ticks: prev.serviceId === activeServiceId ? prev.ticks : [],
            connected: false,
          }))
          delayMs = Math.min(5_000, delayMs * 2)
        }
      } catch {
        if (controller.signal.aborted) return
        setCloudStream((prev) => ({
          serviceId: activeServiceId,
          ticks: prev.serviceId === activeServiceId ? prev.ticks : [],
          connected: false,
        }))
        delayMs = Math.min(5_000, delayMs * 2)
      } finally {
        inFlight = false
      }
      if (!controller.signal.aborted && (typeof document === 'undefined' || !document.hidden)) {
        timer = setTimeout(() => {
          void pollTick()
        }, delayMs)
      }
    }

    const onVisibilityChange = () => {
      if (controller.signal.aborted || typeof document === 'undefined' || document.hidden) return
      if (timer !== null) {
        clearTimeout(timer)
        timer = null
      }
      void pollTick()
    }

    if (typeof document !== 'undefined') {
      document.addEventListener('visibilitychange', onVisibilityChange)
    }

    if (typeof document === 'undefined' || !document.hidden) {
      timer = setTimeout(() => {
        void pollTick()
      }, delayMs)
    }

    return () => {
      controller.abort()
      if (timer !== null) clearTimeout(timer)
      if (typeof document !== 'undefined') {
        document.removeEventListener('visibilitychange', onVisibilityChange)
      }
    }
  }, [activeServiceId, seedSettled])

  const liveLines = IS_CLOUD_MODE ? cloudTicks : lines
  const allTicks = useMemo(
    () => seed?.ticks.length ? mergeCloudTicks(seed.ticks, liveLines, IS_CLOUD_MODE ? 120 : 600) : liveLines,
    [liveLines, seed],
  )
  const latestTick = allTicks.length > 0 ? allTicks[allTicks.length - 1] : null
  return {
    connected: IS_CLOUD_MODE ? cloudConnected : status === 'streaming',
    lastTickTime: latestTick ? new Date(latestTick.timestamp) : null,
    latestTick,
    allTicks,
    rtDown: latestTick?.status === 'rt_down',
  }
}

export type RollingAvgFn = (extractor: (d: MetricsData) => number | null | undefined, windowSize: number) => number | null
type MetricExtractor = (d: MetricsData) => number | null | undefined
export type SeriesFn = (extractor: MetricExtractor) => (number | null)[]

export function statusCount(data: MetricsData, key: string) {
  return data.status_breakdown?.[key] ?? (data.status_breakdown != null && data.total_requests != null ? 0 : null)
}

export function sparseCount(counts: Record<string, number> | undefined, key: string) {
  return counts == null ? null : (counts[key] ?? 0)
}
export interface TabCommonProps {
  tick: MetricsTick | null
  rtDown: boolean
  historicalHref: string
  series: SeriesFn
  rollingAvg: RollingAvgFn
}

export interface MetricCardSpec {
  title: string
  value?: number | null
  decimals?: number
  suffix?: string
  rateFn?: (d: MetricsData) => number | null | undefined
  rates?: Array<{ label: string; value: number | null | undefined }>
  thresholds?: { warn: number; critical: number; direction?: 'above' | 'below' | string }
  helpText?: string
}

export function makeRates(rollingAvg: RollingAvgFn, fn: (d: MetricsData) => number | null | undefined) {
  return [
    { label: '5s', value: rollingAvg(fn, 5) },
    { label: '30s', value: rollingAvg(fn, 30) },
    { label: '60s', value: rollingAvg(fn, 60) },
  ]
}

export function seriesTraces(
  series: SeriesFn,
  specs: ReadonlyArray<readonly [name: string, color: string, fn: MetricExtractor, yaxis?: 'y' | 'y2']>,
) {
  return specs.map(([name, color, fn, yaxis]) => ({ y: series(fn), name, color, ...(yaxis ? { yaxis } : {}) }))
}
