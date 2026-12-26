'use client'

import React, { useEffect, useMemo, useRef } from 'react'
import { Database, Zap } from 'lucide-react'
import { AnalyticsCard, type AnalyticsCardError, useInViewOnce } from '@/components/AnalyticsCard'
import { PlotlyChart } from '@/components/PlotlyChart'
import { Button } from '@/components/ui/button'
import { ButtonGroup } from '@/components/ui/button-group'
import {
  CHART_COLORS,
  cn,
  formatAbbreviatedCount,
  formatCountMaybe,
  type ChartInterval,
} from '@/lib/utils'
import {
  rollupComputeByDay,
  type ComputeUsageResponse,
} from '@/lib/cloud-engine/usage/computeSeries'
import { pricePeriodEgress } from '@/lib/usage-incurred'
import type { PlotlyTrace } from '@/types/api'
import type { operations } from '@/types/api.generated'
import {
  CdnBandwidthHelp,
  ComputeRequestsHelp,
  ComputeVcpuHelp,
  EstimatedCostChartHelp,
  LogActivityHelp,
  RumOperationsHelp,
} from './UsageHelp'

export type OperationsUsageData =
  operations['usage_operations_api_usage_operations_get']['responses'][200]['content']['application/json'] & {
    reason?: string | null
    unavailable_reason?: string | null
  }
export type BandwidthUsageData =
  operations['usage_bandwidth_api_usage_bandwidth_get']['responses'][200]['content']['application/json'] & {
    reason?: string | null
    unavailable_reason?: string | null
  }
export type LogActivityData =
  operations['usage_log_activity_api_usage_log_activity_get']['responses'][200]['content']['application/json'] & {
    complete?: boolean
    reason?: string | null
    unavailable_reason?: string | null
  }
export type RumBreakdownData =
  operations['usage_rum_breakdown_api_usage_rum_breakdown_get']['responses'][200]['content']['application/json']

const REASON_LABELS: Readonly<Record<string, string>> = {
  range_over_31_days: "Fastly Platform Metrics covers ranges of up to 31 days",
  platform_metrics_empty: "No completed Fastly Platform Metrics hours in this range yet",
  platform_metrics_unavailable: "Fastly Platform Metrics unavailable",
  stats_unavailable: "Fastly Platform Metrics unavailable",
  compute_billing_unavailable: "Compute billing unavailable",
  cdn_service_id_missing: "Front CDN service ID is not configured",
  attached_scorer_discovery_unavailable: "Attached session scorer discovery unavailable",
  invalid_range: "Selected time range is invalid",
}

export function formatUsageReason(reason?: string | null): string | null {
  if (typeof reason !== 'string') return null
  const trimmed = reason.trim()
  if (!trimmed) return null
  const label = REASON_LABELS[trimmed]
  return label ? `${label} (${trimmed})` : `${trimmed.replaceAll('_', ' ')} (${trimmed})`
}

type AvailabilityLike = {
  status?: 'ok' | 'partial' | 'unavailable'
  complete?: boolean
  reason?: string | null
} | null | undefined

function isAvailabilityComplete(
  availability: AvailabilityLike,
  legacyComplete: boolean | undefined,
): boolean {
  if (availability) return availability.status === 'ok' && availability.complete !== false
  return legacyComplete !== false
}

function resolveAvailabilityReason(
  availability: AvailabilityLike,
  legacyReason?: string | null,
  legacyUnavailableReason?: string | null,
): string | null {
  return availability?.reason ?? legacyReason ?? legacyUnavailableReason ?? null
}

function StatusNotice({ message, centered = false }: { message: string; centered?: boolean }) {
  return centered ? (
    <div
      role="status"
      className="flex h-full items-center justify-center p-4 text-center text-xs text-amber-700 dark:text-amber-500"
    >
      <div className="max-w-sm rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2">
        {message}
      </div>
    </div>
  ) : (
    <div
      role="status"
      className="mb-1 rounded-md border border-amber-500/30 bg-amber-500/10 px-2.5 py-1 text-[11px] leading-tight text-amber-700 dark:text-amber-500"
    >
      {message}
    </div>
  )
}

export const FosOperationsHelp = ({ note }: { note?: string }) => (
  <div className="space-y-4">
    <p>Fastly Object Storage (FOS) bills operations in two classes:</p>
    <ul className="space-y-3 list-none pl-0">
      <li className="flex gap-3">
        <Zap className="h-5 w-5 shrink-0 text-blue-500 mt-0.5" />
        <span>
          <strong>Class A Operations:</strong> Includes state-changing operations like uploads
          (writes), list bucket requests, and deletes. Fastly&apos;s edge writes your raw logs
          here, and the backend lists the bucket to find them.
        </span>
      </li>
      <li className="flex gap-3">
        <Database className="h-5 w-5 shrink-0 text-green-500 mt-0.5" />
        <span>
          <strong>Class B Operations:</strong> Includes reads (downloads) and metadata checks. The
          backend downloads the raw log files to process them into Parquet format.
        </span>
      </li>
    </ul>
    {note && <div className="mt-4 p-3 bg-muted/50 border rounded-md text-xs">{note}</div>}
  </div>
)

/** Choose enough decimal places on the Estimated Cost y-axis so small ranges don't repeat `$0.00`. */
export function costAxisTickFormat(maxCost: number): string {
  if (!Number.isFinite(maxCost) || maxCost <= 0 || maxCost >= 0.05) return '.2f'
  if (maxCost >= 0.005) return '.3f'
  if (maxCost >= 0.0005) return '.4f'
  return '.5f'
}

/** Merge FOS operation counts and CDN egress bytes into canonical UTC cost buckets. */
export function buildEstimatedCostSeries({
  effectiveInterval,
  opsIncomplete,
  opsDates,
  opsClassA,
  opsClassB,
  rateA,
  rateB,
  bwTimes,
  bwBytes,
  rateEgress,
  coveredDays,
}: {
  effectiveInterval: ChartInterval
  opsIncomplete: boolean
  opsDates: readonly string[]
  opsClassA: readonly (number | null | undefined)[]
  opsClassB: readonly (number | null | undefined)[]
  rateA: number
  rateB: number
  bwTimes: readonly string[]
  bwBytes: readonly (number | null | undefined)[]
  rateEgress: number
  coveredDays: number
}): {
  costDates: string[]
  costOpsY: number[]
  costEgressY: number[]
  costTickFormat: string
} {
  const isDailyInterval = effectiveInterval === '1 day'
  const canonicalBucket = (raw: string): { key: string; sortMs: number } => {
    const trimmed = raw.trim()
    const iso = /^\d{4}-\d{2}-\d{2}$/.test(trimmed)
      ? `${trimmed}T00:00:00Z`
      : /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?$/.test(trimmed)
        ? `${trimmed}Z`
        : trimmed
    const ms = Date.parse(iso)
    if (!Number.isFinite(ms)) return { key: trimmed, sortMs: Number.POSITIVE_INFINITY }
    const utc = new Date(ms).toISOString()
    const key = isDailyInterval ? utc.slice(0, 10) : `${utc.slice(0, 13)}:00`
    return { key, sortMs: ms }
  }

  const costBucketMap = new Map<string, { sortMs: number; opsUsd: number; egressUsd: number }>()
  if (!opsIncomplete) {
    opsDates.forEach((raw: string, i: number) => {
      const { key, sortMs } = canonicalBucket(raw)
      const entry = costBucketMap.get(key) ?? { sortMs, opsUsd: 0, egressUsd: 0 }
      entry.opsUsd += ((opsClassA[i] ?? 0) / 1000) * rateA + ((opsClassB[i] ?? 0) / 1000) * rateB
      costBucketMap.set(key, entry)
    })
  }
  // Apply the allowance once for the selected period, not once per chart bucket.
  const totalBytes = bwBytes.reduce<number>((sum, bytes) => sum + (bytes ?? 0), 0)
  const periodEgress = pricePeriodEgress(totalBytes / 1e9, coveredDays, rateEgress)
  bwTimes.forEach((raw: string, i: number) => {
    const { key, sortMs } = canonicalBucket(raw)
    const entry = costBucketMap.get(key) ?? { sortMs, opsUsd: 0, egressUsd: 0 }
    if (totalBytes > 0 && periodEgress != null) entry.egressUsd += periodEgress * ((bwBytes[i] ?? 0) / totalBytes)
    costBucketMap.set(key, entry)
  })
  const costEntries = Array.from(costBucketMap.entries()).sort((a, b) =>
    a[1].sortMs !== b[1].sortMs ? a[1].sortMs - b[1].sortMs : a[0].localeCompare(b[0]),
  )
  const costDates = costEntries.map(([key]) => key)
  const costOpsY = costEntries.map(([, entry]) => (opsIncomplete ? 0 : entry.opsUsd))
  const costEgressY = costEntries.map(([, entry]) => entry.egressUsd)
  const maxStackedCost = costEntries.reduce(
    (max: number, [, entry], i: number) => Math.max(max, (costOpsY[i] ?? 0) + entry.egressUsd),
    0,
  )
  const costTickFormat = costAxisTickFormat(maxStackedCost)
  return { costDates, costOpsY, costEgressY, costTickFormat }
}

export function UsageChartsGrid({
  ops,
  loadingOps,
  fetchingOps,
  errorOps,
  bw,
  loadingBw,
  fetchingBw,
  errorBw,
  logActivity,
  loadingActivity,
  fetchingActivity,
  errorActivity,
  rumBreakdown,
  loadingRumBreakdown,
  fetchingRumBreakdown,
  errorRumBreakdown,
  rumCardRef,
  rumVisible = true,
  onRumVisible,
  isRumEnabled,
  isFetchingAny,
  isLoadingInitial,
  isDark,
  coveredDays = 1,
  rateA,
  rateB,
  rateEgress,
  effectiveInterval,
  setChartInterval,
  showCompute = false,
  compute,
  loadingCompute = false,
  fetchingCompute = false,
  errorCompute = null,
}: {
  ops: OperationsUsageData | undefined
  loadingOps: boolean
  fetchingOps: boolean
  errorOps: unknown
  bw: BandwidthUsageData | undefined
  loadingBw: boolean
  fetchingBw: boolean
  errorBw: unknown
  logActivity: LogActivityData | undefined
  loadingActivity: boolean
  fetchingActivity: boolean
  errorActivity: unknown
  rumBreakdown: RumBreakdownData | undefined
  loadingRumBreakdown: boolean
  fetchingRumBreakdown: boolean
  errorRumBreakdown: unknown
  rumCardRef?: React.RefObject<HTMLDivElement | null>
  rumVisible?: boolean
  onRumVisible?: () => void
  isRumEnabled: boolean
  isFetchingAny: boolean
  isLoadingInitial: boolean
  isDark: boolean
  coveredDays?: number
  rateA: number
  rateB: number
  rateEgress: number
  effectiveInterval: ChartInterval
  setChartInterval: (interval: ChartInterval) => void
  /** Show Compute Requests and Compute vCPU charts when Compute metrics apply. */
  showCompute?: boolean
  compute?: ComputeUsageResponse
  loadingCompute?: boolean
  fetchingCompute?: boolean
  errorCompute?: unknown
}) {
  const internalRumCardRef = useRef<HTMLDivElement>(null)
  const resolvedRumCardRef = rumCardRef ?? internalRumCardRef
  const observedRumVisible = useInViewOnce(resolvedRumCardRef, { rootMargin: '100px' })
  useEffect(() => {
    if (observedRumVisible) onRumVisible?.()
  }, [observedRumVisible, onRumVisible])
  const effectiveRumVisible = rumVisible || observedRumVisible

  // Avoid offering finer intervals than the historical data in these charts.
  const hourlyDailyIntervalButtons = (
    <ButtonGroup>
      {[
        { label: '1h', value: '1 hour' as const },
        { label: '1d', value: '1 day' as const },
      ].map((i) => {
        const isActive = effectiveInterval === i.value
        return (
          <Button
            key={i.value}
            variant={isActive ? 'default' : 'ghost'}
            size="sm"
            onClick={() => React.startTransition(() => setChartInterval(i.value))}
            className={cn(
              'h-9 text-xs px-2 shadow-none transition-colors sm:h-7 sm:text-[11px]',
              isActive
                ? 'bg-primary text-primary-foreground hover:bg-primary/90'
                : 'hover:text-primary hover:bg-muted',
            )}
          >
            {i.label}
          </Button>
        )
      })}
    </ButtonGroup>
  )

  const accent = isDark ? '#60a5fa' : CHART_COLORS.info
  const accentB = isDark ? '#34d399' : CHART_COLORS.success
  const gridColor = isDark ? '#27272a' : '#e4e4e7'

  const baseLayout = useMemo(
    () => ({
      legend: {
        orientation: 'h' as const,
        x: 0,
        y: -0.18,
        yanchor: 'top' as const,
        xanchor: 'left' as const,
      },
      margin: { b: 55 },
    }),
    [],
  )

  const opsDates = useMemo(() => ops?.data?.map((d) => d.date) ?? [], [ops?.data])
  const opsClassA = useMemo(() => ops?.data?.map((d) => d.class_a) ?? [], [ops?.data])
  const opsClassB = useMemo(() => ops?.data?.map((d) => d.class_b) ?? [], [ops?.data])
  const kvClassA = useMemo(
    () => ops?.data?.map((d) => ((d as Record<string, unknown>).kv_class_a as number | null | undefined) ?? null) ?? [],
    [ops?.data],
  )
  const kvClassB = useMemo(
    () => ops?.data?.map((d) => ((d as Record<string, unknown>).kv_class_b as number | null | undefined) ?? null) ?? [],
    [ops?.data],
  )
  const hasKvOps = useMemo(
    () => kvClassA.some((v) => v != null && v > 0) || kvClassB.some((v) => v != null && v > 0),
    [kvClassA, kvClassB],
  )

  const opsData = useMemo(
    () => [
      {
        type: 'bar',
        name: 'FOS Class A',
        x: opsDates,
        y: opsClassA,
        marker: { color: accent },
        hovertemplate: 'FOS Class A: %{y:,}<extra></extra>',
      },
      {
        type: 'bar',
        name: 'FOS Class B',
        x: opsDates,
        y: opsClassB,
        marker: { color: accentB },
        hovertemplate: 'FOS Class B: %{y:,}<extra></extra>',
      },
      ...(hasKvOps
        ? [
            {
              type: 'bar',
              name: 'KV Class A',
              x: opsDates,
              y: kvClassA,
              marker: { color: CHART_COLORS.warning },
              hovertemplate: 'KV Class A: %{y:,}<extra></extra>',
            },
            {
              type: 'bar',
              name: 'KV Class B',
              x: opsDates,
              y: kvClassB,
              marker: { color: '#a855f7' },
              hovertemplate: 'KV Class B: %{y:,}<extra></extra>',
            },
          ]
        : []),
    ],
    [opsDates, opsClassA, opsClassB, kvClassA, kvClassB, hasKvOps, accent, accentB],
  )
  const opsLayout = useMemo(() => ({ ...baseLayout, barmode: 'stack' as const }), [baseLayout])

  const bwTimes = useMemo(() => bw?.data?.map((p) => p.time) ?? [], [bw?.data])
  const bwBytes = useMemo(() => bw?.data?.map((p) => p.bandwidth_bytes ?? null) ?? [], [bw?.data])
  const maxBw = bwBytes.reduce<number>((max, v) => (v != null && v > max ? v : max), 0)

  let bwDiv = 1
  let bwUnit = 'B'
  if (maxBw >= 1e9) {
    bwDiv = 1e9
    bwUnit = 'GB'
  } else if (maxBw >= 1e6) {
    bwDiv = 1e6
    bwUnit = 'MB'
  } else if (maxBw >= 1e3) {
    bwDiv = 1e3
    bwUnit = 'KB'
  }

  const bwY = bwBytes.map((b) => (b != null ? b / bwDiv : null))

  const bwData = useMemo(
    () => [
      {
        type: 'bar',
        name: `Bandwidth (${bwUnit})`,
        x: bwTimes,
        y: bwY,
        marker: { color: '#8b5cf6', opacity: 0.8 },
        hovertemplate: `CDN: %{y:.2f} ${bwUnit}<extra></extra>`,
      },
    ],
    [bwUnit, bwTimes, bwY],
  )
  const bwLayout = useMemo(
    () => ({
      ...baseLayout,
      showlegend: true,
      yaxis: {
        title: bwUnit,
        gridcolor: gridColor,
        zerolinecolor: gridColor,
        showspikes: false,
      },
    }),
    [baseLayout, bwUnit, gridColor],
  )

  const logProcData = useMemo<PlotlyTrace[]>(() => {
    const genTimes = logActivity?.data?.map((p) => p.time) ?? []
    const ingestCounts = logActivity?.data?.map((p) => p.row_count) ?? []
    const emitted = logActivity?.data?.map((p) => p.fastly_log_records ?? null) ?? []

    const traces: PlotlyTrace[] = [
      {
        type: 'bar',
        name: 'Log Lines Ingested',
        x: genTimes,
        y: ingestCounts,
        marker: { color: accent },
        hovertemplate: 'Ingested: %{y:,}<extra></extra>',
      },
    ]
    if (emitted.some((v) => v != null)) {
      traces.push({
        type: 'scatter',
        mode: 'lines+markers',
        name: 'Fastly Log Records',
        x: genTimes,
        y: emitted,
        line: { color: CHART_COLORS.warning, width: 2 },
        marker: { color: CHART_COLORS.warning, size: 6 },
        hovertemplate: 'Emitted: %{y:,}<extra></extra>',
      })
    }
    return traces
  }, [logActivity?.data, accent])

  const opsComplete = ops != null && isAvailabilityComplete(ops.availability, ops.complete)
  const opsIncomplete = !opsComplete
  const opsReasonText =
    !loadingOps && !errorOps && ops && !opsComplete
      ? formatUsageReason(resolveAvailabilityReason(ops.availability, ops.reason, ops.unavailable_reason)) ??
        (ops.note || 'Local Object Storage operation telemetry is unavailable for this period')
      : null
  const bwComplete = bw != null && isAvailabilityComplete(bw.availability, bw.complete)
  const bwIncomplete = !bwComplete || !Number.isFinite(coveredDays) || coveredDays <= 0
  const bwNotice =
    !loadingBw && !errorBw && bw && !bwComplete
      ? formatUsageReason(resolveAvailabilityReason(bw.availability, bw.reason, bw.unavailable_reason)) ??
        'CDN bandwidth telemetry is incomplete for this range.'
      : null
  const costPartialNotes = [
    ...(opsReasonText ? [`FOS operations omitted: ${opsReasonText}`] : []),
    ...(bwNotice ? [`CDN egress omitted: ${bwNotice}`] : []),
  ]
  const activityComplete =
    logActivity != null && isAvailabilityComplete(logActivity.availability, logActivity.complete)
  const activityMissingSeries = logActivity
    ? [
        ...(logActivity.total_api_requests == null ? ['API requests'] : []),
        ...(logActivity.total_fastly_log_records == null ? ['Fastly log records'] : []),
      ]
    : []
  const activityReasonText =
    !loadingActivity && !errorActivity && logActivity
      ? formatUsageReason(
          resolveAvailabilityReason(logActivity.availability, logActivity.reason, logActivity.unavailable_reason),
        ) ??
        (!activityComplete
          ? 'Log activity telemetry is incomplete for this range.'
          : activityMissingSeries.length > 0 && (logActivity.data?.length ?? 0) > 0
            ? `Overlay unavailable: ${activityMissingSeries.join(', ')}.`
            : null)
      : null
  const activityUnavailableCentered =
    !loadingActivity && !errorActivity && logActivity != null && !activityComplete && !(logActivity.data?.length)
  const { costDates, costOpsY, costEgressY, costTickFormat } = buildEstimatedCostSeries({
    effectiveInterval,
    opsIncomplete,
    opsDates,
    opsClassA,
    opsClassB,
    rateA,
    rateB,
    bwTimes: bwIncomplete ? [] : bwTimes,
    bwBytes: bwIncomplete ? [] : bwBytes,
    rateEgress,
    coveredDays,
  })

  const costChartData = useMemo(
    () => [
      {
        type: 'bar',
        name: 'Operations',
        x: costDates,
        y: costOpsY,
        marker: { color: accent },
        hovertemplate: `$%{y:${costTickFormat}}<extra></extra>`,
      },
      {
        type: 'bar',
        name: 'CDN Egress',
        x: costDates,
        y: costEgressY,
        marker: { color: CHART_COLORS.warning },
        hovertemplate: `$%{y:${costTickFormat}}<extra></extra>`,
      },
    ].filter((trace) => trace.name === 'Operations' ? !opsIncomplete : !bwIncomplete),
    [costDates, costOpsY, costEgressY, accent, costTickFormat, opsIncomplete, bwIncomplete],
  )
  const costLayout = useMemo(
    () => ({
      ...baseLayout,
      barmode: 'stack' as const,
      yaxis: {
        tickprefix: '$',
        tickformat: costTickFormat,
        rangemode: 'tozero' as const,
        gridcolor: gridColor,
        zerolinecolor: gridColor,
        showspikes: false,
      },
    }),
    [baseLayout, gridColor, costTickFormat],
  )

  const computePoints = useMemo(() => {
    if (compute?.source !== 'fastly' && compute?.source !== 'logged') return []
    return effectiveInterval === '1 day' ? rollupComputeByDay(compute.data) : compute.data
  }, [compute, effectiveInterval])
  // Logged scorer counts carry requests only; vCPU isn't logged, so its chart stays empty.
  const computeVcpuPoints = useMemo(
    () => (compute?.source === 'logged' ? [] : computePoints),
    [compute?.source, computePoints],
  )
  // High-Scale's only Compute is its session-scoring service, reported in the app_* fields.
  const scorerCompute = compute != null && compute.source !== 'not_applicable' && compute.scope === 'scorer'
  // Cloud's session scorer is a third Compute service beside app and worker.
  const cloudScorerSeries = !scorerCompute && computePoints.some((p) => p.scorer_requests != null)
  const scorerColor = CHART_COLORS.warning
  const computeAvailability = (compute as { availability?: AvailabilityLike } | undefined)?.availability
  const computeUnavailableText =
    compute?.source === 'unavailable' || computeAvailability?.status === 'unavailable'
      ? formatUsageReason(
          resolveAvailabilityReason(
            computeAvailability,
            compute?.source === 'unavailable' ? compute.reason : null,
          ),
        ) ?? 'Fastly Platform Metrics unavailable'
      : null
  const scorerUnavailableText =
    compute?.source === 'fastly'
      ? formatUsageReason((compute as { scorer_unavailable?: string | null }).scorer_unavailable)
      : null
  const computePartialText =
    compute?.source === 'fastly' && !scorerUnavailableText && computeAvailability?.status === 'partial'
      ? formatUsageReason(computeAvailability.reason)
      : null
  const rumAvailability = rumBreakdown?.availability
  const rumReasonText =
    !loadingRumBreakdown && !errorRumBreakdown && rumAvailability && rumAvailability.status !== 'ok'
      ? formatUsageReason(rumAvailability.reason) ?? 'RUM breakdown telemetry is incomplete for this range.'
      : null
  const rumUnavailableCentered =
    !loadingRumBreakdown &&
    !errorRumBreakdown &&
    rumAvailability?.status === 'unavailable' &&
    !(rumBreakdown?.data?.length)
  const computeDescription =
    compute?.source === 'unavailable'
      ? computeUnavailableText!
      : compute?.source === 'logged'
        ? 'Logged scorer preflights, one Compute request each; Fastly stats were unavailable, so vCPU is not shown'
        : scorerCompute
          ? 'Fastly Platform Metrics, session-scoring Compute service; the latest hour can still be filling in'
          : cloudScorerSeries
            ? 'Fastly Platform Metrics, app, worker and session-scoring services; the latest hour can still be filling in'
            : 'Fastly Platform Metrics, app and worker services; the latest hour can still be filling in'
  const computeRequestsData = useMemo<PlotlyTrace[]>(() => {
    const x = computePoints.map((p) => p.time)
    if (scorerCompute) {
      return [
        {
          type: 'bar',
          name: 'Session scorer',
          x,
          y: computePoints.map((p) => p.app_requests),
          marker: { color: accent },
          hovertemplate: 'Session scorer: %{y:,}<extra></extra>',
        },
      ]
    }
    return [
      {
        type: 'bar',
        name: 'App service',
        x,
        y: computePoints.map((p) => p.app_requests),
        marker: { color: accent },
        hovertemplate: 'App service: %{y:,}<extra></extra>',
      },
      {
        type: 'bar',
        name: 'Worker service',
        x,
        y: computePoints.map((p) => p.worker_requests),
        marker: { color: accentB },
        hovertemplate: 'Worker service: %{y:,}<extra></extra>',
      },
      ...(cloudScorerSeries
        ? [{
            type: 'bar' as const,
            name: 'Session scorer',
            x,
            y: computePoints.map((p) => p.scorer_requests ?? null),
            marker: { color: scorerColor },
            hovertemplate: 'Session scorer: %{y:,}<extra></extra>',
          }]
        : []),
    ]
  }, [computePoints, accent, accentB, scorerCompute, cloudScorerSeries, scorerColor])
  const computeVcpuData = useMemo<PlotlyTrace[]>(() => {
    const x = computeVcpuPoints.map((p) => p.time)
    if (scorerCompute) {
      return [
        {
          type: 'bar',
          name: 'Session scorer',
          x,
          y: computeVcpuPoints.map((p) => p.app_vcpu_ms / 1000),
          marker: { color: accent },
          hovertemplate: 'Session scorer: %{y:,.2f} s<extra></extra>',
        },
      ]
    }
    return [
      {
        type: 'bar',
        name: 'App service',
        x,
        y: computeVcpuPoints.map((p) => p.app_vcpu_ms / 1000),
        marker: { color: accent },
        hovertemplate: 'App service: %{y:,.2f} s<extra></extra>',
      },
      {
        type: 'bar',
        name: 'Worker service',
        x,
        y: computeVcpuPoints.map((p) => p.worker_vcpu_ms / 1000),
        marker: { color: accentB },
        hovertemplate: 'Worker service: %{y:,.2f} s<extra></extra>',
      },
      ...(cloudScorerSeries
        ? [{
            type: 'bar' as const,
            name: 'Session scorer',
            x,
            y: computeVcpuPoints.map((p) => (p.scorer_vcpu_ms != null ? p.scorer_vcpu_ms / 1000 : null)),
            marker: { color: scorerColor },
            hovertemplate: 'Session scorer: %{y:,.2f} s<extra></extra>',
          }]
        : []),
    ]
  }, [computeVcpuPoints, accent, accentB, scorerCompute, cloudScorerSeries, scorerColor])
  const computeVcpuLayout = useMemo(
    () => ({
      ...baseLayout,
      barmode: 'stack' as const,
      yaxis: { title: 'vCPU s', gridcolor: gridColor, zerolinecolor: gridColor, showspikes: false },
    }),
    [baseLayout, gridColor],
  )

  const effectiveShowCompute = Boolean(showCompute || (compute != null && compute.source !== 'not_applicable'))

  const gridHeightClass =
    effectiveShowCompute && isRumEnabled
      ? 'min-h-[1512px] [contain-intrinsic-size:1512px]'
      : effectiveShowCompute || isRumEnabled
        ? 'min-h-[1128px] [contain-intrinsic-size:1128px]'
        : 'min-h-[744px] [contain-intrinsic-size:744px]'

  return (
    <div
      className={cn(
        'grid grid-cols-1 lg:grid-cols-2 gap-6 transition-opacity duration-100 [content-visibility:auto]',
        gridHeightClass,
        isFetchingAny && !isLoadingInitial && 'opacity-40 pointer-events-none',
      )}
    >
      <AnalyticsCard
        title={hasKvOps ? 'FOS & KV Store Operations' : 'FOS Operations'}
        description={
          ops && opsIncomplete
            ? ops.note || 'Local Object Storage operation telemetry is unavailable for this period'
            : ops?.source === 'fastly'
              ? `Fallback: account-wide Class A and Class B operations from Fastly Platform Metrics${hasKvOps ? '; KV Store operations' : ''}`
              : `Service-local Class A and Class B Object Storage operations${hasKvOps ? '; KV Store operations' : ''}`
        }
        headerAction={hourlyDailyIntervalButtons}
        isLoading={loadingOps}
        isFetching={fetchingOps}
        error={errorOps as AnalyticsCardError | null}
        isEmpty={opsDates.length === 0 && !opsReasonText}
        className="h-[360px]"
        contentClassName="p-2"
        helpContent={<FosOperationsHelp note={ops?.note} />}
      >
        {opsDates.length === 0 && opsReasonText ? (
          <StatusNotice centered message={`FOS operations unavailable — ${opsReasonText}`} />
        ) : (
          <div className="flex h-full flex-col">
            {opsReasonText && <StatusNotice message={`Partial FOS operations — ${opsReasonText}`} />}
            <div className="min-h-0 flex-1">
              <PlotlyChart data={opsData} layout={opsLayout} height="100%" />
            </div>
          </div>
        )}
      </AnalyticsCard>

      <AnalyticsCard
        title="CDN Bandwidth"
        description="Egress bandwidth delivered by the CDN service fronting FOS"
        headerAction={hourlyDailyIntervalButtons}
        isLoading={loadingBw}
        isFetching={fetchingBw}
        error={errorBw as AnalyticsCardError | null}
        isEmpty={bwTimes.length === 0 && !bwNotice}
        className="h-[360px]"
        contentClassName="p-2"
        helpContent={<CdnBandwidthHelp />}
      >
        {bwTimes.length === 0 && bwNotice ? (
          <StatusNotice centered message={`CDN bandwidth unavailable — ${bwNotice}`} />
        ) : (
          <div className="flex h-full flex-col">
            {bwNotice && <StatusNotice message={`Partial CDN bandwidth — ${bwNotice}`} />}
            <div className="min-h-0 flex-1">
              <PlotlyChart data={bwData} layout={bwLayout} height="100%" />
            </div>
          </div>
        )}
      </AnalyticsCard>

      <AnalyticsCard
        title="Estimated Cost"
        description="Measured storage operations and front CDN egress, with the period allowance shared across buckets"
        headerAction={hourlyDailyIntervalButtons}
        isLoading={loadingOps || loadingBw}
        isFetching={fetchingOps || fetchingBw}
        error={(errorOps ?? errorBw) as AnalyticsCardError | null}
        isEmpty={costDates.length === 0 && costPartialNotes.length === 0}
        className="h-[360px]"
        contentClassName="p-2"
        helpContent={<EstimatedCostChartHelp />}
      >
        {costDates.length === 0 && costPartialNotes.length > 0 ? (
          <StatusNotice centered message={costPartialNotes.join(' · ')} />
        ) : (
          <div className="flex h-full flex-col">
            {costPartialNotes.length > 0 && <StatusNotice message={costPartialNotes.join(' · ')} />}
            <div className="min-h-0 flex-1">
              <PlotlyChart data={costChartData} layout={costLayout} height="100%" />
            </div>
          </div>
        )}
      </AnalyticsCard>

      <AnalyticsCard
        title="Log Activity (Processed)"
        description="Log rows ingested and processed, with Fastly log records when available"
        headerAction={hourlyDailyIntervalButtons}
        isLoading={loadingActivity}
        isFetching={fetchingActivity}
        error={errorActivity as AnalyticsCardError | null}
        isEmpty={(!logActivity?.data || logActivity.data.length === 0) && !activityUnavailableCentered}
        className="h-[360px]"
        contentClassName="p-2"
        helpContent={<LogActivityHelp />}
      >
        {activityUnavailableCentered && activityReasonText ? (
          <StatusNotice centered message={`Log activity unavailable — ${activityReasonText}`} />
        ) : (
          <div className="flex h-full flex-col">
            {activityReasonText && <StatusNotice message={activityReasonText} />}
            <div className="min-h-0 flex-1">
              <PlotlyChart data={logProcData} layout={baseLayout} height="100%" />
            </div>
          </div>
        )}
      </AnalyticsCard>

      {effectiveShowCompute && (
        <>
          <AnalyticsCard
            title="Compute Requests"
            description={computeDescription}
            headerAction={hourlyDailyIntervalButtons}
            isLoading={loadingCompute}
            isFetching={fetchingCompute}
            error={errorCompute as AnalyticsCardError | null}
            isEmpty={computePoints.length === 0 && !computeUnavailableText}
            className="h-[360px]"
            contentClassName="p-2"
            helpContent={<ComputeRequestsHelp scorer={scorerCompute} />}
          >
            {computePoints.length === 0 && computeUnavailableText ? (
              <StatusNotice centered message={`Compute metrics unavailable — ${computeUnavailableText}`} />
            ) : (
              <div className="flex h-full flex-col">
                {scorerUnavailableText ? (
                  <StatusNotice message={`Session scorer unavailable — ${scorerUnavailableText}`} />
                ) : computePartialText ? (
                  <StatusNotice message={`Partial Compute metrics — ${computePartialText}`} />
                ) : null}
                <div className="min-h-0 flex-1">
                  <PlotlyChart data={computeRequestsData} layout={opsLayout} height="100%" />
                </div>
              </div>
            )}
          </AnalyticsCard>

          <AnalyticsCard
            title="Compute vCPU"
            description={computeDescription}
            headerAction={hourlyDailyIntervalButtons}
            isLoading={loadingCompute}
            isFetching={fetchingCompute}
            error={errorCompute as AnalyticsCardError | null}
            isEmpty={computeVcpuPoints.length === 0 && !computeUnavailableText && compute?.source !== 'logged'}
            className="h-[360px]"
            contentClassName="p-2"
            helpContent={<ComputeVcpuHelp scorer={scorerCompute} />}
          >
            {computeVcpuPoints.length === 0 && computeUnavailableText ? (
              <StatusNotice centered message={`Compute vCPU unavailable — ${computeUnavailableText}`} />
            ) : computeVcpuPoints.length === 0 && compute?.source === 'logged' ? (
              <StatusNotice centered message="Compute vCPU is not logged; Fastly stats were unavailable." />
            ) : (
              <div className="flex h-full flex-col">
                {scorerUnavailableText ? (
                  <StatusNotice message={`Session scorer unavailable — ${scorerUnavailableText}`} />
                ) : computePartialText ? (
                  <StatusNotice message={`Partial Compute metrics — ${computePartialText}`} />
                ) : null}
                <div className="min-h-0 flex-1">
                  <PlotlyChart data={computeVcpuData} layout={computeVcpuLayout} height="100%" />
                </div>
              </div>
            )}
          </AnalyticsCard>
        </>
      )}
      {isRumEnabled && (
        <div ref={resolvedRumCardRef} className={!effectiveRumVisible ? 'min-h-[360px]' : undefined}>
          {Boolean(rumBreakdown || loadingRumBreakdown || errorRumBreakdown) && (
            <AnalyticsCard
              title="Real User Monitoring (RUM) Operations"
              description="RUM beacon volume and estimated FOS Class A operation cost"
              isLoading={loadingRumBreakdown}
              isFetching={fetchingRumBreakdown}
              error={errorRumBreakdown as AnalyticsCardError | null}
              isEmpty={(!rumBreakdown?.data || rumBreakdown.data.length === 0) && !rumUnavailableCentered}
              className="min-h-[360px]"
              helpContent={<RumOperationsHelp />}
            >
          {rumUnavailableCentered && rumReasonText ? (
            <StatusNotice centered message={`RUM breakdown unavailable — ${rumReasonText}`} />
          ) : (
          <div className="space-y-4 p-4">
            {rumReasonText && (
              <StatusNotice message={`Partial RUM breakdown — ${rumReasonText}`} />
            )}
            {!rumBreakdown ? null : rumBreakdown.total_beacons === 0 ? (
              <div className="text-center py-8 text-muted-foreground">
                <p className="text-sm mb-2">No RUM beacons collected yet</p>
                <p className="text-xs">
                  Once users visit your site with the RUM script installed, beacons will appear here
                </p>
                <div className="mt-4 p-3 bg-blue-50 dark:bg-blue-950 rounded text-xs text-blue-900 dark:text-blue-100">
                  Cost: ${rumBreakdown.class_a_rate_per_1k?.toFixed(3)} per 1,000 Class A operations
                </div>
              </div>
            ) : (
              <div className="grid grid-cols-3 gap-4">
                <div>
                  <p className="text-xs text-muted-foreground">Total Beacons</p>
                  <p className="text-2xl font-bold">
                    {formatAbbreviatedCount(rumBreakdown.total_beacons)}
                  </p>
                  <p className="text-xs text-muted-foreground mt-1">
                    {formatCountMaybe(rumBreakdown.average_beacons_per_day, { maximumFractionDigits: 2 })} / day avg
                  </p>
                </div>
                <div>
                  <p className="text-xs text-muted-foreground">Class A Operations</p>
                  <p className="text-2xl font-bold">
                    {formatAbbreviatedCount(rumBreakdown.total_estimated_class_a)}
                  </p>
                  <p className="text-xs text-muted-foreground mt-1">
                    @${rumBreakdown.class_a_rate_per_1k?.toFixed(3)}/1k
                  </p>
                </div>
                <div>
                  <p className="text-xs text-muted-foreground">Estimated Cost</p>
                  <p className="text-2xl font-bold text-blue-600 dark:text-blue-400">
                    ${rumBreakdown.total_estimated_cost_usd?.toFixed(4)}
                  </p>
                  <p className="text-xs text-muted-foreground mt-1">This period</p>
                </div>
              </div>
            )}
            {rumBreakdown?.note && (
              <div className="p-3 bg-muted/50 border rounded text-xs text-muted-foreground">
                {rumBreakdown.note}
              </div>
            )}
          </div>
          )}
            </AnalyticsCard>
          )}
        </div>
      )}
    </div>
  )
}
