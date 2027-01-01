'use client'

import React, { useRef } from 'react'
import dynamic from 'next/dynamic'
import { useRouter } from 'next/navigation'
import { useQuery } from '@tanstack/react-query'
import { Activity as ActivityIcon } from 'lucide-react'
import { useTheme } from 'next-themes'
import { AnalyticsCard, useInViewOnce } from '@/components/AnalyticsCard'
import type { EstimateRates } from '@/lib/cloud-engine/usage/estimate'
import type { ComputeUsageResponse } from '@/lib/cloud-engine/usage/computeSeries'
import { DAY_MS, estimateWindow, LIST_RATES } from '@/lib/cloud-engine/usage/rates'
import type { MeasuredEstimate } from '@/lib/cloud-engine/usage/estimatePrefill'
import { ReportLayout } from '@/components/ReportLayout'
import { Skeleton, SkeletonGrid } from '@/components/ui/skeleton'
import { useCapabilities, useIsDataReady } from '@/hooks/useBootstrap'
import type { ReportConfiguration } from '@/hooks/useDashboardCards'
import { adminFetch, client, queryKeys, unwrapClient } from '@/lib/api'
import type { ChartInterval } from '@/lib/utils'
import type { components } from '@/types/api.generated'
import { useFilterStore, useServiceStore } from '@/stores/filterStore'
import type {
  BandwidthUsageData,
  LogActivityData,
  OperationsUsageData,
  RumBreakdownData,
} from './UsageChartsGrid'
import {
  BreakdownTable,
  UsageStatCards,
  type BreakdownRow,
  type StorageUsageData,
} from './UsageStatCards'
import { CostEstimatorHelp } from './UsageHelp'

const UsageChartsGrid = dynamic(
  () => import('./UsageChartsGrid').then((m) => m.UsageChartsGrid),
  {
    ssr: false,
    loading: () => (
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 h-full">
        <Skeleton className="h-[360px] w-full rounded-xl" />
        <Skeleton className="h-[360px] w-full rounded-xl" />
        <Skeleton className="h-[360px] w-full rounded-xl" />
        <Skeleton className="h-[360px] w-full rounded-xl" />
      </div>
    ),
  },
)

const CostCalculator = dynamic(
  () => import('@/components/CostCalculator/CostCalculator').then((m) => m.CostCalculator),
  {
    ssr: false,
    loading: () => (
      <div className="space-y-3 min-h-[580px]">
        <SkeletonGrid count={4} height="36px" className="rounded-md" />
      </div>
    ),
  },
)

const CloudCostCalculator = dynamic(
  () => import('@/components/CostCalculator/CloudCostCalculator').then((m) => m.CloudCostCalculator),
  {
    ssr: false,
    loading: () => (
      <div className="space-y-3 min-h-[920px]">
        <SkeletonGrid count={4} height="36px" className="rounded-md" />
      </div>
    ),
  },
)

export {
  BreakdownTable,
  UsageStatCards,
  type BreakdownRow,
  type StorageUsageData,
  type OperationsUsageData,
  type BandwidthUsageData,
  type LogActivityData,
  type RumBreakdownData,
}

export function UsagePage() {
  return (
    <ReportLayout
      title="System Usage"
      description="Measure Fastly Object Storage impact, Class A/B operations, CDN egress bandwidth, and log ingestion activity across your active service, and estimate monthly costs."
      icon={ActivityIcon}
      defaultInterval="1 day"
    >
      {(props) => <UsagePageContent {...props} />}
    </ReportLayout>
  )
}

function quantizeUsageTime(value: string | null, shouldQuantize: boolean): string | null {
  if (!value || !shouldQuantize) return value
  const ms = Date.parse(value)
  if (!Number.isFinite(ms) || ms % 60_000 === 0) return value
  return new Date(Math.floor(ms / 60_000) * 60_000).toISOString()
}

function computeQuery(serviceId: string | null, start: string | null, end: string | null) {
  const cacheTime = (time: string | null) => time?.replace(/\.000Z$/, 'Z') ?? null
  return {
    queryKey: queryKeys.usage.compute(serviceId, cacheTime(start), cacheTime(end)),
    queryFn: async ({ signal }: { signal: AbortSignal }): Promise<ComputeUsageResponse> => {
      const params = new URLSearchParams()
      if (start) params.set('start_time', start)
      if (end) params.set('end_time', end)
      const response = await adminFetch(`/api/usage/compute?${params}`, {
        signal,
        ...(serviceId && { headers: { 'x-service-id': serviceId } }),
      })
      if (!response.ok) throw new Error(`Compute usage failed (${response.status})`)
      return response.json()
    },
    staleTime: 60_000,
  }
}

export function UsagePageContent({
  startTime,
  endTime,
  activeServiceId,
  config,
  setChartInterval,
}: {
  startTime: string | null
  endTime: string | null
  activeServiceId: string | null
  config: ReportConfiguration
  setChartInterval: (interval: ChartInterval) => void
}) {
  const { theme } = useTheme()
  const isDark = theme === 'dark'
  const router = useRouter()
  const services = useServiceStore((s) => s.services)
  const shouldQuantizeWindow = useFilterStore((s) => s.relativeRange !== null || s.isAutoRange)
  const queryStartTime = quantizeUsageTime(startTime, shouldQuantizeWindow)
  const queryEndTime = quantizeUsageTime(endTime, shouldQuantizeWindow)
  const activeSvc = services.find((s) => s.id === activeServiceId)
  const isRumEnabled = activeSvc?.rum_enabled ?? false
  const isReady = useIsDataReady()
  const cloudMode = useCapabilities().edition === 'cloud'
  const serviceHeaders = activeServiceId ? { 'x-service-id': activeServiceId } : undefined
  const activityBy = config.effectiveInterval.split(' ')[1] || 'hour'
  const estimatorRef = useRef<HTMLDivElement>(null)
  const estimatorVisible = useInViewOnce(estimatorRef, { rootMargin: '100px' })
  const [rumVisible, setRumVisible] = React.useState(false)
  const handleRumVisible = React.useCallback(() => setRumVisible(true), [])

  // The Cost Estimator lives below the fold; defer /api/usage/prefill until it nears
  // the viewport so initial /usage loads avoid a second compute-billing call and a 7-day
  // cron_runs scan.
  const { data: prefillFull, isError: prefillFullFailed } = useQuery({
    queryKey: queryKeys.usage.prefillFull(activeServiceId),
    queryFn: async ({ signal }) => {
      return unwrapClient(client.GET('/api/usage/prefill', { signal, headers: serviceHeaders }))
    },
    enabled: isReady && estimatorVisible,
    staleTime: 5 * 60_000,
  })

  const {
    data: storage,
    isLoading: loadingStorage,
    isFetching: fetchingStorage,
    error: errorStorage,
  } = useQuery({
    queryKey: queryKeys.usage.storage(activeServiceId, queryStartTime, queryEndTime),
    queryFn: async ({ signal }) => {
      return unwrapClient(
        client.GET('/api/usage/current-storage', {
          signal,
          headers: serviceHeaders,
          params: {
            query: {
              start: queryStartTime ?? undefined,
              end: queryEndTime ?? undefined,
              include_intervals: false,
            },
          },
        }),
      )
    },
    enabled: isReady,
    staleTime: 60_000,
  })

  const {
    data: ops,
    isLoading: loadingOps,
    isFetching: fetchingOps,
    error: errorOps,
  } = useQuery({
    queryKey: queryKeys.usage.operations(activeServiceId, queryStartTime, queryEndTime, activityBy),
    queryFn: async ({ signal }) => {
      return unwrapClient(
        client.GET('/api/usage/operations', {
          signal,
          headers: serviceHeaders,
          params: {
            query: {
              start: queryStartTime ?? undefined,
              end: queryEndTime ?? undefined,
              by: activityBy,
            },
          },
        }),
      )
    },
    enabled: isReady,
    staleTime: 60_000,
  })

  const {
    data: bw,
    isLoading: loadingBw,
    isFetching: fetchingBw,
    error: errorBw,
  } = useQuery({
    queryKey: queryKeys.usage.bandwidth(activeServiceId, queryStartTime, queryEndTime, activityBy),
    queryFn: async ({ signal }) => {
      return unwrapClient(
        client.GET('/api/usage/bandwidth', {
          signal,
          headers: serviceHeaders,
          params: {
            query: {
              start: queryStartTime ?? undefined,
              end: queryEndTime ?? undefined,
              by: activityBy,
            },
          },
        }),
      )
    },
    enabled: isReady,
    staleTime: 60_000,
  })

  const {
    data: logActivity,
    isLoading: loadingActivity,
    isFetching: fetchingActivity,
    error: errorActivity,
  } = useQuery({
    queryKey: queryKeys.usage.logActivity(activeServiceId, queryStartTime, queryEndTime, activityBy),
    queryFn: async ({ signal }) => {
      return unwrapClient(
        client.GET('/api/usage/log-activity', {
          signal,
          headers: serviceHeaders,
          params: {
            query: {
              start: queryStartTime ?? undefined,
              end: queryEndTime ?? undefined,
              by: activityBy,
            },
          },
        }),
      )
    },
    enabled: isReady,
    staleTime: 60_000,
  })

  // RUM Operations sits at the bottom of the charts grid (below the fold); defer
  // /api/usage/rum-breakdown until it nears the viewport so initial Cloud /usage loads
  // avoid booting DuckDB-WASM and fetching raw RUM Parquet files.
  const {
    data: rumBreakdown,
    isLoading: loadingRumBreakdown,
    isFetching: fetchingRumBreakdown,
    error: errorRumBreakdown,
  } = useQuery({
    queryKey: queryKeys.usage.rumBreakdown(activeServiceId, queryStartTime, queryEndTime),
    queryFn: async ({ signal }) => {
      return unwrapClient(
        client.GET('/api/usage/rum-breakdown', {
          signal,
          headers: serviceHeaders,
          params: {
            query: { start: queryStartTime ?? undefined, end: queryEndTime ?? undefined, by: 'day' },
          },
        }),
      )
    },
    enabled: isReady && isRumEnabled && rumVisible,
    staleTime: 60_000,
  })

  // Stat cards need rates immediately, even when the estimator is offscreen.
  const {
    data: prefillRates,
    isError: prefillRatesFailed,
    error: errorPrefillRates,
  } = useQuery({
    queryKey: queryKeys.usage.prefillRates(activeServiceId),
    queryFn: async ({ signal }) => {
      return unwrapClient(client.GET('/api/usage/prefill/rates', { signal, headers: serviceHeaders }))
    },
    enabled: isReady,
    staleTime: 5 * 60_000,
  })

  const storageWithMeta = storage as StorageUsageData | undefined
  const opsWithMeta = ops as (typeof ops & {
    source?: string
    complete?: boolean
    provenance?: string[]
  }) | undefined
  const localStorageGbHours = storageWithMeta?.total_billed_gb_hours ?? null

  // One Platform Metrics read per range, shared by the cost card and both Compute charts.
  const {
    data: compute,
    isLoading: loadingCompute,
    isFetching: fetchingCompute,
    error: errorCompute,
  } = useQuery({
    ...computeQuery(activeServiceId, queryStartTime, queryEndTime),
    enabled: isReady,
  })

  type PrefillWire = components['schemas']['PrefillResponse'] & {
    cloud_measured?: Partial<MeasuredEstimate>
    inputs?: Partial<MeasuredEstimate['inputs']>
    units?: Partial<MeasuredEstimate['units']>
    measuredInputs?: MeasuredEstimate['measuredInputs']
    measuredUnits?: MeasuredEstimate['measuredUnits']
    rates?: Partial<Record<keyof EstimateRates, number | null>>
    window?: MeasuredEstimate['window']
    compaction?: MeasuredEstimate['compaction']
    serviceCompaction?: MeasuredEstimate['serviceCompaction']
    rumEnabled?: boolean
    scorerUnavailable?: string
    relay?: number
    usageLogging?: boolean
    fosRegion?: string
    staticFosUsage?: MeasuredEstimate['staticFosUsage']
    staticAssets?: MeasuredEstimate['staticAssets']
  }
  type PrefillRatesWire = components['schemas']['PrefillRatesResponse'] & {
    compute_request_rate_per_million?: number | null
    reason?: string | null
    unavailable_reason?: string | null
  }

  const prefill = prefillFull ?? prefillRates
  const prefillFullWire = prefillFull as PrefillWire | undefined
  const prefillRatesWire = prefillRates as PrefillRatesWire | undefined
  const prefillRatesReason = prefillRatesWire?.reason ?? prefillRatesWire?.unavailable_reason ?? null
  const resolveUsageComplete = (
    availability: components['schemas']['UsageAvailability'] | null | undefined,
    legacyComplete: boolean | undefined,
  ) => (availability ? availability.status === 'ok' && availability.complete : legacyComplete)
  const resolveUsageProvenance = (
    availability: components['schemas']['UsageAvailability'] | null | undefined,
    legacyProvenance: string[] | undefined,
  ) => (availability?.provenance?.length ? availability.provenance : legacyProvenance)
  const cloudPrefill: Partial<MeasuredEstimate> | undefined = prefillFullWire?.cloud_measured ?? (
    prefillFullWire?.inputs
      ? {
          inputs: prefillFullWire.inputs as MeasuredEstimate['inputs'],
          units: prefillFullWire.units as MeasuredEstimate['units'],
          measuredInputs: prefillFullWire.measuredInputs,
          measuredUnits: prefillFullWire.measuredUnits,
          rates: prefillFullWire.rates as MeasuredEstimate['rates'],
          window: prefillFullWire.window,
          compaction: prefillFullWire.compaction,
          serviceCompaction: prefillFullWire.serviceCompaction,
          rumEnabled: prefillFullWire.rumEnabled,
          scorerUnavailable: prefillFullWire.scorerUnavailable,
          relay: prefillFullWire.relay,
          usageLogging: prefillFullWire.usageLogging,
          fosRegion: prefillFullWire.fosRegion,
          staticFosUsage: prefillFullWire.staticFosUsage,
          staticAssets: prefillFullWire.staticAssets,
        }
      : undefined
  )
  const showCompute = Boolean(errorCompute || (compute && compute.source !== 'not_applicable'))
  const expectedShowCompute = Boolean(cloudMode || showCompute || loadingCompute)
  const chartsGridHeightClass =
    expectedShowCompute && isRumEnabled
      ? 'min-h-[1512px] [contain-intrinsic-size:1512px]'
      : expectedShowCompute || isRumEnabled
        ? 'min-h-[1128px] [contain-intrinsic-size:1128px]'
        : 'min-h-[744px] [contain-intrinsic-size:744px]'

  // Edition decides the estimator: High-Scale now also reports Compute (its session scorer), Compute
  // rates and null Cloud-only storage keys, so none of those can signal Cloud.
  const useCloudEstimator = Boolean(cloudMode || cloudPrefill)
  // Keep this range stable across chart changes. Cloud already reads it in /prefill.
  const estimateRange = React.useMemo(() => estimatorVisible && activeServiceId ? estimateWindow() : null,
    [estimatorVisible, activeServiceId])
  const scorerQuery = useQuery({
    ...computeQuery(activeServiceId, estimateRange && new Date(estimateRange.from).toISOString(),
      estimateRange && new Date(estimateRange.to).toISOString()),
    enabled: Boolean(isReady && estimateRange && !useCloudEstimator && showCompute),
    staleTime: 5 * 60_000,
  })
  const scorerUsage: ComputeUsageResponse | undefined = compute?.source === 'not_applicable' ? compute
    : !estimateRange ? undefined
    : scorerQuery.isError ? { source: 'unavailable', scope: 'scorer', reason: 'request_failed' }
    : scorerQuery.data
  const rateSettings = cloudPrefill?.rates ?? prefill
  const pendingEstimate =
    (!prefillFull && !prefillFullFailed) ||
    (!useCloudEstimator && !scorerUsage && (loadingCompute || scorerQuery.isLoading || !estimatorVisible))
  const loadingPrefill = !prefillRates && !prefillFull
  const estimatedBytesPerLine = prefillFullWire?.estimated_bytes_per_line ?? prefillRatesWire?.estimated_bytes_per_line ?? null

  const isFetchingAny =
    fetchingStorage || fetchingOps || fetchingBw || fetchingActivity || fetchingRumBreakdown
  const isLoadingInitial = loadingStorage || loadingOps || loadingBw || loadingActivity

  const totalClassA = ops?.total_class_a ?? null
  const totalClassB = ops?.total_class_b ?? null
  const sumOptionalOps = (key: 'kv_class_a' | 'kv_class_b'): number | null => {
    const rows = ops?.data
    if (!rows || rows.length === 0) return null
    let seen = false
    let sum = 0
    for (const row of rows) {
      const val = (row as Record<string, unknown>)[key]
      if (typeof val === 'number' && Number.isFinite(val)) {
        seen = true
        sum += val
      }
    }
    return seen ? sum : null
  }
  const totalKvClassA = sumOptionalOps('kv_class_a')
  const totalKvClassB = sumOptionalOps('kv_class_b')
  const totalBwGB = bw?.total_bytes != null ? bw.total_bytes / 1e9 : null
  const totalCdnRequests = bw?.total_requests ?? null
  const selectedMs = Date.parse(queryEndTime ?? '') - Date.parse(queryStartTime ?? '')
  const coveredDays = selectedMs > 0 ? selectedMs / DAY_MS
    : bw?.covered_from != null && bw.covered_to != null ? (bw.covered_to - bw.covered_from) / 86_400 : 1

  const rateA = rateSettings?.class_a_rate_per_1k ?? LIST_RATES.class_a_rate_per_1k
  const rateBPer10k = rateSettings?.class_b_rate_per_10k ?? LIST_RATES.class_b_rate_per_10k
  const rateB = rateBPer10k / 10
  const rateKvA = rateSettings?.kv_class_a_rate_per_million ?? LIST_RATES.kv_class_a_rate_per_million
  const rateKvB = rateSettings?.kv_class_b_rate_per_million ?? LIST_RATES.kv_class_b_rate_per_million
  const rateEgress = rateSettings?.cdn_egress_rate_per_gb ?? LIST_RATES.cdn_egress_rate_per_gb
  const rateCdnRequests = rateSettings?.cdn_request_rate_per_10k ?? LIST_RATES.cdn_request_rate_per_10k
  const rateStorage = rateSettings?.storage_rate_per_gb_month ?? LIST_RATES.storage_rate_per_gb_month

  const prefillNote =
    prefill && !loadingPrefill && (prefillFull || prefillFullFailed)
      ? prefillFull?.requests_per_day == null || (prefill.edge_only && prefillFull?.edge_requests_per_day == null)
        ? 'Traffic measurements are unavailable; reference traffic assumptions are shown. Service configuration and rates are pre-filled where available.'
        : 'Calculator pre-filled from your current service configuration.'
      : undefined

  return (
    <>
      {prefillRatesFailed ? (
        <div
          role="alert"
          className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive"
        >
          {`Configured billing rates unavailable — using default list rates${errorPrefillRates instanceof Error && errorPrefillRates.message ? ` (${errorPrefillRates.message})` : ''}.`}
        </div>
      ) : prefillRatesReason ? (
        <div
          role="status"
          className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-700 dark:text-amber-500"
        >
          {`Billing rates incomplete (${prefillRatesReason}) — using default list rates where missing.`}
        </div>
      ) : null}
      <UsageStatCards
        storage={storageWithMeta}
        loadingStorage={loadingStorage}
        errorStorage={errorStorage}
        loadingOps={loadingOps}
        errorOps={errorOps}
        loadingBw={loadingBw}
        errorBw={errorBw}
        isFetchingAny={isFetchingAny}
        isLoadingInitial={isLoadingInitial}
        totalClassA={totalClassA}
        totalClassB={totalClassB}
        totalKvClassA={totalKvClassA}
        totalKvClassB={totalKvClassB}
        totalBwGB={totalBwGB}
        totalCdnRequests={totalCdnRequests}
        coveredDays={coveredDays}
        bandwidthComplete={resolveUsageComplete(bw?.availability, bw?.complete === true) === true}
        rateA={rateA}
        rateB={rateB}
        rateBPer10k={rateBPer10k}
        rateKvA={rateKvA}
        rateKvB={rateKvB}
        rateEgress={rateEgress}
        rateCdnRequests={rateCdnRequests}
        rateStorage={rateStorage}
        activeServiceId={activeServiceId}
        onNavigateToAdmin={(href) => router.push(href)}
        compute={compute}
        loadingCompute={loadingCompute}
        errorCompute={errorCompute}
        localStorageGbHours={localStorageGbHours}
        storageBillingComplete={resolveUsageComplete(storageWithMeta?.availability, storageWithMeta?.storage_billing_complete)}
        storageBillingProvenance={resolveUsageProvenance(storageWithMeta?.availability, storageWithMeta?.storage_billing_provenance)}
        operationsSource={opsWithMeta?.source}
        operationsComplete={resolveUsageComplete(opsWithMeta?.availability, opsWithMeta?.complete)}
        operationsNote={opsWithMeta?.note}
        operationsProvenance={resolveUsageProvenance(opsWithMeta?.availability, opsWithMeta?.provenance)}
        highScale={!useCloudEstimator}
        scorerRates={prefill}
      />

      <div className={chartsGridHeightClass}>
        <UsageChartsGrid
          ops={ops}
          loadingOps={loadingOps}
          fetchingOps={fetchingOps}
          errorOps={errorOps}
          bw={bw}
          loadingBw={loadingBw}
          fetchingBw={fetchingBw}
          errorBw={errorBw}
          logActivity={logActivity}
          loadingActivity={loadingActivity}
          fetchingActivity={fetchingActivity}
          errorActivity={errorActivity}
          rumBreakdown={rumBreakdown}
          loadingRumBreakdown={loadingRumBreakdown}
          fetchingRumBreakdown={fetchingRumBreakdown}
          errorRumBreakdown={errorRumBreakdown}
          rumVisible={rumVisible}
          onRumVisible={handleRumVisible}
          isRumEnabled={isRumEnabled}
          isFetchingAny={isFetchingAny}
          isLoadingInitial={isLoadingInitial}
          isDark={isDark}
          rateA={rateA}
          rateB={rateB}
          rateEgress={rateEgress}
          coveredDays={coveredDays}
          effectiveInterval={config.effectiveInterval}
          setChartInterval={setChartInterval}
          showCompute={showCompute}
          compute={compute}
          loadingCompute={loadingCompute}
          fetchingCompute={fetchingCompute}
          errorCompute={errorCompute}
        />
      </div>

      <div
        ref={estimatorRef}
        className={
          useCloudEstimator
            ? 'min-h-[920px] [contain-intrinsic-size:920px] [content-visibility:auto]'
            : 'min-h-[680px] [contain-intrinsic-size:680px] [content-visibility:auto]'
        }
      >
        <AnalyticsCard
          title="Cost Estimator"
          description={useCloudEstimator
            ? 'Estimate monthly Cloud Compute, storage, CDN and store costs from your service and contract rates.'
            : 'Estimate monthly storage, CDN and session scoring costs from your service and contract rates.'}
          helpContent={<CostEstimatorHelp />}
        >
          {loadingPrefill && !prefillFullFailed ? (
            <div className={useCloudEstimator ? 'space-y-3 min-h-[920px]' : 'space-y-3 min-h-[580px]'}>
              <SkeletonGrid count={4} height="36px" className="rounded-md" />
            </div>
          ) : (
            <>
              <div className="min-h-[16px]">
                {pendingEstimate && (
                  <p className="text-xs text-muted-foreground" role="status">
                    {estimatorVisible ? 'Loading current service data...' : 'Scroll here to load current service data.'}
                  </p>
                )}
              </div>
              {useCloudEstimator ? (
                <CloudCostCalculator
                  key={activeServiceId}
                  pending={pendingEstimate}
                  prefillData={cloudPrefill}
                  rates={prefillRates}
                  estimatedBytesPerLine={estimatedBytesPerLine}
                />
              ) : (
                <CostCalculator
                  key={activeServiceId}
                  pending={pendingEstimate}
                  prefillData={prefill ?? undefined}
                  prefillNote={prefillNote}
                  scorerUsage={scorerUsage}
                />
              )}
            </>
          )}
        </AnalyticsCard>
      </div>
    </>
  )
}

export const UsageClient = UsagePage

export default UsagePage
