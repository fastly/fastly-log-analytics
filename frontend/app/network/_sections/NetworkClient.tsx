'use client'

import React, { useState } from 'react'
import dynamic from 'next/dynamic'
import { approxMark, readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { hasFilterValues } from '@/lib/cloud-engine/rollup-sections'
import { client, unwrapClient } from '@/lib/api'
import type { components, PlotlyTrace } from '@/types/api'
import {
  useAnalyticsReportQuery,
  useColumnVisibility,
  useReportPageState,
} from '@/hooks/useReportPageState'
import { useActiveLogFields, useIsServiceEdgeOnly } from '@/hooks/useBootstrap'
import { Skeleton } from '@/components/ui/skeleton'
import { AnalyticsCard, useInViewOnce, type AnalyticsCardError } from '@/components/AnalyticsCard'
import {
  Network as NetworkIcon,
  AlertCircle,
} from 'lucide-react'
import { ReportLayout, type ReportLayoutRenderProps } from '@/components/ReportLayout'
import {
  AsnLeaderboardHelp,
  AvgRttHelp,
  GlobalHealthHelp,
  HealthBadge,
  HeatmapHelp,
  MetroLeaderboardHelp,
  ShieldingHelp,
  WorstAsnHelp,
  WorstRegionHelp,
} from './NetworkHelp'
import {
  adjustShieldingRows,
  SHIELDING_MIN_REQUESTS_DEFAULT,
  SHIELDING_MIN_REQUESTS_OPTIONS,
  type ShieldingRowInput,
} from './shieldingConfig'
import { getShieldingLabels, SHIELDING_COLUMNS } from './shieldingColumns'
import { HEATMAP_LAYOUT, NetworkKpiGrid } from './NetworkKpiGrid'

const PopHealthHeatmap = dynamic(
  () => import('@/components/network/PopHealthHeatmap').then((m) => m.PopHealthHeatmap),
  { ssr: false, loading: () => <Skeleton className="w-full h-[280px] rounded-xl" /> },
)
const TransportSection = dynamic(
  () => import('./TransportSection').then((m) => m.TransportSection),
  { ssr: false, loading: () => <Skeleton className="w-full h-[220px] [contain-intrinsic-size:220px] rounded-xl my-6" /> },
)
const ShieldingSection = dynamic(
  () => import('./TransportAndShielding').then((m) => m.ShieldingSection),
  { ssr: false, loading: () => <Skeleton className="w-full h-[460px] [contain-intrinsic-size:460px] rounded-xl" /> },
)
const NetworkLeaderboardsSection = dynamic(
  () => import('./NetworkLeaderboardsSection').then((m) => m.NetworkLeaderboardsSection),
  {
    ssr: false,
    loading: () => (
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 [contain-intrinsic-size:420px]">
        <Skeleton className="w-full min-h-[420px] [contain-intrinsic-size:420px] rounded-xl" />
        <Skeleton className="w-full min-h-[420px] [contain-intrinsic-size:420px] rounded-xl" />
      </div>
    ),
  },
)
const NetworkQualitySection = dynamic(
  () => import('./NetworkLeaderboardsAndQuality').then((m) => m.NetworkQualitySection),
  { ssr: false, loading: () => <Skeleton className="w-full h-[400px] [contain-intrinsic-size:400px] rounded-xl" /> },
)

export {
  GlobalHealthHelp,
  AvgRttHelp,
  WorstAsnHelp,
  WorstRegionHelp,
  HeatmapHelp,
  AsnLeaderboardHelp,
  MetroLeaderboardHelp,
  ShieldingHelp,
  HealthBadge,
  SHIELDING_COLUMNS,
  getShieldingLabels,
  adjustShieldingRows,
  SHIELDING_MIN_REQUESTS_DEFAULT,
  SHIELDING_MIN_REQUESTS_OPTIONS,
  type ShieldingRowInput,
}

const PlotlyChart = dynamic(() => import('@/components/PlotlyChart').then((mod) => mod.PlotlyChart), {
  ssr: false, loading: () => <Skeleton className="w-full h-[300px]" />,
})
const NetworkMap = dynamic(() => import('@/components/Map/NetworkMap').then((mod) => mod.NetworkMap), {
  ssr: false, loading: () => <Skeleton className="w-full h-full min-h-[400px]" />,
})

type NetworkHealthResponse = components['schemas']['NetworkHealthResponse']
type NetworkBundleResponse = components['schemas']['NetworkBundleResponse']
type NetworkQualityResponse = components['schemas']['NetworkQualityResponse']
type NetworkSections = NonNullable<components['schemas']['NetworkHealthRequest']['sections']>
type NetworkBundleSections = NonNullable<components['schemas']['NetworkBundleRequest']['sections']>
const NETWORK_ROLLUP_SECTIONS: NetworkSections = ['summary', 'leaderboard', 'metro_leaderboard', 'heatmap', 'buckets']
const NETWORK_CORE_SECTIONS: NetworkSections = [...NETWORK_ROLLUP_SECTIONS, 'cities', 'map_buckets']
const NETWORK_MAP_SECTIONS: NetworkSections = ['cities', 'map_buckets']
const NETWORK_SHIELDING_SECTIONS: NetworkSections = ['shielding_analysis']
const NETWORK_CLOUD_UNFILTERED_BUNDLE_SECTIONS: NetworkBundleSections = [
  ...NETWORK_ROLLUP_SECTIONS, 'pop_health', 'transport',
]
const NETWORK_CLOUD_FILTERED_BUNDLE_SECTIONS: NetworkBundleSections = [
  ...NETWORK_CORE_SECTIONS, 'pop_health', 'quality', 'transport',
]
const NETWORK_HIGH_SCALE_BUNDLE_SECTIONS: NetworkBundleSections = [
  ...NETWORK_CLOUD_FILTERED_BUNDLE_SECTIONS, 'shielding_analysis',
]

function defaultStepSecondsForWindow(startIso?: string | null, endIso?: string | null): number | null {
  if (!startIso || !endIso) return null
  const startMs = Date.parse(startIso)
  const endMs = Date.parse(endIso)
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return null
  const windowSecs = (endMs - startMs) / 1000
  if (windowSecs <= 1800) return 60
  if (windowSecs <= 7200) return 300
  if (windowSecs <= 21600) return 900
  if (windowSecs <= 86400) return 3600
  if (windowSecs <= 345600) return 7200
  return 14400
}

function resolveBucketForWindow(currentBucket: number, startIso?: string | null, endIso?: string | null): number {
  const recommended = defaultStepSecondsForWindow(startIso, endIso)
  if (recommended == null || !startIso || !endIso) return currentBucket
  const windowSecs = Math.max(1, (Date.parse(endIso) - Date.parse(startIso)) / 1000)
  const estBuckets = windowSecs / currentBucket
  return estBuckets < 4 || estBuckets > 180 ? recommended : currentBucket
}

export function NetworkClient() {
  return (
    <ReportLayout
      title="Network & ASN Health"
      description="Analysis of TCP performance, packet loss, and jitter by ASN and geography."
      icon={NetworkIcon}
    >
      {(ctx) => <NetworkBody {...ctx} />}
    </ReportLayout>
  )
}

export default NetworkClient

function NetworkBody({ startTime, endTime, activeServiceId, filterPayload }: ReportLayoutRenderProps) {
  const [metric, setMetric] = useState('health_score')
  const [mapAsn, setMapAsn] = useState('all')
  const [animBucketSeconds, setAnimBucketSeconds] = useState(3600)
  const [regionCountry, setRegionCountry] = useState('US')
  const [shieldingVisibility, setShieldingVisibility, onShieldingVisChange] = useColumnVisibility()
  const [minRequests, setMinRequests] = useState(SHIELDING_MIN_REQUESTS_DEFAULT)
  const { relativeRange, isAutoRange, anchor } = useReportPageState()
  const { isFieldActive } = useActiveLogFields()
  const isEdgeOnly = useIsServiceEdgeOnly(activeServiceId)
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }
  const cloudMode = isCloudMode()
  const rollupFirst = cloudMode && !hasFilterValues(filterPayload)
  const cloudFiltered = cloudMode && !rollupFirst
  const highScaleBundle = !cloudMode
  const qualityFromBundle = cloudFiltered || highScaleBundle

  // Key relative windows by preset rather than ms-drifting start/end timestamps so URL hydration doesn't churn queries.
  const windowKey = relativeRange ? `rel:${relativeRange}` : `abs:${startTime ?? ''}|${endTime ?? ''}`
  const [seenWindowKey, setSeenWindowKey] = useState<string>('')
  const bundleScopeKey = React.useMemo(
    () => JSON.stringify([activeServiceId, relativeRange, isAutoRange, relativeRange ? '' : startTime, relativeRange ? '' : endTime, filterPayload]),
    [activeServiceId, relativeRange, isAutoRange, startTime, endTime, filterPayload],
  )
  const [bundleDefaults, setBundleDefaults] = useState(() => ({
    scopeKey: bundleScopeKey,
    bucketSeconds: animBucketSeconds,
    regionCountry,
  }))
  if (windowKey !== seenWindowKey) {
    setSeenWindowKey(windowKey)
    const nextBucket = resolveBucketForWindow(animBucketSeconds, startTime, endTime)
    if (nextBucket !== animBucketSeconds) {
      setAnimBucketSeconds(nextBucket)
    }
    if (
      bundleDefaults.scopeKey !== bundleScopeKey ||
      bundleDefaults.bucketSeconds !== nextBucket ||
      bundleDefaults.regionCountry !== regionCountry
    ) {
      setBundleDefaults({ scopeKey: bundleScopeKey, bucketSeconds: nextBucket, regionCountry })
    }
  } else if (bundleDefaults.scopeKey !== bundleScopeKey) {
    setBundleDefaults({ scopeKey: bundleScopeKey, bucketSeconds: animBucketSeconds, regionCountry })
  }

  const postNetworkHealth = (sections: NetworkSections, rangeToken: string | null, signal: AbortSignal | undefined, targetAsn = mapAsn) =>
    unwrapClient(client.POST('/api/network-health', {
      signal,
      body: {
        start_time: startTime!, end_time: endTime!, filters: filterPayload, metric,
        bucket_seconds: animBucketSeconds, top_n: 30, map_asn: targetAsn, sections, range_token: rangeToken, anchor,
      },
    }))

  const hsBundleSections = React.useMemo<NetworkBundleSections>(
    () => (isEdgeOnly ? NETWORK_CLOUD_FILTERED_BUNDLE_SECTIONS : NETWORK_HIGH_SCALE_BUNDLE_SECTIONS),
    [isEdgeOnly],
  )

  const bundleQuery = useAnalyticsReportQuery<NetworkBundleResponse>({
    namespace: ['network', 'bundle', highScaleBundle ? 'high-scale' : (rollupFirst ? 'unfiltered' : 'filtered')],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: highScaleBundle && isEdgeOnly
      ? [bundleDefaults.bucketSeconds, bundleDefaults.regionCountry, 'edge-only']
      : [bundleDefaults.bucketSeconds, bundleDefaults.regionCountry],
    queryOptions: { enabled: true },
    queryFn: ({ rangeToken, signal }) => unwrapClient(client.POST('/api/network/bundle', {
      signal,
      body: {
        start_time: startTime!, end_time: endTime!, filters: filterPayload ?? {}, metric,
        bucket_seconds: bundleDefaults.bucketSeconds, top_n: 30, map_asn: 'all', region_country: bundleDefaults.regionCountry,
        sections: highScaleBundle
          ? hsBundleSections
          : (rollupFirst ? NETWORK_CLOUD_UNFILTERED_BUNDLE_SECTIONS : NETWORK_CLOUD_FILTERED_BUNDLE_SECTIONS),
        range_token: rangeToken, anchor,
      },
    })),
  })

  const mapBucketChanged = animBucketSeconds !== bundleDefaults.bucketSeconds
  const mapQuery = useAnalyticsReportQuery<NetworkHealthResponse>({
    namespace: ['network', 'health', 'map'], serviceId: activeServiceId, filterPayload, range,
    keyParts: [animBucketSeconds, mapAsn],
    queryOptions: { enabled: rollupFirst || mapAsn !== 'all' || mapBucketChanged },
    queryFn: ({ rangeToken, signal }) => postNetworkHealth(NETWORK_MAP_SECTIONS, rangeToken, signal, mapAsn),
  })

  // Shielding always reads raw rows in Cloud, so wait until core sections paint and its panel enters view.
  const shieldingRef = React.useRef<HTMLDivElement>(null)
  const shieldingNear = useInViewOnce(shieldingRef, { rootMargin: '0px', enabled: cloudMode && !isEdgeOnly && bundleQuery.isSuccess })
  const shieldingEnabled = cloudMode && !isEdgeOnly && shieldingNear
  const shieldingQuery = useAnalyticsReportQuery<NetworkHealthResponse>({
    namespace: ['network', 'health', 'shielding'], serviceId: activeServiceId, filterPayload, range,
    queryOptions: { enabled: shieldingEnabled },
    queryFn: ({ rangeToken, signal }) => postNetworkHealth(NETWORK_SHIELDING_SECTIONS, rangeToken, signal, mapAsn),
  })

  const qualityRegionChanged = regionCountry !== bundleDefaults.regionCountry
  const qualityQuery = useAnalyticsReportQuery<NetworkQualityResponse>({
    namespace: ['network', 'quality'], serviceId: activeServiceId, filterPayload, range,
    keyParts: [regionCountry],
    queryOptions: { enabled: rollupFirst || (qualityFromBundle && qualityRegionChanged) },
    queryFn: ({ rangeToken, signal }) => unwrapClient(client.POST('/api/network-quality', {
      signal,
      body: {
        start_time: startTime!, end_time: endTime!, filters: filterPayload,
        region_country: regionCountry, range_token: rangeToken, anchor,
      },
    })),
  })

  const data = bundleQuery.data?.health ?? undefined
  const coreError = bundleQuery.error
  const coreIsFetching = bundleQuery.isFetching
  const rollup = readRollupMeta(data)
  const mapFromCore = !rollupFirst && mapAsn === 'all' && !mapBucketChanged
  const rawMapData = mapFromCore ? data : (mapQuery.data ?? (rollupFirst ? undefined : data))
  const mapData = rawMapData && !rawMapData.buckets?.length && data?.buckets?.length
    ? { ...rawMapData, buckets: data.buckets }
    : rawMapData
  const qualityFromBundleActive = qualityFromBundle && !qualityRegionChanged
  const qualityData = qualityFromBundleActive ? (bundleQuery.data?.quality ?? undefined) : qualityQuery.data
  const qualityError = qualityFromBundleActive ? bundleQuery.error : qualityQuery.error
  const qualityIsFetching = qualityFromBundleActive ? bundleQuery.isFetching : qualityQuery.isFetching
  const isCoreLoadingInitial = bundleQuery.isLoading || (bundleQuery.isFetching && !bundleQuery.data)
  const isMapLoadingInitial = !mapData && (mapFromCore ? isCoreLoadingInitial : mapQuery.isLoading || (mapQuery.isFetching && !mapQuery.data))
  const isShieldingLoadingInitial = highScaleBundle
    ? isCoreLoadingInitial
    : (!shieldingEnabled || shieldingQuery.isLoading || (shieldingQuery.isFetching && !shieldingQuery.data))
  const isQualityLoadingInitial = qualityFromBundleActive
    ? isCoreLoadingInitial
    : (qualityQuery.isLoading || (qualityQuery.isFetching && !qualityQuery.data))

  const shieldingData = highScaleBundle
    ? (bundleQuery.data?.health?.shielding_analysis ?? undefined)
    : shieldingQuery.data?.shielding_analysis
  const shieldingError = highScaleBundle ? bundleQuery.error : shieldingQuery.error
  const shieldingIsFetching = highScaleBundle ? bundleQuery.isFetching : shieldingQuery.isFetching
  const adjustedShieldingRows = React.useMemo(
    () => adjustShieldingRows(shieldingData?.rows ?? [], minRequests),
    [shieldingData?.rows, minRequests],
  )

  const qualityScatterTrace = React.useMemo((): PlotlyTrace[] => {
    const pts = qualityData?.scatter ?? []
    if (!pts.length) return []
    return [{
      type: 'scattergl', mode: 'markers', x: pts.map((p) => p.rtt_ms), y: pts.map((p) => p.ttfb_ms),
      marker: { size: 4, opacity: 0.45 }, hovertemplate: 'RTT %{x}ms<br>TTFB %{y}ms<extra></extra>',
    }]
  }, [qualityData?.scatter])

  const leaderboard = data?.leaderboard
  const asnOptions = React.useMemo(() => leaderboard ? leaderboard.map((a) => ({ value: String(a.asn), label: a.label })) : [], [leaderboard])

  const heatmapRows = data?.heatmap
  const heatmapBuckets = data?.buckets
  const heatmapData = React.useMemo(() => {
    if (!heatmapRows?.length || !heatmapBuckets?.length) return null
    const yLabels = heatmapRows.map((d) => d.label)
    const xBuckets = heatmapBuckets
    const z = heatmapRows.map((row) => {
      const byBucket: Record<string, number | null> = {}
      row.buckets?.forEach((b) => { byBucket[b.bucket] = b.health_score })
      return xBuckets.map((bk) => byBucket[bk] ?? null)
    })
    return { x: xBuckets, y: yLabels, z }
  }, [heatmapRows, heatmapBuckets])

  const heatmapApprox = approxMark(rollup, 'health_score')
  const heatmapTrace = React.useMemo((): PlotlyTrace[] => (
    heatmapData ? [{
      type: 'heatmap', x: heatmapData.x, y: heatmapData.y, z: heatmapData.z,
      colorscale: 'RdYlGn', zmin: 0, zmax: 100, colorbar: { title: 'Score', thickness: 12 },
      hovertemplate: `<b>%{y}</b><br>%{x}<br>Score: ${heatmapApprox}%{z}<extra></extra>`,
    }] : []
  ), [heatmapData, heatmapApprox])

  if (data?.available === false || bundleQuery.data?.available === false) {
    return (
      <div className="flex flex-col items-center justify-center h-[50vh] text-center max-w-md mx-auto">
        <AlertCircle className="h-10 w-10 text-yellow-500 mb-4" />
        <h2 className="text-xl font-semibold">Network Metrics Unavailable</h2>
        <p className="text-muted-foreground mt-2">{data?.reason || bundleQuery.data?.reason || 'Log fields required for network analysis are not enabled.'}</p>
      </div>
    )
  }

  return (
    <>
      {coreError && !data && (
        <div className="rounded-lg border border-destructive/50 bg-destructive/10 text-destructive p-3 text-sm flex items-start gap-2">
          <AlertCircle className="h-4 w-4 mt-0.5 shrink-0" />
          <div>
            <div className="font-medium">Network health unavailable</div>
            <div className="text-xs opacity-80">
              {coreError instanceof Error ? coreError.message : 'The backend returned an error. Leaderboards below may show incorrect "fields not enabled" hints.'}
            </div>
          </div>
        </div>
      )}
      <RollupDataThroughSlot reserve={rollupFirst} meta={rollup} />
      <NetworkMap
        data={mapData} isLoading={isMapLoadingInitial}
        error={mapFromCore ? coreError : mapQuery.error}
        metric={metric} onMetricChange={setMetric}
        bucketSeconds={animBucketSeconds} onBucketChange={setAnimBucketSeconds}
        mapAsn={mapAsn} onAsnChange={setMapAsn} asnOptions={asnOptions}
      />

      <NetworkKpiGrid
        summary={data?.has_data === false || (
          data && 'missing_tcp_fields' in data &&
          Array.isArray(data.missing_tcp_fields) &&
          data.missing_tcp_fields.includes('client_rtt_us') &&
          !(data.summary?.avg_rtt_ms && data.summary.avg_rtt_ms > 0)
        ) ? undefined : data?.summary}
        isCoreLoadingInitial={isCoreLoadingInitial}
        rollup={rollup}
        approx={data?._approx}
        approxNote={data?._approx_note}
      />

      <TransportSection
        activeServiceId={activeServiceId} startTime={startTime} endTime={endTime} filterPayload={filterPayload}
        externalData={bundleQuery.data?.transport ?? null}
        externalLoading={isCoreLoadingInitial}
      />

      <div className="my-6 min-h-[280px] [contain-intrinsic-size:280px]">
        {activeServiceId && (
          <PopHealthHeatmap
            serviceId={activeServiceId}
            startTime={startTime}
            endTime={endTime}
            filterPayload={filterPayload}
            externalData={bundleQuery.data?.pop_health ?? null}
            externalLoading={isCoreLoadingInitial}
            externalError={bundleQuery.error}
            rollup={readRollupMeta(bundleQuery.data?._component_observations?.pop_health) ?? rollup}
            approx={
              (bundleQuery.data?._component_observations?.pop_health as { _approx?: boolean | null } | undefined)?._approx ??
              bundleQuery.data?._approx
            }
            approxNote={
              (bundleQuery.data?._component_observations?.pop_health as { _approx_note?: string | null } | undefined)?._approx_note ??
              bundleQuery.data?._approx_note
            }
          />
        )}
      </div>

      {heatmapData && (
        <AnalyticsCard
          title="ASN Health Score over Time" helpTitle="ASN Health Score over Time" helpContent={<HeatmapHelp />}
          isFetching={coreIsFetching} error={coreError as AnalyticsCardError | null}
          className="[contain-intrinsic-size:380px]"
        >
          <PlotlyChart
            data={heatmapTrace}
            layout={HEATMAP_LAYOUT}
            height={Math.min(60 + heatmapData.y.length * 28, 600)}
            a11yTitle="ASN Health Score over Time"
          />
        </AnalyticsCard>
      )}

      {!isEdgeOnly && shieldingData?.edge_only !== true && (
        <div ref={shieldingRef} className={shieldingData || isShieldingLoadingInitial || shieldingError ? 'min-h-[460px]' : undefined}>
        {(shieldingData || isShieldingLoadingInitial || shieldingError) && (
          <ShieldingSection
            shieldingData={shieldingData}
            adjustedShieldingRows={adjustedShieldingRows}
            isShieldingLoadingInitial={isShieldingLoadingInitial}
            isFetching={shieldingIsFetching}
            error={shieldingError}
            minRequests={minRequests}
            setMinRequests={setMinRequests}
            shieldingVisibility={shieldingVisibility}
            setShieldingVisibility={setShieldingVisibility}
            onShieldingVisChange={onShieldingVisChange}
          />
        )}
        </div>
      )}

      <NetworkLeaderboardsSection
        data={data}
        isCoreLoadingInitial={isCoreLoadingInitial}
        isFetching={coreIsFetching}
        error={coreError}
        isFieldActive={isFieldActive}
      />

      {(isQualityLoadingInitial || qualityData?.available || qualityError) && (
        <NetworkQualitySection
          qualityData={qualityData}
          isQualityLoadingInitial={isQualityLoadingInitial}
          isFetching={qualityIsFetching}
          error={qualityError}
          regionCountry={regionCountry}
          setRegionCountry={setRegionCountry}
          qualityScatterTrace={qualityScatterTrace}
        />
      )}
    </>
  )
}
