'use client'

import React from 'react'
import { parseAsStringLiteral, useQueryState } from 'nuqs'
import { Clock, Network, Server, Shield, Zap } from 'lucide-react'
import { client, unwrapClient } from '@/lib/api'
import {
  useAnalyticsReportQuery,
  useColumnVisibility,
  useReportPageState,
} from '@/hooks/useReportPageState'
import { PlotlyChart } from '@/components/PlotlyChart'
import { ColumnVisibilityDropdown, DataTable } from '@/components/DataTable'
import { ReportLayout } from '@/components/ReportLayout'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { approxMark, boundMark, readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { cacheOutcome } from '@/lib/cloud-engine/cache-state'
import { comparePerfRankingRows } from '@/lib/cloud-engine/performance'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { hasFilterValues } from '@/lib/cloud-engine/rollup-sections'
import { CHART_COLORS, type RangeWire } from '@/lib/utils'
import type { components, FiltersPayload, PlotlyTrace } from '@/types/api'
import {
  ASN_COLUMN_IDS,
  asnColumns,
  CacheTtlHelp,
  OriginVsEdgeHelp,
  PERF_SORT_BY,
  SCATTER_LAYOUT,
  SlowestNetworksHelp,
  SlowestUrlsHelp,
  TTL_DIST_LAYOUT,
  URL_COLUMN_IDS,
  urlColumns,
  WATERFALL_LAYOUT,
} from './PerformanceHelp'

export {
  SlowestUrlsHelp,
  SlowestNetworksHelp,
  CacheTtlHelp,
  OriginVsEdgeHelp,
} from './PerformanceHelp'

type PerformanceSection = NonNullable<components['schemas']['PerformanceRequest']['sections']>[number]

interface PerformanceBodyProps {
  activeServiceId: string | null
  filterPayload: FiltersPayload
  startTime: string | null
  endTime: string | null
  relativeRange: string | null
  isAutoRange: boolean
  anchor: string
  getFieldLabel: (field: string) => string
  urlVisibility: ReturnType<typeof useColumnVisibility>[0]
  setUrlVisibility: ReturnType<typeof useColumnVisibility>[1]
  onUrlVisChange: ReturnType<typeof useColumnVisibility>[2]
  asnVisibility: ReturnType<typeof useColumnVisibility>[0]
  setAsnVisibility: ReturnType<typeof useColumnVisibility>[1]
  onAsnVisChange: ReturnType<typeof useColumnVisibility>[2]
}

function PerformanceBody({
  activeServiceId,
  filterPayload,
  startTime,
  endTime,
  relativeRange,
  isAutoRange,
  anchor,
  getFieldLabel,
  urlVisibility,
  setUrlVisibility,
  onUrlVisChange,
  asnVisibility,
  setAsnVisibility,
  onAsnVisChange,
}: PerformanceBodyProps) {
  const [sortBy] = useQueryState('sort_by', parseAsStringLiteral(PERF_SORT_BY).withDefault('p50'))
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }
  const postPerformance = (
    sections: PerformanceSection[] | undefined,
    rangeBody: RangeWire['rangeBody'],
    signal: AbortSignal | undefined,
    sort: (typeof PERF_SORT_BY)[number] = 'p50',
  ) =>
    unwrapClient(
      client.POST('/api/performance/aggregates', {
        signal,
        body: {
          filters: filterPayload,
          sort_by: sort,
          sections,
          ...rangeBody,
        },
      }),
    )

  const distQuery = useAnalyticsReportQuery({
    namespace: ['performance', 'aggregates'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: ['p50'],
    queryFn: ({ rangeBody, signal }) => postPerformance(undefined, rangeBody, signal, 'p50'),
  })

  const topUrlsSortChanged = sortBy !== 'p50'
  const topUrlsOverrideQuery = useAnalyticsReportQuery({
    namespace: ['performance', 'aggregates', 'top_urls'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [sortBy],
    queryOptions: { enabled: topUrlsSortChanged },
    queryFn: ({ rangeBody, signal }) => postPerformance(['top_urls'], rangeBody, signal, sortBy),
  })

  const distData = distQuery.data
  const rollup = readRollupMeta(distData)
  const topUrlsSource = topUrlsSortChanged ? topUrlsOverrideQuery : distQuery
  const topUrlsData = topUrlsSource.data
  const topUrlsRollup = readRollupMeta(topUrlsData) ?? rollup

  const sortedTopUrls = React.useMemo(() => {
    const rows = topUrlsData?.top_urls
    if (!rows?.length) return []
    return [...rows].sort((a, b) => comparePerfRankingRows(a, b, sortBy, 'url'))
  }, [topUrlsData?.top_urls, sortBy])

  const sortedTopAsns = React.useMemo(() => {
    const rows = distData?.top_asns
    if (!rows?.length) return []
    return [...rows].sort((a, b) => comparePerfRankingRows(a, b, sortBy, 'asn'))
  }, [distData?.top_asns, sortBy])

  const ttlDist = distData?.ttl_dist
  const ttlDistData = React.useMemo((): PlotlyTrace[] => {
    if (!ttlDist?.length) return []
    return [
      {
        x: ttlDist.map((d) => d.bucket),
        y: ttlDist.map((d) => d.count),
        type: 'bar',
        marker: { color: '#6366f1' },
      },
    ]
  }, [ttlDist])

  const scatterRows = distData?.scatter
  const scatterData = React.useMemo((): PlotlyTrace[] => {
    if (!scatterRows?.length) return []
    const isHit = (c: string | null | undefined) => cacheOutcome(c) === 'hit'
    const hit = scatterRows.filter((d) => isHit(d.cache))
    const miss = scatterRows.filter((d) => !isHit(d.cache))
    return [
      {
        x: hit.map((d) => d.origin),
        y: hit.map((d) => d.edge),
        mode: 'markers',
        type: 'scatter',
        name: 'HIT',
        marker: { color: CHART_COLORS.success, size: 4, opacity: 0.6 },
      },
      {
        x: miss.map((d) => d.origin),
        y: miss.map((d) => d.edge),
        mode: 'markers',
        type: 'scatter',
        name: 'Not HIT',
        marker: { color: CHART_COLORS.warning, size: 4, opacity: 0.6 },
      },
    ]
  }, [scatterRows])

  const waterfall = distData?.waterfall
  const avg = waterfall?.avg
  const coverageNote = waterfallCoverageNote(waterfall)
  const hasAvailableWaterfall = Boolean(avg && Object.values(avg).some((value) => value !== null))
  const hasPartialWaterfallUnavailable = Boolean(
    avg && hasAvailableWaterfall && Object.values(avg).some((value) => value === null),
  )
  const waterfallData = React.useMemo((): PlotlyTrace[] => {
    if (!avg || !hasAvailableWaterfall) return []
    return [
      { x: [avg.edge_processing], y: ['Edge Processing'], type: 'bar', orientation: 'h', marker: { color: '#8b5cf6' }, showlegend: false },
      { x: [avg.origin_wait], y: ['Origin TTFB Wait'], type: 'bar', orientation: 'h', marker: { color: CHART_COLORS.warning }, showlegend: false },
      { x: [avg.origin_download], y: ['Origin Download'], type: 'bar', orientation: 'h', marker: { color: '#ec4899' }, showlegend: false },
      { x: [avg.client_download], y: ['Client Download'], type: 'bar', orientation: 'h', marker: { color: CHART_COLORS.success }, showlegend: false },
    ]
  }, [avg, hasAvailableWaterfall])

  return (
    <>
      <RollupDataThroughSlot reserve={isCloudMode() && !hasFilterValues(filterPayload)} meta={rollup} className="mb-4" />
      <div className="mb-6">
        <AnalyticsCard
          title="End-to-End Latency Waterfall (Average)"
          icon={<Network className="h-4 w-4" />}
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Calculating latency percentiles..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={!avg}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-2"
          helpContent={
            <div className="space-y-4">
              <p>Breakdown of where request time is spent, averaged across the selected time window and filters.</p>
              <p>Requests served without an origin fetch count as zero origin time. Each average covers only the requests whose origin timing is known: edge processing and origin wait use requests with a known origin first byte, origin and client download those with a known last byte. Clustered requests (e.g. MISS-CLUSTER) often don&apos;t log origin timing, so they may be left out.</p>
              <ul className="list-disc pl-4 space-y-2">
                <li><strong>Edge Processing:</strong> Time Fastly spends before sending the first byte (WAF, VCL processing) outside of origin wait.</li>
                <li><strong>Origin TTFB Wait:</strong> Time Fastly waits for the origin to send the first byte (Origin TTFB).</li>
                <li><strong>Origin Download:</strong> Time taken to download the rest of the response from the origin (Origin TTLB - Origin TTFB).</li>
                <li><strong>Client Download:</strong> Time taken to finish sending the response to the client after edge/origin processing.</li>
              </ul>
            </div>
          }
        >
          {avg && !hasAvailableWaterfall ? (
            <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
              Timing components are unavailable for this range.
            </div>
          ) : (
            <div className="flex h-full flex-col">
              {hasPartialWaterfallUnavailable && (
                <p className="text-sm text-muted-foreground">Some timing components are unavailable for this range.</p>
              )}
              {coverageNote && <p className="text-xs text-muted-foreground">{coverageNote}</p>}
              <div className="min-h-0 flex-1">
                <PlotlyChart data={waterfallData} layout={WATERFALL_LAYOUT} height="100%" />
              </div>
            </div>
          )}
        </AnalyticsCard>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6 mb-6">
        <AnalyticsCard
          title={boundMark(topUrlsRollup, 'top_urls.requests') ? 'Slowest URLs (≥ counts)' : 'Slowest URLs'}
          description="Includes URLs with > 5 requests in the selected window"
          icon={<Server className="h-4 w-4" />}
          headerAction={
            <div className="flex items-center gap-2">
              {topUrlsData?._approx === true && (
                <span
                  title={topUrlsRollup
                    ? 'Latency percentiles and the ranking by them are estimated from summary histograms (≈); averages are exact. Request counts are exact unless marked ≥: summaries keep only their busiest values.'
                    : 'Latency percentiles on this window are request-weighted averages of per-hour percentiles (sub-second accuracy on most services). Request counts are exact.'}
                  className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-muted text-muted-foreground text-[10px] font-bold uppercase tracking-wider cursor-help"
                >
                  <span className="w-1.5 h-1.5 rounded-full bg-muted-foreground/60" />
                  Approximate
                </span>
              )}
              <ColumnVisibilityDropdown
                columns={URL_COLUMN_IDS.map((id) => ({ id, label: getFieldLabel(id) }))}
                visibility={urlVisibility}
                onChange={onUrlVisChange}
              />
            </div>
          }
          isLoading={topUrlsSource.isLoading}
          isFetching={topUrlsSource.isFetching}
          loadingMessage="Profiling endpoint latency..."
          error={topUrlsSource.error as AnalyticsCardError | null}
          isEmpty={sortedTopUrls.length === 0}
          className="min-h-[560px] [contain-intrinsic-size:560px] [content-visibility:auto]"
          contentClassName="p-0"
          helpContent={<SlowestUrlsHelp />}
        >
          <DataTable
            key={sortBy}
            columns={urlColumns}
            data={sortedTopUrls}
            hideToolbar
            initialSorting={[{ id: sortBy, desc: true }]}
            columnVisibility={urlVisibility}
            onColumnVisibilityChange={setUrlVisibility}
          />
        </AnalyticsCard>

        <AnalyticsCard
          title={boundMark(rollup, 'top_asns.requests') ? 'Slowest Networks (≥ counts)' : 'Slowest Networks'}
          description="Includes networks (ASNs) with > 10 requests in the selected window"
          icon={<Shield className="h-4 w-4" />}
          headerAction={
            <div className="flex items-center gap-2">
              <ColumnVisibilityDropdown
                columns={ASN_COLUMN_IDS.map((id) => ({ id, label: getFieldLabel(id) }))}
                visibility={asnVisibility}
                onChange={onAsnVisChange}
              />
            </div>
          }
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Profiling network latency..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={sortedTopAsns.length === 0}
          className="min-h-[560px] [contain-intrinsic-size:560px] [content-visibility:auto]"
          contentClassName="p-0"
          helpContent={<SlowestNetworksHelp />}
        >
          <DataTable
            key={sortBy}
            columns={asnColumns}
            data={sortedTopAsns}
            hideToolbar
            initialSorting={[{ id: sortBy, desc: true }]}
            columnVisibility={asnVisibility}
            onColumnVisibilityChange={setAsnVisibility}
          />
        </AnalyticsCard>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
        <AnalyticsCard
          title={boundMark(rollup, 'ttl_dist') ? 'Cache TTL Distribution (≥ counts)' : 'Cache TTL Distribution'}
          icon={<Clock className="h-4 w-4" />}
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Profiling cache TTL distribution..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={(distData?.ttl_dist?.length ?? 0) === 0}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-2"
          helpContent={<CacheTtlHelp />}
        >
          <PlotlyChart data={ttlDistData} layout={TTL_DIST_LAYOUT} height="100%" />
        </AnalyticsCard>

        <AnalyticsCard
          title={approxMark(rollup, 'scatter') ? 'Origin vs Edge Processing (ms, ≈ sample)' : 'Origin vs Edge Processing (ms)'}
          icon={<Zap className="h-4 w-4" />}
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Profiling origin vs edge latency..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={(scatterRows?.length ?? 0) === 0}
          className="h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]"
          contentClassName="p-2"
          helpContent={<OriginVsEdgeHelp />}
        >
          <PlotlyChart data={scatterData} layout={SCATTER_LAYOUT} height="100%" />
        </AnalyticsCard>
      </div>
    </>
  )
}

const MATERIAL_COVERAGE_GAP = 0.05

function coveragePct(part: number, total: number): string {
  const pct = (part * 100) / total
  if (pct > 99 && part < total) return '>99%'
  return pct > 0 && pct < 1 ? '<1%' : `${Math.round(pct)}%`
}

function waterfallCoverageNote(
  waterfall: { total_requests?: number | null; first_byte_requests?: number | null; last_byte_requests?: number | null } | null | undefined,
): string | null {
  const total = waterfall?.total_requests
  const first = waterfall?.first_byte_requests
  if (!total || first == null || first <= 0) return null
  const last = waterfall?.last_byte_requests
  const download = last != null && Math.abs(first - last) / total >= MATERIAL_COVERAGE_GAP
    ? ` (download timing for ${coveragePct(last, total)})`
    : ''
  return `Origin timing known for ${coveragePct(first, total)} of requests with TTFB and elapsed time${download}.`
}

export default function PerformanceClient({
  nowServerStr,
}: { nowServerStr?: string; params?: unknown; searchParams?: unknown } = {}) {
  const { relativeRange, isAutoRange, anchor, getFieldLabel } = useReportPageState(nowServerStr)
  const [urlVisibility, setUrlVisibility, onUrlVisChange] = useColumnVisibility()
  const [asnVisibility, setAsnVisibility, onAsnVisChange] = useColumnVisibility()

  return (
    <ReportLayout
      title="Performance"
      description="Analyze latency, cache efficiency, and origin vs edge processing time."
      icon={Zap}
    >
      {({ startTime, endTime, activeServiceId, filterPayload }) => (
        <PerformanceBody
          activeServiceId={activeServiceId}
          filterPayload={filterPayload}
          startTime={startTime}
          endTime={endTime}
          relativeRange={relativeRange}
          isAutoRange={isAutoRange}
          anchor={anchor}
          getFieldLabel={getFieldLabel}
          urlVisibility={urlVisibility}
          setUrlVisibility={setUrlVisibility}
          onUrlVisChange={onUrlVisChange}
          asnVisibility={asnVisibility}
          setAsnVisibility={setAsnVisibility}
          onAsnVisChange={onAsnVisChange}
        />
      )}
    </ReportLayout>
  )
}
