'use client'

import React from 'react'
import type { SortingState } from '@tanstack/react-table'
import { parseAsStringLiteral, useQueryState } from 'nuqs'
import { Clock, Network, Server, Shield, Zap } from 'lucide-react'
import { client, unwrapClient } from '@/lib/api'
import {
  useAnalyticsReportQuery,
  useColumnVisibility,
  useReportPageState,
} from '@/hooks/useReportPageState'
import { PlotlyChart } from '@/components/PlotlyChart'
import { ColumnVisibilityDropdown, DataTable, type DataTableProps } from '@/components/DataTable'
import { ReportLayout } from '@/components/ReportLayout'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { boundMark, readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { comparePerfRankingRows } from '@/lib/cloud-engine/performance'
import { useCapabilities } from '@/hooks/useBootstrap'
import { hasFilterValues } from '@/lib/cloud-engine/rollup-sections'
import { CHART_COLORS, formatDate, makeTimeXAxis, type RangeWire } from '@/lib/utils'
import type { components, FiltersPayload, PlotlyTrace } from '@/types/api'
import {
  ASN_COLUMN_IDS,
  asnColumns,
  CacheTtlHelp,
  ORIGIN_EDGE_TS_LAYOUT,
  OriginVsEdgeHelp,
  PERF_SORT_BY,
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
type RankingMetric = (typeof PERF_SORT_BY)[number]

function RankingTable<T extends object>({
  data, dimension, metric, onMetricChange, ...props
}: DataTableProps<T> & {
  dimension: 'url' | 'asn'
  metric: RankingMetric
  onMetricChange: (metric: RankingMetric) => void
}) {
  const [sorting, setSorting] = React.useState<SortingState>([{ id: metric, desc: true }])
  const changeSort = (next: SortingState) => {
    const rank = PERF_SORT_BY.find((key) => key === next[0]?.id)
    if (rank && rank !== metric) onMetricChange(rank)
    else setSorting(next)
  }
  const sorted = React.useMemo(() => (data ?? []).toSorted((a, b) => {
    for (const { id, desc } of sorting) {
      const av = a[id as keyof T]
      const bv = b[id as keyof T]
      const order = typeof av === 'string' && typeof bv === 'string'
        ? av.localeCompare(bv, undefined, { numeric: true })
        : Number(av) - Number(bv)
      if (order) return desc ? -order : order
    }
    return comparePerfRankingRows(a, b, metric, dimension)
  }), [data, dimension, metric, sorting])
  return <DataTable {...props} data={sorted} sorting={sorting} onSortingChange={changeSort} hideToolbar />
}

interface PerformanceBodyProps {
  activeServiceId: string | null
  filterPayload: FiltersPayload
  startTime: string | null
  endTime: string | null
  timezone: string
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
  timezone,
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
  const { analytics_rollup_first: analyticsRollupFirst } = useCapabilities()
  const [sortBy, setSortBy] = useQueryState('sort_by', parseAsStringLiteral(PERF_SORT_BY).withDefault('p50'))
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }
  const postPerformance = (
    sections: PerformanceSection[] | undefined,
    rangeBody: RangeWire['rangeBody'],
    signal: AbortSignal | undefined,
    sort: RankingMetric = 'p50',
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

  const rankingsQuery = useAnalyticsReportQuery({
    namespace: ['performance', 'aggregates', 'rankings'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [sortBy],
    queryOptions: { enabled: sortBy !== 'p50' },
    queryFn: ({ rangeBody, signal }) => postPerformance(['top_urls', 'top_asns'], rangeBody, signal, sortBy),
  })

  const distData = distQuery.data
  const rollup = readRollupMeta(distData)
  const rankings = sortBy === 'p50' ? distQuery : rankingsQuery
  const rankingRollup = readRollupMeta(rankings.data)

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

  const waterfall = distData?.waterfall
  const avg = waterfall?.avg
  const waterfallTs = waterfall?.timeseries
  const hasOriginEdgeTs = Boolean(
    waterfallTs?.some((pt) => pt.edge_processing !== null || pt.origin_wait !== null || pt.origin_download !== null),
  )
  const originEdgeTsData = React.useMemo((): PlotlyTrace[] => {
    if (!waterfallTs?.length || !hasOriginEdgeTs) return []
    const x = waterfallTs.map((pt) => formatDate(pt.bucket, timezone, 'yyyy-MM-dd HH:mm:ss'))
    return [
      {
        x,
        y: waterfallTs.map((pt) => pt.edge_processing),
        type: 'scatter',
        mode: 'lines',
        stackgroup: 'latency',
        name: 'Edge Processing',
        line: { color: '#8b5cf6', width: 1.5 },
      },
      {
        x,
        y: waterfallTs.map((pt) => pt.origin_wait),
        type: 'scatter',
        mode: 'lines',
        stackgroup: 'latency',
        name: 'Origin Wait (TTFB)',
        line: { color: CHART_COLORS.warning, width: 1.5 },
      },
      {
        x,
        y: waterfallTs.map((pt) => pt.origin_download),
        type: 'scatter',
        mode: 'lines',
        stackgroup: 'latency',
        name: 'Origin Download',
        line: { color: '#ec4899', width: 1.5 },
      },
    ]
  }, [waterfallTs, hasOriginEdgeTs, timezone])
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
      <RollupDataThroughSlot reserve={analyticsRollupFirst && !hasFilterValues(filterPayload)} meta={rollup} className="mb-4" />
      <div className="mb-6">
        <AnalyticsCard
          title="End-to-End Latency Waterfall (Average)"
          icon={<Network className="h-4 w-4" />}
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Calculating latency percentiles..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={!avg}
          className="h-[360px] [contain-intrinsic-size:360px]"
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
              <div data-testid="waterfall-notes-slot" className="min-h-9 lg:min-h-5 shrink-0 flex flex-wrap items-baseline gap-x-3 gap-y-0.5">
                {hasPartialWaterfallUnavailable && (
                  <p className="text-sm text-muted-foreground">Some timing components are unavailable for this range.</p>
                )}
                {coverageNote && <p className="text-xs text-muted-foreground">{coverageNote}</p>}
              </div>
              <div className="min-h-0 flex-1">
                <PlotlyChart data={waterfallData} layout={WATERFALL_LAYOUT} height="100%" />
              </div>
            </div>
          )}
        </AnalyticsCard>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6 mb-6">
        <AnalyticsCard
          title={boundMark(rankingRollup, 'top_urls.requests') ? 'Slowest URLs (≥ counts)' : 'Slowest URLs'}
          description="Includes URLs with > 5 timed requests in the selected window"
          icon={<Server className="h-4 w-4" />}
          headerAction={
            <div className="flex items-center gap-2">
              {rankings.data?._approx === true && (
                <span
                  title={rankingRollup
                    ? 'Latency percentiles and the ranking by them are estimated from summary histograms (≈); averages are exact. Request counts are exact unless marked ≥: summaries keep only their busiest values.'
                    : 'Latency percentiles are estimated from summary histograms. Counts include only requests with elapsed time.'}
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
          isLoading={rankings.isLoading}
          isFetching={rankings.isFetching}
          loadingMessage="Profiling endpoint latency..."
          error={rankings.error as AnalyticsCardError | null}
          isEmpty={!rankings.data?.top_urls?.length}
          className="min-h-[560px] [contain-intrinsic-size:560px]"
          contentClassName="p-0"
          helpContent={<SlowestUrlsHelp />}
        >
          <RankingTable
            key={sortBy}
            columns={urlColumns}
            data={rankings.data?.top_urls ?? []}
            dimension="url"
            metric={sortBy}
            onMetricChange={setSortBy}
            columnVisibility={urlVisibility}
            onColumnVisibilityChange={setUrlVisibility}
            tableContainerClassName="max-h-[400px]"
          />
        </AnalyticsCard>

        <AnalyticsCard
          title={boundMark(rankingRollup, 'top_asns.requests') ? 'Slowest Networks (≥ counts)' : 'Slowest Networks'}
          description="Includes networks (ASNs) with > 10 timed requests in the selected window"
          icon={<Shield className="h-4 w-4" />}
          headerAction={
            <div className="flex items-center gap-2">
              {rankings.data?._approx === true && (
                <span
                  title={rankingRollup
                    ? 'Latency percentiles and the ranking by them are estimated from summary histograms (≈); averages are exact. Request counts are exact unless marked ≥: summaries keep only their busiest values.'
                    : 'Latency percentiles are estimated from summary histograms. Counts include only requests with elapsed time.'}
                  className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full bg-muted text-muted-foreground text-[10px] font-bold uppercase tracking-wider cursor-help"
                >
                  <span className="w-1.5 h-1.5 rounded-full bg-muted-foreground/60" />
                  Approximate
                </span>
              )}
              <ColumnVisibilityDropdown
                columns={ASN_COLUMN_IDS.map((id) => ({ id, label: getFieldLabel(id) }))}
                visibility={asnVisibility}
                onChange={onAsnVisChange}
              />
            </div>
          }
          isLoading={rankings.isLoading}
          isFetching={rankings.isFetching}
          loadingMessage="Profiling network latency..."
          error={rankings.error as AnalyticsCardError | null}
          isEmpty={!rankings.data?.top_asns?.length}
          className="min-h-[560px] [contain-intrinsic-size:560px]"
          contentClassName="p-0"
          helpContent={<SlowestNetworksHelp />}
        >
          <RankingTable
            key={sortBy}
            columns={asnColumns}
            data={rankings.data?.top_asns ?? []}
            dimension="asn"
            metric={sortBy}
            onMetricChange={setSortBy}
            columnVisibility={asnVisibility}
            onColumnVisibilityChange={setAsnVisibility}
            tableContainerClassName="max-h-[400px]"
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
          className="h-[360px] [contain-intrinsic-size:360px]"
          contentClassName="p-2"
          helpContent={<CacheTtlHelp />}
        >
          <PlotlyChart data={ttlDistData} layout={TTL_DIST_LAYOUT} height="100%" />
        </AnalyticsCard>

        <AnalyticsCard
          title="Origin vs Edge Latency (ms)"
          description="Average latency breakdown over time"
          icon={<Zap className="h-4 w-4" />}
          isLoading={distQuery.isLoading}
          isFetching={distQuery.isFetching}
          loadingMessage="Profiling origin vs edge latency..."
          error={distQuery.error as AnalyticsCardError | null}
          isEmpty={!hasOriginEdgeTs}
          className="h-[360px] [contain-intrinsic-size:360px]"
          contentClassName="p-2"
          helpContent={<OriginVsEdgeHelp />}
        >
          <PlotlyChart
            data={originEdgeTsData}
            layout={{ ...ORIGIN_EDGE_TS_LAYOUT, xaxis: makeTimeXAxis(startTime, endTime, timezone) }}
            height="100%"
          />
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
      {({ startTime, endTime, timezone, activeServiceId, filterPayload }) => (
        <PerformanceBody
          activeServiceId={activeServiceId}
          filterPayload={filterPayload}
          startTime={startTime}
          endTime={endTime}
          timezone={timezone}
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
