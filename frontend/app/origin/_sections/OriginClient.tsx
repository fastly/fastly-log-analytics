'use client'

import React from 'react'
import { parseAsStringLiteral, useQueryState } from 'nuqs'
import { Server } from 'lucide-react'
import { client, unwrapClient } from '@/lib/api'
import type { components, PlotlyTrace } from '@/types/api'
import {
  CHART_COLORS,
  formatDate,
  INTERVAL_SECONDS,
  statusHex,
  useTimeseriesToTraces,
  type RangeWire,
  type RangeWireArgs,
} from '@/lib/utils'
import {
  useAnalyticsReportQuery,
  useColumnVisibility,
  useReportPageState,
} from '@/hooks/useReportPageState'
import { useActiveLogFields, useCapabilities } from '@/hooks/useBootstrap'
import { areCatalogRequirementsMet, GENERATED_WIDGET_PREREQS } from '@/lib/generated/catalogMeta.generated'
import { ChartIntervalButtons, ReportLayout, type ReportLayoutRenderProps } from '@/components/ReportLayout'
import { readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { ORIGIN_SSR_SECTIONS } from '@/lib/ssr/sections'
import { hasFilterValues, originRollupSections, originStatusFilter } from '@/lib/cloud-engine/rollup-sections'
import {
  Aggregates,
  ApproxBadge,
  type OriginAggregates,
  type OriginIpHealth,
  type OriginIpHealthRow,
  type OriginPopLatency,
  type OriginPopLatencyRow,
  type OriginSlowUrlRow,
  type OriginSlowUrls,
  type OriginStatusCodes,
  type OriginSummary,
  type OriginTimeseries,
  type SectionQuery,
} from './Aggregates'
import {
  ORIGIN_METRICS,
  ORIGIN_PERCENTILES,
  type OriginMetric,
  type OriginPercentile,
} from './originMetrics'
import { Timeseries, type TimeseriesProps } from './Timeseries'
import { LatencyHeatmap, type LatencyHeatmapProps } from './LatencyHeatmap'

export {
  Aggregates,
  ApproxBadge,
  Timeseries,
  type OriginAggregates,
  type OriginSummary,
  type OriginTimeseries,
  type OriginSlowUrls,
  type OriginStatusCodes,
  type OriginPopLatency,
  type OriginIpHealth,
  type OriginSlowUrlRow,
  type OriginPopLatencyRow,
  type OriginIpHealthRow,
  type SectionQuery,
  type OriginMetric,
  type OriginPercentile,
  type TimeseriesProps,
  type LatencyHeatmapProps,
}

type OriginSection = NonNullable<components['schemas']['OriginAggregatesRequest']['sections']>[number]

const ORIGIN_SECTIONS: OriginSection[] = [...ORIGIN_SSR_SECTIONS]

type OriginReportContentProps = ReportLayoutRenderProps &
  Pick<RangeWireArgs, 'relativeRange' | 'isAutoRange' | 'anchor'>

const TREND_MAP: Record<string, number> = { '5m': 300, '1h': 3600, '1d': 86400 }

function OriginReportContent({
  startTime, endTime, timezone, activeServiceId, filterPayload, config,
  trend, setTrend, setChartInterval, relativeRange, isAutoRange, anchor,
}: OriginReportContentProps) {
  const [originMetric, setOriginMetric] = useQueryState('metric', parseAsStringLiteral(ORIGIN_METRICS).withDefault('ttfb'))
  const [originPercentile, setOriginPercentile] = useQueryState('percentile', parseAsStringLiteral(ORIGIN_PERCENTILES).withDefault('p95'))
  const { isFieldActive } = useActiveLogFields()
  const [urlVisibility, setUrlVisibility, onUrlVisChange] = useColumnVisibility()
  const [popVisibility, setPopVisibility, onPopVisChange] = useColumnVisibility()
  const [ipVisibility, setIpVisibility, onIpVisChange] = useColumnVisibility()
  const { analytics_rollup_first: analyticsRollupFirst } = useCapabilities()
  const interval = config.effectiveInterval === '1 second' ? '1 minute' : config.effectiveInterval
  const bucketMinutes = INTERVAL_SECONDS[interval] / 60
  const validIntervals = new Set(config.validIntervals)
  validIntervals.delete('1 second')
  validIntervals.add(interval)
  const validTrends = new Set(config.validTrends)
  validTrends.delete('1m')
  const statusFilter = analyticsRollupFirst ? originStatusFilter(filterPayload) : null
  const eligibleStatusFilter = statusFilter !== null
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }

  const bundleScopeKey = React.useMemo(
    () => JSON.stringify([activeServiceId, relativeRange, isAutoRange, startTime, endTime, filterPayload]),
    [activeServiceId, relativeRange, isAutoRange, startTime, endTime, filterPayload],
  )
  const [initialTs, setInitialTs] = React.useState(() => ({
    scopeKey: bundleScopeKey,
    bucketMinutes,
    metric: originMetric,
    percentile: originPercentile,
  }))
  if (initialTs.scopeKey !== bundleScopeKey) {
    setInitialTs({
      scopeKey: bundleScopeKey,
      bucketMinutes,
      metric: originMetric,
      percentile: originPercentile,
    })
  }
  const tsParamsChanged =
    bucketMinutes !== initialTs.bucketMinutes ||
    originMetric !== initialTs.metric ||
    originPercentile !== initialTs.percentile

  // Cloud answers these sections from summaries when unfiltered or filtered to exact status codes;
  // read them apart so they paint without waiting on the raw scan the remaining sections need.
  const rollupSections: OriginSection[] =
    analyticsRollupFirst && (!hasFilterValues(filterPayload) || eligibleStatusFilter)
      ? statusFilter && statusFilter.length > 1
        ? ['status_codes']
        : originRollupSections({
            metric: initialTs.metric,
            bucketMinutes: initialTs.bucketMinutes,
            splitByLeg: false,
            filteredStatus: statusFilter?.length === 1,
          })
      : []
  const rawSections = ORIGIN_SECTIONS.filter((section) => !rollupSections.includes(section))

  const postOrigin = (
    sections: OriginSection[],
    rangeBody: RangeWire['rangeBody'],
    signal: AbortSignal | undefined,
    tsOpts: { bucketMinutes: number; metric: OriginMetric; percentile: OriginPercentile } = {
      bucketMinutes: initialTs.bucketMinutes,
      metric: initialTs.metric,
      percentile: initialTs.percentile,
    },
  ) =>
    unwrapClient(
      client.POST('/api/origin/aggregates', {
        signal,
        body: {
          filters: filterPayload,
          bucket_minutes: tsOpts.bucketMinutes,
          split_by_leg: false,
          timeseries_metric: tsOpts.metric,
          timeseries_percentile: tsOpts.percentile,
          slow_urls_limit: 20,
          slow_urls_min_requests: 50,
          pop_latency_limit: 30,
          ip_health_limit: 30,
          sections,
          ...rangeBody,
        },
      }),
      'Failed to load origin aggregates',
    )

  const bundle = useAnalyticsReportQuery<OriginAggregates | undefined>({
    namespace: ['origin', 'aggregates'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [initialTs.bucketMinutes, initialTs.metric, initialTs.percentile, rawSections],
    queryOptions: { enabled: rawSections.length > 0 },
    queryFn: ({ rangeBody, signal }) => postOrigin(rawSections, rangeBody, signal),
  })

  const rollupHasSeries = rollupSections.includes('timeseries')
  const rollupQuery = useAnalyticsReportQuery<OriginAggregates | undefined>({
    namespace: ['origin', 'aggregates', 'rollup'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: rollupHasSeries
      ? [initialTs.bucketMinutes, initialTs.metric, initialTs.percentile, rollupSections]
      : [rollupSections],
    queryOptions: { enabled: rollupSections.length > 0 },
    queryFn: ({ rangeBody, signal }) => postOrigin(rollupSections, rangeBody, signal),
  })

  const tsOverrideQuery = useAnalyticsReportQuery<OriginAggregates | undefined>({
    namespace: ['origin', 'aggregates', 'timeseries'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: [bucketMinutes, originMetric, originPercentile],
    queryOptions: { enabled: tsParamsChanged },
    queryFn: ({ rangeBody, signal }) =>
      postOrigin(['timeseries'], rangeBody, signal, {
        bucketMinutes,
        metric: originMetric,
        percentile: originPercentile,
      }),
  })
  const rollup = rollupSections.length > 0 ? readRollupMeta(rollupQuery.data) : undefined

  const sourceOf = (section: OriginSection) => (rollupSections.includes(section) ? rollupQuery : bundle)
  const summarySource = sourceOf('summary')
  const summary = React.useMemo(
    () => ({ data: summarySource.data?.summary, isLoading: summarySource.isLoading, isFetching: summarySource.isFetching, error: summarySource.error }),
    [summarySource.data?.summary, summarySource.isLoading, summarySource.isFetching, summarySource.error],
  )
  const tsSource = tsParamsChanged ? tsOverrideQuery : sourceOf('timeseries')
  const originTs = React.useMemo(
    () => ({ data: tsSource.data?.timeseries, isLoading: tsSource.isLoading, isFetching: tsSource.isFetching, error: tsSource.error }),
    [tsSource.data?.timeseries, tsSource.isLoading, tsSource.isFetching, tsSource.error],
  )
  const slowSource = sourceOf('slow_urls')
  const slowUrls = React.useMemo(
    () => ({ data: slowSource.data?.slow_urls, isLoading: slowSource.isLoading, isFetching: slowSource.isFetching, error: slowSource.error }),
    [slowSource.data?.slow_urls, slowSource.isLoading, slowSource.isFetching, slowSource.error],
  )
  const statusSource = sourceOf('status_codes')
  const statusCodes = React.useMemo(
    () => ({ data: statusSource.data?.status_codes, isLoading: statusSource.isLoading, isFetching: statusSource.isFetching, error: statusSource.error }),
    [statusSource.data?.status_codes, statusSource.isLoading, statusSource.isFetching, statusSource.error],
  )
  const popSource = sourceOf('pop_latency')
  const popLatency = React.useMemo(
    () => ({ data: popSource.data?.pop_latency, isLoading: popSource.isLoading, isFetching: popSource.isFetching, error: popSource.error }),
    [popSource.data?.pop_latency, popSource.isLoading, popSource.isFetching, popSource.error],
  )
  const ipSource = sourceOf('ip_health')
  const ipHealth = React.useMemo(
    () => ({ data: ipSource.data?.ip_health, isLoading: ipSource.isLoading, isFetching: ipSource.isFetching, error: ipSource.error }),
    [ipSource.data?.ip_health, ipSource.isLoading, ipSource.isFetching, ipSource.error],
  )

  const baseOriginTraces = useTimeseriesToTraces(
    originTs.data?.series,
    React.useMemo(() => [{ key: 'value', name: originMetric === 'ttfb' ? 'Origin TTFB' : 'Origin TTLB', color: CHART_COLORS.danger, fill: 'tozeroy' }], [originMetric]),
    timezone,
  )

  const originSeries = originTs.data?.series
  const originTsChartData = React.useMemo(() => {
    const traces: PlotlyTrace[] = baseOriginTraces.map((t) => ({ ...t, mode: 'lines+markers', marker: { size: 4, color: t.line?.color } }))
    if (trend !== 'off' && originSeries?.length) {
      const xValues = originSeries.map((d) => formatDate(d.time, timezone, 'yyyy-MM-dd HH:mm:ss'))
      const yValues = originSeries.map((d) => (d.value != null && Number.isFinite(Number(d.value)) ? Number(d.value) : null))
      const n = yValues.length
      const windowSize =
        trend === 'auto'
          ? Math.floor(n / (n > 1000 ? 20 : n > 100 ? 10 : 5))
          : Math.floor((TREND_MAP[trend] ?? 0) / (bucketMinutes * 60))

      if (windowSize > 1) {
        const trendY = new Array(n).fill(null)
        for (let i = windowSize - 1; i < n; i++) {
          let sum = 0, count = 0
          for (let j = 0; j < windowSize; j++) {
            const v = yValues[i - j]
            if (v != null) { sum += v; count++ }
          }
          trendY[i] = count > 0 ? sum / count : null
        }
        traces.push({
          x: xValues,
          y: trendY,
          type: 'scatter',
          mode: 'lines',
          name: `${trend === 'auto' ? 'Auto ' : ''}Trend`,
          line: { color: '#f97316', width: 3 },
        })
      }
    }
    return traces
  }, [baseOriginTraces, originSeries, timezone, trend, bucketMinutes])

  const statusRows = statusCodes.data?.rows
  const statusData = React.useMemo((): PlotlyTrace[] => {
    if (!statusRows?.length) return []
    return [{
      values: statusRows.map((r) => r.count),
      labels: statusRows.map((r) => (r.status === -1 ? 'Other' : `HTTP ${r.status}`)),
      type: 'pie',
      hole: 0.4,
      marker: { colors: statusRows.map((r) => (r.status === -1 ? CHART_COLORS.neutral : statusHex(r.status))) },
    }]
  }, [statusRows])

  if (summary.data?.has_data === false && ![originTs, slowUrls, statusCodes, popLatency, ipHealth]
    .some(section => section.isLoading || section.data?.has_data || section.error)) {
    return (
      <div data-testid="origin-report-shell" className="min-h-[960px] flex flex-col">
        <RollupDataThroughSlot reserve={rollupSections.length > 0} meta={rollup} className="mb-4" />
        <div className="flex flex-1 flex-col items-center justify-center py-8 text-center">
          <div className="bg-muted h-10 w-10 rounded-full flex items-center justify-center mb-2">
            <Server className="h-5 w-5 text-muted-foreground" />
          </div>
          {areCatalogRequirementsMet('origin_overview', isFieldActive) ? (
            <>
              <h3 className="text-xs font-semibold">No Origin Metrics Yet</h3>
              <p className="text-xs text-muted-foreground max-w-md mt-1">
                No origin measurements are available for the full range. Check field coverage and MISS/PASS traffic.
              </p>
            </>
          ) : (
            <>
              <h3 className="text-xs font-semibold">No Origin Metrics Found</h3>
              <p className="text-xs text-muted-foreground max-w-md mt-1">
                {GENERATED_WIDGET_PREREQS.origin_overview.prereq_message}{' '}
                If recently enabled, it may take a few minutes for data to appear.
              </p>
            </>
          )}
        </div>
      </div>
    )
  }

  return (
    <div data-testid="origin-report-shell" className="min-h-[960px]">
      <RollupDataThroughSlot reserve={rollupSections.length > 0} meta={rollup} className="mb-4" />
      <div data-testid="origin-aggregates-slot" className="mb-6 min-h-[1304px] md:min-h-[660px] lg:min-h-[338px]">
        {summary.data?.has_data !== false && <Aggregates summary={summary} />}
      </div>
      <Timeseries
        originTs={originTs}
        originTsChartData={originTsChartData}
        statusCodes={statusCodes}
        statusData={statusData}
        originMetric={originMetric}
        setOriginMetric={setOriginMetric}
        originPercentile={originPercentile}
        setOriginPercentile={setOriginPercentile}
        trend={trend}
        setTrend={setTrend}
        config={{ ...config, effectiveInterval: interval, validIntervals, validTrends }}
        intervalButtons={<ChartIntervalButtons effectiveInterval={interval} validIntervals={validIntervals} onIntervalChange={setChartInterval} />}
        startTime={startTime}
        endTime={endTime}
        timezone={timezone}
      />
      <LatencyHeatmap
        slowUrls={slowUrls}
        popLatency={popLatency}
        ipHealth={ipHealth}
        ipRollup={rollup}
        summary={summary}
        urlVisibility={urlVisibility}
        setUrlVisibility={setUrlVisibility}
        onUrlVisChange={onUrlVisChange}
        popVisibility={popVisibility}
        setPopVisibility={setPopVisibility}
        onPopVisChange={onPopVisChange}
        ipVisibility={ipVisibility}
        setIpVisibility={setIpVisibility}
        onIpVisChange={onIpVisChange}
      />
    </div>
  )
}

export default function OriginClient({
  nowServerStr,
}: { nowServerStr?: string; params?: unknown; searchParams?: unknown } = {}) {
  const { relativeRange, isAutoRange, anchor } = useReportPageState(nowServerStr)
  return (
    <ReportLayout
      title="Origin Performance"
      description="Real-time backend health, fetch timing, and error analysis."
      icon={Server}
      defaultInterval="1 minute"
      syncMetricFromUrl={false}
    >
      {(props) => (
        <OriginReportContent
          {...props}
          relativeRange={relativeRange}
          isAutoRange={isAutoRange}
          anchor={anchor}
        />
      )}
    </ReportLayout>
  )
}
