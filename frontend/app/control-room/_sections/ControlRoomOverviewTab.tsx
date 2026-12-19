'use client'

import React from 'react'
import { ArrowRight } from 'lucide-react'
import Link from 'next/link'
import { Card, CardHeader, CardTitle, CardContent } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { CardHelpButton } from '@/components/ui/confirm-dialog'
import { useServiceStore } from '@/stores/filterStore'
import { formatDate, buildServiceHref, CHART_COLORS } from '@/lib/utils'
import { useCapabilities } from '@/hooks/useBootstrap'
import { sparseCount, statusCount } from './useControlRoomStream'
import {
  type MetricsData,
  type MetricsTick,
  type ErrorEvent,
  type TabCommonProps,
  RealtimeMetricCard,
  RealtimeChart,
  ConnectionBadge,
  FreshnessBadge,
  RtDownBanner,
  MetricCardGrid,
  TabPanelShell,
  seriesTraces,
} from './ControlRoomWidgets'

function ErrorFilterCell({
  filterKey,
  value,
  activeServiceId,
  className = 'px-3 py-2',
  bold = false,
}: {
  filterKey: string
  value: string | number
  activeServiceId: string | null
  className?: string
  bold?: boolean
}) {
  const str = String(value)
  return (
    <td className={className} title={filterKey === 'url' ? str : undefined}>
      {str ? (
        <Link
          className={`${bold ? 'font-semibold ' : ''}underline decoration-dotted underline-offset-2`}
          href={buildServiceHref(`/dashboard?filter_${filterKey}=${encodeURIComponent(str)}`, activeServiceId)}
          prefetch={false}
        >
          {value}
        </Link>
      ) : (
        '(unknown)'
      )}
    </td>
  )
}

function RecentErrorsCard({
  events,
  connected,
  lagSeconds,
  latestLogAt,
  piiRestricted,
  budgetExceeded,
  timezone,
}: {
  events: ErrorEvent[]
  connected: boolean
  lagSeconds?: number | null
  latestLogAt?: string | null
  piiRestricted?: boolean
  budgetExceeded?: boolean
  timezone: string
}) {
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const { realtime_error_sse: realtimeErrorSse } = useCapabilities()
  const scanUnavailable = !realtimeErrorSse && (budgetExceeded || !connected)
  const badgeVariant = scanUnavailable ? 'warning' : !realtimeErrorSse
    ? piiRestricted
      ? 'secondary'
      : latestLogAt
        ? lagSeconds != null && lagSeconds > 120
          ? 'warning'
          : 'success'
        : 'secondary'
    : connected
      ? 'success'
      : 'destructive'
  const badgeText = scanUnavailable ? 'Scan unavailable' : !realtimeErrorSse
    ? piiRestricted
      ? 'PII-restricted'
      : latestLogAt
        ? lagSeconds != null
          ? `Latest log: ${lagSeconds}s ago`
          : 'Latest log: —'
        : 'Awaiting logs'
    : connected
      ? 'Listening'
      : 'Disconnected'
  const emptyMessage = !realtimeErrorSse
    ? piiRestricted
      ? 'Raw error log details are hidden for the analyst-no-pii role.'
      : latestLogAt
        ? 'No recent 4xx/5xx errors in ingested Parquet logs.'
        : 'No ingested Parquet logs yet.'
    : connected
      ? 'No recent 4xx/5xx errors.'
      : 'Listening for errors...'
  return (
    <Card className="contain-intrinsic-size-[320px]">
      <CardHeader className="flex flex-row items-center justify-between gap-3">
        <CardTitle>{realtimeErrorSse ? 'Live errors' : 'Recent ingested errors'}</CardTitle>
        <div className="flex items-center gap-2">
          <Badge variant={badgeVariant}>{badgeText}</Badge>
          <CardHelpButton
            title={realtimeErrorSse ? 'About Live Errors' : 'About Recent Ingested Errors'}
            ariaLabel={realtimeErrorSse ? 'About Live errors' : 'About Recent ingested errors'}
          >
            <p className="text-sm text-muted-foreground">
              {realtimeErrorSse
                ? 'Real-time stream of recent 4xx and 5xx HTTP responses from Fastly edge logs. Click Status, Path, PoP, or Client IP values to pivot into filtered Dashboard logs.'
                : 'Recent 4xx and 5xx HTTP responses queried via DuckDB-WASM from the newest ingested Parquet window (~60s catalog updates). Click Status, Path, PoP, or Client IP values to pivot into filtered Dashboard logs.'}
            </p>
          </CardHelpButton>
        </div>
      </CardHeader>
      <CardContent>
        {scanUnavailable ? (
          <div
            role="alert"
            className="rounded-md border border-amber-500/30 bg-amber-500/10 px-4 py-6 text-center text-sm text-amber-700 dark:text-amber-300"
          >
            {budgetExceeded
              ? 'Scan budget exceeded (16 MiB / 256 files) for the 15-minute window; recent errors could not be scanned.'
              : 'Recent error scan unavailable. Retrying on the next refresh.'}
          </div>
        ) : events.length === 0 ? (
          <p className="py-8 text-center text-sm text-muted-foreground">
            {emptyMessage}
          </p>
        ) : (
          <div className="overflow-x-auto rounded-lg border">
            <table className="w-full text-sm">
              <caption className="sr-only">Recent HTTP errors</caption>
              <thead className="bg-muted/50 text-left">
                <tr>
                  {['Time', 'Status', 'Path', 'PoP', 'Client IP'].map((h) => (
                    <th key={h} className="px-3 py-2 font-medium">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {events.map((event) => (
                  <tr key={event.event_id} className="border-t">
                    <td className="whitespace-nowrap px-3 py-2">{formatDate(event.timestamp, timezone, 'h:mm:ss a')}</td>
                    <ErrorFilterCell filterKey="status" value={event.status} activeServiceId={activeServiceId} bold />
                    <ErrorFilterCell
                      filterKey="url"
                      value={event.url}
                      activeServiceId={activeServiceId}
                      className="max-w-sm truncate px-3 py-2"
                    />
                    <ErrorFilterCell filterKey="pop" value={event.pop} activeServiceId={activeServiceId} />
                    <ErrorFilterCell
                      filterKey="client_ip"
                      value={event.client_ip}
                      activeServiceId={activeServiceId}
                      className="px-3 py-2 font-mono"
                    />
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

export function OverviewTab({
  tick,
  rtDown,
  historicalHref,
  series,
  rollingAvg,
  errorEvents,
  errorsConnected,
  errorLagSeconds,
  errorLatestLogAt,
  errorPiiRestricted,
  errorBudgetExceeded,
  timezone,
}: TabCommonProps & {
  errorEvents: ErrorEvent[]
  errorsConnected: boolean
  errorLagSeconds?: number | null
  errorLatestLogAt?: string | null
  errorPiiRestricted?: boolean
  errorBudgetExceeded?: boolean
  timezone: string
}) {
  const data = tick?.data
  return (
    <TabPanelShell rtDown={rtDown} historicalHref={historicalHref} historicalLabel="overview">
      <MetricCardGrid
        data={data}
        rollingAvg={rollingAvg}
        rtDown={rtDown}
        cards={[
          {
            title: 'Requests/s',
            suffix: ' req/s',
            rateFn: (d) => d.requests_per_second,
            helpText:
              'Total HTTP requests per second across all Fastly edge PoPs. Rolling averages smooth out per-second spikes — the 60s average is most representative of sustained load.',
          },
          {
            title: 'Error Rate',
            decimals: 2,
            suffix: '%',
            rateFn: (d) => (d.error_rate != null ? d.error_rate * 100 : null),
            thresholds: { warn: 1, critical: 5, direction: 'above' },
            helpText:
              'Percentage of responses with 4xx or 5xx status codes. Card turns amber above 1% and red above 5%.',
          },
          {
            title: 'Cache Hit Ratio',
            decimals: 1,
            suffix: '%',
            rateFn: (d) => (d.cache_hit_ratio != null ? d.cache_hit_ratio * 100 : null),
            thresholds: { warn: 90, critical: 50, direction: 'below' },
            helpText:
              "Percentage of requests served from Fastly's edge cache without reaching your origin. Higher is better — below 90% warns, below 50% is critical. Drops may indicate cache-busting query strings, low TTLs, or new uncacheable content.",
          },
          {
            title: 'Bandwidth',
            decimals: 2,
            suffix: ' Mbps',
            rateFn: (d) => d.bandwidth_mbps,
            helpText:
              'Total bandwidth delivered across all PoPs in megabits per second, including both cached and origin-fetched content.',
          },
        ]}
      />
      <div className="grid gap-6 md:grid-cols-2">
        <RealtimeChart
          title="Total Requests"
          yAxisSuffix=" req/s"
          helpText="Per-second request count across all PoPs. Sudden spikes may indicate traffic surges, bot activity, or DDoS events."
          traces={seriesTraces(series, [
            ['Requests', CHART_COLORS.info, (d) => d.total_requests ?? d.requests_per_second],
          ])}
        />
        <RealtimeChart
          title="Status Code Breakdown"
          yAxisSuffix=" req/s"
          stacked
          helpText="Per-second breakdown by HTTP status class. 2xx = success, 3xx = redirects, 4xx = client errors (broken links, auth failures), 5xx = origin/server errors."
          traces={seriesTraces(series, [
            ['1xx', CHART_COLORS.neutral, (d) => statusCount(d, 'status_1xx')],
            ['2xx', '#22c55e', (d) => statusCount(d, 'status_2xx')],
            ['3xx', CHART_COLORS.info, (d) => statusCount(d, 'status_3xx')],
            ['4xx', '#eab308', (d) => statusCount(d, 'status_4xx')],
            ['5xx', CHART_COLORS.danger, (d) => statusCount(d, 'status_5xx')],
          ])}
        />
      </div>
      <div className="grid gap-6 md:grid-cols-2">
        <RealtimeChart
          title="Cache Performance"
          yAxisSuffix=" req/s"
          stacked
          helpText="Hit = served from edge cache, Miss = fetched from origin and cached, Pass = bypassed cache entirely (uncacheable or VCL pass rules). A growing Pass ratio may indicate misconfigured cache rules."
          traces={seriesTraces(series, [
            ['Hit', '#22c55e', (d) => d.total_hits],
            ['Miss', '#f97316', (d) => d.total_miss],
            ['Pass', CHART_COLORS.neutral, (d) => d.total_pass],
          ])}
        />
        <RealtimeChart
          title="Origin Load"
          dualYAxis
          yAxisSuffix=" req/s"
          y2AxisSuffix="%"
          helpText="Left axis: requests reaching your origin per second. Right axis: cache hit ratio — when it drops, more requests flow through to origin."
          traces={seriesTraces(series, [
            ['Origin req/s', CHART_COLORS.info, (d) => d.origin_requests_per_second],
            ['Cache Hit %', '#22c55e', (d) => d.cache_hit_ratio == null ? null : d.cache_hit_ratio * 100, 'y2'],
          ])}
        />
      </div>
      <div className="grid gap-6 md:grid-cols-2">
        <RealtimeChart
          title="2xx/3xx Status Codes"
          yAxisSuffix=" req/s"
          stacked
          helpText="Successful (2xx) and redirect/not-modified (3xx) responses per second. Sudden drops in 200 or spikes in 302/304 often indicate upstream routing or revalidation shifts."
          traces={seriesTraces(
            series,
            (
              [
                ['200', '#22c55e'],
                ['204', '#86efac'],
                ['301', CHART_COLORS.info],
                ['302', '#93c5fd'],
                ['304', '#6366f1'],
              ] as const
            ).map(([c, col]) => [c, col, (d: MetricsData) => sparseCount(d.status_detail, c)]),
          )}
        />
        <RealtimeChart
          title="4xx/5xx Status Codes"
          yAxisSuffix=" req/s"
          stacked
          helpText="Client error (4xx) and origin/edge server error (5xx) rates broken down by exact HTTP status code to distinguish rate-limiting (429), missing assets (404), and origin failures (5xx)."
          traces={seriesTraces(
            series,
            (
              [
                ['400', '#eab308'],
                ['401', CHART_COLORS.warning],
                ['403', '#f97316'],
                ['404', '#fb923c'],
                ['429', CHART_COLORS.danger],
                ['500', '#dc2626'],
                ['502', '#b91c1c'],
                ['503', '#991b1b'],
                ['504', '#7f1d1d'],
              ] as const
            ).map(([c, col]) => [c, col, (d: MetricsData) => sparseCount(d.status_detail, c)]),
          )}
        />
      </div>
      <RecentErrorsCard
        events={errorEvents}
        connected={errorsConnected}
        lagSeconds={errorLagSeconds}
        latestLogAt={errorLatestLogAt}
        piiRestricted={errorPiiRestricted}
        budgetExceeded={errorBudgetExceeded}
        timezone={timezone}
      />
    </TabPanelShell>
  )
}

export function MobileOverview({
  connected,
  lastTickTime,
  timezone,
  tick,
  rtDown,
}: {
  connected: boolean
  lastTickTime: Date | null
  timezone: string
  tick: MetricsTick | null
  rtDown: boolean
}) {
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const data = tick?.data
  return (
    <div className="space-y-4 md:hidden">
      <div className="flex items-center gap-2 flex-wrap">
        <ConnectionBadge connected={connected} />
        <FreshnessBadge lastTickTime={lastTickTime} timezone={timezone} />
      </div>
      {rtDown && <RtDownBanner />}
      <Card>
        <CardHeader className="flex flex-row items-center justify-between space-y-0">
          <CardTitle>Live Overview</CardTitle>
          <CardHelpButton title="About Live Overview" ariaLabel="About Live Overview">
            <p className="text-sm text-muted-foreground">
              Compact live snapshot of real-time request throughput, error percentage, edge cache hit ratio, and egress bandwidth.
            </p>
          </CardHelpButton>
        </CardHeader>
        <CardContent>
          {data ? (
            <div className={`grid grid-cols-2 gap-3 ${rtDown ? 'opacity-50' : ''}`}>
              <RealtimeMetricCard
                title="Requests/s"
                value={data.requests_per_second}
                suffix=" req/s"
                helpText="Total live HTTP requests per second arriving at Fastly edge PoPs."
              />
              <RealtimeMetricCard
                title="Error Rate"
                value={data.error_rate != null ? Number((data.error_rate * 100).toFixed(2)) : null}
                suffix="%"
                thresholds={{ warn: 1, critical: 5, direction: 'above' }}
                helpText="Percentage of live requests returning 4xx or 5xx responses."
              />
              <RealtimeMetricCard
                title="Cache Hit"
                value={data.cache_hit_ratio != null ? Number((data.cache_hit_ratio * 100).toFixed(1)) : null}
                suffix="%"
                thresholds={{ warn: 90, critical: 50, direction: 'below' }}
                helpText="Share of live cacheable requests served directly from Fastly edge caches."
              />
              <RealtimeMetricCard
                title="Bandwidth"
                value={data.bandwidth_mbps != null ? Number(data.bandwidth_mbps.toFixed(2)) : null}
                suffix=" Mbps"
                helpText="Current edge response egress throughput in megabits per second."
              />
            </div>
          ) : (
            <p className="text-muted-foreground text-sm">Waiting for metrics stream...</p>
          )}
        </CardContent>
      </Card>
      <Link href={buildServiceHref('/dashboard', activeServiceId)} prefetch={false}>
        <Button variant="outline" size="sm" className="w-full">
          View full dashboard
          <ArrowRight className="ml-1.5 h-3.5 w-3.5" />
        </Button>
      </Link>
    </div>
  )
}
