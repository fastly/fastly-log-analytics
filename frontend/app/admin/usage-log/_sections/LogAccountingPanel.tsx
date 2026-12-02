'use client'

import React, { useState, useMemo } from 'react'
import { useQuery, keepPreviousData } from '@tanstack/react-query'
import { Database, AlertTriangle, Loader2 } from 'lucide-react'
import { client, extractApiError, queryKeys } from '@/lib/api'
import { formatCount, CHART_COLORS } from '@/lib/utils'
import { useCapabilities, useMounted } from '@/hooks/useBootstrap'
import { Skeleton } from '@/components/ui/skeleton'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { AnalyticsCard, TimeSeriesChart, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { IngestAccountingHelp } from '../../_sections/AdminHelp'
import { isCloudMode } from '@/lib/cloud-engine/mode'

const CLOUD_LOG_ACCOUNTING_PRESETS = [
  { label: 'Last full day', hours: 24, by: 'day' as const },
  { label: 'Last 7d', hours: 168, by: 'day' as const },
  { label: 'Last 30d', hours: 720, by: 'day' as const },
]

const HIGH_SCALE_LOG_ACCOUNTING_PRESETS = [
  { label: 'Last 1h', hours: 1, by: 'hour' as const },
  { label: 'Last 24h', hours: 24, by: 'hour' as const },
  { label: 'Last 7d', hours: 168, by: 'day' as const },
  { label: 'Last 30d', hours: 720, by: 'day' as const },
]

export function LogAccountingPanel() {
  const mounted = useMounted()
  const capabilities = useCapabilities()
  const cloudMode = capabilities.edition === 'cloud' || isCloudMode()
  const presets = cloudMode ? CLOUD_LOG_ACCOUNTING_PRESETS : HIGH_SCALE_LOG_ACCOUNTING_PRESETS
  const [presetIdx, setPresetIdx] = useState(() => (isCloudMode() ? 0 : 1))
  const safePresetIdx = Math.min(presetIdx, presets.length - 1)
  const preset = presets[safePresetIdx]
  const { data, isLoading, isFetching, error } = useQuery({
    queryKey: queryKeys.admin.logAccounting(preset.hours, preset.by),
    queryFn: async ({ signal }) => {
      const { data, error } = await client.GET('/api/admin/log-accounting', {
        signal,
        params: { query: { hours: preset.hours, by: preset.by } },
      })
      if (error) throw new Error(extractApiError(error))
      return data
    },
    placeholderData: keepPreviousData,
    staleTime: 30_000,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
  })

  const totals = data?.totals
  const capability = data as { available?: boolean; reason?: string } | undefined
  const buckets = useMemo(() => data?.buckets ?? [], [data?.buckets])
  const gapPct = totals?.gap_pct ?? 0
  const gapAbsPct = Math.abs(gapPct) * 100
  const gapColor =
    gapAbsPct <= 0.1
      ? 'text-green-700 dark:text-green-400'
      : gapAbsPct <= 1
        ? 'text-yellow-700 dark:text-yellow-400'
        : 'text-destructive'

  const catchup = data?.catchup
  const catchupBadge = useMemo(() => {
    if (!catchup) return null
    const fmtLag = (s: number | null | undefined) => {
      if (s == null) return ''
      if (s < 60) return `${s}s ago`
      if (s < 3600) return `${Math.floor(s / 60)}m ago`
      if (s < 86400) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m ago`
      return `${Math.floor(s / 86400)}d ago`
    }
    const palette: Record<string, { label: string; dot: string; text: string }> = {
      caught_up: { label: 'Caught up', dot: 'bg-green-500', text: 'text-green-700 dark:text-green-400' },
      backfilling: {
        label: `Backfilling${catchup.lag_seconds != null ? ` · ${fmtLag(catchup.lag_seconds)}` : ''}`,
        dot: 'bg-yellow-500',
        text: 'text-yellow-700 dark:text-yellow-400',
      },
      stalled: { label: `Stalled · ${fmtLag(catchup.lag_seconds)}`, dot: 'bg-red-500', text: 'text-destructive' },
      no_data: { label: 'No ingests yet', dot: 'bg-muted-foreground', text: 'text-muted-foreground' },
    }
    const p = palette[catchup.status] ?? palette.no_data
    return (
      <span
        className={`inline-flex items-center gap-1.5 text-[10px] font-medium ${p.text}`}
        title={catchup.latest_ingest_ts ? `Latest ingest: ${catchup.latest_ingest_ts}` : 'No ingests recorded'}
      >
        <span className={`h-1.5 w-1.5 rounded-full ${p.dot}`} />
        {p.label}
      </span>
    )
  }, [catchup])

  const chartData = useMemo(
    () => [
      {
        x: buckets.map((b) => b.ts),
        y: buckets.map((b) => b.fastly_requests),
        type: 'scatter',
        mode: 'lines',
        name: 'Fastly requests',
        line: { color: CHART_COLORS.info, width: 2 },
      },
      {
        x: buckets.map((b) => b.ts),
        y: buckets.map((b) => b.our_rows),
        type: 'scatter',
        mode: 'lines',
        name: 'We ingested (rows)',
        line: { color: CHART_COLORS.success, width: 2, dash: 'dot' },
      },
      {
        x: buckets.map((b) => b.ts),
        y: buckets.map((b) => b.file_count),
        type: 'scatter',
        mode: 'lines',
        name: 'Files ingested',
        yaxis: 'y2',
        line: { color: '#a855f7', width: 1.5, dash: 'dash' },
      },
    ],
    [buckets],
  )

  const chartLayout = useMemo(
    () => ({
      yaxis: { title: { text: 'requests / rows' } },
      yaxis2: { title: { text: 'files' }, overlaying: 'y', side: 'right', showgrid: false },
    }),
    [],
  )

  const summaryTiles = [
    { label: 'Fastly requests', value: formatCount(totals?.fastly_requests ?? 0), color: '' },
    { label: 'We ingested', value: formatCount(totals?.our_rows ?? 0), color: '' },
    { label: 'Gap (rows)', value: formatCount(totals?.gap ?? 0), color: gapColor },
    { label: 'Gap %', value: `${(gapPct * 100).toFixed(3)}%`, color: gapColor },
  ]

  return (
    <AnalyticsCard
      title="Ingest Accounting"
      helpContent={<IngestAccountingHelp />}
      description={cloudMode
        ? 'Completed UTC days: sample-adjusted Fastly request counters versus measured processed rows. Native accounting has daily precision.'
        : "Fastly's authoritative Platform Metrics request counter vs our locally-ingested rows, per bucket. Requests sit 1:1 with our rows, so a positive gap means requests Fastly served that never landed in our table."}
      icon={<Database className="h-4 w-4" />}
      error={error as AnalyticsCardError | null}
      headerAction={
        <div className="flex items-center justify-end gap-2 min-w-[260px]">
          <div className="flex items-center justify-end gap-1.5 min-w-[120px]">
            {catchupBadge}
            {isFetching && <Loader2 className="h-3 w-3 animate-spin text-muted-foreground" />}
          </div>
          <Select
            value={String(safePresetIdx)}
            onValueChange={(v) => {
              if (v) setPresetIdx(parseInt(v))
            }}
          >
            <SelectTrigger data-testid="admin-usage-log-accounting-granularity" className="h-8 w-[120px] text-xs">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {presets.map((p, i) => (
                <SelectItem key={p.label} value={String(i)}>
                  {p.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      }
    >
      <div
        className={`min-h-[312px] transition-opacity ${
          mounted && isFetching && !!data ? 'opacity-40 pointer-events-none' : ''
        }`}
      >
        {!mounted || (isLoading && !data) ? (
          <div>
            <div className="grid grid-cols-2 md:grid-cols-4 gap-3 mb-4">
              {[0, 1, 2, 3].map((i) => (
                <Skeleton key={i} className="h-[54px] w-full rounded-md" />
              ))}
            </div>
            <div className="h-[240px] flex items-center justify-center rounded-md border border-dashed border-muted bg-muted/10 text-xs text-muted-foreground italic">
              Loading log accounting…
            </div>
          </div>
        ) : error ? null : capability?.available === false ? (
          <p className="py-8 text-sm text-muted-foreground">{capability.reason}</p>
        ) : (
          <>
            <div className="grid grid-cols-2 md:grid-cols-4 gap-3 mb-4">
              {summaryTiles.map((tile) => (
                <div key={tile.label} className="rounded-md border border-muted bg-muted/20 px-3 py-2">
                  <div className="text-[9px] font-bold uppercase tracking-wider text-muted-foreground">
                    {tile.label}
                  </div>
                  <div className={`font-mono text-base ${tile.color}`}>{tile.value}</div>
                </div>
              ))}
            </div>
            {data?.sustained_loss && (
              <div className="mb-3 text-xs px-3 py-2 rounded-md border border-destructive/40 bg-destructive/10 text-destructive">
                <AlertTriangle className="h-3 w-3 inline mr-1.5" />
                Sustained loss: {data.sustained_loss.n_buckets} consecutive{' '}
                {preset.by === 'hour' ? 'hours' : 'days'} ≥5% gap since {data.sustained_loss.started_at} — peak{' '}
                {(data.sustained_loss.max_gap_pct * 100).toFixed(1)}%,{' '}
                {formatCount(data.sustained_loss.total_lost_lines)} rows missing
              </div>
            )}
            {totals?.worst_bucket_ts && (totals.worst_bucket_gap_pct ?? 0) > 0.01 && (
              <div className="mb-3 text-xs px-3 py-2 rounded-md border border-yellow-500/30 bg-yellow-500/10 text-yellow-700 dark:text-yellow-300">
                <AlertTriangle className="h-3 w-3 inline mr-1.5" />
                Worst bucket: {totals.worst_bucket_ts} — {((totals.worst_bucket_gap_pct ?? 0) * 100).toFixed(2)}% gap
              </div>
            )}
            {buckets.length > 0 ? (
              <TimeSeriesChart data={chartData} layout={chartLayout} timezone="UTC" height={240} />
            ) : (
              <div className="h-[240px] flex items-center justify-center rounded-md border border-dashed border-muted bg-muted/10 text-xs text-muted-foreground italic">
                No data in this window yet.
              </div>
            )}
          </>
        )}
      </div>
    </AnalyticsCard>
  )
}
