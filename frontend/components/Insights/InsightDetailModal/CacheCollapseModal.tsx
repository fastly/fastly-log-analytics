'use client'

import React, { useMemo } from 'react'
import {
  Activity,
  AlertCircle,
  CheckCircle2,
  Clock,
  FileText,
  Loader2,
  ShieldAlert,
} from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import type { ColumnDef } from '@/lib/table'
import { TimeSeriesChart } from '@/components/AnalyticsCard'
import { DataTableReadonly } from '@/components/DataTable'
import { client, extractApiError, queryKeys, unwrapClient } from '@/lib/api'
import { CHART_COLORS, cn, formatCount, statusBadgeClass } from '@/lib/utils'
import { useDateFormat } from '@/hooks/useSSE'
import { useServiceStore } from '@/stores/filterStore'
import type { components } from '@/types/api.generated'
import { cacheOutcome } from '@/lib/cloud-engine/cache-state'
import { InsightStatCard } from '../shared'
import { InsightModalShell } from './InsightModalShell'

type CacheMiss = components['schemas']['CacheMissPoint']

export interface CacheCollapseModalProps {
  isOpen: boolean
  onOpenChange: (open: boolean) => void
  url: string | null
  windowHours: string
  baselineHours: string
}

export function CacheCollapseModal({
  isOpen,
  onOpenChange,
  url,
  windowHours,
  baselineHours,
}: CacheCollapseModalProps) {
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const { full, abbr } = useDateFormat()

  const { data, isLoading, error } = useQuery({
    queryKey: queryKeys.insights.cacheCollapseDetail(
      activeServiceId,
      url,
      windowHours,
      baselineHours,
    ),
    queryFn: async ({ signal }) =>
      unwrapClient(
        client.POST('/api/insights/cache-collapse-detail', {
          signal,
          body: {
            url: url!,
            window_size_hrs: parseFloat(windowHours),
            baseline_hours: parseFloat(baselineHours),
          },
        }),
      ),
    enabled: isOpen && !!url && !!activeServiceId,
    staleTime: 30000,
  })

  const errorMsg = error ? extractApiError(error) : null

  const stats = useMemo(() => {
    if (!data?.timeline) return null
    const totalRequests = data.timeline.reduce((acc, curr) => acc + (curr.total_requests || 0), 0)
    const realHits = data.timeline.reduce((acc, curr) => acc + (curr.real_hits || 0), 0)
    return {
      totalRequests,
      realHits,
      baselineHitRate: (data.baseline_hit_rate_defined ?? data.baseline_hit_rate > 0)
        ? data.baseline_hit_rate
        : null,
      windowHitRate: data.breakdown && data.breakdown.hits + data.breakdown.misses > 0
        ? data.window_hit_rate
        : null,
    }
  }, [data])

  const chartData = useMemo(() => {
    if (!data?.timeline) return []
    return [
      {
        x: data.timeline.map((p) => p.bucket),
        y: data.timeline.map((p) => (p.expected_hits_defined ?? (data.baseline_hit_rate_defined ?? data.baseline_hit_rate > 0)) ? p.expected_hits : null),
        type: 'scatter',
        mode: 'lines',
        name: 'Expected HITs',
        line: { color: CHART_COLORS.info, width: 2, dash: 'dash' },
      },
      {
        x: data.timeline.map((p) => p.bucket),
        y: data.timeline.map((p) => p.real_hits),
        type: 'scatter',
        mode: 'lines',
        name: 'Real HITs',
        line: { color: CHART_COLORS.danger, width: 2 },
      },
    ]
  }, [data])

  const missColumns = useMemo<ColumnDef<CacheMiss>[]>(
    () => [
      {
        id: 'timestamp',
        header: `Timestamp (${abbr()})`,
        accessorFn: (e) => e.timestamp,
        size: 200,
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium whitespace-nowrap">
            {full(row.original.timestamp)}
          </span>
        ),
      },
      {
        id: 'cache',
        header: 'Cache Status',
        accessorFn: (e) => e.cache,
        size: 130,
        enableSorting: false,
        cell: ({ row }) => {
          const cache = row.original.cache
          const outcome = cacheOutcome(cache)
          const cacheBadgeColor = outcome === 'pass'
            ? 'bg-amber-500/10 text-amber-500 border-amber-500/20'
            : outcome === 'miss'
              ? 'bg-red-500/10 text-red-500 border-red-500/20'
              : 'bg-muted text-muted-foreground border-border'
          return (
            <span className={cn('px-1.5 py-0.5 rounded text-[10px] font-bold border', cacheBadgeColor)}>
              {cache}
            </span>
          )
        },
      },
      {
        id: 'pop',
        header: 'POP',
        accessorFn: (e) => e.pop ?? '',
        size: 90,
        enableSorting: false,
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.pop || '—'}</span>,
      },
      {
        id: 'ip',
        header: 'Client IP',
        accessorFn: (e) => e.ip ?? '',
        size: 150,
        enableSorting: false,
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">{row.original.ip || '—'}</span>
        ),
      },
      {
        id: 'status',
        header: 'HTTP Status',
        accessorFn: (e) => e.status ?? 0,
        size: 110,
        enableSorting: false,
        cell: ({ row }) => (
          <span className="block text-right">
            <span
              className={cn(
                'px-1.5 py-0.5 rounded font-mono font-semibold border text-[10px]',
                statusBadgeClass(row.original.status, 'traffic-light'),
              )}
            >
              {row.original.status || '—'}
            </span>
          </span>
        ),
      },
    ],
    [abbr, full],
  )

  const chartLayout = useMemo(() => ({ yaxis: { title: { text: 'Hits' } } }), [])

  return (
    <InsightModalShell
      isOpen={isOpen}
      onOpenChange={onOpenChange}
      maxWidthClass="max-w-4xl"
      icon={<ShieldAlert className="h-5 w-5 text-red-500 shrink-0" />}
      title={<span className="truncate max-w-[90%]">Cache Analysis: {url}</span>}
      description="Hit ratio (hits ÷ (hits + misses); PASS, synthetic and errors excluded) and cacheability (PASS share) vs. baseline."
    >
      {isLoading && (
        <div className="flex-1 flex flex-col items-center justify-center py-20 text-muted-foreground text-sm gap-2">
          <Loader2 className="h-8 w-8 animate-spin text-primary" />
          <span>Analyzing historical logs and calculating cache timelines…</span>
        </div>
      )}

      {errorMsg && (
        <div className="flex-1 flex flex-col items-center justify-center py-20 text-center px-4">
          <AlertCircle className="h-10 w-10 text-destructive mb-3" />
          <h3 className="text-sm font-medium text-destructive">Failed to load collapse details</h3>
          <p className="text-xs text-muted-foreground mt-1 max-w-md">{errorMsg}</p>
        </div>
      )}

      {!isLoading && !errorMsg && data && stats && (
        <>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
            <InsightStatCard
              icon={<Clock className="h-3 w-3" />}
              label="Baseline Hit Ratio"
              value={stats.baselineHitRate == null ? '—' : `${stats.baselineHitRate.toFixed(2)}%`}
              valueClass="text-blue-500"
              hint="hits ÷ (hits + misses)"
            />
            <InsightStatCard
              icon={<ShieldAlert className="h-3 w-3 text-red-400" />}
              label="Recent Hit Ratio"
              value={stats.windowHitRate == null ? '—' : `${stats.windowHitRate.toFixed(2)}%`}
              valueClass="text-red-500"
              hint="hits ÷ (hits + misses)"
            />
            <InsightStatCard
              icon={<Activity className="h-3 w-3" />}
              label="Total Requests"
              value={formatCount(stats.totalRequests)}
            />
            <InsightStatCard
              icon={<CheckCircle2 className="h-3 w-3 text-emerald-500" />}
              label="Total Cache Hits"
              value={formatCount(stats.realHits)}
            />
          </div>

          <div className="rounded-lg bg-muted/10 border border-border p-4">
            <div className="flex items-center justify-between mb-3">
              <h4 className="text-xs font-bold uppercase tracking-wider text-muted-foreground flex items-center gap-1.5">
                <Activity className="h-3.5 w-3.5" /> Recent Window Breakdown
              </h4>
              <span className="text-[11px] text-muted-foreground">
                PASS (uncacheable): {data.baseline_pass_rate.toFixed(1)}% →{' '}
                <span className="font-semibold text-amber-500">
                  {data.window_pass_rate.toFixed(1)}%
                </span>
              </span>
            </div>
            <div className="grid grid-cols-3 gap-3 text-center">
              <div className="p-2 rounded-md bg-emerald-500/10 border border-emerald-500/20">
                <div className="font-mono text-lg font-bold text-emerald-500">
                  {formatCount(data.breakdown?.hits ?? 0)}
                </div>
                <div className="text-[10px] uppercase tracking-wider text-muted-foreground">
                  Cacheable Hits
                </div>
              </div>
              <div className="p-2 rounded-md bg-red-500/10 border border-red-500/20">
                <div className="font-mono text-lg font-bold text-red-500">
                  {formatCount(data.breakdown?.misses ?? 0)}
                </div>
                <div className="text-[10px] uppercase tracking-wider text-muted-foreground">
                  Misses
                </div>
              </div>
              <div className="p-2 rounded-md bg-amber-500/10 border border-amber-500/20">
                <div className="font-mono text-lg font-bold text-amber-500">
                  {formatCount(data.breakdown?.passes ?? 0)}
                </div>
                <div className="text-[10px] uppercase tracking-wider text-muted-foreground">
                  Uncacheable (PASS)
                </div>
              </div>
            </div>
          </div>

          <div className="border border-border rounded-lg bg-muted/10 p-4 flex flex-col min-h-[300px]">
            <h4 className="text-xs font-bold uppercase tracking-wider text-muted-foreground mb-3 flex items-center gap-1.5">
              <Activity className="h-3.5 w-3.5" /> Hits Timeline (Expected vs. Real Hits)
            </h4>
            <div className="flex-1 w-full min-h-[220px]">
              <TimeSeriesChart data={chartData} layout={chartLayout} timezone="UTC" height={220} />
            </div>
          </div>

          <div className="flex flex-col min-h-[250px] border border-border rounded-lg bg-muted/10 p-4">
            <h4 className="text-xs font-bold uppercase tracking-wider text-muted-foreground mb-3 flex items-center gap-1.5">
              <FileText className="h-3.5 w-3.5" /> Recent Cache Misses (Max 50)
            </h4>
            {!data.recent_misses || data.recent_misses.length === 0 ? (
              <div className="flex-1 flex items-center justify-center text-xs text-muted-foreground italic">
                No cache misses captured for this lookback.
              </div>
            ) : (
              <div className="flex-1">
                <DataTableReadonly
                  columns={missColumns}
                  data={data.recent_misses}
                  hideToolbar
                  showPagination={false}
                  tableCaption="Recent cache misses"
                />
              </div>
            )}
          </div>
        </>
      )}
    </InsightModalShell>
  )
}
