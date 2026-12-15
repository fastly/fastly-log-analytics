'use client'

import React from 'react'
import { QueryClientContext } from '@tanstack/react-query'
import { useActiveLogFields } from '@/hooks/useBootstrap'
import { ImageIcon, TrendingDown, Zap, Activity, DollarSign, Sparkles, ArrowRight } from 'lucide-react'
import type { ColumnDef } from '@/lib/table'
import { DataTableReadonly, FilterValueCell } from '@/components/DataTable'
import { StatCard } from '@/components/ui/confirm-dialog'
import { AnalyticsCard } from '@/components/AnalyticsCard'
import { PlotlyChart } from '@/components/PlotlyChart'
import { Skeleton, SkeletonGrid } from '@/components/ui/skeleton'
import { formatBytes, formatCompactCount, formatCurrency, CHART_COLORS } from '@/lib/utils'
import type { components } from '@/types/api.generated'
import { boundMark, type NetworkRollupMeta } from '@/components/network/rollupLabels'
import {
  IoActiveMetricHelp,
  IoFormatConversionsHelp,
  IoFormatDistributionHelp,
  IoTrendHelp,
  IoUpsellMetricHelp,
  TopImageUrlsHelp,
} from './FastlyValueHelp'

export type IOData = components['schemas']['IOMetrics']
export type IOOpportunity = components['schemas']['IOOpportunityRow']
type ConversionPair = NonNullable<IOData['io_format_conversion_pairs']>[number]

function truncateUrl(url: string, max = 60): string {
  if (url.length <= max) return url
  return url.slice(0, max - 1) + '…'
}

const OPPORTUNITY_COLUMNS: ColumnDef<IOOpportunity>[] = [
  {
    id: 'url',
    header: 'URL',
    accessorFn: (o) => o.url ?? '',
    size: 420,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="font-mono text-xs">
        <FilterValueCell
          filters={[{ column: 'url', value: row.original.url ?? '' }]}
          display={truncateUrl(row.original.url ?? '')}
        />
      </span>
    ),
  },
  {
    id: 'request_count',
    header: 'Requests',
    accessorFn: (o) => o.request_count ?? 0,
    size: 110,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="block text-right text-sm">{formatCompactCount(row.original.request_count ?? 0)}</span>
    ),
  },
  {
    id: 'avg_kb',
    header: 'Avg KB',
    accessorFn: (o) => o.avg_kb ?? -1,
    size: 100,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="block text-right text-sm">
        {row.original.avg_kb != null ? row.original.avg_kb.toFixed(1) : '—'}
      </span>
    ),
  },
  {
    id: 'total_bytes',
    header: 'Total Bandwidth',
    accessorFn: (o) => o.total_bytes ?? 0,
    size: 150,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="block text-right text-sm">{formatBytes(row.original.total_bytes ?? 0)}</span>
    ),
  },
]

const CONVERSION_COLUMNS: ColumnDef<ConversionPair>[] = [
  {
    id: 'input_format',
    header: 'From',
    accessorFn: (p) => p.input_format,
    size: 140,
    enableSorting: false,
    cell: ({ row }) => <span className="font-mono text-xs uppercase">{row.original.input_format}</span>,
  },
  {
    id: 'output_format',
    header: 'To',
    accessorFn: (p) => p.output_format,
    size: 140,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="flex items-center gap-1 font-mono text-xs uppercase">
        <ArrowRight className="h-3 w-3 text-muted-foreground" aria-hidden="true" />
        {row.original.output_format}
      </span>
    ),
  },
  {
    id: 'count',
    header: 'Count',
    accessorFn: (p) => p.count ?? 0,
    size: 110,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="block text-right text-sm">{formatCompactCount(row.original.count ?? 0)}</span>
    ),
  },
  {
    id: 'avg_ratio',
    header: 'Avg Ratio',
    accessorFn: (p) => p.avg_ratio ?? -1,
    size: 110,
    enableSorting: false,
    cell: ({ row }) => (
      <span className="block text-right text-sm">
        {row.original.avg_ratio != null ? `${row.original.avg_ratio}x` : '—'}
      </span>
    ),
  },
]

const VOLUME_LAYOUT = {
  yaxis: { title: 'IO Transforms', ticksuffix: '' },
  xaxis: { type: 'date' as const },
  margin: { l: 60, r: 20, t: 10, b: 40 },
}
const SAVINGS_LAYOUT = {
  yaxis: { title: 'Bandwidth Saved', ticksuffix: '' },
  xaxis: { type: 'date' as const },
  margin: { l: 60, r: 20, t: 10, b: 40 },
}
const DONUT_LAYOUT = {
  margin: { l: 20, r: 20, t: 10, b: 10 },
  showlegend: true,
  legend: { orientation: 'h' as const, y: -0.15 },
}
const FORMAT_COLORS: Record<string, string> = {
  webp: '#8b5cf6',
  avif: '#06b6d4',
  jpeg: CHART_COLORS.warning,
  png: CHART_COLORS.success,
  gif: CHART_COLORS.danger,
  jpegxl: CHART_COLORS.info,
  svg: '#6366f1',
  mp4: '#ec4899',
}

function OpportunitiesTable({ opps }: { opps: IOOpportunity[] }) {
  if (!opps.length) return null
  return (
    <AnalyticsCard
      title="Top Image URLs"
      description="Highest-bandwidth image URLs that could benefit from IO optimization"
      helpContent={<TopImageUrlsHelp />}
    >
      <DataTableReadonly
        columns={OPPORTUNITY_COLUMNS}
        data={opps}
        hideToolbar
        showPagination={false}
        tableCaption="Top image URLs"
      />
    </AnalyticsCard>
  )
}

function IOUpsellView({
  data,
  ioNotEnabled,
  contentTypeLogged = false,
}: {
  data: IOData
  ioNotEnabled: boolean
  contentTypeLogged?: boolean
}) {
  const opps = data.optimization_opportunities ?? []
  return (
    <div className="space-y-6 pt-4">
      {ioNotEnabled ? (
        <div className="rounded-lg border border-purple-500/20 bg-purple-500/5 p-4">
          <p className="text-sm text-muted-foreground">
            <strong className="text-foreground">Image Optimizer is not enabled on this service.</strong> Fastly IO
            automatically converts images to modern formats (WebP, AVIF) and resizes on the fly, reducing bandwidth by up
            to 40%.
          </p>
        </div>
      ) : (
        <div className="rounded-lg border bg-muted/30 p-4">
          <p className="text-sm text-muted-foreground">
            Image Optimizer fields are enabled in Fastly logging, with no IO transforms observed in this window.
          </p>
        </div>
      )}
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Image Requests"
          icon={ImageIcon}
          value={data.image_request_count != null ? formatCompactCount(data.image_request_count) : '—'}
          sub={contentTypeLogged ? 'detected via Content-Type or URL pattern' : 'detected via URL pattern'}
          helpContent={<IoUpsellMetricHelp title="Image Requests" />}
        />
        <StatCard
          title="Image Bandwidth"
          icon={Activity}
          value={data.image_bandwidth_bytes != null ? formatBytes(data.image_bandwidth_bytes) : '—'}
          sub="serving unoptimized images"
          helpContent={<IoUpsellMetricHelp title="Image Bandwidth" />}
        />
        {data.estimated_savings_bytes != null ? (
          <StatCard
            title="Potential Savings"
            icon={TrendingDown}
            value={formatBytes(data.estimated_savings_bytes)}
            sub="estimated at ~40% compression"
            helpContent={<IoUpsellMetricHelp title="Potential Savings" />}
          />
        ) : (
          <StatCard
            title="Avg Image Size"
            icon={TrendingDown}
            value={
              data.image_request_count && data.image_bandwidth_bytes != null
                ? formatBytes(Math.round(data.image_bandwidth_bytes / data.image_request_count))
                : '—'
            }
            sub="mean unoptimized payload"
            helpContent={<IoUpsellMetricHelp title="Avg Image Size" />}
          />
        )}
        <StatCard
          title="Optimization Candidates"
          icon={Zap}
          value={opps.length > 0 ? String(opps.length) : '—'}
          sub="high-bandwidth image URLs"
          helpContent={<IoUpsellMetricHelp title="Optimization Candidates" />}
        />
      </div>
      <OpportunitiesTable opps={opps} />
    </div>
  )
}

function padSinglePoint(points: { time: string; value: number }[]): { time: string; value: number }[] {
  if (points.length !== 1) return points
  const d = new Date(points[0].time)
  const prev = new Date(d)
  prev.setDate(prev.getDate() - 1)
  const next = new Date(d)
  next.setDate(next.getDate() + 1)
  const fmt = (dt: Date) => dt.toISOString().slice(0, 10)
  return [{ time: fmt(prev), value: 0 }, points[0], { time: fmt(next), value: 0 }]
}

function IOEnabledView({ data, rollup }: { data: IOData; rollup?: NetworkRollupMeta }) {
  const trendData = React.useMemo(() => {
    const hasTransforms = data.io_time_series?.some((p) => p.value > 0)
    if (hasTransforms) {
      const pts = padSinglePoint(data.io_time_series!.map((p) => ({ time: p.time, value: p.value })))
      return [
        {
          x: pts.map((p) => p.time),
          y: pts.map((p) => p.value),
          type: 'scatter',
          mode: 'lines',
          fill: 'tozeroy',
          name: 'IO Transforms',
          line: { color: '#8b5cf6' },
        },
      ]
    }
    if (data.io_compression_time_series?.length) {
      const pts = padSinglePoint(data.io_compression_time_series.map((p) => ({ time: p.time, value: p.value })))
      return [
        {
          x: pts.map((p) => p.time),
          y: pts.map((p) => p.value),
          type: 'scatter',
          mode: 'lines',
          fill: 'tozeroy',
          name: 'Bandwidth Saved (bytes)',
          line: { color: CHART_COLORS.success },
        },
      ]
    }
    return []
  }, [data])

  const donutData = React.useMemo(() => {
    if (data.format_distribution?.length) {
      const dist = data.format_distribution
      return [
        {
          labels: dist.map((d) => d.format.toUpperCase()),
          values: dist.map((d) => d.count),
          type: 'pie',
          hole: 0.5,
          marker: { colors: dist.map((d) => FORMAT_COLORS[d.format] ?? CHART_COLORS.neutral) },
          textinfo: 'label+percent',
          hovertemplate: '%{label}: %{value:,} transforms (%{percent})<extra></extra>',
        },
      ]
    }
    const pairs = data.io_format_conversion_pairs
    if (pairs?.length) {
      const counts: Record<string, number> = {}
      for (const p of pairs) {
        const fmt = (p.output_format ?? 'other').toLowerCase()
        counts[fmt] = (counts[fmt] ?? 0) + (p.count ?? 0)
      }
      const labels = Object.keys(counts)
      return [
        {
          labels: labels.map((f) => f.toUpperCase()),
          values: labels.map((f) => counts[f]),
          type: 'pie',
          hole: 0.5,
          marker: { colors: labels.map((f) => FORMAT_COLORS[f] ?? CHART_COLORS.neutral) },
          textinfo: 'label+percent',
          hovertemplate: '%{label}: %{value:,} conversions (%{percent})<extra></extra>',
        },
      ]
    }
    return []
  }, [data])

  const savingsData = React.useMemo(() => {
    if (!data.io_compression_time_series?.length) return []
    const pts = padSinglePoint(data.io_compression_time_series.map((p) => ({ time: p.time, value: p.value })))
    return [
      {
        x: pts.map((p) => p.time),
        y: pts.map((p) => p.value),
        type: 'scatter',
        mode: 'lines',
        fill: 'tozeroy',
        name: 'Bandwidth Saved',
        line: { color: CHART_COLORS.success },
      },
    ]
  }, [data])

  const opps = data.optimization_opportunities ?? []
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="IO Transforms"
          icon={ImageIcon}
          value={data.io_transforms != null ? formatCompactCount(data.io_transforms) : '—'}
          sub={data.io_pct_of_traffic != null ? `${data.io_pct_of_traffic}% of traffic` : ''}
          helpContent={<IoActiveMetricHelp title="IO Transforms" />}
        />
        <StatCard
          title="IO Bandwidth"
          icon={Activity}
          value={data.io_bandwidth_bytes != null ? formatBytes(data.io_bandwidth_bytes) : '—'}
          sub="optimized image delivery"
          helpContent={<IoActiveMetricHelp title="IO Bandwidth" />}
        />
        <StatCard
          title="Estimated IO Cost"
          icon={DollarSign}
          value={data.io_estimated_cost_usd != null ? formatCurrency(data.io_estimated_cost_usd) : '—'}
          sub="Fastly list price, tiered per month"
          helpContent={<IoActiveMetricHelp title="Estimated IO Cost" />}
        />
        <StatCard
          title="Modern Format Adoption"
          icon={Sparkles}
          value={data.modern_format_pct != null ? `${data.modern_format_pct}%` : '—'}
          sub="WebP + AVIF + JPEGXL"
          helpContent={<IoActiveMetricHelp title="Modern Format Adoption" />}
        />
      </div>
      <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
        <AnalyticsCard
          title={data.io_time_series?.some((p) => p.value > 0) ? 'IO Volume Trend' : 'IO Savings Trend'}
          isEmpty={!trendData.length}
          helpContent={<IoTrendHelp isSavings={!data.io_time_series?.some((p) => p.value > 0)} />}
        >
          <PlotlyChart
            data={trendData}
            layout={data.io_time_series?.some((p) => p.value > 0) ? VOLUME_LAYOUT : SAVINGS_LAYOUT}
            a11yTitle="Image Optimizer activity over time"
          />
        </AnalyticsCard>
        {donutData.length ? (
          <AnalyticsCard title="Format Distribution" helpContent={<IoFormatDistributionHelp />}>
            <PlotlyChart data={donutData} layout={DONUT_LAYOUT} a11yTitle="Image format distribution" />
          </AnalyticsCard>
        ) : (
          <AnalyticsCard title="Format Distribution" helpContent={<IoFormatDistributionHelp />}>
            <div className="flex items-center justify-center h-48 text-sm text-muted-foreground">
              Per-format breakdown not available from Platform Metrics
            </div>
          </AnalyticsCard>
        )}
      </div>
      {data.io_actual_bandwidth_saved_bytes != null && (
        <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
          <StatCard
            title="Actual Bandwidth Saved"
            icon={TrendingDown}
            value={formatBytes(data.io_actual_bandwidth_saved_bytes)}
            sub={data.io_actual_compression_ratio != null ? `${data.io_actual_compression_ratio}x compression ratio` : ''}
            helpContent={<IoActiveMetricHelp title="Actual Bandwidth Saved" />}
          />
        </div>
      )}
      {data.io_format_conversion_pairs?.length ? (
        <AnalyticsCard
          title={`Format Conversions${boundMark(rollup, 'io.io_format_conversion_pairs') ? ' (≥ counts)' : ''}`}
          description="Input → output format pairs by volume"
          helpTitle="About Format Conversions"
          helpContent={<IoFormatConversionsHelp />}
        >
          <DataTableReadonly
            columns={CONVERSION_COLUMNS}
            data={data.io_format_conversion_pairs ?? []}
            hideToolbar
            showPagination={false}
            tableCaption="Image format conversions"
          />
        </AnalyticsCard>
      ) : null}
      {savingsData.length > 0 && (
        <AnalyticsCard
          title="Compression Savings Trend"
          isEmpty={false}
          helpContent={<IoTrendHelp isSavings />}
        >
          <PlotlyChart data={savingsData} layout={SAVINGS_LAYOUT} a11yTitle="IO bandwidth savings over time" />
        </AnalyticsCard>
      )}
      <OpportunitiesTable opps={opps} />
    </div>
  )
}

function IOValueTabWithActiveFields({
  data,
  rollup,
  contentTypeLogged: contentTypeLoggedProp,
}: {
  data: IOData
  rollup?: NetworkRollupMeta
  contentTypeLogged?: boolean
}) {
  const { ready, isFieldActive } = useActiveLogFields()
  const ioActive = isFieldActive('io_input_format') || isFieldActive('io_output_format')
  const ioNotEnabled = ready ? !ioActive : true
  const contentTypeLogged =
    contentTypeLoggedProp ?? (ready ? isFieldActive('content_type') || isFieldActive('resp_header_content_type') : false)
  if (data.io_transforms != null && data.io_transforms > 0) {
    return <IOEnabledView data={data} rollup={rollup} />
  }
  return <IOUpsellView data={data} ioNotEnabled={ioNotEnabled} contentTypeLogged={contentTypeLogged} />
}

export function IOValueTab({
  data,
  loading,
  rollup,
  ioFieldsEnabled,
  contentTypeLogged,
}: {
  data?: IOData | null
  loading?: boolean
  rollup?: NetworkRollupMeta
  ioFieldsEnabled?: boolean
  contentTypeLogged?: boolean
}) {
  const queryClient = React.useContext(QueryClientContext)
  if (loading) {
    return (
      <div className="space-y-6 pt-4">
        <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
          <SkeletonGrid count={4} height="6rem" />
        </div>
        <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
          <Skeleton className="h-64 rounded-xl" />
          <Skeleton className="h-64 rounded-xl" />
        </div>
      </div>
    )
  }
  if (!data) {
    return <p className="text-muted-foreground py-8 text-center">No image traffic detected for this service.</p>
  }
  if (data.io_transforms != null && data.io_transforms > 0) {
    return <IOEnabledView data={data} rollup={rollup} />
  }
  if (ioFieldsEnabled !== undefined) {
    return <IOUpsellView data={data} ioNotEnabled={!ioFieldsEnabled} contentTypeLogged={Boolean(contentTypeLogged)} />
  }
  if (queryClient) {
    return <IOValueTabWithActiveFields data={data} rollup={rollup} contentTypeLogged={contentTypeLogged} />
  }
  return <IOUpsellView data={data} ioNotEnabled={true} contentTypeLogged={Boolean(contentTypeLogged)} />
}
