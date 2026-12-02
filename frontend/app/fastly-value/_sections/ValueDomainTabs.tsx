'use client'

import React from 'react'
import {
  Shield,
  ShieldAlert,
  ShieldCheck,
  AlertTriangle,
  Network,
  Globe,
  Bot,
  Users,
  Gauge,
  HardDrive,
  ImageIcon,
  BarChart3,
  Layers,
  TrendingDown,
  Zap,
  Timer,
  ArrowDownToLine,
  Wifi,
  Lock,
} from 'lucide-react'
import { StatCard } from '@/components/ui/confirm-dialog'
import { AnalyticsCard } from '@/components/AnalyticsCard'
import { PlotlyChart } from '@/components/PlotlyChart'
import { formatBytes, formatCompactCount, formatDecimal, formatMs, formatPctValue, CHART_COLORS } from '@/lib/utils'
import type { components } from '@/types/api.generated'
import { approxMark, boundMark, type NetworkRollupMeta } from '@/components/network/rollupLabels'
import {
  AvgHitLatencyHelp,
  AvgMissLatencyHelp,
  BandwidthDeliveredHelp,
  BandwidthSavedHelp,
  BotRequestsHelp,
  BotTotalRequestsHelp,
  BotVsHumanHelp,
  CacheAccelerationHelp,
  CacheBreakdownCardHelp,
  CacheStateBreakdownHelp,
  HitVsMissLatencyHelp,
  Http3AdoptionHelp,
  OriginOffloadHelp,
  OriginOffloadTrendHelp,
  P99LatencyHelp,
  ProtocolAdoptionTrendHelp,
  ProtocolMetricHelp,
  ShieldEffectivenessHelp,
  ThreatTimelineHelp,
  ThreatsLoggedHelp,
  TlsEncryptedHelp,
  TopBotsHelp,
  TopWafSignalsHelp,
  TotalRequestsHelp,
  ValueThreatsBlockedHelp,
  VerifiedBotsHelp,
  WafPassedHelp,
  WafSignalsHelp,
} from './FastlyValueHelp'

export type ValueData = components['schemas']['ValueSummaryResponse']
export type CachingData = components['schemas']['CachingMetrics']
export type SecurityData = components['schemas']['SecurityMetrics']
export type BotData = components['schemas']['BotMetrics']
export type PerformanceData = components['schemas']['PerformanceMetrics']
export type NetworkData = components['schemas']['NetworkMetrics']
export type FastlyReportedData = components['schemas']['FastlyReportedMetrics']

export const TABS = [
  { id: 'summary', label: 'Summary', icon: BarChart3 },
  { id: 'caching', label: 'CDN & Caching', icon: HardDrive },
  { id: 'assets', label: 'Assets & Shield', icon: Layers },
  { id: 'security', label: 'Security', icon: Shield },
  { id: 'bots', label: 'Bot Management', icon: Bot },
  { id: 'performance', label: 'Performance', icon: Gauge },
  { id: 'network', label: 'Network', icon: Network },
  { id: 'io', label: 'Image Optimizer', icon: ImageIcon },
] as const

export const SUMMARY_SECTIONS = ['overview', 'caching', 'network'] as const
export type TabId = (typeof TABS)[number]['id']

export function groupCategoryTimeSeries(
  timeSeries: { time?: string | null; value: number; category?: string | null }[] | null | undefined,
  defaultCategory: string,
): Record<string, { x: string[]; y: number[] }> {
  const grouped: Record<string, { x: string[]; y: number[] }> = {}
  if (!timeSeries?.length) return grouped
  for (const p of timeSeries) {
    const cat = p.category ?? defaultCategory
    if (!grouped[cat]) grouped[cat] = { x: [], y: [] }
    grouped[cat].x.push(p.time ?? '')
    grouped[cat].y.push(p.value)
  }
  return grouped
}

const OFFLOAD_LAYOUT = {
  yaxis: { title: 'Offload %', ticksuffix: '%', range: [0, 100] },
  xaxis: { type: 'date' as const },
  margin: { l: 50, r: 20, t: 10, b: 40 },
}
const CACHE_STATE_LAYOUT = {
  yaxis: { title: 'Requests' },
  xaxis: { type: 'date' as const },
  barmode: 'stack' as const,
  margin: { l: 60, r: 20, t: 10, b: 40 },
}
const THREAT_LAYOUT = {
  yaxis: { title: 'Requests' },
  xaxis: { type: 'date' as const },
  barmode: 'stack' as const,
  margin: { l: 60, r: 20, t: 10, b: 40 },
}
const SIGNAL_LAYOUT = {
  yaxis: { title: 'Count' },
  xaxis: { type: 'category' as const },
  margin: { l: 60, r: 20, t: 10, b: 80 },
}
const BOT_DONUT_LAYOUT = {
  margin: { l: 20, r: 20, t: 10, b: 10 },
  showlegend: true,
  legend: { orientation: 'h' as const, y: -0.15 },
}
const TOP_BOTS_LAYOUT = {
  yaxis: { title: 'Requests' },
  xaxis: { type: 'category' as const },
  margin: { l: 60, r: 20, t: 10, b: 100 },
}
const LATENCY_LAYOUT = {
  yaxis: { title: 'Latency (ms)', ticksuffix: 'ms' },
  xaxis: { type: 'date' as const },
  margin: { l: 60, r: 20, t: 10, b: 40 },
}
const PROTOCOL_LAYOUT = {
  yaxis: { title: 'Requests' },
  xaxis: { type: 'date' as const },
  barmode: 'stack' as const,
  margin: { l: 60, r: 20, t: 10, b: 40 },
}

export function OffloadAndCacheCharts({ caching }: { caching?: CachingData | null }) {
  const offloadData = React.useMemo(() => {
    if (!caching?.offload_time_series?.length) return []
    return [
      {
        x: caching.offload_time_series.map((p) => p.time),
        y: caching.offload_time_series.map((p) => p.value),
        type: 'scatter',
        mode: 'lines',
        fill: 'tozeroy',
        name: 'Offload %',
        line: { color: CHART_COLORS.success },
      },
    ]
  }, [caching])

  const cacheStateData = React.useMemo(() => {
    if (!caching?.cache_state_time_series?.length) return []
    const grouped = groupCategoryTimeSeries(caching.cache_state_time_series, 'OTHER')
    const colors: Record<string, string> = {
      HIT: CHART_COLORS.success,
      MISS: CHART_COLORS.danger,
      PASS: CHART_COLORS.warning,
      OTHER: '#6b7280',
    }
    return Object.entries(grouped).map(([cat, d]) => ({
      x: d.x,
      y: d.y,
      type: 'bar',
      name: cat,
      marker: { color: colors[cat] ?? '#6b7280' },
    }))
  }, [caching])

  return (
    <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
      <AnalyticsCard
        title="Origin Offload Trend"
        isEmpty={!offloadData.length}
        helpContent={<OriginOffloadTrendHelp />}
      >
        <PlotlyChart data={offloadData} layout={OFFLOAD_LAYOUT} a11yTitle="Origin offload percentage over time" />
      </AnalyticsCard>
      <AnalyticsCard
        title="Cache State Breakdown"
        isEmpty={!cacheStateData.length}
        helpContent={<CacheStateBreakdownHelp />}
      >
        <PlotlyChart data={cacheStateData} layout={CACHE_STATE_LAYOUT} a11yTitle="Cache state breakdown over time" />
      </AnalyticsCard>
    </div>
  )
}

const BANDWIDTH_SAVED_TOOLTIP =
  "Logged response bytes of cache hits: what origin would have sent without the cache. Fastly Platform Metrics has no equivalent figure."

const signed = (n: number, digits: number) => {
  const fixed = Math.abs(n).toFixed(digits)
  return `${n < 0 && Number(fixed) !== 0 ? '−' : '+'}${fixed}`
}

const utcMinute = (iso: string) => iso.slice(0, 16).replace('T', ' ')

function reportedTitle(reported: FastlyReportedData): string {
  const window = `${utcMinute(reported.window_start)}–${reported.window_end.slice(11, 16)} UTC`
  const sampled = (reported.sample_rate ?? 100) < 100
    ? ` Logs record ${reported.sample_rate}% of requests, so they are compared with ${reported.sample_rate}% of Fastly's figure.`
    : ''
  return `Fastly Platform Metrics, whole UTC hours ${window}, compared with the logs over the same hours.${sampled}`
}

/** Fastly Platform Metrics figure for a logged total, and its distance from logs in the same hours. */
function FastlyReportedLine({ reported, value, logged, expected }: {
  reported: FastlyReportedData
  value: string
  logged: number
  expected: number
}) {
  const share = (reported.sample_rate ?? 100) / 100
  const base = expected * share
  const delta = base > 0 ? ` · logs ${signed(((logged - base) / base) * 100, 1)}%` : ''
  return <span className="block" title={reportedTitle(reported)}>{`Fastly reported ${value}${delta}`}</span>
}

function withReported(sub: React.ReactNode, line: React.ReactNode) {
  return line ? <>{sub && <span className="block">{sub}</span>}{line}</> : sub
}

export function SummaryValueTab({ data, loading, cachingLoading }: { data?: ValueData; loading?: boolean; cachingLoading?: boolean }) {
  const overview = data?.overview
  const caching = data?.caching
  const network = data?.network
  const reported = data?.fastly_reported
  const offload = caching?.origin_offload_pct ?? overview?.origin_offload_pct
  const accel = overview?.cache_acceleration_factor ?? data?.performance?.cache_accel_factor
  const threatsBlocked = overview?.threats_blocked ?? data?.security?.waf_blocked
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Total Requests"
          icon={Gauge}
          loading={loading}
          value={overview?.total_requests != null ? formatCompactCount(overview.total_requests) : '—'}
          sub={withReported('processed', reported && (
            <FastlyReportedLine
              reported={reported}
              value={formatCompactCount(reported.requests)}
              logged={reported.logged_requests}
              expected={reported.requests}
            />
          ))}
          tooltip="Total requests processed by Fastly in the selected time range"
          helpContent={<TotalRequestsHelp />}
        />
        <StatCard
          title="Bandwidth Delivered"
          icon={HardDrive}
          loading={loading}
          value={overview?.total_bandwidth_bytes != null ? formatBytes(overview.total_bandwidth_bytes) : '—'}
          sub={withReported(
            overview?.origin_offload_pct != null ? `${formatPctValue(overview.origin_offload_pct, 1)} served from cache` : '',
            reported && (
              <FastlyReportedLine
                reported={reported}
                value={formatBytes(reported.bandwidth_bytes)}
                logged={reported.logged_bandwidth_bytes}
                expected={reported.bandwidth_bytes}
              />
            ),
          )}
          tooltip="Total bandwidth delivered from edge and origin combined"
          helpContent={<BandwidthDeliveredHelp />}
        />
        <StatCard
          title="Cache Acceleration"
          icon={Zap}
          loading={loading}
          value={accel != null ? `${formatDecimal(accel, 1)}x` : '—'}
          sub="faster than origin"
          tooltip="How much faster cached responses are compared to origin fetches"
          helpContent={<CacheAccelerationHelp />}
        />
        <StatCard
          title="Threats Blocked"
          icon={Shield}
          loading={loading}
          value={threatsBlocked != null ? formatCompactCount(threatsBlocked) : '—'}
          sub="attacks blocked by WAF"
          tooltip="Total requests blocked by Fastly's WAF and DDoS mitigation"
          helpContent={<ValueThreatsBlockedHelp />}
        />
      </div>
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Origin Offload"
          icon={ArrowDownToLine}
          loading={loading || cachingLoading}
          value={formatPctValue(caching?.origin_offload_pct, 1)}
          sub={withReported('requests served from cache', reported?.origin_offload_pct != null && (
            <span className="block" title={reportedTitle(reported)}>
              {`Fastly reported ${reported.origin_offload_pct.toFixed(1)}%${
                offload != null ? ` · logs ${signed(offload - reported.origin_offload_pct, 1)} pts` : ''}`}
            </span>
          ))}
          helpContent={<OriginOffloadHelp />}
        />
        <StatCard
          title="Bandwidth Saved (est.)"
          icon={HardDrive}
          loading={loading || cachingLoading}
          value={caching?.bandwidth_saved_bytes != null ? formatBytes(caching.bandwidth_saved_bytes) : '—'}
          sub="Estimate: cache-hit bytes served from the edge"
          tooltip={BANDWIDTH_SAVED_TOOLTIP}
          helpContent={<BandwidthSavedHelp />}
        />
        {network?.http3_pct != null && (
          <StatCard
            title="HTTP/3 Adoption"
            icon={Wifi}
            loading={loading}
            value={formatPctValue(network.http3_pct, 1)}
            sub="of requests using QUIC"
            helpContent={<Http3AdoptionHelp />}
          />
        )}
        {network?.tls_pct != null && (
          <StatCard
            title="TLS Encrypted"
            icon={Lock}
            loading={loading}
            value={formatPctValue(network.tls_pct, 1)}
            sub={network?.ipv6_pct != null ? `${formatPctValue(network.ipv6_pct, 1)} IPv6` : ''}
            helpContent={<TlsEncryptedHelp />}
          />
        )}
      </div>
      <OffloadAndCacheCharts caching={caching} />
    </div>
  )
}

export function CachingValueTab({ data }: { data?: CachingData | null }) {
  if (!data) {
    return <p className="text-muted-foreground py-8 text-center">No caching data available for this service.</p>
  }
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Origin Offload"
          icon={HardDrive}
          value={formatPctValue(data.origin_offload_pct, 1)}
          sub="requests served from cache"
          helpContent={<OriginOffloadHelp />}
        />
        <StatCard
          title="Bandwidth Saved (est.)"
          icon={ArrowDownToLine}
          value={data.bandwidth_saved_bytes != null ? formatBytes(data.bandwidth_saved_bytes) : '—'}
          sub="Estimate: cache-hit bytes served from the edge"
          tooltip={BANDWIDTH_SAVED_TOOLTIP}
          helpContent={<BandwidthSavedHelp />}
        />
        <StatCard
          title="Shield Effectiveness"
          icon={Shield}
          value={formatPctValue(data.shield_effectiveness_pct, 1)}
          sub="shield hit ratio"
          helpContent={<ShieldEffectivenessHelp />}
        />
        <StatCard
          title="Cache Breakdown"
          icon={Layers}
          value={data.hit_requests != null ? formatCompactCount(data.hit_requests) + ' hits' : '—'}
          sub={[
            data.miss_requests != null ? `${formatCompactCount(data.miss_requests)} miss` : null,
            data.pass_requests != null ? `${formatCompactCount(data.pass_requests)} pass` : null,
          ]
            .filter(Boolean)
            .join(' · ')}
          helpContent={<CacheBreakdownCardHelp />}
        />
      </div>
      <OffloadAndCacheCharts caching={data} />
    </div>
  )
}

export function SecurityValueTab({ data, rollup }: { data?: SecurityData | null; rollup?: NetworkRollupMeta }) {
  const threatData = React.useMemo(() => {
    if (!data?.threat_time_series?.length) return []
    const grouped = groupCategoryTimeSeries(data.threat_time_series, 'blocked')
    const colors: Record<string, string> = { blocked: CHART_COLORS.danger, logged: CHART_COLORS.warning }
    return Object.entries(grouped).map(([cat, d]) => ({
      x: d.x,
      y: d.y,
      type: 'bar',
      name: cat.charAt(0).toUpperCase() + cat.slice(1),
      marker: { color: colors[cat] ?? '#6b7280' },
    }))
  }, [data])
  const signalData = React.useMemo(() => {
    if (!data?.top_waf_signals?.length) return []
    return [
      {
        x: data.top_waf_signals.map((s) => s.signal),
        y: data.top_waf_signals.map((s) => s.count),
        type: 'bar',
        marker: { color: '#6366f1' },
      },
    ]
  }, [data])
  if (!data) {
    return (
      <p className="text-muted-foreground py-8 text-center">
        No WAF data available. Enable WAF logging to see security metrics.
      </p>
    )
  }
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Threats Blocked"
          icon={ShieldAlert}
          value={data.waf_blocked != null ? formatCompactCount(data.waf_blocked) : '—'}
          sub="requests blocked by WAF"
          helpContent={<ValueThreatsBlockedHelp />}
        />
        <StatCard
          title="Threats Logged"
          icon={Shield}
          value={data.waf_logged != null ? formatCompactCount(data.waf_logged) : '—'}
          sub="flagged but allowed"
          helpContent={<ThreatsLoggedHelp />}
        />
        <StatCard
          title="WAF Passed"
          icon={ShieldCheck}
          value={data.waf_passed != null ? formatCompactCount(data.waf_passed) : '—'}
          sub="clean requests"
          helpContent={<WafPassedHelp />}
        />
        <StatCard
          title="WAF Signals"
          icon={AlertTriangle}
          value={data.top_waf_signals?.length ?? 0}
          sub="distinct signal types detected"
          helpContent={<WafSignalsHelp />}
        />
      </div>
      <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
        <AnalyticsCard title="Threat Timeline" isEmpty={!threatData.length} helpContent={<ThreatTimelineHelp />}>
          <PlotlyChart data={threatData} layout={THREAT_LAYOUT} a11yTitle="WAF blocked and logged requests over time" />
        </AnalyticsCard>
        <AnalyticsCard
          title={`Top WAF Signals${boundMark(rollup, 'security.top_waf_signals') ? ' (≥ counts)' : ''}`}
          isEmpty={!signalData.length}
          helpTitle="About Top WAF Signals"
          helpContent={<TopWafSignalsHelp />}
        >
          <PlotlyChart data={signalData} layout={SIGNAL_LAYOUT} a11yTitle="Top WAF signal types by count" />
        </AnalyticsCard>
      </div>
    </div>
  )
}

export function BotValueTab({ data, rollup }: { data?: BotData | null; rollup?: NetworkRollupMeta }) {
  const donutData = React.useMemo(() => {
    if (!data?.total_requests || !data?.bot_requests) return []
    const human = data.total_requests - data.bot_requests
    return [
      {
        values: [data.bot_requests, human],
        labels: ['Bot Traffic', 'Human Traffic'],
        type: 'pie',
        hole: 0.5,
        marker: { colors: [CHART_COLORS.warning, CHART_COLORS.success] },
        textinfo: 'label+percent',
      },
    ]
  }, [data])
  const topBotsData = React.useMemo(() => {
    if (!data?.top_bots?.length) return []
    return [
      {
        x: data.top_bots.map((b) => b.name),
        y: data.top_bots.map((b) => b.count),
        type: 'bar',
        marker: { color: CHART_COLORS.warning },
      },
    ]
  }, [data])
  if (!data) {
    return (
      <p className="text-muted-foreground py-8 text-center">
        No bot data available. Bot detection requires User-Agent logging.
      </p>
    )
  }
  const botPct =
    data.total_requests && data.bot_requests
      ? ((data.bot_requests / data.total_requests) * 100).toFixed(1)
      : null
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-3">
        <StatCard
          title="Bot Requests"
          icon={Bot}
          value={data.bot_requests != null ? formatCompactCount(data.bot_requests) : '—'}
          sub={botPct ? `${botPct}% of all traffic` : ''}
          helpContent={<BotRequestsHelp />}
        />
        <StatCard
          title="Verified Bots"
          icon={ShieldCheck}
          value={data.verified_bots != null ? formatCompactCount(data.verified_bots) : '—'}
          sub="known good bots (Googlebot, etc.)"
          helpContent={<VerifiedBotsHelp />}
        />
        <StatCard
          title="Total Requests"
          icon={Users}
          value={data.total_requests != null ? formatCompactCount(data.total_requests) : '—'}
          sub="all traffic in range"
          helpContent={<BotTotalRequestsHelp />}
        />
      </div>
      <div className="grid gap-4 grid-cols-1 lg:grid-cols-2">
        <AnalyticsCard title="Bot vs Human Traffic" isEmpty={!donutData.length} helpContent={<BotVsHumanHelp />}>
          <PlotlyChart data={donutData} layout={BOT_DONUT_LAYOUT} a11yTitle="Bot versus human traffic breakdown" />
        </AnalyticsCard>
        <AnalyticsCard
          title={`Top Bots${boundMark(rollup, 'bots.top_bots') ? ' (≥ counts)' : ''}`}
          isEmpty={!topBotsData.length}
          helpTitle="About Top Bots"
          helpContent={<TopBotsHelp />}
        >
          <PlotlyChart data={topBotsData} layout={TOP_BOTS_LAYOUT} a11yTitle="Top bot names by request count" />
        </AnalyticsCard>
      </div>
    </div>
  )
}

export function PerformanceValueTab({ data, rollup }: { data?: PerformanceData | null; rollup?: NetworkRollupMeta }) {
  const latencyData = React.useMemo(() => {
    if (!data?.latency_time_series?.length) return []
    const grouped = groupCategoryTimeSeries(data.latency_time_series, 'hit')
    const colors: Record<string, string> = { hit: CHART_COLORS.success, miss: CHART_COLORS.danger }
    const names: Record<string, string> = { hit: 'Cache HIT', miss: 'Cache MISS' }
    return Object.entries(grouped).map(([cat, d]) => ({
      x: d.x,
      y: d.y,
      type: 'scatter',
      mode: 'lines',
      name: names[cat] ?? cat,
      line: { color: colors[cat] ?? '#6b7280' },
    }))
  }, [data])
  if (!data) {
    return <p className="text-muted-foreground py-8 text-center">No performance data available for this service.</p>
  }
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Cache Acceleration"
          icon={Zap}
          value={data.cache_accel_factor != null ? `${formatDecimal(data.cache_accel_factor, 1)}x` : '—'}
          sub="faster than origin"
          tooltip="Ratio of miss latency to hit latency — how much faster cached responses are"
          helpContent={<CacheAccelerationHelp />}
        />
        <StatCard
          title="Avg Hit Latency"
          icon={Timer}
          value={formatMs(data.avg_hit_latency_ms)}
          sub="cached response time"
          helpContent={<AvgHitLatencyHelp />}
        />
        <StatCard
          title="Avg Miss Latency"
          icon={TrendingDown}
          value={formatMs(data.avg_miss_latency_ms)}
          sub="origin fetch time"
          helpContent={<AvgMissLatencyHelp />}
        />
        <StatCard
          title="P99 Latency"
          icon={Gauge}
          value={`${data.p99_latency_ms != null ? approxMark(rollup, 'performance.p99_latency_ms') : ''}${formatMs(data.p99_latency_ms)}`}
          sub="99th percentile"
          helpContent={<P99LatencyHelp />}
        />
      </div>
      <div className="grid gap-4 grid-cols-1">
        <AnalyticsCard title="Hit vs Miss Latency" isEmpty={!latencyData.length} helpContent={<HitVsMissLatencyHelp />}>
          <PlotlyChart data={latencyData} layout={LATENCY_LAYOUT} a11yTitle="Cache hit versus miss latency over time" />
        </AnalyticsCard>
      </div>
    </div>
  )
}

export function NetworkValueTab({ data }: { data?: NetworkData | null }) {
  const protocolData = React.useMemo(() => {
    if (!data?.protocol_time_series?.length) return []
    const grouped = groupCategoryTimeSeries(data.protocol_time_series, 'Other')
    const colors: Record<string, string> = {
      'HTTP/3': CHART_COLORS.success,
      'HTTP/2': '#6366f1',
      'HTTP/1.1': CHART_COLORS.warning,
      Other: '#6b7280',
    }
    return Object.entries(grouped).map(([cat, d]) => ({
      x: d.x,
      y: d.y,
      type: 'bar',
      name: cat,
      marker: { color: colors[cat] ?? '#6b7280' },
    }))
  }, [data])
  if (!data) {
    return <p className="text-muted-foreground py-8 text-center">No network protocol data available for this service.</p>
  }
  return (
    <div className="space-y-6 pt-4">
      <div className="grid gap-4 grid-cols-2 lg:grid-cols-4">
        <StatCard title="HTTP/3" icon={Wifi} value={formatPctValue(data.http3_pct, 1)} sub="of requests using QUIC" helpContent={<ProtocolMetricHelp protocol="HTTP/3 (QUIC)" />} />
        <StatCard title="TLS" icon={Lock} value={formatPctValue(data.tls_pct, 1)} sub="encrypted connections" helpContent={<ProtocolMetricHelp protocol="HTTPS/TLS" />} />
        <StatCard title="IPv6" icon={Globe} value={formatPctValue(data.ipv6_pct, 1)} sub="of requests over IPv6" helpContent={<ProtocolMetricHelp protocol="IPv6" />} />
        <StatCard title="HTTP/2" icon={Network} value={formatPctValue(data.h2_pct, 1)} sub="multiplexed connections" helpContent={<ProtocolMetricHelp protocol="HTTP/2" />} />
      </div>
      <div className="grid gap-4 grid-cols-1">
        <AnalyticsCard title="Protocol Adoption Trend" isEmpty={!protocolData.length} helpContent={<ProtocolAdoptionTrendHelp />}>
          <PlotlyChart
            data={protocolData}
            layout={PROTOCOL_LAYOUT}
            a11yTitle="HTTP protocol version distribution over time"
          />
        </AnalyticsCard>
      </div>
    </div>
  )
}
