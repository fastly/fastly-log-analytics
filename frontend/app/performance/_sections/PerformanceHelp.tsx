'use client'

import React from 'react'
import { Activity, Clock, Network, Server, TrendingUp } from 'lucide-react'
import { HelpBullets } from '@/components/ui/confirm-dialog'
import { makeLatencyColumns } from '@/components/DataTable'
import type { components, PlotlyLayout } from '@/types/api'

export const SlowestUrlsHelp = () => (
  <div className="space-y-4">
    <p>The top URLs ranked by a chosen latency metric, calculated across the selected time range.</p>
    <HelpBullets
      listClassName="space-y-3 list-none pl-0"
      iconOffset
      items={[
        { icon: Activity, color: 'text-blue-500', content: <><strong>Sort by P99</strong> to find endpoints that are occasionally extremely slow — these often have the worst user impact even with low request volume.</> },
        { icon: Server, color: 'text-yellow-500', content: <><strong>Sort by Avg</strong> to identify consistently slow routes that may be worth caching or optimizing at the origin.</> },
        { icon: TrendingUp, color: 'text-red-500', content: <>Cross-reference high P99 URLs with the <strong>Origin vs Edge</strong> scatter to determine whether the slowness is edge-side or origin-side.</> },
      ]}
    />
  </div>
)

export const SlowestNetworksHelp = () => (
  <div className="space-y-4">
    <p>Top Autonomous Systems (ISPs / networks) ranked by latency, showing which client networks experience the slowest responses.</p>
    <HelpBullets
      listClassName="space-y-3 list-none pl-0"
      iconOffset
      items={[
        { icon: Network, color: 'text-blue-500', content: <><strong>ASN</strong> identifies the Internet Service Provider or hosting network the client is connecting from (e.g., Comcast AS7922, AWS AS16509).</> },
        { icon: Activity, color: 'text-yellow-500', content: <>High latency for a specific ASN with many requests may indicate a <strong>peering issue</strong> between that network and Fastly, rather than an origin problem.</> },
        { icon: TrendingUp, color: 'text-red-500', content: <>Hosting ASNs (AWS, GCP, Azure) appearing here may indicate <strong>bot or scraper traffic</strong> that naturally has different latency characteristics than consumer ISPs.</> },
      ]}
    />
  </div>
)

export const CacheTtlHelp = () => (
  <div className="space-y-4">
    <p>A histogram showing the distribution of <code className="text-xs bg-muted px-1 py-0.5 rounded">Cache-Control: max-age</code> (TTL) values set on responses during the selected period.</p>
    <HelpBullets
      listClassName="space-y-3 list-none pl-0"
      iconOffset
      items={[
        { icon: Clock, color: 'text-blue-500', content: <><strong>Short TTLs</strong> (near 0s) increase origin load because objects expire quickly and must be re-fetched. Review whether frequently-requested objects can be cached longer.</> },
        { icon: Activity, color: 'text-green-500', content: <><strong>Longer TTLs</strong> (hours or days) reduce origin round-trips. If most of your content clusters in a short bucket, increasing TTLs is the single highest-leverage caching improvement.</> },
        { icon: TrendingUp, color: 'text-yellow-500', content: <>A bimodal distribution (two peaks) often means different content types — static assets vs API responses — are being served with very different TTL strategies.</> },
      ]}
    />
  </div>
)

export const OriginVsEdgeHelp = () => (
  <div className="space-y-4">
    <p>A scatter plot of individual requests, plotting <strong>Origin TTFB</strong> on the X axis against <strong>Edge Processing time</strong> on the Y axis, colored by cache status.</p>
    <HelpBullets
      listClassName="space-y-3 list-none pl-0"
      iconOffset
      items={[
        { icon: Activity, color: 'text-green-500', content: <><strong>HIT points</strong> cluster near the left axis (low origin time) — the edge served from cache without contacting the origin at all.</> },
        { icon: Server, color: 'text-yellow-500', content: <><strong>MISS points</strong> spread further right as origin TTFB varies. A long horizontal spread means inconsistent backend response times.</> },
        { icon: TrendingUp, color: 'text-red-500', content: <>Points high on the Y axis (slow edge processing) regardless of origin time may indicate complex VCL logic, large response bodies, or edge-side compression overhead.</> },
      ]}
    />
  </div>
)

export type PerformanceUrlRow = components['schemas']['PerformanceUrlRow']
export type PerformanceAsnRow = components['schemas']['PerformanceAsnRow']
export const PERF_SORT_BY = ['p99', 'p95', 'p50', 'avg'] as const
export const URL_COLUMN_IDS = ['url', 'requests', 'avg', 'p50', 'p95', 'p99']
export const ASN_COLUMN_IDS = ['label', 'requests', 'avg', 'p50', 'p95', 'p99']

export const urlColumns = makeLatencyColumns<PerformanceUrlRow>('url', 'URL', 'url')
export const asnColumns = makeLatencyColumns<PerformanceAsnRow>('label', 'ASN', 'asn')

export const WATERFALL_LAYOUT: PlotlyLayout = {
  xaxis: { title: 'Latency (ms)', ticksuffix: 'ms', separatethousands: true, exponentformat: 'none', rangemode: 'tozero' },
  yaxis: { autorange: 'reversed' },
  margin: { l: 140, r: 20, t: 20, b: 40 },
  showlegend: false,
}
export const TTL_DIST_LAYOUT: PlotlyLayout = { yaxis: { title: 'Count' } }
export const SCATTER_LAYOUT: PlotlyLayout = {
  xaxis: { title: 'Origin TTFB (ms)', ticksuffix: 'ms', separatethousands: true, exponentformat: 'none' },
  yaxis: { title: 'Edge Processing (ms)', ticksuffix: 'ms', separatethousands: true, exponentformat: 'none' },
}
