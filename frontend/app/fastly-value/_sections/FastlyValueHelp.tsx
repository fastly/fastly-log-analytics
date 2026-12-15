'use client'

import React from 'react'
import {
  Activity,
  ArrowDownToLine,
  Bot,
  DollarSign,
  Gauge,
  Globe,
  HardDrive,
  ImageIcon,
  Layers,
  Lock,
  Network,
  Shield,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Timer,
  TrendingDown,
  Wifi,
  Zap,
} from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const TotalRequestsHelp = () => (
  <HelpSection
    intro="Total HTTP requests processed at the Fastly edge for this service in the selected window, paired with Fastly Platform Metrics comparison when available."
    items={[
      {
        icon: Gauge,
        color: 'text-blue-500',
        label: 'Logged vs Reported',
        body: 'Compare the logged total against the Fastly-reported baseline (scaled by sampling rate) to spot log drops or sampling discrepancies.',
      },
    ]}
  />
)

export const BandwidthDeliveredHelp = () => (
  <HelpSection
    intro="Combined response bandwidth delivered to viewers from both Fastly edge caches and origin fetches."
    items={[
      {
        icon: HardDrive,
        color: 'text-emerald-500',
        label: 'Cache Efficiency Context',
        body: 'The sub-label highlights what percentage of total bytes came directly from edge cache without touching origin.',
      },
    ]}
  />
)

export const CacheAccelerationHelp = () => (
  <HelpSection
    intro="Speedup factor comparing average origin-miss latency against edge cache-hit latency (miss ms / hit ms)."
    items={[
      {
        icon: Zap,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'Values like 5x–20x mean Fastly edge caching serves content dramatically faster than waiting on origin round trips.',
      },
    ]}
  />
)

export const ValueThreatsBlockedHelp = () => (
  <HelpSection
    intro="Total malicious or policy-violating requests actively blocked at the edge by Fastly Next-Gen WAF or DDoS rules."
    items={[
      {
        icon: Shield,
        color: 'text-rose-500',
        label: 'Origin Protection',
        body: 'Every blocked request represents attack traffic stopped before it consumes origin compute, database capacity, or egress.',
      },
    ]}
  />
)

export const OriginOffloadHelp = () => (
  <HelpSection
    intro="Percentage of all requests served as cache hits by Fastly edge and shield POPs without forwarding a request to your origin. Unlike the cache hit ratio (hits ÷ (hits + misses)), PASS, synthetic and error requests count in the total."
    items={[
      {
        icon: ArrowDownToLine,
        color: 'text-emerald-500',
        label: 'How to Act',
        body: 'Low offload on static or API routes signals short TTLs, unnormalized query strings, or Set-Cookie headers preventing edge caching.',
      },
    ]}
  />
)

export const BandwidthSavedHelp = () => (
  <HelpSection
    intro="Estimated origin egress bytes avoided because Fastly served those responses from edge cache instead of fetching from origin."
    items={[
      {
        icon: HardDrive,
        color: 'text-blue-500',
        label: 'Estimate Basis',
        body: 'Summed from response bytes on cache HITs in request logs; multiply by your origin cloud egress rate to quantify direct infrastructure savings.',
      },
    ]}
  />
)

export const Http3AdoptionHelp = () => (
  <HelpSection
    intro="Share of edge requests negotiated over HTTP/3 (QUIC), delivering faster handshakes and better loss recovery on mobile networks."
    items={[
      {
        icon: Wifi,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Steady HTTP/3 growth indicates modern browser clients are benefiting from 0-RTT/QUIC transport without origin configuration changes.',
      },
    ]}
  />
)

export const TlsEncryptedHelp = () => (
  <HelpSection
    intro="Percentage of incoming requests terminated with HTTPS/TLS at the Fastly edge, alongside IPv6 client share."
    items={[
      {
        icon: Lock,
        color: 'text-blue-500',
        label: 'Security Posture',
        body: 'Near-100% TLS confirms client traffic is encrypted in transit before edge inspection or caching.',
      },
    ]}
  />
)

export const OriginOffloadTrendHelp = () => (
  <HelpSection
    intro="Tracks origin offload percentage over time to reveal cache warm-up, purge impacts, or sudden cache-bypass regressions."
    items={[
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'What to Watch',
        body: 'Sharp drops immediately follow broad cache purges or deployments that change Cache-Control headers.',
      },
    ]}
  />
)

export const CacheStateBreakdownHelp = () => (
  <HelpSection
    intro="Time-series volume split across HIT, MISS, PASS, and other cache states."
    items={[
      {
        icon: Layers,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Growing PASS volume points to uncacheable methods, Vary/Cookie headers, or VCL pass logic; growing MISS volume signals cache churn or new content.',
      },
    ]}
  />
)

export const ShieldEffectivenessHelp = () => (
  <HelpSection
    intro="Cache hit ratio at your Fastly Origin Shield: hits ÷ (hits + misses) at the shield POP, i.e. the share of edge misses the shield answered from its cache instead of fetching from your origin. PASS, synthetic and error responses are excluded."
    items={[
      {
        icon: Shield,
        color: 'text-blue-500',
        label: 'How to Act',
        body: 'High shield hit ratios consolidate global long-tail requests into a single origin fetch, protecting origin under traffic spikes.',
      },
    ]}
  />
)

export const CacheBreakdownCardHelp = () => (
  <HelpSection
    intro="Raw request counts partitioned into cache HITs, MISSes (fetched from origin and cached), and PASSes (uncacheable)."
    items={[
      {
        icon: Layers,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'Compare MISS vs PASS volume to see whether origin load comes from expired TTLs (tune stale-while-revalidate/TTL) or uncacheable traffic.',
      },
    ]}
  />
)

export const ThreatsLoggedHelp = () => (
  <HelpSection
    intro="Requests that matched WAF detection rules in logging/monitoring mode without being blocked."
    items={[
      {
        icon: Shield,
        color: 'text-amber-500',
        label: 'How to Act',
        body: 'Review logged signals in Security to verify low false-positive rates before promoting blocking rules.',
      },
    ]}
  />
)

export const WafPassedHelp = () => (
  <HelpSection
    intro="Legitimate traffic inspected by Fastly WAF that passed cleanly without triggering attack signals."
    items={[
      {
        icon: ShieldCheck,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Provides the clean-traffic denominator alongside blocked and logged counts to gauge attack-to-normal ratios.',
      },
    ]}
  />
)

export const WafSignalsHelp = () => (
  <HelpSection
    intro="Number of distinct WAF attack categories (SQLi, XSS, anomaly, rate-limit, etc.) observed during the selected window."
    items={[
      {
        icon: ShieldAlert,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'A sudden jump in unique signals indicates automated scanners probing multiple vulnerability classes.',
      },
    ]}
  />
)

export const ThreatTimelineHelp = () => (
  <HelpSection
    intro="Compares WAF blocked versus logged requests over time to pinpoint when attack waves started and whether mitigations blocked them."
    items={[
      {
        icon: Activity,
        color: 'text-rose-500',
        label: 'How to Act',
        body: 'Sustained logged spikes with zero blocked requests mean rules are still in observe mode during an active probe.',
      },
    ]}
  />
)

export const TopWafSignalsHelp = () => (
  <HelpSection
    intro="Ranks the most frequently triggered WAF signal types across inspected requests."
    items={[
      {
        icon: ShieldAlert,
        color: 'text-indigo-500',
        label: 'How to Interpret',
        body: 'Drill into high-volume signals on the Security page to confirm whether they originate from attackers or noisy client integrations.',
      },
    ]}
  />
)

export const BotRequestsHelp = () => (
  <HelpSection
    intro="Total requests classified as automated bot or scraper traffic via edge signals and User-Agent classification."
    items={[
      {
        icon: Bot,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'Track bot share vs total traffic to see how much edge and origin bandwidth automation consumes.',
      },
    ]}
  />
)

export const VerifiedBotsHelp = () => (
  <HelpSection
    intro="Requests authenticated or recognized as legitimate search crawlers, monitors, and partner bots."
    items={[
      {
        icon: ShieldCheck,
        color: 'text-emerald-500',
        label: 'How to Act',
        body: 'Separates beneficial search indexing bots from unverified scrapers so rate-limiting policies avoid harming SEO.',
      },
    ]}
  />
)

export const BotTotalRequestsHelp = () => (
  <HelpSection
    intro="Total edge request count in the window used as the baseline denominator for bot-traffic share."
    items={[
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'Baseline Context',
        body: 'Compare alongside Bot Requests and Verified Bots to distinguish organic human surges from bot storms.',
      },
    ]}
  />
)

export const BotVsHumanHelp = () => (
  <HelpSection
    intro="Proportional breakdown showing automated bot requests vs human browser requests."
    items={[
      {
        icon: Bot,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'High bot share increases origin compute/egress unless mitigated or absorbed at the edge cache.',
      },
    ]}
  />
)

export const TopBotsHelp = () => (
  <HelpSection
    intro="Lists the top identified bot signatures by request volume."
    items={[
      {
        icon: Bot,
        color: 'text-amber-500',
        label: 'How to Act',
        body: 'Identify aggressive AI crawlers, headless scrapers, or monitors hitting uncached dynamic endpoints.',
      },
    ]}
  />
)

export const AvgHitLatencyHelp = () => (
  <HelpSection
    intro="Average edge response duration for cache HIT requests served directly from Fastly POPs."
    items={[
      {
        icon: Timer,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Represents Fastly edge delivery baseline without origin wait; spikes point to client-side transfer time or large payload sizes.',
      },
    ]}
  />
)

export const AvgMissLatencyHelp = () => (
  <HelpSection
    intro="Average response duration for cache MISS requests that required fetching from your origin server."
    items={[
      {
        icon: TrendingDown,
        color: 'text-rose-500',
        label: 'How to Act',
        body: 'Wide gaps between Miss and Hit latency directly quantify how much time edge caching saves on every cache hit.',
      },
    ]}
  />
)

export const P99LatencyHelp = () => (
  <HelpSection
    intro="99th-percentile request duration across edge responses — captures tail slowness affecting the slowest 1% of traffic."
    items={[
      {
        icon: Gauge,
        color: 'text-amber-500',
        label: 'How to Interpret',
        body: 'Investigate p99 spikes even when averages look flat; tail latency is often driven by cold origin misses or overloaded backend tiers.',
      },
    ]}
  />
)

export const HitVsMissLatencyHelp = () => (
  <HelpSection
    intro="Compares edge cache HIT latency against origin-fetched cache MISS latency over time."
    items={[
      {
        icon: Activity,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'MISS latency tracks origin backend health, while the vertical distance between the two lines shows edge caching speedup.',
      },
    ]}
  />
)

export const ProtocolMetricHelp = ({ protocol }: { protocol: string }) => (
  <HelpSection
    intro={`Shows percentage of traffic served over ${protocol} in the selected window.`}
    items={[
      {
        icon: Network,
        color: 'text-blue-500',
        label: 'Protocol Value',
        body: 'Fastly negotiates HTTP/3 (QUIC), HTTP/2 multiplexing, IPv6, and modern TLS automatically at the edge without origin changes.',
      },
    ]}
  />
)

export const ProtocolAdoptionTrendHelp = () => (
  <HelpSection
    intro="Tracks HTTP/3, HTTP/2, HTTP/1.1, and other request volumes over time."
    items={[
      {
        icon: Globe,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Sudden shifts back toward HTTP/1.1 can signal automated script/bot surges that do not support modern browser transports.',
      },
    ]}
  />
)

export const IoUpsellMetricHelp = ({ title }: { title: string }) => (
  <HelpSection
    intro={`${title} measures unoptimized image traffic detected in your logs when Image Optimizer transforms are inactive.`}
    items={[
      {
        icon: ImageIcon,
        color: 'text-purple-500',
        label: 'Optimization Opportunity',
        body: 'Enabling Fastly Image Optimizer converts large JPEG/PNG payloads to WebP/AVIF automatically at the edge to cut egress and speed up LCP.',
      },
    ]}
  />
)

export const TopImageUrlsHelp = () => (
  <HelpSection
    intro="Ranks high-bandwidth image URLs eligible for compression, resizing, and next-gen format negotiation."
    items={[
      {
        icon: ImageIcon,
        color: 'text-purple-500',
        label: 'How to Act',
        body: 'Target these top assets first when configuring Image Optimizer or responsive srcset widths.',
      },
    ]}
  />
)

export const IoActiveMetricHelp = ({ title }: { title: string }) => (
  <HelpSection
    intro={`${title} tracks active Fastly Image Optimizer transformations, output bandwidth, list-price estimate, and next-gen format share.`}
    items={[
      {
        icon: Sparkles,
        color: 'text-emerald-500',
        label: 'How to Interpret',
        body: 'Higher WebP/AVIF/JPEGXL adoption correlates directly with lower byte transfer per image request.',
      },
    ]}
  />
)

export const IoTrendHelp = ({ isSavings }: { isSavings: boolean }) => (
  <HelpSection
    intro={
      isSavings
        ? 'Plots estimated bytes saved over time from Image Optimizer format and quality transforms.'
        : 'Plots transformed image request volume over time across edge POPs.'
    }
    items={[
      {
        icon: Activity,
        color: 'text-purple-500',
        label: 'How to Interpret',
        body: 'Correlate spikes with catalog launches or hero-asset updates to confirm transforms are firing on cache misses.',
      },
    ]}
  />
)

export const IoFormatDistributionHelp = () => (
  <HelpSection
    intro="Breaks down Image Optimizer output formats (WebP, AVIF, JPEG, PNG, JPEGXL) delivered to viewers."
    items={[
      {
        icon: DollarSign,
        color: 'text-blue-500',
        label: 'How to Interpret',
        body: 'High AVIF/WebP shares indicate Accept-header negotiation is delivering smaller modern formats to capable browsers.',
      },
    ]}
  />
)

export const IoFormatConversionsHelp = () => (
  <HelpSection
    intro="Table of input-to-output format conversion pairs ranked by transform count."
    items={[
      {
        icon: Layers,
        color: 'text-emerald-500',
        label: 'How to Act',
        body: 'Verify legacy JPEG/PNG origin images are converting cleanly into WebP/AVIF without falling back to pass-through.',
      },
    ]}
  />
)
