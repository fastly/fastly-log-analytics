import React from 'react'
import {
  Activity,
  AlertTriangle,
  Bug,
  CheckCircle2,
  Clock,
  Cpu,
  Eye,
  Gauge,
  Globe,
  Layers,
  Monitor,
  MousePointerClick,
  PieChart,
  Radio,
  Server,
  Settings,
  ShieldAlert,
  TrendingUp,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

interface HelpItem {
  icon: LucideIcon
  color: string
  label: string
  body: string
}

function HelpSection({ intro, items }: { intro: string; items: HelpItem[] }) {
  return (
    <div className="space-y-4">
      <p className="text-muted-foreground leading-relaxed">{intro}</p>
      <div className="space-y-3">
        {items.map(({ icon: Icon, color, label, body }) => (
          <div key={label} className="flex items-start gap-2.5">
            <Icon className={`h-4 w-4 ${color} mt-0.5 shrink-0`} />
            <div>
              <strong className="text-foreground">{label}:</strong> {body}
            </div>
          </div>
        ))}
      </div>
    </div>
  )
}

export function RumStatusHelp() {
  return (
    <HelpSection
      intro="Shows the live operational state of Real User Monitoring telemetry collection, Fastly service wiring, and active Grafana Faro SDK instrumentation for the selected service."
      items={[
        {
          icon: CheckCircle2,
          color: 'text-emerald-500',
          label: 'Pipeline State',
          body: 'Confirms whether RUM beacon ingestion is enabled and records when it was activated. Disabling stops new capture while preserving retained RUM data.',
        },
        {
          icon: AlertTriangle,
          color: 'text-amber-500',
          label: 'VCL Drift Warning',
          body: 'Highlights when live Fastly service VCL snippets differ from the configured RUM wiring in High-Scale or Cloud deployments so you know when a reconcile or re-apply is needed.',
        },
        {
          icon: Settings,
          color: 'text-blue-500',
          label: 'Collectors & SDK',
          body: 'Lists active browser telemetry collectors (Web Vitals, JS errors, interactions, resource timings) and checks whether the pinned Faro SDK version matches the latest available release.',
        },
      ]}
    />
  )
}

export function TotalBeaconsHelp() {
  return (
    <HelpSection
      intro="Total volume of Grafana Faro telemetry payloads received from visitor browsers across the selected window — combining pageviews, user interactions, Web Vitals, resource timings, and error events."
      items={[
        {
          icon: Activity,
          color: 'text-blue-500',
          label: 'What It Measures',
          body: 'Counts every ingested RUM beacon matching your current service and active filters in either High-Scale ClickHouse or Cloud Parquet datasets.',
        },
        {
          icon: TrendingUp,
          color: 'text-emerald-500',
          label: 'How to Interpret',
          body: 'Use this as the denominator for sample confidence. When sampling is enabled ("Estimated from sampled sessions"), counts are scaled up to represent total visitor volume; sharp drops usually indicate script blockers or instrumentation regressions.',
        },
      ]}
    />
  )
}

export function PageviewsHelp() {
  return (
    <HelpSection
      intro="Total initial document loads and single-page-app route transitions recorded by the Faro browser agent across the selected window."
      items={[
        {
          icon: Eye,
          color: 'text-emerald-500',
          label: 'What It Measures',
          body: 'Each pageview beacon corresponds to a user navigating to or loading a route on the instrumented Fastly-fronted site.',
        },
        {
          icon: TrendingUp,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'Compare pageview changes against Beacons Over Time and Interactions to distinguish real traffic surges from beacon bursts, and verify changes against Worst Performing Pages.',
        },
      ]}
    />
  )
}

export function InteractionsHelp() {
  return (
    <HelpSection
      intro="Total captured user interaction events (clicks, key presses, and taps) instrumented for responsiveness and Interaction to Next Paint (INP) telemetry."
      items={[
        {
          icon: MousePointerClick,
          color: 'text-amber-500',
          label: 'What It Measures',
          body: 'Counts discrete UI interactions emitted by visitor browsers after initial page load.',
        },
        {
          icon: Gauge,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'High pageviews with near-zero interactions can indicate single-page bounce traffic, scripted headless bots that do not trigger UI handlers, or missing Faro interaction listeners.',
        },
      ]}
    />
  )
}

export function JsErrorsKpiHelp() {
  return (
    <HelpSection
      intro="Total client-side uncaught exceptions and unhandled promise rejections reported by visitor browsers during the selected time range."
      items={[
        {
          icon: ShieldAlert,
          color: 'text-rose-500',
          label: 'What It Measures',
          body: 'Aggregates every JavaScript runtime error beacon captured across pages, browsers, and device types.',
        },
        {
          icon: Bug,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'A nonzero count is only actionable in context: check JS Error Rate Trend to see whether errors are accelerating as a percentage of traffic, then inspect JavaScript Runtime Exceptions for exact stack frames.',
        },
      ]}
    />
  )
}

export function LcpHelp() {
  return (
    <HelpSection
      intro="Largest Contentful Paint (LCP) measures how quickly the largest above-the-fold image, hero media, or text block finishes rendering in the visitor viewport."
      items={[
        {
          icon: Activity,
          color: 'text-emerald-500',
          label: 'p75 Core Web Vitals Thresholds',
          body: 'Good <= 2.50s, Needs Improvement 2.50s–4.00s, Poor > 4.00s (evaluated at the 75th percentile of visitor page loads).',
        },
        {
          icon: TrendingUp,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'The bar splits page loads into Good / Needs Improvement / Poor buckets. High TTFB with high LCP points to server, origin, or CDN caching latency; low TTFB with high LCP points to render-blocking CSS/JS or unoptimized hero media.',
        },
      ]}
    />
  )
}

export function ClsHelp() {
  return (
    <HelpSection
      intro="Cumulative Layout Shift (CLS) quantifies unexpected visual movement of page elements while the page loads and stabilizes."
      items={[
        {
          icon: Cpu,
          color: 'text-emerald-500',
          label: 'p75 Core Web Vitals Thresholds',
          body: 'Good <= 0.10, Needs Improvement 0.10–0.25, Poor > 0.25 (unitless layout-shift score at the 75th percentile).',
        },
        {
          icon: Layers,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'Elevated CLS typically stems from images, embeds, or ad slots missing explicit width/height attributes, dynamically injected banners above existing content, or late-swapped web fonts.',
        },
      ]}
    />
  )
}

export function InpHelp() {
  return (
    <HelpSection
      intro="Interaction to Next Paint (INP) measures the latency between a user action (click, tap, or keypress) and the next visual frame painted on screen."
      items={[
        {
          icon: Monitor,
          color: 'text-emerald-500',
          label: 'p75 Core Web Vitals Thresholds',
          body: 'Good <= 200ms, Needs Improvement 200ms–500ms, Poor > 500ms across visitor interactions.',
        },
        {
          icon: Cpu,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'High INP means the browser main thread was blocked by long JavaScript tasks, heavy hydration, or expensive synchronous DOM updates — cross-check Device and Browser distributions for low-power mobile skew.',
        },
      ]}
    />
  )
}

export function FcpHelp() {
  return (
    <HelpSection
      intro="First Contentful Paint (FCP) measures the time from navigation start until the browser paints the first piece of text, image, or canvas content."
      items={[
        {
          icon: Clock,
          color: 'text-emerald-500',
          label: 'p75 Thresholds',
          body: 'Good <= 1.80s, Needs Improvement 1.80s–3.00s, Poor > 3.00s at the 75th percentile.',
        },
        {
          icon: TrendingUp,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'FCP captures initial visual responsiveness before full LCP completion. If FCP tracks TTFB closely, prioritize edge caching and document compression; if FCP lags far behind TTFB, look for render-blocking scripts or stylesheets in <head>.',
        },
      ]}
    />
  )
}

export function TtfbVitalHelp() {
  return (
    <HelpSection
      intro="Browser Time to First Byte (TTFB) measures full end-user wait time from link click through DNS lookup, TCP/TLS handshake, Fastly edge transit, and first HTML byte arrival."
      items={[
        {
          icon: Gauge,
          color: 'text-emerald-500',
          label: 'p75 Thresholds',
          body: 'Good <= 0.80s, Needs Improvement 0.80s–1.80s, Poor > 1.80s at the 75th percentile.',
        },
        {
          icon: Globe,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'Compare Browser TTFB against Fastly Edge latencies in Slowest URLs and Slowest Networks. Low Edge latency paired with high Browser TTFB reveals last-mile ISP congestion or cold client TLS setup rather than Fastly or origin slowness.',
        },
      ]}
    />
  )
}

export function WebVitalsTrendHelp() {
  return (
    <HelpSection
      intro="Tracks p75 Core Web Vitals over time across your selected window so performance regressions can be correlated directly with deployments, traffic shifts, or cache events."
      items={[
        {
          icon: TrendingUp,
          color: 'text-blue-500',
          label: 'Chart Series',
          body: 'Plots LCP (seconds), FCP (seconds), and TTFB (seconds) against the left axis and unitless CLS against the secondary right axis.',
        },
        {
          icon: CheckCircle2,
          color: 'text-emerald-500',
          label: 'How to Interpret',
          body: 'Simultaneous spikes across TTFB, FCP, and LCP point to origin, cache-miss, or network transit slowdowns. Isolated LCP or CLS inflections with flat TTFB point to frontend asset or layout changes.',
        },
      ]}
    />
  )
}

export function JsErrorRateTrendHelp() {
  return (
    <HelpSection
      intro="Shows the percentage of received RUM beacons reporting JavaScript runtime errors over time."
      items={[
        {
          icon: ShieldAlert,
          color: 'text-rose-500',
          label: 'What It Measures',
          body: 'Normalizes client exception counts by beacon volume per bucket so sudden error bursts stand out cleanly regardless of diurnal traffic curves.',
        },
        {
          icon: Bug,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'Step-function jumps immediately after a release highlight broken client bundles, failed third-party script loads, or browser API incompatibilities; match spikes with JavaScript Runtime Exceptions below.',
        },
      ]}
    />
  )
}

export function SlowestUrlsHelp() {
  return (
    <HelpSection
      intro="Ranks top URLs and fetched resources by real-user Client TTLB (Time to Last Byte) alongside matched Fastly Edge response times correlated via req_id."
      items={[
        {
          icon: Server,
          color: 'text-blue-500',
          label: 'Percentile Selector (P99 / P95 / P50 / Avg)',
          body: 'Switch between tail latency (P99/P95) and typical speed (P50/Avg) for Client TTLB while comparing against matched Fastly Edge Avg and P95.',
        },
        {
          icon: Gauge,
          color: 'text-amber-500',
          label: 'How to Interpret Client vs Edge',
          body: 'High Client TTLB paired with low Edge P95 points to client-side bandwidth limits, TCP connection reuse stalls, or large uncached/uncompressed downloads. When both Client and Edge latency are elevated, investigate origin or Fastly caching behavior.',
        },
      ]}
    />
  )
}

export function SlowestNetworksHelp() {
  return (
    <HelpSection
      intro="Ranks visitor Autonomous System Numbers (ISPs and networks) by real-user Client TTLB compared with matched Fastly Edge request latency."
      items={[
        {
          icon: Globe,
          color: 'text-blue-500',
          label: 'Network Attribution',
          body: 'Joins browser resource timing beacons with Fastly edge request logs to show how specific visitor networks experience your site.',
        },
        {
          icon: AlertTriangle,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'ISPs where Client TTLB is dramatically higher than Edge P95 (with high sample counts) often reflect cellular/last-mile packet loss or regional peering congestion outside Fastly.',
        },
      ]}
    />
  )
}

export function WorstPagesHelp() {
  return (
    <HelpSection
      intro="Lists the slowest page paths ranked by poor user experience metrics, combining volume with average load time, LCP p75, and CLS p75."
      items={[
        {
          icon: Monitor,
          color: 'text-blue-500',
          label: 'Page-Level Columns',
          body: 'Displays Pageviews alongside Avg Load (s), 75th-percentile LCP, and 75th-percentile CLS with threshold color coding.',
        },
        {
          icon: TrendingUp,
          color: 'text-rose-500',
          label: 'How to Interpret',
          body: 'Prioritize paths that combine high Pageviews with amber/red LCP or CLS values — fixing high-traffic slow routes yields the largest improvement in overall user experience.',
        },
      ]}
    />
  )
}

export function JsExceptionsHelp() {
  return (
    <HelpSection
      intro="Groups recurring client-side JavaScript exceptions by error message and source file:line:column location across visitor sessions."
      items={[
        {
          icon: Bug,
          color: 'text-rose-500',
          label: 'Grouping & Occurrence Badge',
          body: 'Each item displays the exception message, bundle source location when available, and total occurrence count (Nx) inside the window.',
        },
        {
          icon: ShieldAlert,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'High-count errors tied to your first-party bundle paths usually trace to recent UI deploys, whereas third-party script hostnames often reflect ad-blockers, CSP blocks, or vendor outages.',
        },
      ]}
    />
  )
}

export function BrowserDistributionHelp() {
  return (
    <HelpSection
      intro="Breaks down received RUM beacons by visitor browser family so compatibility regressions and automated traffic stand out quickly."
      items={[
        {
          icon: PieChart,
          color: 'text-blue-500',
          label: 'What It Measures',
          body: 'Share of parsed User-Agent browser families across captured beacons in the selected window.',
        },
        {
          icon: CheckCircle2,
          color: 'text-emerald-500',
          label: 'How to Interpret',
          body: 'Compare with JS Errors and Web Vitals filters — sudden surges in a single browser or Unknown share can indicate browser-specific breakage or automated headless traffic.',
        },
      ]}
    />
  )
}

export function OsDistributionHelp() {
  return (
    <HelpSection
      intro="Shows the distribution of visitor operating systems across captured RUM beacons."
      items={[
        {
          icon: PieChart,
          color: 'text-violet-500',
          label: 'What It Measures',
          body: 'Percentage share of beacons grouped by client OS family (macOS, Windows, iOS, Android, Linux).',
        },
        {
          icon: TrendingUp,
          color: 'text-blue-500',
          label: 'How to Interpret',
          body: 'Helps verify whether INP or LCP degradations correlate with mobile operating systems, slower CPU profiles, or Linux-based automated runners.',
        },
      ]}
    />
  )
}

export function DeviceDistributionHelp() {
  return (
    <HelpSection
      intro="Segments RUM traffic across Desktop, Mobile, Tablet, and other device categories."
      items={[
        {
          icon: PieChart,
          color: 'text-emerald-500',
          label: 'What It Measures',
          body: 'Proportion of beacons emitted from each device form factor during the selected window.',
        },
        {
          icon: Cpu,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'Mobile-heavy shifts commonly raise p75 INP and Client TTLB due to slower CPUs and cellular links, whereas Desktop/Other surges during latency drops often reflect synthetic monitors or bots.',
        },
      ]}
    />
  )
}

export function BeaconsOverTimeHelp() {
  return (
    <HelpSection
      intro="Stacked bar breakdown of Pageviews, Interactions, and Errors across time buckets, showing both traffic volume and telemetry composition."
      items={[
        {
          icon: Activity,
          color: 'text-blue-500',
          label: 'Stacked Series',
          body: 'Combines Pageviews (teal), Interactions (amber), and Errors (rose) over aligned time intervals.',
        },
        {
          icon: AlertTriangle,
          color: 'text-amber-500',
          label: 'How to Interpret',
          body: 'Reveals whether telemetry dipped due to an ingestion gap, whether interaction volume dropped during a UI freeze, or when a client-side error storm began.',
        },
      ]}
    />
  )
}

export function LiveActivityMonitorHelp() {
  return (
    <HelpSection
      intro="Real-time stream of individual Faro RUM beacons (pageviews, Core Web Vitals, resource timings, interactions, and JS exceptions) enriched with edge metadata."
      items={[
        {
          icon: Radio,
          color: 'text-emerald-500',
          label: 'Live Enriched Stream',
          body: 'Displays Status, Time, Page Path, Description, Browser/OS Environment, Visitor Location, Fastly Edge POP, TLS version, and Edge TTFB.',
        },
        {
          icon: Server,
          color: 'text-blue-500',
          label: 'Inspecting Beacon & Edge Correlation',
          body: 'Click any row or its Details button to inspect the full raw Faro beacon payload alongside the correlated Fastly edge request log (matched via req_id).',
        },
      ]}
    />
  )
}
