import React from 'react'
import {
  Globe,
  User,
  Zap,
  TrendingDown,
  Info,
  Activity,
  MapPin,
  AlertTriangle,
  BarChart,
  Server,
  WifiOff,
  Clock,
  Database,
} from 'lucide-react'
import { HelpBullets } from '@/components/ui/confirm-dialog'
import type { InsightContent } from '../../types'

export function getOptimizationContent(id: string): InsightContent | null {
  switch (id) {
    case 'image_optimization_opportunities':
      return {
        title: 'Image Optimization Opportunities',
        icon: <Zap className="h-5 w-5 text-primary" />,
        fields: ['url', 'resp_bytes', 'ua'],
        description: (
          <div className="space-y-4">
            <p>Identifies images served without optimization parameters, which leads to unnecessarily high bandwidth usage and slower page loads.</p>
            <HelpBullets
              items={[
                { icon: TrendingDown, color: 'text-green-500', content: <><strong>Byte Savings:</strong> Modern formats like WebP or AVIF can often reduce image sizes by 50-80% without visible quality loss.</> },
                { icon: User, color: 'text-blue-500', content: <><strong>Mobile Impact:</strong> Large images sent to mobile devices are particularly expensive for users on limited data plans and slow down mobile page performance.</> },
                { icon: Zap, color: 'text-yellow-500', content: <><strong>Easy Win:</strong> Most of these images can be optimized by enabling Fastly Image Optimizer and appending <code>?auto=webp</code> to your image URLs.</> },
              ]}
            />
          </div>
        )
      }

    default:
      return null
  }
}

export function getDefaultContent(): InsightContent {
  return {
    title: 'Insight Analysis',
    icon: <Info className="h-5 w-5 text-primary" />,
    fields: [],
    description: (
      <div className="space-y-4">
        <p>This insight is powered by comparing your current traffic patterns against your selected historical baseline.</p>
        <p className="text-sm text-muted-foreground">We look for statistical outliers in volume, error rates, or performance metrics to surface potential issues before they become outages.</p>
      </div>
    )
  }
}

export function getErrorsContent(id: string): InsightContent | null {
  switch (id) {
    case 'error_spikes':
      return {
        title: 'Global Error Spikes',
        icon: <AlertTriangle className="h-5 w-5 text-primary" />,
        fields: ['status'],
        description: (
          <div className="space-y-4">
            <p>Detects sudden, dramatic increases in 5xx server errors across your entire service.</p>
            <HelpBullets
              items={[
                { icon: BarChart, color: 'text-blue-500', content: <><strong>Error Rate Tracking:</strong> We compare the current 5xx error percentage to the historical average.</> },
                { icon: Activity, color: 'text-red-500', content: <><strong>Spike Threshold:</strong> Triggers when the error rate triples the baseline and exceeds a strict minimum threshold, indicating a system-wide incident.</> },
              ]}
            />
          </div>
        )
      }

    case 'city_error_spikes':
      return {
        title: 'City-Level Error Spikes',
        icon: <Globe className="h-5 w-5 text-primary" />,
        fields: ['status', 'city'],
        description: (
          <div className="space-y-4">
            <p>Detects localized outages by tracking 5xx error rates segmented by individual cities.</p>
            <HelpBullets
              items={[
                { icon: MapPin, color: 'text-blue-500', content: <><strong>Geographic Segmentation:</strong> Errors are calculated per city rather than globally, uncovering issues that only affect specific regions.</> },
                { icon: AlertTriangle, color: 'text-yellow-500', content: <><strong>Routing Issues:</strong> Often indicates a regional routing problem or an origin server in a specific geography failing.</> },
              ]}
            />
          </div>
        )
      }

    case 'origin_error_rate':
      return {
        title: 'Origin Error Rate',
        icon: <AlertTriangle className="h-5 w-5 text-primary" />,
        fields: ['ost', 'timestamp'],
        description: (
          <div className="space-y-4">
            <p>
              Flags a significant, statistical spike in HTTP 5xx error responses returned directly by your upstream origin application servers.
            </p>
            <HelpBullets
              items={[
                { icon: AlertTriangle, color: 'text-red-500', content: (
                  <>
                    <strong>Backend Application Failures:</strong> Monitors HTTP response statuses (such as 500 Internal Server Error, 502 Bad Gateway, 503 Service Unavailable, or 504 Gateway Timeout) originating from your backend servers.
                  </>
                ) },
                { icon: Activity, color: 'text-yellow-500', content: (
                  <>
                    <strong>Outlier Detection:</strong> Triggers when the backend error rate rises dramatically above historical baseline levels, signifying an active outage or application crash.
                  </>
                ) },
                { icon: Globe, color: 'text-blue-500', content: (
                  <>
                    <strong>Actionable Mitigation:</strong> Check your application server logs, verify database connection health, and review CPU/RAM utilization on your backend hosts.
                  </>
                ) },
              ]}
            />
          </div>
        )
      }

    case 'origin_ip_failure':
      return {
        title: 'Specific Origin IP Failing',
        icon: <Globe className="h-5 w-5 text-primary" />,
        fields: ['oip', 'ost', 'timestamp'],
        description: (
          <div className="space-y-4">
            <p>
              Pinpoints a specific load-balanced backend IP address that is returning a higher rate of errors than other peers in the same pool.
            </p>
            <HelpBullets
              items={[
                { icon: MapPin, color: 'text-blue-500', content: (
                  <>
                    <strong>Peer Outlier Analysis:</strong> Groups origin-bound traffic by individual IP addresses (OIP) to isolate failures to specific hosts rather than the entire cluster.
                  </>
                ) },
                { icon: AlertTriangle, color: 'text-yellow-500', content: (
                  <>
                    <strong>Deployment or Node Crashes:</strong> Uncovers bad deployments, localized server failures, or configuration drift on a single host behind a global load balancer.
                  </>
                ) },
                { icon: Globe, color: 'text-red-500', content: (
                  <>
                    <strong>Actionable Mitigation:</strong> Temporarily drain/disable the failing IP in your Fastly backend list or load balancer, then inspect that host for service crashes or configuration mismatches.
                  </>
                ) },
              ]}
            />
          </div>
        )
      }

    default:
      return null
  }
}

export function getCacheContent(id: string): InsightContent | null {
  switch (id) {
    case 'cache_collapse':
      return {
        title: 'Cache Efficiency Collapse',
        icon: <WifiOff className="h-5 w-5 text-primary" />,
        fields: ['cache', 'url'],
        description: (
          <div className="space-y-4">
            <p>Detects URLs where the Cache Hit Ratio (CHR) has dropped dramatically, potentially causing an &quot;origin fire.&quot;</p>
            <HelpBullets
              items={[
                { icon: TrendingDown, color: 'text-red-500', content: <><strong>Efficiency Drop:</strong> Flags URLs that previously had &gt;80% CHR but have suddenly dropped to &lt;20%.</> },
                { icon: Server, color: 'text-blue-500', content: <><strong>Origin Impact:</strong> This usually indicates a change in query parameters (cache busting) or a deployment that accidentally disabled caching for a hot route.</> },
                { icon: Database, color: 'text-muted-foreground', content: <><strong>CHR = hits ÷ (hits + misses)</strong>, counting every HIT and MISS variant (e.g. HIT-CLUSTER, MISS-WAIT). PASS, synthetic and error responses are excluded — a surge of PASS is reported separately under <em>Cacheability Regression</em>, not here.</> },
              ]}
            />
          </div>
        )
      }

    case 'cacheability_regression':
      return {
        title: 'Cacheability Regression',
        icon: <Database className="h-5 w-5 text-primary" />,
        fields: ['cache', 'url'],
        description: (
          <div className="space-y-4">
            <p>Detects URLs that flipped from cacheable to mostly <strong>PASS</strong> — Fastly bypassed the cache entirely, so requests now go straight to origin.</p>
            <HelpBullets
              items={[
                { icon: TrendingDown, color: 'text-amber-500', content: <><strong>PASS surge:</strong> Flags URLs whose PASS share (PASS / all requests) jumped from a low baseline to a majority of recent traffic.</> },
                { icon: Server, color: 'text-blue-500', content: <><strong>Common causes:</strong> origin started sending <code>Set-Cookie</code> or <code>Cache-Control: private</code>, a newly-varying query param, or a VCL change forcing <code>pass</code>.</> },
                { icon: AlertTriangle, color: 'text-yellow-500', content: <><strong>Why it&apos;s separate:</strong> PASS was never cacheable, so it isn&apos;t a hit-ratio miss. The fix is to restore cacheability, not to warm the cache.</> },
              ]}
            />
          </div>
        )
      }

    case 'cache_pressure':
      return {
        title: 'Cache Pressure & Evictions',
        icon: <Database className="h-5 w-5 text-primary" />,
        fields: ['digest', 'ttl', 'age', 'pop', 'cache', 'resp_bytes'],
        description: (
          <div className="space-y-4">
            <p>Detects when objects are being prematurely evicted from the edge cache before their TTL (Time To Live) expires.</p>
            <HelpBullets
              items={[
                { icon: Clock, color: 'text-blue-500', content: <><strong>Age vs TTL:</strong> We analyze cache misses and compare the object&apos;s expected TTL against the time since it was last fetched.</> },
                { icon: AlertTriangle, color: 'text-yellow-500', content: <><strong>Capacity Warning:</strong> High rates of premature eviction mean your Fastly service is under &quot;Cache Pressure&quot; and objects are being pushed out of memory to make room for new ones. You may need to increase your Cache Reservation.</> },
              ]}
            />
          </div>
        )
      }

    case 'cache_hit_cliff':
      return {
        title: 'Cache HIT-Ratio Cliff',
        icon: <TrendingDown className="h-5 w-5 text-primary" />,
        fields: ['cache'],
        description: (
          <div className="space-y-4">
            <p>A single headline card: your whole service&apos;s edge cache HIT ratio fell off a cliff vs baseline. This is the aggregate counterpart to the per-URL Cache Efficiency Collapse.</p>
            <HelpBullets
              items={[
                { icon: Database, color: 'text-blue-500', content: <><strong>Hit ratio:</strong> We measure hits ÷ (hits + misses) across all traffic, counting every HIT and MISS variant, and compare the window to baseline. PASS, synthetic and error responses are excluded: they were never eligible to be served from cache.</> },
                { icon: AlertTriangle, color: 'text-red-500', content: <><strong>What it catches:</strong> a purge storm, a global TTL change, an origin <code>Cache-Control</code> regression, or a VCL deploy that started passing traffic — each pushes load onto origin and slows delivery site-wide.</> },
              ]}
            />
          </div>
        )
      }

    case 'cache_ttl_mismatch':
      return {
        title: 'Cache TTL Inefficiency',
        icon: <Clock className="h-5 w-5 text-primary" />,
        fields: ['ttl', 'hits', 'age', 'timestamp'],
        description: (
          <div className="space-y-4">
            <p>
              Identifies URLs configured with very high Cache TTL (Time To Live) but receiving extremely low hit counts, which can lead to inefficient cache allocation.
            </p>
            <HelpBullets
              items={[
                { icon: Database, color: 'text-blue-500', content: (
                  <>
                    <strong>Inefficient Cache Retention:</strong> Objects with long TTLs but very few requests occupy high-value edge memory slots without providing equivalent cache-efficiency returns.
                  </>
                ) },
                { icon: AlertTriangle, color: 'text-yellow-500', content: (
                  <>
                    <strong>Wasted Cache Slots:</strong> These items can push out hot, high-demand resources, contributing to overall cache pressure and premature evictions elsewhere.
                  </>
                ) },
                { icon: Clock, color: 'text-red-500', content: (
                  <>
                    <strong>Actionable Mitigation:</strong> Consider reducing the TTL for low-traffic or cold resources using Cache-Control directives from the origin, or optimize cache key clustering in VCL.
                  </>
                ) },
              ]}
            />
          </div>
        )
      }

    default:
      return null
  }
}
