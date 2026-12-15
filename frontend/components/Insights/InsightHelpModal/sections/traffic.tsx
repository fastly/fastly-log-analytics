import React from 'react'
import {
  Globe,
  Activity,
  AlertTriangle,
  BarChart,
  Database,
  ShieldAlert,
  TrendingUp,
  Building2,
} from 'lucide-react'
import { HelpBullets } from '@/components/ui/confirm-dialog'
import type { InsightContent } from '../../types'

export function getTrafficContent(id: string): InsightContent | null {
  switch (id) {
    case 'city_surges':
      return {
        title: 'City Traffic Surges',
        icon: <TrendingUp className="h-5 w-5 text-primary" />,
        fields: ['city'],
        description: (
          <div className="space-y-4">
            <p>Identifies cities experiencing massive, anomalous spikes in traffic volume.</p>
            <HelpBullets
              items={[
                { icon: Activity, color: 'text-blue-500', content: <><strong>Volume Comparison:</strong> We compare current request counts per city to their historical average.</> },
                { icon: ShieldAlert, color: 'text-red-500', content: <><strong>Attack Indicator:</strong> A 10x or 100x spike from a single city is a strong indicator of a localized botnet or DDoS attack originating from that region.</> },
              ]}
            />
          </div>
        )
      }

    case 'new_city_traffic':
    case 'new_country_traffic':
      return {
        title: id === 'new_city_traffic' ? 'New City Traffic' : 'New Country Traffic',
        icon: <Globe className="h-5 w-5 text-primary" />,
        fields: [id === 'new_city_traffic' ? 'city' : 'country'],
        description: (
          <div className="space-y-4">
            <p>Flags traffic from locations that have had absolute zero presence in your historical baseline.</p>
            <HelpBullets
              items={[
                { icon: Database, color: 'text-blue-500', content: <><strong>Historical Absence:</strong> The system verifies that this location generated 0 requests over the entire baseline period.</> },
                { icon: AlertTriangle, color: 'text-yellow-500', content: <><strong>Botnet Shift:</strong> While it could be legitimate new users, sudden high-volume traffic from entirely new regions often indicates a botnet shifting its attack infrastructure.</> },
              ]}
            />
          </div>
        )
      }

    case 'asn_concentration':
      return {
        title: 'ASN Concentration',
        icon: <Building2 className="h-5 w-5 text-primary" />,
        fields: ['asn'],
        description: (
          <div className="space-y-4">
            <p>Detects when a single ISP or Hosting Provider (ASN) begins dominating your traffic volume.</p>
            <HelpBullets
              items={[
                { icon: BarChart, color: 'text-blue-500', content: <><strong>Traffic Share:</strong> We calculate the percentage of total requests originating from each ASN.</> },
                { icon: ShieldAlert, color: 'text-yellow-500', content: <><strong>Datacenter Attacks:</strong> Legitimate traffic is usually distributed across consumer ISPs. Heavy concentration in a single hosting ASN (like AWS, DigitalOcean, or Hetzner) strongly suggests a scraper or volumetric attack.</> },
              ]}
            />
          </div>
        )
      }

    case 'referer_monoculture':
      return {
        title: 'Referer Monoculture',
        icon: <Globe className="h-5 w-5 text-primary" />,
        fields: ['referer'],
        description: (
          <div className="space-y-4">
            <p>Flags a single <code>Referer</code> value driving an outsized, spiking share of your total traffic.</p>
            <HelpBullets
              items={[
                { icon: BarChart, color: 'text-blue-500', content: <><strong>Traffic share:</strong> We measure each Referer&apos;s percentage of window traffic and compare it to its baseline share, flagging one that jumps past a dominance threshold.</> },
                { icon: ShieldAlert, color: 'text-yellow-500', content: <><strong>What it catches:</strong> a scraper or embed hotlinking your content, a viral inbound source, or a spoofed-Referer flood trying to blend in as organic traffic.</> },
              ]}
            />
          </div>
        )
      }

    case 'method_drift':
      return {
        title: 'HTTP Method Drift',
        icon: <TrendingUp className="h-5 w-5 text-primary" />,
        fields: ['method'],
        description: (
          <div className="space-y-4">
            <p>Flags a write method (<code>POST</code>, <code>PUT</code>, <code>DELETE</code>, …) surging to an outsized share of traffic against a normally read-dominated (<code>GET</code>) baseline.</p>
            <HelpBullets
              items={[
                { icon: Activity, color: 'text-blue-500', content: <><strong>Verb mix:</strong> We track each non-<code>GET</code> method&apos;s share of window traffic vs its baseline, so a sudden write-heavy shift stands out.</> },
                { icon: AlertTriangle, color: 'text-yellow-500', content: <><strong>What it catches:</strong> API abuse, form/credential POST floods, or unexpected <code>PUT</code>/<code>DELETE</code> activity against endpoints that normally only serve reads.</> },
              ]}
            />
          </div>
        )
      }

    case 'new_asn_traffic':
      return {
        title: 'New ASN Traffic',
        icon: <Building2 className="h-5 w-5 text-primary" />,
        fields: ['asn'],
        description: (
          <div className="space-y-4">
            <p>Flags an ASN (ISP or datacenter) with absolute zero baseline presence that is now sending meaningful traffic — the ASN-level sibling of New City / New Country Traffic.</p>
            <HelpBullets
              items={[
                { icon: Database, color: 'text-blue-500', content: <><strong>Historical absence:</strong> We confirm the ASN generated zero requests across the entire baseline period before flagging its window traffic.</> },
                { icon: ShieldAlert, color: 'text-yellow-500', content: <><strong>What it catches:</strong> a new botnet source, a proxy/VPN pool coming online, or a datacenter range suddenly directed at your site.</> },
              ]}
            />
          </div>
        )
      }

    case 'asn_hosting_shift':
      return {
        title: 'ASN Hosting Shift',
        icon: <Building2 className="h-5 w-5 text-primary" />,
        fields: ['asn', 'p_type'],
        description: (
          <div className="space-y-4">
            <p>Detects when an ASN&apos;s traffic composition shifts from consumer to datacenter/hosting — e.g., an ASN that was 5% hosting-flagged in baseline but 60% in the current window.</p>
            <HelpBullets
              items={[
                { icon: BarChart, color: 'text-blue-500', content: <><strong>Hosting ratio:</strong> We compute each ASN&apos;s share of <code>hosting</code>-classified requests (via Fastly&apos;s proxy-type geo-IP classification) in the window vs baseline.</> },
                { icon: ShieldAlert, color: 'text-yellow-500', content: <><strong>What it catches:</strong> bot pools or scrapers spinning up on hosting/datacenter infrastructure behind an ASN that normally carries consumer traffic.</> },
              ]}
            />
          </div>
        )
      }

    default:
      return null
  }
}
