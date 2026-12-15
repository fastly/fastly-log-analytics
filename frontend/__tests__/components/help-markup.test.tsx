import React from 'react'
import { describe, expect, it } from 'vitest'
import { render } from '@testing-library/react'
import {
  getCacheContent,
  getDefaultContent,
  getErrorsContent,
  getOptimizationContent,
  getPerformanceContent,
  getSecurityContent,
  getTrafficContent,
} from '@/components/Insights/InsightHelpModal'
import * as PerformanceHelp from '@/app/performance/_sections/PerformanceHelp'
import * as RumHelp from '@/app/rum/_sections/RumHelp'
import * as NetworkHelp from '@/app/network/_sections/NetworkHelp'
import type { InsightContent } from '@/components/Insights/types'

const INSIGHT_IDS: ReadonlyArray<[string, (id: string) => InsightContent | null, string[]]> = [
  ['optimization', getOptimizationContent, ['image_optimization_opportunities']],
  ['errors', getErrorsContent, ['error_spikes', 'city_error_spikes', 'origin_error_rate', 'origin_ip_failure']],
  ['cache', getCacheContent, ['cache_collapse', 'cacheability_regression', 'cache_pressure', 'cache_hit_cliff', 'cache_ttl_mismatch']],
  ['performance', getPerformanceContent, [
    'city_latency_regressions', 'asn_metro_performance', 'latency_regression', 'network_asn_health',
    'pop_latency_regression', 'metro_delivery_degradation', 'connection_type_mix', 'http3_fallback',
    'payload_compression_regression', 'timeout_split', 'origin_latency_spike', 'origin_retries',
    'shield_path_degradation', 'region_latency', 'tail_latency',
  ]],
  ['security', getSecurityContent, [
    'impossible_distance', 'ua_monoculture', 'new_probe_urls', 'waf_signal_spikes', 'proxy_surge',
    'botnet_grouping', 'low_and_slow', 'credential_enumeration', 'content_discovery',
    'repeated_patterns', 'repeated_patterns_fp', 'session_harvesting', 'crawler_disparity',
    'stale_browser_version', 'orphaned_deep_crawl', 'residential_fingerprint_dispersion',
    'cipher_spread', 'connection_abuse', 'request_size_anomaly',
  ]],
  ['traffic', getTrafficContent, [
    'city_surges', 'new_city_traffic', 'new_country_traffic', 'asn_concentration',
    'referer_monoculture', 'method_drift', 'new_asn_traffic', 'asn_hosting_shift',
  ]],
]

function renderInsight(content: InsightContent): string {
  const { container } = render(
    <div>
      <div>{content.title}</div>
      <div>{content.icon}</div>
      <div>{content.diagram}</div>
      <div>{content.description}</div>
      <div>{content.fields.join(',')}</div>
    </div>,
  )
  return container.innerHTML
}

function classSetTree(node: Node): unknown {
  if (node.nodeType === Node.TEXT_NODE) return node.textContent
  if (!(node instanceof Element)) return null
  const attrs: Record<string, string> = {}
  for (const attr of Array.from(node.attributes)) {
    attrs[attr.name] = attr.name === 'class' ? attr.value.split(/\s+/).filter(Boolean).sort().join(' ') : attr.value
  }
  return [node.tagName.toLowerCase(), attrs, Array.from(node.childNodes).map(classSetTree)]
}

function helpComponents(mod: Record<string, unknown>): Array<[string, React.ComponentType]> {
  return Object.entries(mod)
    .filter(([name, value]) => name.endsWith('Help') && typeof value === 'function')
    .map(([name, value]) => [name, value as React.ComponentType])
}

describe('help markup', () => {
  for (const [group, getter, ids] of INSIGHT_IDS) {
    for (const id of ids) {
      it(`renders insight help ${group}/${id} byte-identically`, () => {
        const content = getter(id)
        expect(content).not.toBeNull()
        expect(renderInsight(content!)).toMatchSnapshot()
      })
    }
  }

  it('renders the default insight help byte-identically', () => {
    expect(renderInsight(getDefaultContent())).toMatchSnapshot()
  })

  const perf = helpComponents(PerformanceHelp)
  it('finds the performance help components', () => {
    expect(perf.map(([name]) => name).sort()).toEqual(['CacheTtlHelp', 'OriginVsEdgeHelp', 'SlowestNetworksHelp', 'SlowestUrlsHelp'])
  })
  for (const [name, Component] of perf) {
    it(`renders performance ${name} byte-identically`, () => {
      const { container } = render(<Component />)
      expect(container.innerHTML).toMatchSnapshot()
    })
  }

  for (const [label, mod, count] of [['rum', RumHelp, 21], ['network', NetworkHelp, 11]] as const) {
    const components = helpComponents(mod)
    it(`finds all ${label} help components`, () => {
      expect(components).toHaveLength(count)
    })
    for (const [name, Component] of components) {
      it(`renders ${label} ${name} with the same elements, text and class sets`, () => {
        const { container } = render(<Component />)
        expect(JSON.stringify(classSetTree(container))).toMatchSnapshot()
      })
    }
  }
})
