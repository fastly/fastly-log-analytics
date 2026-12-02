'use client'

import React from 'react'
import { Activity, BarChart3, Globe, Search } from 'lucide-react'
import { HelpSection } from '@/components/ui/confirm-dialog'

export const TrafficOverTimeHelp = () => (
  <HelpSection
    intro="Time-series chart plotting request rate, error percentage, cache hit ratio, latency percentiles, edge TTFB, or average payload size over the active filter window."
    items={[
      { icon: Activity, color: 'text-blue-500', label: 'Metric & Bucket Controls', body: 'Switch metrics or time resolution using the toolbar buttons; drag horizontally across the chart to zoom straight into an anomaly window.' },
      { icon: BarChart3, color: 'text-emerald-500', label: 'Compare & Anomaly Highlights', body: 'When comparison mode is enabled, overlays the previous equivalent period as a dashed series and marks statistical spikes for quick triage.' },
    ]}
  />
)

export const RequestsByCountryHelp = () => (
  <HelpSection
    intro="Choropleth map showing geographic traffic volume across visitor countries resolved at the Fastly edge."
    items={[
      { icon: Globe, color: 'text-blue-500', label: 'Interactive Filtering', body: 'Click any highlighted country to filter the entire dashboard down to requests originating from that country.' },
    ]}
  />
)

export const TopDimensionTableHelp = ({ title, field }: { title: string; field?: string }) => (
  <HelpSection
    intro={`Top 10 values for ${title}${field ? ` (${field})` : ''} ranked by request count within the active time window and filter set.`}
    items={[
      { icon: BarChart3, color: 'text-blue-500', label: 'Include / Exclude & Search', body: 'Click any row bar to filter the dashboard to that value, hover/focus to exclude or copy it, or use the search icon to inspect values beyond the top 10.' },
    ]}
  />
)

export const RawLogInspectorHelp = () => (
  <HelpSection
    intro="Quick launcher preserving your active service, time range, and filters into the interactive SQL / Raw Request Log Query workspace."
    items={[
      { icon: Search, color: 'text-emerald-500', label: 'When to Use', body: 'Pivot here when aggregate Top 10 cards point to a specific URL, IP, or status code and you need individual request rows or custom GROUP BY queries.' },
    ]}
  />
)
