'use client'

import React from 'react'
import { useQuery } from '@tanstack/react-query'
import { PatternsView } from '../PatternsView'
import type { PatternCluster } from '@/lib/cloud-engine/drain'
import { useEffectiveServiceId } from '@/hooks/useBootstrap'
import { adminFetch } from '@/lib/api'
import { Loader2 } from 'lucide-react'

type RawPatternCluster = Partial<PatternCluster> & {
  wildcard_count?: number
  new_in_window?: boolean
  sample_urls?: string[]
  sample_req_ids?: string[]
}

export function normalizePatternClusters(rawClusters: RawPatternCluster[] | undefined): PatternCluster[] {
  if (!Array.isArray(rawClusters)) return []
  return rawClusters.map((c) => ({
    template: String(c.template ?? ''),
    count: Number(c.count ?? 0),
    wildcardCount: Number(c.wildcardCount ?? c.wildcard_count ?? 0),
    newInWindow: Boolean(c.newInWindow ?? c.new_in_window ?? false),
    share: Number(c.share ?? 0),
    sparkline: Array.isArray(c.sparkline) ? c.sparkline.map(Number) : [],
    sampleUrls: Array.isArray(c.sampleUrls)
      ? c.sampleUrls
      : Array.isArray(c.sample_urls)
        ? c.sample_urls
        : [],
    sampleReqIds: Array.isArray(c.sampleReqIds)
      ? c.sampleReqIds
      : Array.isArray(c.sample_req_ids)
        ? c.sample_req_ids
        : [],
  }))
}

export function PatternsTab({
  windowHours,
  baselineHours,
}: {
  windowHours: string
  baselineHours: string
}) {
  const serviceId = useEffectiveServiceId()

  const { data, isPending, error } = useQuery({
    queryKey: ['patterns', serviceId, windowHours, baselineHours],
    queryFn: async ({ signal }) => {
      const res = await adminFetch('/api/insights/patterns', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          ...(serviceId ? { 'x-fastly-service-id': serviceId } : {}),
        },
        body: JSON.stringify({
          service_id: serviceId,
          window_size_hrs: parseFloat(windowHours),
          baseline_hours: parseFloat(baselineHours),
        }),
        signal,
      })
      if (!res.ok) throw new Error('Failed to fetch patterns')
      return res.json() as Promise<{ clusters?: RawPatternCluster[] }>
    },
    enabled: !!serviceId,
  })

  if (isPending) {
    return (
      <div className="flex h-32 items-center justify-center text-muted-foreground">
        <Loader2 className="mr-2 h-4 w-4 animate-spin" />
        Analyzing patterns...
      </div>
    )
  }

  if (error) {
    return <div className="text-red-600">Error loading patterns.</div>
  }

  return <PatternsView clusters={normalizePatternClusters(data?.clusters)} />
}
