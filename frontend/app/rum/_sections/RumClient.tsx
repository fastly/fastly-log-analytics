'use client'

import React, { useState, useEffect, useMemo } from 'react'
import dynamic from 'next/dynamic'
import { useQuery } from '@tanstack/react-query'
import { BookOpen, Radio } from 'lucide-react'
import { CardErrorState, useInViewOnce } from '@/components/AnalyticsCard'
import { ReportLayout } from '@/components/ReportLayout'
import { Button } from '@/components/ui/button'
import { Skeleton } from '@/components/ui/skeleton'
import { useCapabilities, useIsAnalyst, useMounted } from '@/hooks/useBootstrap'
import { useRumStatus } from '@/hooks/useDashboardCards'
import { useAnalyticsReportQuery, useReportRangeAnchor } from '@/hooks/useReportPageState'
import { useTimezone } from '@/hooks/useSSE'
import { adminJsonResult, queryKeys } from '@/lib/api'
import { arrayOrEmpty, recordOrNull, resolveRangeWire, type RangeWireArgs } from '@/lib/utils'
import type { FiltersPayload } from '@/types/api'
import {
  RumEmptyWindowCard,
  RumFaroVersionCard,
  RumNoDataBanner,
  RumStatusPanel,
  type RumAnalytics,
} from './RumStatusSection'
import { RumEnvironmentAndBeaconsSection, RumVitalsTopSection } from './RumVitalsSection'
import {
  RumClientResourceTablesSection,
  RumLiveActivitySection,
  RumWorstPagesAndErrorsSection,
  type RumLiveEvent,
} from './RumTablesSection'

export {
  RumFaroVersionCard,
  RumStatusPanel,
  RumNoDataBanner,
  RumEmptyWindowCard,
  RumInstallationDialog,
  type RumFaroVersionCardProps,
  type RumVersionsResponse,
  type RumWire,
  type RumAnalytics,
} from './RumStatusSection'
export {
  buildEnvPieData,
  DONUT_CHART_LAYOUT,
  getThresholdColors,
  RumEnvironmentAndBeaconsSection,
  RumVitalsTopSection,
  STACKED_BAR_LAYOUT,
  TREND_CHART_LAYOUT,
  type CwvColors,
  type RumCwvDistribution,
} from './RumVitalsSection'
export {
  envName,
  RumClientResourceTablesSection,
  RumLiveActivitySection,
  RumWorstPagesAndErrorsSection,
  WORST_PAGE_COLUMNS,
  type RumJsError,
  type RumLiveEvent,
  type RumRawLog,
  type RumSlowestNetworkItem,
  type RumSlowestUrlItem,
  type RumWorstPage,
} from './RumTablesSection'

const LazyRumInstallationDialog = dynamic(
  () => import('./RumStatusSection').then((m) => m.RumInstallationDialog),
  { ssr: false },
)

function RumContentSkeleton() {
  return (
    <div className="space-y-6" data-testid="skeleton" aria-busy="true">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        {Array.from({ length: 4 }, (_, i) => (
          <Skeleton key={`kpi-${i}`} className="h-[86px] w-full rounded-xl" />
        ))}
      </div>
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4">
        {Array.from({ length: 5 }, (_, i) => (
          <Skeleton key={`cwv-${i}`} className="h-[198px] w-full rounded-xl" />
        ))}
      </div>
      <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
        {Array.from({ length: 2 }, (_, i) => (
          <Skeleton key={`trend-${i}`} className="h-[338px] w-full rounded-xl" />
        ))}
      </div>
      <div className="grid grid-cols-1 md:grid-cols-2 gap-6">
        {Array.from({ length: 2 }, (_, i) => (
          <Skeleton key={`table-${i}`} className="h-[340px] w-full rounded-xl" />
        ))}
      </div>
    </div>
  )
}

import { isRumSupportedFilterColumn } from '@/components/FilterBar/TokenAutocomplete'
// Columns the RUM analytics API accepts (backend/high_scale/rum.py _FILTER_COLUMNS). The shared
// FilterBar carries request-log fields such as status across pages; both backends answer 400 for
// those on RUM, so they are dropped here instead of failing the whole report.
export function rumSupportedFilters(filterPayload: FiltersPayload): FiltersPayload {
  return Object.fromEntries(
    Object.entries(filterPayload ?? {}).filter(([key]) => isRumSupportedFilterColumn(key)),
  )
}

export function rumUnsupportedFilterKeys(filterPayload: FiltersPayload): string[] {
  return Object.keys(filterPayload ?? {}).filter((key) => !isRumSupportedFilterColumn(key))
}

export interface RumClientProps extends Pick<RangeWireArgs, 'relativeRange' | 'isAutoRange' | 'anchor'> {
  serviceId: string | null
  startTime: string | null
  endTime: string | null
  filterPayload: FiltersPayload
}

export function RumClient({
  serviceId,
  startTime,
  endTime,
  filterPayload: rawFilterPayload,
  relativeRange,
  isAutoRange,
  anchor,
}: RumClientProps) {
  const timezone = useTimezone()
  const filterPayload = useMemo(() => rumSupportedFilters(rawFilterPayload), [rawFilterPayload])
  const unsupportedFilterKeys = useMemo(() => rumUnsupportedFilterKeys(rawFilterPayload), [rawFilterPayload])
  const { data: status, isLoading: isStatusLoading } = useRumStatus(serviceId)
  // Zustand serves its initial (default 24h) range while hydrating, so fetching before mount runs the
  // heavy RUM queries for a window the URL-selected range immediately replaces (Trap #46).
  const mounted = useMounted()
  const { analytics_rollup_first: cloudMode } = useCapabilities()
  const queriesEnabled = mounted && !!serviceId && status?.enabled !== false
  const [expandedResourcesKey, setExpandedResourcesKey] = useState<string | null>(null)
  const [liveNode, setLiveNode] = useState<HTMLDivElement | null>(null)
  const liveRef = useMemo(() => ({ current: liveNode }), [liveNode])
  const liveVisible = useInViewOnce(liveRef, { rootMargin: '400px', enabled: queriesEnabled })

  const { data: analytics, isLoading, isError, isPlaceholderData: isAnalyticsPlaceholder, refetch } = useAnalyticsReportQuery<RumAnalytics | null>({
    namespace: ['rum-analytics'],
    serviceId,
    filterPayload,
    range: { relativeRange, isAutoRange, startTime, endTime, anchor },
    queryFn: async ({ rangeBody, signal }) => {
      if (!serviceId) return null
      const params = new URLSearchParams()
      for (const [k, v] of Object.entries(rangeBody)) if (v) params.append(k, v)
      if (filterPayload && Object.keys(filterPayload).length > 0) params.append('filters', JSON.stringify(filterPayload))
      if (cloudMode) params.append('defer_resources', '1')
      const qs = params.toString()
      const res = await adminJsonResult<'/api/services/{service_id}/rum/analytics', RumAnalytics>(
        '/api/services/{service_id}/rum/analytics',
        `/api/services/${serviceId}/rum/analytics${qs ? `?${qs}` : ''}`,
        { signal },
      )
      if (!res.ok) throw new Error(res.errorText || `RUM analytics failed (HTTP ${res.status})`)
      return recordOrNull(res.data)
    },
    queryOptions: { enabled: queriesEnabled, refetchInterval: false },
  })

  const { rangeKey: liveRangeKey, rangeBody: liveRangeBody } = useMemo(
    () => resolveRangeWire({ relativeRange, isAutoRange, startTime, endTime, anchor }),
    [relativeRange, isAutoRange, startTime, endTime, anchor],
  )

  const hasRumData = Boolean(analytics && !analytics.no_data && analytics.beacon_count > 0)
  const analyticsReadyForDetails = hasRumData && !isAnalyticsPlaceholder
  const analyticsHasResources = Boolean(
    (analytics?.slowest_urls?.length ?? 0) > 0 || (analytics?.slowest_networks?.length ?? 0) > 0,
  )
  const resourcesGateKey = `${serviceId ?? ''}|${liveRangeKey}|${anchor ?? ''}|${JSON.stringify(filterPayload ?? null)}`
  const resourcesExpanded = expandedResourcesKey === resourcesGateKey
  const {
    data: resourceTimings,
    isLoading: isResourceTimingsLoading,
    isError: isResourceTimingsError,
    error: resourceTimingsError,
    refetch: refetchResourceTimings,
  } = useQuery({
    queryKey: queryKeys.rumResourceTimings(serviceId, liveRangeKey, anchor, filterPayload),
    queryFn: async ({ signal }) => {
      if (!serviceId) return null
      const params = new URLSearchParams()
      for (const [k, v] of Object.entries(liveRangeBody)) if (v) params.append(k, v)
      if (filterPayload && Object.keys(filterPayload).length > 0) params.append('filters', JSON.stringify(filterPayload))
      params.append('resources_only', '1')
      const res = await adminJsonResult<'/api/services/{service_id}/rum/analytics', Pick<RumAnalytics, 'slowest_urls' | 'slowest_networks'>>(
        '/api/services/{service_id}/rum/analytics',
        `/api/services/${serviceId}/rum/analytics?${params.toString()}`,
        { signal },
      )
      if (!res.ok) throw new Error(res.errorText || `RUM resource timings failed (HTTP ${res.status})`)
      return recordOrNull(res.data) as (Pick<RumAnalytics, 'slowest_urls' | 'slowest_networks'> & { capped?: boolean }) | null
    },
    enabled: cloudMode && queriesEnabled && analyticsReadyForDetails && !analyticsHasResources && resourcesExpanded,
    refetchInterval: false,
  })

  const { data: liveEvents, isLoading: isLiveEventsLoading, isError: isLiveEventsError, refetch: refetchLiveEvents } = useQuery({
    queryKey: queryKeys.rumLiveEvents(serviceId, liveRangeKey, anchor, filterPayload),
    queryFn: async ({ signal }) => {
      if (!serviceId) return []
      const params = new URLSearchParams()
      for (const [k, v] of Object.entries(liveRangeBody)) if (v) params.append(k, v)
      if (filterPayload && Object.keys(filterPayload).length > 0) params.append('filters', JSON.stringify(filterPayload))
      const qs = params.toString()
      const res = await adminJsonResult<'/api/services/{service_id}/rum/live-events', RumLiveEvent[]>(
        '/api/services/{service_id}/rum/live-events',
        qs ? `/api/services/${serviceId}/rum/live-events?${qs}` : `/api/services/${serviceId}/rum/live-events`,
        { signal },
      )
      if (!res.ok) throw new Error(res.errorText || `RUM live events failed (HTTP ${res.status})`)
      return arrayOrEmpty(res.data)
    },
    enabled: queriesEnabled && liveVisible,
    refetchInterval: false,
  })

  if (isStatusLoading) return <RumContentSkeleton />
  if (!status?.enabled) return <RumStatusPanel />
  if (isError) return (
    <CardErrorState
      title="RUM analytics unavailable"
      message="Could not load analytics for this time window."
      onRetry={() => void refetch()}
    />
  )
  if (isLoading || !analytics) return <RumContentSkeleton />

  if (analytics.no_data) {
    return <RumNoDataBanner message={analytics.message} beaconCount={analytics.beacon_count} />
  }

  if (analytics.beacon_count === 0) {
    return <RumEmptyWindowCard />
  }

  return (
    <div className="space-y-6">
      {unsupportedFilterKeys.length > 0 && (
        <div
          role="status"
          className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-700 dark:text-amber-300"
        >
          RUM does not support filtering by {unsupportedFilterKeys.join(', ')}; those filters are disabled on this page.
        </div>
      )}
      <RumVitalsTopSection
        analytics={analytics}
        startTime={startTime}
        endTime={endTime}
        timezone={timezone}
      />

      <RumWorstPagesAndErrorsSection
        worstPages={analytics.worst_pages}
        errors={analytics.errors}
      />

      <div
        data-lazy-panel={!cloudMode || analyticsHasResources || resourcesExpanded ? 'ready' : 'pending'}
        className="min-h-[393px]"
      >
        {!cloudMode || analyticsHasResources || resourcesExpanded ? (
          <RumClientResourceTablesSection
            slowestUrls={resourceTimings?.slowest_urls ?? analytics.slowest_urls ?? []}
            slowestNetworks={resourceTimings?.slowest_networks ?? analytics.slowest_networks ?? []}
            isLoading={cloudMode && analyticsReadyForDetails && !analyticsHasResources && isResourceTimingsLoading}
            isError={cloudMode && analyticsReadyForDetails && !analyticsHasResources && isResourceTimingsError}
            error={resourceTimingsError instanceof Error ? resourceTimingsError : null}
            onRetry={() => void refetchResourceTimings()}
            capped={Boolean(resourceTimings?.capped ?? (analytics as { capped?: boolean }).capped)}
          />
        ) : (
          <div className="flex min-h-[393px] flex-col items-center justify-center gap-3 rounded-xl border bg-card p-6 text-center">
            <p className="text-sm font-medium">Client resource timings (Slowest URLs &amp; Networks)</p>
            <p className="max-w-md text-xs text-muted-foreground">
              Loaded on demand to avoid scanning raw client vitals and request logs on initial page load.
            </p>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setExpandedResourcesKey(resourcesGateKey)}
            >
              Load resource timings
            </Button>
          </div>
        )}
      </div>

      <RumEnvironmentAndBeaconsSection
        analytics={analytics}
        startTime={startTime}
        endTime={endTime}
        timezone={timezone}
      />

      <div
        ref={setLiveNode}
        data-lazy-panel={liveVisible ? 'ready' : 'pending'}
        className="min-h-[460px]"
      >
        {!liveVisible ? (
          <Skeleton className="h-[460px] w-full rounded-xl" aria-busy="true" />
        ) : isLiveEventsError ? (
          <CardErrorState
            title="Live activity unavailable"
            message="Could not load RUM live events for this time window."
            onRetry={() => void refetchLiveEvents()}
          />
        ) : (
          <RumLiveActivitySection
            liveEvents={liveEvents}
            isLiveEventsLoading={isLiveEventsLoading}
            timezone={timezone}
            serviceId={serviceId}
          />
        )}
      </div>
    </div>
  )
}

export interface RumPageClientProps {
  initialServiceId?: string
}

function ServiceSync({ serviceId, onSync }: { serviceId: string | null; onSync: (id: string | null) => void }) {
  useEffect(() => { onSync(serviceId) }, [serviceId, onSync])
  return null
}

export function RumPageClient({ initialServiceId }: RumPageClientProps) {
  const [showInstructions, setShowInstructions] = useState(false)
  const [activeServiceId, setActiveServiceId] = useState<string | null>(initialServiceId || null)
  const isAnalyst = useIsAnalyst()
  const { relativeRange, isAutoRange, anchor } = useReportRangeAnchor()

  return (
    <>
      <ReportLayout
        title="Real User Monitoring"
        description="Monitor real user performance metrics including Core Web Vitals, JavaScript errors, and session analytics."
        icon={Radio}
        serviceId={initialServiceId}
        headerActions={
          <div className="flex items-center gap-3">
            <RumFaroVersionCard serviceId={activeServiceId} />
            {!isAnalyst && (
              <Button variant="outline" size="sm" onClick={() => setShowInstructions(true)} className="flex items-center gap-2">
                <BookOpen className="h-4 w-4" />
                Installation Instructions
              </Button>
            )}
          </div>
        }
      >
        {({ startTime, endTime, activeServiceId: sid, filterPayload }) => (
          <>
            <ServiceSync serviceId={sid} onSync={setActiveServiceId} />
            <RumClient
              serviceId={sid}
              startTime={startTime}
              endTime={endTime}
              filterPayload={filterPayload}
              relativeRange={relativeRange}
              isAutoRange={isAutoRange}
              anchor={anchor}
            />
          </>
        )}
      </ReportLayout>

      {!isAnalyst && showInstructions && (
        <LazyRumInstallationDialog open={showInstructions} onOpenChange={setShowInstructions} />
      )}
    </>
  )
}

export default RumPageClient
