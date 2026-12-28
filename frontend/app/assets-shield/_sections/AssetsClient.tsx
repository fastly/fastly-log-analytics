'use client'

import React from 'react'
import { AlertTriangle, Layers } from 'lucide-react'
import { useInViewOnce } from '@/components/AnalyticsCard'
import { ReportLayout } from '@/components/ReportLayout'
import { readRollupMeta, RollupDataThroughSlot } from '@/components/network/rollupLabels'
import { useActiveLogFields, useCapabilities } from '@/hooks/useBootstrap'
import { useAnalyticsReportQuery, useReportRangeAnchor } from '@/hooks/useReportPageState'
import { client, unwrapClient } from '@/lib/api'
import { GENERATED_WIDGET_PREREQS } from '@/lib/generated/catalogMeta.generated'
import {
  ASSETS_RAW_SECTIONS,
  ASSETS_ROLLUP_SECTIONS,
  assetsRollupFilter,
  type AssetsSection,
} from '@/lib/cloud-engine/rollup-sections'
import { cn, type RangeWire, type RangeWireArgs } from '@/lib/utils'
import { DEFAULT_RANGE_TOKEN } from '@/lib/urlFilter'
import { useFilterStore } from '@/stores/filterStore'
import type { components, FiltersPayload } from '@/types/api'
import {
  AssetsHotspotsSection,
  LargeUncompressedTable,
  LoadingBlock,
  LowTtlTable,
  UrlCell,
  type AssetsAggregates,
  type AssetsTableProps,
  type LargeUncompressedRow,
  type LowTtlRow,
} from './AssetsTables'
import {
  AssetsEfficiencySection,
  AssetsHelpModal,
  AssetsOverviewGrid,
  buildAssetFilterQueryString,
  CACHE_OUTCOME_LEGEND,
  cacheStateColor,
  COMPRESSION_COLORS,
  MissingAssetFieldsBanner,
  type AssetHelpContent,
  type AssetTypeBreakdownRow,
  type CachePerformanceRow,
  type CompressionPerformanceRow,
} from './AssetsSummaryAndHelp'

export {
  LargeUncompressedTable,
  LowTtlTable,
  UrlCell,
  LoadingBlock,
  AssetsHotspotsSection,
  MissingAssetFieldsBanner,
  AssetsOverviewGrid,
  AssetsEfficiencySection,
  AssetsHelpModal,
  buildAssetFilterQueryString,
  CACHE_OUTCOME_LEGEND,
  cacheStateColor,
  COMPRESSION_COLORS,
  type AssetsTableProps,
  type AssetsAggregates,
  type LargeUncompressedRow,
  type LowTtlRow,
  type AssetHelpContent,
  type AssetTypeBreakdownRow,
  type CachePerformanceRow,
  type CompressionPerformanceRow,
}

/** Optional log fields the asset panels read; the service's log field settings decide which are on. */
const ASSET_LOG_FIELDS = GENERATED_WIDGET_PREREQS.assets_shield_panels.required_fields ?? []

export interface AssetsReportContentProps extends Pick<RangeWireArgs, 'relativeRange' | 'isAutoRange' | 'anchor'> {
  startTime: string | null
  endTime: string | null
  activeServiceId: string | null
  filterPayload: FiltersPayload
  embedded?: boolean
}

export function AssetsReportContent({
  startTime,
  endTime,
  activeServiceId,
  filterPayload,
  relativeRange,
  isAutoRange,
  anchor,
  embedded = false,
}: AssetsReportContentProps) {
  // Cloud answers the summary cards and breakdowns from summaries when unfiltered or filtered on cache
  // status alone; read them apart so they paint without waiting on the URL-level raw scan.
  const { analytics_rollup_first: analyticsRollupFirst } = useCapabilities()
  const rollupFirst = analyticsRollupFirst && assetsRollupFilter(filterPayload) !== false
  const range = { relativeRange, isAutoRange, startTime, endTime, anchor }
  const postAssets = (sections: readonly AssetsSection[] | undefined, rangeBody: RangeWire['rangeBody'], signal: AbortSignal | undefined) => {
    const body: components['schemas']['AssetsRequest'] = {
      filters: filterPayload,
      ...sections ? { sections: [...sections] } : {},
      ...rangeBody,
    }
    return unwrapClient(client.POST('/api/assets/aggregates', { signal, body }))
  }

  const rollupQuery = useAnalyticsReportQuery<AssetsAggregates | undefined>({
    namespace: ['assets', 'aggregates', 'rollup'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    queryOptions: { enabled: rollupFirst },
    queryFn: ({ rangeBody, signal }) => postAssets(ASSETS_ROLLUP_SECTIONS, rangeBody, signal),
  })

  const logFields = useActiveLogFields(activeServiceId)
  const inactive = (field: string) =>
    logFields.ready && !logFields.isFieldActive(field) &&
    !(field === 'resp_header_content_encoding' && logFields.isFieldActive('content_encoding'))
  const hotspots = ASSETS_RAW_SECTIONS.filter((section) => {
    const field = section === 'low_ttl_assets' ? 'ttl' : 'resp_header_content_encoding'
    return !inactive(field) && !rollupQuery.data?.missing_fields?.includes(field)
  })
  // The URL tables always read raw rows; wait until summaries paint and their panel enters the viewport.
  const deferHotspots = rollupFirst
  const hotspotsRef = React.useRef<HTMLDivElement>(null)
  const hotspotsNear = useInViewOnce(hotspotsRef, { rootMargin: '0px', enabled: deferHotspots && rollupQuery.isSuccess })
  const hotspotsEnabled = !rollupFirst || (rollupQuery.isSuccess && hotspots.length > 0 && hotspotsNear)
  const bundle = useAnalyticsReportQuery<AssetsAggregates | undefined>({
    namespace: ['assets', 'aggregates'],
    serviceId: activeServiceId,
    filterPayload,
    range,
    keyParts: rollupFirst ? [hotspots] : [],
    queryOptions: { enabled: hotspotsEnabled },
    queryFn: ({ rangeBody, signal }) => postAssets(rollupFirst ? hotspots : undefined, rangeBody, signal),
  })

  const summaryQuery = rollupFirst ? rollupQuery : bundle
  const isLoading = summaryQuery.isLoading
  // The URL tables show their own loading block, so only a refetch over shown rows dims the page.
  const isFetching = summaryQuery.isFetching || (bundle.isFetching && bundle.data !== undefined)
  const summaryError = summaryQuery.error
  const hotspotsError = rollupFirst ? bundle.error : null
  const data = rollupFirst ? { ...bundle.data, ...rollupQuery.data } as AssetsAggregates : bundle.data
  const rollup = rollupFirst ? readRollupMeta(rollupQuery.data) : undefined

  const edgeOnly = useFilterStore(s => s.edgeOnly)
  const drillFilters = React.useMemo(() => {
    if (!edgeOnly) return filterPayload
    const filters = { ...filterPayload }
    delete filters.edge
    return filters
  }, [filterPayload, edgeOnly])
  const getTimeQueryString = React.useCallback(() => {
    const edge = edgeOnly ? '&edge=true' : ''
    const token = relativeRange ?? (isAutoRange ? DEFAULT_RANGE_TOKEN : null)
    if (token) {
      return `${edge}&range=${encodeURIComponent(token)}`
    }
    if (startTime && endTime) {
      return `${edge}&start_time=${encodeURIComponent(startTime)}&end_time=${encodeURIComponent(endTime)}`
    }
    return edge
  }, [relativeRange, isAutoRange, startTime, endTime, edgeOnly])

  const getFilterQueryString = React.useCallback((assetType: string) => buildAssetFilterQueryString(assetType, drillFilters), [drillFilters])

  const [activeHelp, setActiveHelp] = React.useState<AssetHelpContent | null>(null)

  if (summaryError) {
    return (
      <div
        data-testid="assets-error-shell"
        className={cn('space-y-8 min-h-[1260px]', !embedded && 'py-6')}
      >
        <RollupDataThroughSlot
          reserve={embedded ? Boolean(rollup) : rollupFirst}
          meta={rollup}
        />
        <div className="flex flex-col items-center justify-center min-h-[960px] py-24 text-center">
          <AlertTriangle className="h-12 w-12 text-destructive mb-4" />
          <h3 className="text-lg font-bold">Error Loading Assets Data</h3>
          <p className="text-muted-foreground mt-2">There was a problem querying the database.</p>
        </div>
      </div>
    )
  }

  const missingFields = ASSET_LOG_FIELDS.filter((field) =>
    inactive(field) || summaryQuery.data?.missing_fields?.includes(field) || bundle.data?.missing_fields?.includes(field),
  )
  const encodingUnavailable = missingFields.includes('resp_header_content_encoding')
  const breakdown = (data?.asset_type_breakdown || []).map((row) =>
    encodingUnavailable ? { ...row, compression_rate: null } : row,
  )
  const cachePerf = data?.cache_performance || []
  const compPerf = data?.compression_performance || []
  const largeUncompressed = data?.large_uncompressed_assets || []
  const lowTtl = data?.low_ttl_assets || []
  const urlFilterHrefPrefix = `/dashboard?service=${activeServiceId}${getTimeQueryString()}`

  return (
    <div className={cn('space-y-8 transition-opacity duration-150', !embedded && 'py-6', isFetching && !isLoading && 'opacity-60 pointer-events-none')}>
      <RollupDataThroughSlot
        reserve={embedded ? Boolean(rollup) : rollupFirst}
        meta={rollup}
      />

      <AssetsOverviewGrid
        breakdown={breakdown}
        isLoading={isLoading}
        activeServiceId={activeServiceId}
        getTimeQueryString={getTimeQueryString}
        getFilterQueryString={getFilterQueryString}
        onSelectHelp={setActiveHelp}
      />

      <AssetsEfficiencySection
        breakdown={breakdown}
        cachePerf={cachePerf}
        compPerf={compPerf}
        encodingUnavailable={encodingUnavailable}
        isLoading={isLoading}
        activeServiceId={activeServiceId}
        getTimeQueryString={getTimeQueryString}
        getFilterQueryString={getFilterQueryString}
        onSelectHelp={setActiveHelp}
      />

      <div ref={hotspotsRef}>
        <AssetsHotspotsSection
          largeUncompressed={largeUncompressed}
          lowTtl={lowTtl}
          encodingUnavailable={encodingUnavailable}
          ttlUnavailable={missingFields.includes('ttl')}
          error={hotspotsError ? 'There was a problem querying the database.' : null}
          isLoading={hotspotsEnabled ? !bundle.data && !hotspotsError : false}
          isDeferred={!hotspotsEnabled && !bundle.data}
          urlFilterHrefPrefix={urlFilterHrefPrefix}
          filters={drillFilters}
          onSelectHelp={setActiveHelp}
        />
      </div>

      <div data-testid="missing-asset-fields-slot" className="min-h-[92px]">
        <MissingAssetFieldsBanner missingFields={missingFields} activeServiceId={activeServiceId} />
      </div>

      <AssetsHelpModal activeHelp={activeHelp} onClose={() => setActiveHelp(null)} />
    </div>
  )
}

export function AssetsClient({ nowServerStr }: { nowServerStr?: string; params?: unknown; searchParams?: unknown } = {}) {
  const { relativeRange, isAutoRange, anchor } = useReportRangeAnchor(nowServerStr)

  return (
    <ReportLayout
      title="Assets & Shield"
      description="Static asset delivery analysis, payload compression rates, and caching performance analyzer."
      icon={Layers}
      defaultInterval="1 hour"
    >
      {(props) => (
        <AssetsReportContent
          {...props}
          relativeRange={relativeRange}
          isAutoRange={isAutoRange}
          anchor={anchor}
        />
      )}
    </ReportLayout>
  )
}

export default AssetsClient
