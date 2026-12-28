'use client'

import React, { useMemo, useState, useSyncExternalStore } from 'react'
import { useQueryState, parseAsString } from 'nuqs'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import Link from 'next/link'
import {
  AlertCircle,
  Info,
  Lightbulb,
  Loader2,
} from 'lucide-react'
import { ReportLayout } from '@/components/ReportLayout'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip'
import {
  keepPreviousWithinService,
  useDebouncedFilterPayload,
  useDebounce,
  useInsightsDefaults,
} from '@/hooks/useDashboardCards'
import { useBootstrapSettled, useCapabilities, useEffectiveServiceId } from '@/hooks/useBootstrap'
import { useDateFormat } from '@/hooks/useSSE'
import { useTimezone } from '@/hooks/usePersistentPreferences'
import { client, queryKeys, unwrapClient } from '@/lib/api'
import { insightsReportQueryKey } from '@/lib/report-query-key'
import {
  formatDate,
  getStrippedCanonicalSearch,
  groupInsightsBySection,
  historyHoursFromExtents,
  normalizeTabKey,
  pickInsightsDefault,
  rangeLabelToHours,
  SECTION_LOADING_MESSAGES,
  sortInsights,
} from '@/lib/utils'
import { selectIsRemoteAnalyst, useSessionRoleStore } from '@/stores/filterStore'
import type { FiltersPayload, InsightCardData } from '@/types/api'
import type { components } from '@/types/api.generated'
import { readRollupMeta } from '@/components/network/rollupLabels'
import { InsightCard } from './InsightCard'
import { InsightCardSkeleton } from './shared'
import { TabsTrigger, TabsContent } from "@/components/ui/tabs"
import { PatternsTab } from "./PatternsTab"
import { InsightTabs, InsightsHeaderControls } from './InsightTabsAndControls'

export * from './types'
export * from './shared'
export * from './InsightCard'
export * from './InsightDetailModal'
export { getSecurityContent } from './InsightHelpModal/sections/security'

// Lifted out of the ReportLayout render-prop so the hooks live at the
// top of a stable component instead of being recreated every time
// ReportLayout re-renders. Same shape as DashboardBody (item 30).
// Without this lift, React Query treats every ReportLayout re-render
// as a fresh mount and re-fires the /api/insights + /api/insight-
// availability requests — the local-dev duplicate-fetch pattern.
// High-Scale answers before a slow evaluation finishes: `pending` (first run, placeholder
// cards) or `refreshing` (previous result while a newer one runs). Cloud omits both.
const INSIGHTS_POLL_MS = 5000
type InsightsStatus = { pending?: boolean; refreshing?: boolean } | undefined
const isEvaluating = (data: InsightsStatus) => data?.pending === true || data?.refreshing === true
const isPendingPlaceholder = (insight: InsightCardData) =>
  'placeholder' in insight && insight.placeholder === true
const NO_DEFERRED: string[] = []
// Cloud lists the detectors it left as placeholders when log summaries served the baseline.
const readDeferredDetectors = (data: unknown) =>
  (data as { deferred_detectors?: string[] } | undefined)?.deferred_detectors ?? NO_DEFERRED

interface InsightsBodyProps {
  activeServiceId: string | null | undefined
  windowHours: string
  baselineHours: string
  statusFilter: string
  filterPayload?: FiltersPayload
  initialTab?: string | null
  relative: (iso: string) => string
  full: (iso: string) => string
  abbr: () => string
  prefetchMonthBaseline?: boolean
  scanReady?: boolean
  logExtents?: { earliest_log_at?: string | null; latest_log_at?: string | null }
}

function InsightsBody({
  activeServiceId,
  windowHours,
  baselineHours,
  statusFilter,
  filterPayload,
  initialTab,
  relative,
  full,
  abbr,
  prefetchMonthBaseline = false,
  scanReady = true,
  logExtents,
}: InsightsBodyProps) {
  const cloudMode = useCapabilities().edition === 'cloud'
  const hasLogExtents = logExtents !== undefined
  const earliestLogAt = logExtents?.earliest_log_at ?? null
  const latestLogAt = logExtents?.latest_log_at || null
  // Which section tab is active. Controlled here (not inside InsightTabs) so the
  // selection survives the loading→loaded swap between the two InsightTabs
  // instances and the status-filter regrouping.
  const [activeTab, setActiveTab] = useQueryState('tab', parseAsString.withDefault(normalizeTabKey(initialTab)))
  const hasActiveFilters = Boolean(filterPayload && Object.keys(filterPayload).length > 0)

  const insightsQueryKey = insightsReportQueryKey({
    serviceId: activeServiceId,
    windowHours,
    baselineHours,
    filterPayload: hasActiveFilters ? filterPayload : undefined,
  })
  const { data, isLoading: scanLoading, error, isSuccess, isFetching, isPlaceholderData } = useQuery({
    queryKey: insightsQueryKey,
    queryFn: async ({ signal }) => {
      // Cloud skips a redundant /api/log-extents lookup when bounds are passed;
      // High-Scale omits them so admin requests hit the shared prewarmer cache.
      const body: components['schemas']['InsightsRequest'] & {
        earliest_log_at?: string | null
        clamp_end?: string | null
      } = {
        window_size_hrs: parseFloat(windowHours),
        baseline_hours: parseFloat(baselineHours),
        filters: filterPayload ?? {},
        force_refresh: false,
        ...(cloudMode && hasLogExtents
          ? {
              ...(latestLogAt ? { clamp_end: latestLogAt } : {}),
              earliest_log_at: earliestLogAt,
            }
          : {}),
      }
      return unwrapClient(client.POST('/api/insights', {
        signal,
        body,
      }))
    },
    enabled: !!activeServiceId && scanReady,
    staleTime: (query) => (isEvaluating(query.state.data) ? 0 : 60000),
    refetchInterval: (query) => (isEvaluating(query.state.data) ? INSIGHTS_POLL_MS : false),
    placeholderData: keepPreviousWithinService(insightsQueryKey, 1),
  })
  const isLoading = scanLoading || (!!activeServiceId && !scanReady && !data && !error)

  // Detectors the summaries can't answer read their baseline raw in a follow-up,
  // started only once the first response is in and pinned to its window.
  const deferredIds = readDeferredDetectors(data)
  const followUp = useQuery({
    queryKey: queryKeys.insights.window(
      activeServiceId,
      windowHours,
      baselineHours,
      'deferred',
      data?.window_end,
      deferredIds,
      hasActiveFilters ? filterPayload : undefined,
    ),
    queryFn: async ({ signal }) => {
      const body: components['schemas']['InsightsRequest'] & {
        detectors: string[]
        earliest_log_at?: string | null
      } = {
        window_size_hrs: parseFloat(windowHours),
        baseline_hours: parseFloat(baselineHours),
        end_time: data?.window_end,
        filters: filterPayload ?? {},
        force_refresh: false,
        detectors: deferredIds,
        ...(cloudMode && hasLogExtents ? { earliest_log_at: earliestLogAt } : {}),
      }
      return unwrapClient(client.POST('/api/insights', {
        signal,
        headers: { 'x-fla-insights-followup': '1' },
        body,
      }))
    },
    enabled: deferredIds.length > 0 && !isPlaceholderData,
    staleTime: 60000,
  })
  const followUpSettled = deferredIds.length === 0 || ((followUp.isSuccess || followUp.isError) && !followUp.isFetching)

  // The 24h/720h month comparison is a full-retention scan; start it only once someone
  // reaches for the baseline picker, and after the selected scan has finished so the two
  // never compete for the same backend.
  const queryClient = useQueryClient()
  const primarySettled = isSuccess && !isFetching && !isEvaluating(data) && followUpSettled
  const monthPrefetchedFor = React.useRef<string | null>(null)
  React.useEffect(() => {
    if (!activeServiceId || !prefetchMonthBaseline || !primarySettled) return
    if (monthPrefetchedFor.current === activeServiceId) return
    monthPrefetchedFor.current = activeServiceId
    void queryClient.prefetchQuery({
      queryKey: queryKeys.insights.window(activeServiceId, '24', '720'),
      queryFn: async ({ signal }) => {
        const body: components['schemas']['InsightsRequest'] & {
          earliest_log_at?: string | null
          clamp_end?: string | null
        } = {
          window_size_hrs: 24,
          baseline_hours: 720,
          filters: {},
          force_refresh: false,
          ...(cloudMode && hasLogExtents
            ? {
                ...(latestLogAt ? { clamp_end: latestLogAt } : {}),
                earliest_log_at: earliestLogAt,
              }
            : {}),
        }
        return unwrapClient(client.POST('/api/insights', {
          signal,
          // Cloud loads a speculative prefetch only within its own smaller budget.
          headers: { 'x-fla-cloud-prefetch': '1' },
          body,
        }))
      },
      staleTime: 60_000,
    })
  }, [activeServiceId, prefetchMonthBaseline, primarySettled, queryClient, cloudMode, hasLogExtents, earliestLogAt, latestLogAt])

  const { data: availability, error: availabilityError } = useQuery({
    queryKey: queryKeys.insights.availability(activeServiceId),
    queryFn: async ({ signal }) => {
      return unwrapClient(client.GET('/api/insight-availability', { signal }))
    },
    enabled: !!activeServiceId,
    // The active-insights list is derived from the service's column schema
    // and effectively never changes within a session. Long-cache it so a
    // warm navigation paints the per-insight skeleton cards instantly
    // instead of flashing an empty state for one round trip.
    staleTime: 5 * 60 * 1000,
  })

  const isPending = data?.pending === true
  const followUpData = followUp.data
  const followUpError = followUp.error
  const allInsights = useMemo(() => {
    const cards = data?.insights
    if (!cards || deferredIds.length === 0) return cards
    const deferred = (insight: InsightCardData) => isPendingPlaceholder(insight) && deferredIds.includes(insight.id)
    if (followUpData) {
      const filled = new Map(followUpData.insights.map((insight) => [insight.id, insight]))
      return cards.flatMap((insight) => !deferred(insight) ? [insight] : filled.has(insight.id) ? [filled.get(insight.id)!] : [])
    }
    if (followUpError) {
      const message = followUpError instanceof Error ? followUpError.message : String(followUpError)
      return cards.map((insight) => deferred(insight)
        ? { ...insight, placeholder: false, severity: 'error' as const, summary: `Query failed: ${message}` }
        : insight)
    }
    return cards
  }, [data?.insights, deferredIds, followUpData, followUpError])
  const pendingInsights = useMemo(
    () => (allInsights ?? []).filter((insight) => isPendingPlaceholder(insight)),
    [allInsights],
  )
  // Queued placeholders stay in the grid (as skeletons, in their section) so the
  // placeholder → result swap keeps every card's slot; they are never counted.
  const filteredInsights = useMemo(() => {
    if (!allInsights) return []
    const findings = allInsights.filter((insight) => !isPendingPlaceholder(insight))
    const shown = statusFilter === 'all' ? findings : findings.filter((insight) => insight.severity === statusFilter)
    return [...shown, ...pendingInsights]
  }, [allInsights, pendingInsights, statusFilter])
  // A queued evaluation with no cards yet keeps the availability skeleton grid.
  const showSkeletons = isLoading || (isPending && (allInsights?.length ?? 0) === 0)
  const refreshError = data?.refresh_error
  const reserveStatusSlot = true

  // Skeleton cards rendered while /api/insights is in flight come from the
  // /api/insight-availability response (titles + descriptions per available
  // insight). Single render path during loading — no SkeletonGrid → per-
  // insight swap; the only transition is content-fill when real data lands.
  const availableInsights = useMemo(() => {
    const list = availability?.insights
    if (!list) return []
    return list.filter((i) => i.available !== false)
  }, [availability])
  const unsupportedInsights = availability?.unavailable?.filter(
    (entry) => 'reason' in entry && entry.reason === 'cloud_detector_unsupported',
  ) ?? []
  const missingFieldInsights = availability?.unavailable?.filter(
    (entry) => !('reason' in entry && entry.reason === 'cloud_detector_unsupported'),
  ) ?? []
  const missingFieldCount = missingFieldInsights.length
  const formatMissingInsight = (entry: { title: string; missing_fields?: string[] | null }) =>
    entry.missing_fields && entry.missing_fields.length > 0
      ? `${entry.title} (missing ${entry.missing_fields.join(', ')})`
      : entry.title
  const rollupMeta = readRollupMeta(data)
  const limitationHint = rollupMeta ? 'Baseline estimated from log summaries' : undefined
  const timezone = useTimezone()

  // Cards keep the severity order of the primary response, so a follow-up
  // filling its computing-baseline cards changes them in place (CLS).
  const sortByPrimary = useMemo(() => {
    const rank = new Map(sortInsights(data?.insights ?? []).map((insight, index) => [insight.id, index]))
    return (cards: readonly InsightCardData[]) =>
      [...cards].sort((a, b) => (rank.get(a.id) ?? rank.size) - (rank.get(b.id) ?? rank.size))
  }, [data?.insights])
  // Group both real cards and skeleton entries by section, in the same fixed
  // order, so the loading tab bar mirrors the loaded tab bar (CLS).
  const groupedInsights = useMemo(
    () =>
      groupInsightsBySection(filteredInsights, {
        includeAll: true,
        includeEmptySections: true,
        sort: sortByPrimary,
      }),
    [filteredInsights, sortByPrimary],
  )
  // Skeleton entries have no severity → sortInsights orders them by title.
  const groupedSkeletons = useMemo(
    () =>
      groupInsightsBySection(availableInsights, {
        includeAll: true,
        includeEmptySections: true,
      }),
    [availableInsights],
  )

  return (
    <>
      {availabilityError && !availability && (
        <Alert>
          <Info className="h-4 w-4" />
          <AlertTitle>Availability check failed</AlertTitle>
          <AlertDescription className="text-xs">
            Couldn&apos;t determine which insights apply to this service — results below may be incomplete.
          </AlertDescription>
        </Alert>
      )}

      {/* Fixed one-line slot, mounted before the first response, so background
          status and refresh errors never push the cards down (CLS). */}
      {reserveStatusSlot && (
        <div data-testid="insights-status-slot" className="flex h-5 min-w-0 items-center gap-4 text-sm">
          {data && isEvaluating(data) && (
            <span role="status" className="flex shrink-0 items-center gap-2 text-muted-foreground">
              <Loader2 className="h-4 w-4 animate-spin text-primary" aria-hidden="true" />
              {data.pending || !data.computed_at
                ? <span>Evaluating detectors in the background…</span>
                : <span suppressHydrationWarning>Refreshing (computed {relative(data.computed_at)})</span>}
            </span>
          )}
          {refreshError && (
            <span role="alert" title={refreshError} className="flex min-w-0 items-center gap-1.5 text-destructive">
              <AlertCircle className="h-4 w-4 shrink-0" aria-hidden="true" />
              <span className="truncate">Last refresh failed: {refreshError}</span>
            </span>
          )}
        </div>
      )}

      {showSkeletons ? (
        groupedSkeletons.length > 0 ? (
          <InsightTabs
            groups={groupedSkeletons}
            activeTab={activeTab}
            onTabChange={setActiveTab}
            isLoading={true}
            extraTabs={
              <TabsTrigger value="patterns" data-tab="patterns">
                Patterns
              </TabsTrigger>
            }
            extraTabContent={
              <TabsContent value="patterns">
                <div className="animate-pulse space-y-4">
                  <div className="h-8 bg-gray-200 rounded w-1/4"></div>
                  <div className="h-64 bg-gray-200 rounded"></div>
                </div>
              </TabsContent>
            }
            renderCards={({ cards, section }) => (
              <div
                className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6 min-h-[calc(100vh-14rem)] content-start [contain-intrinsic-size:700px] [content-visibility:auto]"
                data-testid="insights-grid-loading"
              >
                {cards.map((i) => (
                  <InsightCardSkeleton
                    key={`skeleton-${i.id}`}
                    title={i.title ?? ''}
                    description={i.description}
                    loadingMessage={SECTION_LOADING_MESSAGES[section.key] ?? 'Analyzing log patterns…'}
                  />
                ))}
              </div>
            )}
          />
        ) : (
          <div className="text-center py-20 text-sm text-muted-foreground min-h-[calc(100vh-14rem)] flex flex-col items-center justify-center [contain-intrinsic-size:700px] [content-visibility:auto]">
            <Loader2 className="inline-block animate-spin h-5 w-5 mb-2 text-primary" />
            <span>Evaluating anomaly detector baseline comparisons…</span>
          </div>
        )
      ) : error ? (
        <Alert variant="destructive">
          <AlertCircle className="h-4 w-4" />
          <AlertTitle>Error loading insights</AlertTitle>
          <AlertDescription>
            {error instanceof Error ? error.message : 'An unknown error occurred'}
          </AlertDescription>
        </Alert>
      ) : (
        <InsightTabs
          groups={groupedInsights}
          activeTab={activeTab}
          onTabChange={setActiveTab}
          isLoading={isPending}
          extraTabs={
            <TabsTrigger value="patterns" data-tab="patterns">
              Patterns
            </TabsTrigger>
          }
          extraTabContent={
            <TabsContent value="patterns">
              <PatternsTab windowHours={windowHours} baselineHours={baselineHours} />
            </TabsContent>
          }
          isCounted={(insight) => !isPendingPlaceholder(insight)}
          emptyMessage={Array.isArray(availability?.insights) ? ({ section }) => {
            const supported = availableInsights.some((entry) => section.key === 'all' || entry.category === section.key)
            return supported && statusFilter !== 'all'
              ? { title: 'No insights match this status', description: 'Change the status filter to see the evaluated detectors.' }
              : { title: 'No detectors available in this category', description: 'No analysis was performed here. Check algorithm and log-field availability below.' }
          } : undefined}
          renderCards={({ cards }) => (
            <div
              className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6 min-h-[calc(100vh-14rem)] content-start [contain-intrinsic-size:700px] [content-visibility:auto]"
              data-testid="insights-grid"
            >
              {cards.map((insight) => isPendingPlaceholder(insight) ? (
                <InsightCardSkeleton
                  key={insight.id}
                  title={insight.title}
                  description={insight.description}
                  loadingMessage={insight.summary}
                />
              ) : (
                <InsightCard
                  key={insight.id}
                  insight={insight}
                  windowHours={windowHours}
                  baselineHours={baselineHours}
                  limitationHint={limitationHint}
                />
              ))}
            </div>
          )}
        />
      )}

      <div className="min-h-[16px] text-[10px] text-muted-foreground text-right italic">
        {data && data.computed_at && (
          <TooltipProvider>
            <Tooltip>
              <TooltipTrigger render={<span suppressHydrationWarning className="" />}>
                Computed {relative(data.computed_at)}
              </TooltipTrigger>
              <TooltipContent className="text-xs" suppressHydrationWarning>
                {full(data.computed_at)} {abbr()}
              </TooltipContent>
            </Tooltip>
          </TooltipProvider>
        )}
      </div>

      <div className="min-h-[68px]">
        {rollupMeta && (
          <div role="note" className="mb-2 flex items-center gap-2 rounded-md border bg-muted/30 px-3 py-1.5 text-xs text-muted-foreground">
            <Info className="h-3.5 w-3.5 shrink-0" />
            <span suppressHydrationWarning title={formatDate(rollupMeta.data_through, timezone, 'yyyy-MM-dd HH:mm:ss')}>
              Baseline from log summaries through {formatDate(rollupMeta.data_through, timezone, 'HH:mm')}; the {windowHours}h window is read from raw logs.
              Baseline values marked ≈ are estimated and ≥ are lower bounds; detectors the summaries can&apos;t compare read their baseline from raw logs.
            </span>
          </div>
        )}
        {availability?.unavailable && availability.unavailable.length > 0 && (
          // Use polite role="status" rather than Alert's assertive role="alert": unavailable optional-field detectors are informational.
          <Alert role="status" className="border-amber-500/30 bg-amber-500/5">
            <Info className="h-4 w-4 text-amber-500 shrink-0" />
            <AlertTitle className="text-amber-600 dark:text-amber-400 font-medium">
              {availability.unavailable.length} {availability.unavailable.length === 1 ? 'insight is' : 'insights are'} unavailable
            </AlertTitle>
            <AlertDescription className="text-xs text-muted-foreground mt-1 flex flex-wrap items-center justify-between gap-2">
              <span>
                {unsupportedInsights.length > 0 ? (
                  <>
                    Evaluated {availableInsights.length} detectors using local Parquet data.
                    {` ${unsupportedInsights.length} detector algorithms are not implemented in Cloud; enabling log fields will not enable them.`}
                    {missingFieldCount > 0 && ` ${missingFieldCount} additional ${missingFieldCount === 1 ? 'detector needs' : 'detectors need'} log fields missing from the loaded data: ${missingFieldInsights.map(formatMissingInsight).join('; ')}.`}
                    {' '}Detectors without enough baseline history are marked as not evaluated, not clean.
                  </>
                ) : (
                  <>{missingFieldInsights.map(formatMissingInsight).join('; ')} {missingFieldCount === 1 ? 'requires' : 'require'} optional log fields to be enabled. Check service configuration.</>
                )}
              </span>
              {(unsupportedInsights.length === 0 || missingFieldCount > 0) && <Link
                href={activeServiceId ? `/admin?service=${activeServiceId}` : '/admin'}
                className="inline-flex items-center text-xs font-semibold text-primary underline underline-offset-4 hover:text-primary/80"
              >
                Configure Service Log Fields &rarr;
              </Link>}
              {unsupportedInsights.length > 0 && (
                <details className="w-full">
                  <summary className="cursor-pointer">Unavailable Cloud algorithms</summary>
                  <p className="mt-1">{unsupportedInsights.map((entry) => entry.title).join(', ')}</p>
                </details>
              )}
            </AlertDescription>
          </Alert>
        )}
      </div>
    </>
  )
}

const NOOP_SUBSCRIBE = () => () => {}
const readStrippedCanonicalSearch = () => getStrippedCanonicalSearch(window.location.pathname)
const getServerStrippedCanonicalSearch = () => null

function resolveInsightsRange(range: string | null): { window: string; baseline: string } | null {
  const hours = range ? rangeLabelToHours(range) : null
  if (hours === null) return null
  if (hours >= 720) return { window: '24', baseline: '720' }
  return pickInsightsDefault(hours)
}

export interface InsightsClientProps {
  initialTab?: string | null
  initialWindow?: string | null
  initialBaseline?: string | null
}

export function InsightsClient({
  initialTab,
  initialWindow,
  initialBaseline,
}: InsightsClientProps = {}) {
  // Window/baseline default adapt to how much history the active service has
  // (e.g. ~2h of data → "this hour vs the previous hour" instead of the 7-day
  // baseline that would just say "not enough data"). An explicit pick wins.
  const activeServiceId = useEffectiveServiceId()
  const isRemoteAnalyst = useSessionRoleStore(selectIsRemoteAnalyst)
  const defaults = useInsightsDefaults(activeServiceId)
  const filterPayload = useDebouncedFilterPayload(true)

  const [selectedWindow, setSelectedWindow] = useQueryState('window', initialWindow ? parseAsString.withDefault(initialWindow) : parseAsString)
  const [selectedBaseline, setSelectedBaseline] = useQueryState('baseline', initialBaseline ? parseAsString.withDefault(initialBaseline) : parseAsString)
  const [queryRange] = useQueryState('range', parseAsString)
  const strippedSearch = useSyncExternalStore(
    NOOP_SUBSCRIBE,
    readStrippedCanonicalSearch,
    getServerStrippedCanonicalSearch,
  )
  const rangeParam = queryRange ?? (strippedSearch ? new URLSearchParams(strippedSearch).get('range') : null)
  const rangeDefaults = resolveInsightsRange(rangeParam)

  const windowHours = selectedWindow ?? rangeDefaults?.window ?? defaults.windowHours
  const baselineHours = selectedBaseline ?? rangeDefaults?.baseline ?? defaults.baselineHours

  const setWindowHours = (val: string) => {
    void setSelectedWindow(val)
    defaults.setWindowHours(val)
  }
  const setBaselineHours = (val: string) => {
    void setSelectedBaseline(val)
    defaults.setBaselineHours(val)
  }

  const [statusFilter, setStatusFilter] = useQueryState('status', parseAsString.withDefault('all'))
  const [isRescanning, setIsRescanning] = useState(false)
  const [rescanError, setRescanError] = useState<string | null>(null)
  const { relative, full, abbr } = useDateFormat()

  const bootstrapSettled = useBootstrapSettled()
  const queryClient = useQueryClient()
  const { data: extentsData, isPending: extentsPending } = useQuery({
    queryKey: queryKeys.logExtents(activeServiceId),
    queryFn: async () => {
      return unwrapClient(client.GET('/api/log-extents'))
    },
    enabled: bootstrapSettled && !!activeServiceId,
    staleTime: 60_000,
  })

  const [baselineIntent, setBaselineIntent] = useState(false)
  const monthHistory = historyHoursFromExtents(extentsData?.earliest_log_at)
  const prefetchMonthBaseline = baselineIntent && monthHistory !== null && monthHistory >= 720

  // Debounce user-initiated window/baseline changes so chained dropdown
  // edits (e.g. switching both window AND baseline in succession) only fire
  // one /api/insights request instead of two. Initial history-adapted
  // defaults bypass the debounce so the first scan starts as soon as
  // /api/log-extents resolves.
  const debouncedWindowHours = useDebounce(windowHours, 400)
  const debouncedBaselineHours = useDebounce(baselineHours, 400)
  const userSelected = selectedWindow != null || selectedBaseline != null
  const appliedWindowHours = userSelected ? debouncedWindowHours : windowHours
  const appliedBaselineHours = userSelected ? debouncedBaselineHours : baselineHours
  // Until the history-adapted defaults resolve, the active pair is the
  // static 24h/7d fallback; scanning it would start a full-baseline scan
  // that is cancelled moments later.
  const defaultsResolved = (selectedWindow != null && selectedBaseline != null) || !extentsPending
  const scanReady = defaultsResolved && appliedWindowHours === windowHours && appliedBaselineHours === baselineHours

  const handleRescan = async () => {
    if (!activeServiceId || isRescanning) return
    setIsRescanning(true)
    setRescanError(null)
    const hasActiveFilters = Boolean(filterPayload && Object.keys(filterPayload).length > 0)
    try {
      const data = await unwrapClient(client.POST('/api/insights', {
        body: {
          window_size_hrs: parseFloat(appliedWindowHours),
          baseline_hours: parseFloat(appliedBaselineHours),
          filters: filterPayload ?? {},
          force_refresh: true,
        },
      }))
      if (data) {
        queryClient.setQueryData(
          hasActiveFilters
            ? queryKeys.insights.window(activeServiceId, appliedWindowHours, appliedBaselineHours, filterPayload)
            : queryKeys.insights.window(activeServiceId, appliedWindowHours, appliedBaselineHours),
          data,
        )
      }
      await queryClient.invalidateQueries({
        queryKey: queryKeys.insights.forService(activeServiceId),
      })
    } catch (err) {
      setRescanError(err instanceof Error ? err.message : 'An unknown error occurred')
    } finally {
      setIsRescanning(false)
    }
  }

  const headerControls = (
    <InsightsHeaderControls
      statusFilter={statusFilter}
      setStatusFilter={(val) => void setStatusFilter(val)}
      windowHours={windowHours}
      setWindowHours={setWindowHours}
      baselineHours={baselineHours}
      setBaselineHours={setBaselineHours}
      onBaselineIntent={() => setBaselineIntent(true)}
      isRemoteAnalyst={isRemoteAnalyst}
      isRescanning={isRescanning}
      activeServiceId={activeServiceId}
      onRescan={handleRescan}
    />
  )

  return (
    <ReportLayout
      title="Anomaly Detection"
      description="Automated anomaly detection comparing recent edge traffic windows against historical baselines across error spikes, latency regressions, cache collapse, bot surges, and origin health."
      icon={Lightbulb}
      headerActions={headerControls}
    >
      {(ctx) => (
        <>
          {rescanError && (
            <Alert variant="destructive">
              <AlertCircle className="h-4 w-4" />
              <AlertTitle>Rescan failed</AlertTitle>
              <AlertDescription>{rescanError}</AlertDescription>
            </Alert>
          )}
          <InsightsBody
            activeServiceId={ctx.activeServiceId}
            windowHours={appliedWindowHours}
            baselineHours={appliedBaselineHours}
            statusFilter={statusFilter}
            filterPayload={ctx.filterPayload}
            initialTab={initialTab}
            relative={relative}
            full={full}
            abbr={abbr}
            prefetchMonthBaseline={prefetchMonthBaseline}
            scanReady={scanReady}
            logExtents={extentsData}
          />
        </>
      )}
    </ReportLayout>
  )
}

export default InsightsClient
