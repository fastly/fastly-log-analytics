import { subHours } from 'date-fns'
import type { QueryClient } from '@tanstack/react-query'
import { useFilterStore } from '@/stores/filterStore'
import { asFilterSpecs, type FiltersPayload } from '@/types/api'
import { queryKeys } from './apiQueryKeys'
import { parseExtentMs } from './chartUtils'

export { parseFilterToken } from './filterToken'

export function buildServiceHref(path: string, serviceId: string | null | undefined): string {
  const safePath = path.startsWith('/') && !path.startsWith('//') ? path : '/'
  return serviceId
    ? `${safePath}${safePath.includes('?') ? '&' : '?'}service=${encodeURIComponent(serviceId)}`
    : safePath
}

export function normalizeNavPathname(pathname: string | null | undefined): string {
  if (!pathname) return '/'
  return pathname.length > 1 && pathname.endsWith('/') ? pathname.replace(/\/+$/, '') : pathname
}

export function isNavItemActive(pathname: string | null | undefined, itemHref: string): boolean {
  const normPath = normalizeNavPathname(pathname)
  const normHref = normalizeNavPathname(itemHref)
  if (normPath === normHref) return true
  return normHref !== '/' && normPath.startsWith(`${normHref}/`)
}

export const CANONICAL_FILTER_URL_PARAMS = ['range', 'start_time', 'end_time', 'filters', 'edge'] as const

export function buildFilterNavigationHref(
  path: string,
  serviceId: string | null | undefined,
  currentParams: Pick<URLSearchParams, 'get'>,
  options?: { hasActiveFilters?: boolean },
): string {
  const target = new URL(path, 'http://localhost')
  const stripRangeForUnfilteredDashboard =
    target.pathname === '/dashboard' &&
    !currentParams.get('filters') &&
    currentParams.get('edge') !== 'true' &&
    !currentParams.get('view') &&
    !options?.hasActiveFilters
  const carriedKeys = stripRangeForUnfilteredDashboard
    ? (['service'] as const)
    : (['service', ...CANONICAL_FILTER_URL_PARAMS] as const)
  for (const key of carriedKeys) {
    const value = currentParams.get(key)
    if (value !== null && !target.searchParams.has(key)) target.searchParams.set(key, value)
  }
  if (serviceId) target.searchParams.set('service', serviceId)
  return `${target.pathname}${target.search}${target.hash}`
}

const DEFAULT_DASHBOARD_WINDOW_MS = 24 * 3_600_000
const MIN_DASHBOARD_AUTO_WINDOW_MS = 60_000

export interface DashboardDefaultWindow {
  startTime: string
  endTime: string
  clampedToExtents: boolean
}

export function resolveDashboardDefaultWindow(
  now: Date = new Date(),
  earliestLogAt?: string | null,
  latestLogAt?: string | null,
): DashboardDefaultWindow {
  const endMs = now.getTime()
  const defaultStartMs = endMs - DEFAULT_DASHBOARD_WINDOW_MS
  const earliestMs = parseExtentMs(earliestLogAt, 'earliest')
  if (earliestMs !== null && earliestMs > defaultStartMs) {
    // Partial minutes bypass ClickHouse projections. Only trim an empty trailing minute.
    const latestMs = parseExtentMs(latestLogAt, 'latest')
    const minuteMs = ANCHOR_QUANTUM_SECONDS * 1000
    const minuteEnd = Math.floor(endMs / minuteMs) * minuteMs
    if (latestMs !== null && earliestMs <= latestMs && latestMs < minuteEnd) {
      return {
        startTime: new Date(Math.floor(earliestMs / minuteMs) * minuteMs).toISOString(),
        endTime: new Date(minuteEnd).toISOString(),
        clampedToExtents: true,
      }
    }
    const startMs = Math.min(earliestMs, endMs - MIN_DASHBOARD_AUTO_WINDOW_MS)
    return {
      startTime: new Date(startMs).toISOString(),
      endTime: new Date(endMs).toISOString(),
      clampedToExtents: true,
    }
  }
  return {
    startTime: new Date(defaultStartMs).toISOString(),
    endTime: new Date(endMs).toISOString(),
    clampedToExtents: false,
  }
}

export function resetUnfilteredDashboardRange(
  earliestLogAt?: string | null,
  now: Date = new Date(),
  options: { skipIfFreshMs?: number } = {},
): boolean {
  const store = useFilterStore.getState()
  if (store.filters.length > 0 || store.edgeOnly) return false
  const next = resolveDashboardDefaultWindow(now, earliestLogAt)
  if (
    options.skipIfFreshMs !== undefined &&
    store.isAutoRange &&
    store.relativeRange === null &&
    !store.compareMode
  ) {
    const endMs = Date.parse(store.endTime)
    const startMs = Date.parse(store.startTime)
    if (
      Number.isFinite(endMs) &&
      Number.isFinite(startMs) &&
      Math.abs(now.getTime() - endMs) < options.skipIfFreshMs &&
      Math.abs(startMs - Date.parse(next.startTime)) < options.skipIfFreshMs
    ) {
      return false
    }
  }
  useFilterStore.setState({
    relativeRange: null,
    isAutoRange: true,
    compareMode: false,
    compareStartTime: null,
    compareEndTime: null,
    startTime: next.startTime,
    endTime: next.endTime,
  })
  return true
}

export function syncUnfilteredDashboardNavigation(
  serviceId: string | null | undefined,
  queryClient: Pick<QueryClient, 'getQueryData' | 'invalidateQueries'> | null | undefined,
  options: { skipIfFreshMs?: number; now?: Date } = {},
): boolean {
  const cachedExtents = serviceId
    ? queryClient?.getQueryData<{ earliest_log_at?: string | null }>(queryKeys.logExtents(serviceId))
    : undefined
  const reset = resetUnfilteredDashboardRange(cachedExtents?.earliest_log_at, options.now, {
    skipIfFreshMs: options.skipIfFreshMs,
  })
  if (serviceId && queryClient && !cachedExtents?.earliest_log_at) {
    void queryClient.invalidateQueries({ queryKey: queryKeys.logExtents(serviceId) })
  }
  return reset
}

export function buildStreamDetailUrl(reference: string, serviceId?: string | null, parameter: 'token' | 'ref' = 'token'): string {
  return buildServiceHref(`/sessions/stream?${parameter}=${encodeURIComponent(reference)}`, serviceId)
}

export function buildSessionDetailUrl(reference: string, serviceId?: string | null, parameter: 'token' | 'ref' = 'token'): string {
  return buildServiceHref(`/sessions/detail?${parameter}=${encodeURIComponent(reference)}`, serviceId)
}

export function buildSessionDashboardUrl(
  serviceId: string | null | undefined,
  filterKey: string,
  filterValue: string | null | undefined,
  sessionStart: string | null | undefined,
  sessionEnd: string | null | undefined,
): string {
  const params = new URLSearchParams()
  if (serviceId != null) params.set('service', serviceId)
  if (filterValue != null) params.set(`filter_${filterKey}`, filterValue)
  if (sessionStart != null) params.set('start_time', sessionStart)
  if (sessionEnd != null) params.set('end_time', sessionEnd)
  return `/dashboard?${params.toString()}`
}

export const DEFAULT_RANGE_TOKEN = '24h'

export interface RangeWireArgs {
  relativeRange: string | null
  isAutoRange: boolean
  startTime: string | null
  endTime: string | null
  anchor: string
}

export interface RangeWire {
  rangeToken: string | null
  rangeKey: string
  rangeBody:
    | { range_token: string; anchor: string; start_time: string | null; end_time: string | null }
    | { start_time: string | null; end_time: string | null }
}

export function resolveRangeWire({ relativeRange, isAutoRange, startTime, endTime, anchor }: RangeWireArgs): RangeWire {
  const rangeToken = relativeRange ?? (isAutoRange ? DEFAULT_RANGE_TOKEN : null)
  return rangeToken !== null
    ? { rangeToken, rangeKey: rangeToken, rangeBody: { range_token: rangeToken, anchor, start_time: startTime, end_time: endTime } }
    : { rangeToken: null, rangeKey: `abs:${startTime ?? ''}|${endTime ?? ''}`, rangeBody: { start_time: startTime, end_time: endTime } }
}

export const ANCHOR_QUANTUM_SECONDS = 60

export function quantizeAnchor(iso?: string | null, now: Date = new Date()): string {
  const parsed = iso ? Date.parse(iso) : NaN
  const epoch = Math.floor((Number.isFinite(parsed) ? parsed : now.getTime()) / 1000)
  return new Date((epoch - (epoch % ANCHOR_QUANTUM_SECONDS)) * 1000).toISOString().replace(/\.\d{3}Z$/, 'Z')
}

let hydrated = false
let initialDocumentHref: { pathname: string; search: string } | null = null
let strippedInitialParams: { pathname: string; search: string } | null = null
let unsubscribeStrippedInvalidation: (() => void) | null = null

export function clearStrippedCanonicalSearch(): void {
  strippedInitialParams = null
  if (unsubscribeStrippedInvalidation) {
    unsubscribeStrippedInvalidation()
    unsubscribeStrippedInvalidation = null
  }
}

export function rangeLabelToHours(label: string): number | null {
  const m = /^(\d+)([mhd])$/.exec(label)
  if (!m) return null
  const n = parseInt(m[1], 10)
  return !Number.isFinite(n) || n <= 0 ? null : m[2] === 'm' ? n / 60 : m[2] === 'd' ? n * 24 : n
}

export function applyUrlFiltersJsonToStore(
  qsFilters: string | null | undefined,
  store: Pick<ReturnType<typeof useFilterStore.getState>, 'clearFilters' | 'addFilter'> = useFilterStore.getState(),
): boolean {
  if (!qsFilters) return false
  try {
    const parsed = JSON.parse(qsFilters) as FiltersPayload
    if (parsed && typeof parsed === 'object') {
      store.clearFilters()
      for (const [col, rawSpec] of Object.entries(parsed)) {
        for (const spec of asFilterSpecs(rawSpec)) {
          if (!Array.isArray(spec.values)) continue
          const mode = spec.mode === 'exclude' || spec.mode === '~' || spec.mode === '!~' || spec.mode === '>' || spec.mode === '<' || spec.mode === '>=' || spec.mode === '<='
            ? spec.mode
            : 'include'
          for (const v of spec.values) store.addFilter(col, String(v), mode)
        }
      }
      return true
    }
  } catch {
  }
  return false
}

export function hydrateFilterStoreFromUrl(options?: { stripCanonicalParams?: boolean }): void {
  if (hydrated || typeof window === 'undefined') return
  hydrated = true
  initialDocumentHref = { pathname: window.location.pathname, search: window.location.search }
  clearStrippedCanonicalSearch()
  const stripCanonical = options?.stripCanonicalParams ?? true
  const params = new URLSearchParams(window.location.search)
  const qsRange = params.get('range')
  const qsStart = params.get('start_time') ?? params.get('start')
  const qsEnd = params.get('end_time') ?? params.get('end')
  const qsFilters = params.get('filters')
  const qsEdge = params.get('edge')
  const store = useFilterStore.getState()
  const touchedEdge = qsEdge === 'true' || qsEdge === 'false'
  if (touchedEdge && store.edgeOnly !== (qsEdge === 'true')) store.toggleEdgeOnly()
  const rangeHours = qsRange ? rangeLabelToHours(qsRange) : null
  let touchedRange = false
  let touchedFilters = false
  if (qsRange && rangeHours !== null) {
    const now = new Date()
    store.setRelativeRange(qsRange, subHours(now, rangeHours).toISOString(), now.toISOString())
    touchedRange = true
  } else if (qsStart && qsEnd) {
    store.setRange(qsStart, qsEnd)
    touchedRange = true
  }
  touchedFilters = applyUrlFiltersJsonToStore(qsFilters, store)
  if (!touchedFilters) {
    let cleared = false
    params.forEach((value, key) => {
      if (!key.startsWith('filter_')) return
      if (!cleared) {
        store.clearFilters()
        cleared = touchedFilters = true
      }
      store.addFilter(key.substring('filter_'.length), value, 'include')
    })
  }
  if (touchedRange || touchedFilters || touchedEdge) {
    const url = new URL(window.location.href)
    url.searchParams.delete('start')
    url.searchParams.delete('end')
    if (stripCanonical) {
      const captured = new URLSearchParams()
      for (const k of CANONICAL_FILTER_URL_PARAMS) {
        const val = url.searchParams.get(k)
        if (val !== null) captured.set(k, val)
        url.searchParams.delete(k)
      }
      const strippedQs = captured.toString()
      if (strippedQs) {
        strippedInitialParams = {
          pathname: window.location.pathname,
          search: `?${strippedQs}`,
        }
        const baseline = useFilterStore.getState()
        unsubscribeStrippedInvalidation = useFilterStore.subscribe((next) => {
          if (
            next.filters !== baseline.filters ||
            next.edgeOnly !== baseline.edgeOnly ||
            next.relativeRange !== baseline.relativeRange ||
            next.startTime !== baseline.startTime ||
            next.endTime !== baseline.endTime ||
            next.isAutoRange !== baseline.isAutoRange
          ) {
            clearStrippedCanonicalSearch()
          }
        })
      }
    }
    Array.from(url.searchParams.keys()).forEach((key) => {
      if (key.startsWith('filter_')) url.searchParams.delete(key)
    })
    const nextUrl = url.toString()
    if (nextUrl !== window.location.href) {
      window.history.replaceState({}, '', nextUrl)
    }
  }
}

export function _resetUrlHydrationFlag(): void {
  hydrated = false
  initialDocumentHref = null
  clearStrippedCanonicalSearch()
}

export function getInitialDocumentSearch(pathname: string): string | null {
  return initialDocumentHref?.pathname === pathname && initialDocumentHref.search
    ? initialDocumentHref.search
    : null
}

export function getStrippedCanonicalSearch(pathname: string): string | null {
  return strippedInitialParams?.pathname === pathname && strippedInitialParams.search
    ? strippedInitialParams.search
    : null
}

export function normalizeTabKey(tab: string | null | undefined): string {
  if (!tab) return 'all'
  const lower = tab.toLowerCase().trim()
  return lower === 'performance' ? 'edge' : lower === 'routing' ? 'network' : lower
}
