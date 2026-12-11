'use client'

import { useCallback, useContext, useEffect, useMemo, useState, useSyncExternalStore } from 'react'
import { useSearchParams } from 'next/navigation'
import { QueryClientContext, useQuery, useQueryClient } from '@tanstack/react-query'
import { useShallow } from 'zustand/react/shallow'
import { client, unwrapClient, queryKeys, seedBootstrapDependentCaches } from "@/lib/api";
import { DEBUG_RESPONSES_COOKIE } from "@/lib/utils";
import { useDebugStore } from '@/stores/filterStore'
import { useFilterStore } from '@/stores/filterStore'
import { usePopGeoStore } from '@/stores/filterStore'
import { useServiceStore } from '@/stores/filterStore'
import { useSessionRoleStore } from '@/stores/filterStore'
import { toService } from '@/types/api'
import { buildFiltersPayload, type FiltersPayload } from '@/types/api'
import {
  IS_CLOUD_MODE,
  isCloudMode,
  setCloudModeRuntime,
} from '@/lib/cloud-engine/mode'
import { syncOpsCacheForSession } from '@/lib/cloud-engine/telemetry/sources'
import { cloudCacheIdentity } from '@/lib/cloud-engine/cache-identity'
import { subscribeCloudMetadataInvalidation } from '@/lib/cloud-engine/metadata-cache'
import { DEFAULT_POP_GEO, DEFAULT_POP_LOCATIONS } from '@/lib/popGeo'
import {
  productRoleFromBootstrap,
  productRoleIsAnalyst,
  type ProductRole,
} from '@/types/product-role'

export {
  useUrlServiceSync,
  useUrlServiceToStore,
  useServiceUrlWriteback,
  useServiceSwitchReset,
  useIsAnalyst,
  useMaskIps,
  useEnforceMaskedFilters,
  fetchWithTimeout,
  analystFetch,
  useAnalystHeartbeat,
  useAnalystLogout,
  type HeartbeatOptions,
} from './useAnalystAndServiceHooks'

/** Returns a debounced copy of value that only updates after delay ms of silence. */
export function useDebounce<T>(value: T, delay = 300): T {
  const [debounced, setDebounced] = useState<T>(value)
  useEffect(() => {
    const id = setTimeout(() => setDebounced(value), delay)
    return () => clearTimeout(id)
  }, [value, delay])
  return debounced
}

/**
 * Returns a memoised FiltersPayload built from the global filter store.
 */
export function useFilterPayload(includeEdgeOnly = false): FiltersPayload {
  const { filters, edgeOnly } = useFilterStore(
    useShallow(s => ({ filters: s.filters, edgeOnly: s.edgeOnly }))
  )
  return useMemo(() => {
    const payload = buildFiltersPayload(filters)
    if (includeEdgeOnly && edgeOnly) {
      payload['edge'] = { mode: 'include', values: ['true'] }
    }
    return payload
  }, [filters, edgeOnly, includeEdgeOnly])
}

/**
 * Same as `useFilterPayload`, but debounces the resulting payload so rapid
 * pill add/remove/toggleMode bursts collapse into a single React Query key
 * change.
 */
export function useDebouncedFilterPayload(includeEdgeOnly = false): FiltersPayload {
  return useDebounce(useFilterPayload(includeEdgeOnly), 250)
}

const subscribeNever = () => () => {}

export interface BootstrapCapabilities {
  edition: 'high_scale' | 'cloud'
  auth_mode: 'share_passcode_oauth' | 'passkey'
  alerts: boolean
  operational_logs: boolean
  postgres_metadata_storage: boolean
  ngwaf_workspaces: boolean
  sqlite_debug_profiler: boolean
  fos_multi_service_restore: boolean
  heartbeat_required: boolean
  invitable_roles: ProductRole[]
}

const HIGH_SCALE_CAPABILITIES: BootstrapCapabilities = {
  edition: 'high_scale',
  auth_mode: 'share_passcode_oauth',
  alerts: true,
  operational_logs: true,
  postgres_metadata_storage: true,
  ngwaf_workspaces: true,
  sqlite_debug_profiler: true,
  fos_multi_service_restore: true,
  heartbeat_required: true,
  invitable_roles: ['analyst', 'analyst_masked'],
}

const CLOUD_CAPABILITIES: BootstrapCapabilities = {
  edition: 'cloud',
  auth_mode: 'passkey',
  alerts: false,
  operational_logs: false,
  postgres_metadata_storage: false,
  ngwaf_workspaces: true,
  sqlite_debug_profiler: false,
  fos_multi_service_restore: false,
  heartbeat_required: false,
  invitable_roles: ['admin', 'analyst', 'analyst_masked'],
}

function applyBootstrapRuntimeMode(data: unknown): void {
  const payload = data as
    | { runtime_mode?: string; capabilities?: { edition?: string } }
    | undefined
  if (payload?.runtime_mode === 'cloud' || payload?.capabilities?.edition === 'cloud') {
    setCloudModeRuntime(true)
  }
}

/**
 * Returns false on the server and on the client's FIRST (hydration) render,
 * then true after mount.
 */
export function useMounted(): boolean {
  return useSyncExternalStore(
    subscribeNever,
    () => true,
    () => false,
  )
}

function subscribeQueryCache(
  queryClient: { getQueryCache?: () => { subscribe: (listener: () => void) => () => void } } | null | undefined,
  onChange: () => void,
): () => void {
  const cache = typeof queryClient?.getQueryCache === 'function' ? queryClient.getQueryCache() : null
  return cache ? cache.subscribe(onChange) : () => {}
}

/**
 * Subscribe to a derived slice of the React Query `['bootstrap']` cache entry
 * via `useSyncExternalStore` without triggering network fetches.
 */
export function useBootstrapCacheSelector<T>(
  selector: (data: Record<string, unknown> | undefined) => T,
  serverFallback: T,
): T {
  const queryClient = useContext(QueryClientContext)
  return useSyncExternalStore(
    (onChange) => subscribeQueryCache(queryClient, onChange),
    () => {
      const data = queryClient?.getQueryData?.<Record<string, unknown>>(queryKeys.bootstrap())
      applyBootstrapRuntimeMode(data)
      return selector(data)
    },
    () => {
      const data = queryClient?.getQueryData?.<Record<string, unknown>>(queryKeys.bootstrap())
      return data !== undefined ? selector(data) : serverFallback
    },
  )
}

export function useCapabilities(bootstrapDataOverride?: unknown): BootstrapCapabilities {
  const cachedCaps = useBootstrapCacheSelector(
    (data) => (data?.capabilities as Partial<BootstrapCapabilities> | undefined) ?? null,
    null,
  )
  const cachedCloud = useBootstrapCacheSelector(
    (data) =>
      data?.runtime_mode === 'cloud' ||
      (data?.capabilities as { edition?: string } | undefined)?.edition === 'cloud' ||
      isCloudMode(),
    IS_CLOUD_MODE,
  )
  const overrideRecord =
    bootstrapDataOverride && typeof bootstrapDataOverride === 'object'
      ? (bootstrapDataOverride as {
          runtime_mode?: string
          capabilities?: Partial<BootstrapCapabilities> | null
        })
      : undefined
  const rawCaps = overrideRecord?.capabilities ?? cachedCaps
  const cloud =
    overrideRecord?.runtime_mode === 'cloud' ||
    overrideRecord?.capabilities?.edition === 'cloud' ||
    cachedCloud ||
    isCloudMode()

  return useMemo(
    () => ({
      ...(cloud ? CLOUD_CAPABILITIES : HIGH_SCALE_CAPABILITIES),
      ...(rawCaps ?? {}),
    }),
    [cloud, rawCaps],
  )
}

export function useEffectiveServiceId(): string | null | undefined {
  const stored = useServiceStore(s => s.activeServiceId)
  const isInitialized = useServiceStore(s => s.isInitialized)
  const searchParams = useSearchParams()
  const queryClient = useQueryClient()

  if (isInitialized) return stored
  if (stored) return stored

  const urlServiceId = searchParams?.get('service')
  if (urlServiceId) return urlServiceId

  const bootstrap = queryClient.getQueryData(queryKeys.bootstrap()) as
    | { active_service_id?: string | null }
    | undefined
  return bootstrap?.active_service_id ?? stored
}

export function useIsDataReady(): boolean {
  const serviceId = useEffectiveServiceId()
  const bootstrapSettled = useBootstrapSettled()
  return bootstrapSettled && !!serviceId
}

export function useBootstrapResolved(): boolean {
  const queryClient = useQueryClient()
  return queryClient?.getQueryData?.(queryKeys.bootstrap()) !== undefined
}

export function useBootstrapPending(): boolean {
  const queryClient = useQueryClient()
  return useSyncExternalStore(
    (onChange) => subscribeQueryCache(queryClient, onChange),
    () => queryClient?.getQueryState?.(queryKeys.bootstrap())?.status === 'pending',
    () => false,
  )
}

export function useBootstrapSettled(): boolean {
  const queryClient = useQueryClient()
  return useSyncExternalStore(
    (onChange) => subscribeQueryCache(queryClient, onChange),
    () => {
      const data = queryClient?.getQueryData?.<Record<string, unknown>>(queryKeys.bootstrap())
      applyBootstrapRuntimeMode(data)
      return data !== undefined
    },
    () => queryClient?.getQueryData?.(queryKeys.bootstrap()) !== undefined,
  )
}

let _lastSyncedBootstrapData: unknown = null
let _lastReconciledBootstrapState: {
  data: unknown
  isStale: boolean
  activeServiceId: string | null
} | null = null

export { cloudCacheIdentity }

export function useBootstrapSyncEffects(
  query: { data: unknown; isStale?: boolean; dataUpdatedAt?: number },
  activeServiceId?: string | null,
) {
  const storeActiveServiceId = useServiceStore((state) => state.activeServiceId)
  const resolvedActiveServiceId =
    activeServiceId === undefined ? storeActiveServiceId : activeServiceId
  const isRealQueryResult = typeof query.dataUpdatedAt === 'number'
  const data = query.data as
    | {
        runtime_mode?: string
        user?: { id?: string | null; role?: string } | null
        services?: Parameters<typeof toService>[0][]
        active_service_id?: string | null
        pop_geo?: Parameters<ReturnType<typeof usePopGeoStore.getState>['setMap']>[0]
        pops?: Record<string, [number | null, number | null]>
        settings?: {
          is_remote_analyst?: boolean
          needs_login?: boolean
          mask_ips?: boolean
        }
        debug_state?: {
          query_debug_visibility?: string
          api_call_debug_visibility?: string
        }
      }
    | undefined

  useEffect(() => {
    if (!data || !isRealQueryResult) return
    if (
      _lastSyncedBootstrapData === data &&
      useServiceStore.getState().isInitialized !== false
    ) {
      return
    }
    _lastSyncedBootstrapData = data
    applyBootstrapRuntimeMode(data)
    if (IS_CLOUD_MODE || isCloudMode() || data.runtime_mode === 'cloud') {
      const needsLogin = Boolean(data.settings?.needs_login)
      const maskIps = Boolean(data.settings?.mask_ips)
      const userId = needsLogin ? null : (data.user?.id ?? null)
      const role = needsLogin ? null : (data.user?.role ?? null)
      const nextIdentity = cloudCacheIdentity(data)
      void import('@/lib/cloud-engine/dashboard/client')
        .then(async ({ setDashboardCacheIdentity }) => {
          if (_lastSyncedBootstrapData !== data) return
          await setDashboardCacheIdentity(nextIdentity)
        })
        .catch(() => {})
        .finally(() => {
          if (_lastSyncedBootstrapData !== data) return
          void syncOpsCacheForSession({ userId, role, maskIps, needsLogin })
        })
    }
    const { setServices, setInitialized } = useServiceStore.getState()
    setServices((data.services ?? []).map(toService))
    setInitialized(true)

    usePopGeoStore.getState().setMap({ ...DEFAULT_POP_GEO, ...(data.pop_geo ?? {}) })

    const locations: Record<string, [number, number]> = { ...DEFAULT_POP_LOCATIONS }
    const popsRaw = data.pops
    if (popsRaw) {
      for (const [code, [lat, lon]] of Object.entries(popsRaw)) {
        if (lat != null && lon != null) locations[code] = [lat, lon]
      }
    }
    usePopGeoStore.getState().setLocations(locations)

    const role = productRoleFromBootstrap(data)
    useSessionRoleStore.getState().setRole(role)

    const isAnalyst = productRoleIsAnalyst(role)
    const queryVis = data?.debug_state?.query_debug_visibility ?? 'disabled'
    const apiVis = data?.debug_state?.api_call_debug_visibility ?? 'disabled'

    const queryDebugEnabled = isAnalyst
      ? (queryVis === 'analysts' || queryVis === 'both')
      : (queryVis === 'admins' || queryVis === 'both')

    const apiCallsDebugEnabled = isAnalyst
      ? (apiVis === 'analysts' || apiVis === 'both')
      : (apiVis === 'admins' || apiVis === 'both')

    const debugStore = useDebugStore.getState()
    if (debugStore.enabled !== queryDebugEnabled || debugStore.apiCallsEnabled !== apiCallsDebugEnabled) {
      useDebugStore.setState({ enabled: queryDebugEnabled, apiCallsEnabled: apiCallsDebugEnabled })
      const shouldAttach = queryDebugEnabled || apiCallsDebugEnabled
      document.cookie = `${DEBUG_RESPONSES_COOKIE}=${shouldAttach ? '1' : '0'}; path=/; max-age=31536000; samesite=lax`
    }
  }, [data, isRealQueryResult])

  const bootstrapIsStale = Boolean(query.isStale)

  useEffect(() => {
    if (!data || !isRealQueryResult) return
    if (
      _lastReconciledBootstrapState &&
      _lastReconciledBootstrapState.data === data &&
      _lastReconciledBootstrapState.isStale === bootstrapIsStale &&
      _lastReconciledBootstrapState.activeServiceId === resolvedActiveServiceId &&
      useServiceStore.getState().isInitialized !== false
    ) {
      return
    }
    _lastReconciledBootstrapState = {
      data,
      isStale: bootstrapIsStale,
      activeServiceId: resolvedActiveServiceId,
    }
    const services = (data.services ?? []).map(toService)
    const currentServiceExists = services.some(s => s.id === resolvedActiveServiceId)

    if (!resolvedActiveServiceId && services.length > 0) {
      const defaultId = data.active_service_id && services.some(s => s.id === data.active_service_id)
        ? data.active_service_id
        : services[0]?.id
      if (defaultId) useServiceStore.getState().setActiveServiceId(defaultId)
    } else if (resolvedActiveServiceId && !currentServiceExists) {
      if (bootstrapIsStale) return
      const defaultId = services.length > 0 ? (
        (data.active_service_id && services.some(s => s.id === data.active_service_id))
          ? data.active_service_id
          : services[0]?.id
      ) : null
      if (resolvedActiveServiceId !== defaultId) useServiceStore.getState().setActiveServiceId(defaultId)
    }
  }, [data, bootstrapIsStale, resolvedActiveServiceId, isRealQueryResult])
}

function syncBootstrapServiceStore(data: {
  services?: Parameters<typeof toService>[0][]
  active_service_id?: string | null
} | null | undefined): void {
  if (!data) return
  const store = useServiceStore.getState()
  if (store.isInitialized) return
  const services = (data.services ?? []).map(toService).filter((s) => Boolean(s.id))
  store.setServices(services)
  store.setInitialized(true)

  const currentId = store.activeServiceId
  const urlServiceId =
    typeof window !== 'undefined' ? new URLSearchParams(window.location.search).get('service') : null
  const defaultId =
    services.length > 0
      ? urlServiceId && services.some((s) => s.id === urlServiceId)
        ? urlServiceId
        : data.active_service_id && services.some((s) => s.id === data.active_service_id)
          ? data.active_service_id
          : (services[0]?.id ?? null)
      : null
  if ((!currentId && defaultId) || (currentId && !services.some((s) => s.id === currentId))) {
    store.setActiveServiceId(defaultId)
  }
}

const _cloudInvalidationSubscribers = new WeakSet<ReturnType<typeof useQueryClient>>()
let _bootstrapGeneration = 0
let _acceptedBootstrapGeneration = 0

function useBootstrapQuery() {
  const queryClient = useQueryClient()
  useEffect(() => {
    if (_cloudInvalidationSubscribers.has(queryClient)) return
    _cloudInvalidationSubscribers.add(queryClient)
    const unsubscribe = subscribeCloudMetadataInvalidation(() => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.bootstrap() }, { cancelRefetch: false })
      void queryClient.invalidateQueries({ queryKey: queryKeys.services() })
      void queryClient.invalidateQueries({ queryKey: queryKeys.logFieldsCatalog() })
      void queryClient.invalidateQueries({ queryKey: queryKeys.rumStatusAll() })
      void queryClient.invalidateQueries({ queryKey: queryKeys.scoringStatusAll() })
    })
    return () => {
      unsubscribe()
      _cloudInvalidationSubscribers.delete(queryClient)
    }
  }, [queryClient])

  return useQuery({
    queryKey: queryKeys.bootstrap(),
    queryFn: async ({ signal }) => {
      const generation = ++_bootstrapGeneration
      const data = await unwrapClient(client.GET('/api/bootstrap', { signal }))
      signal.throwIfAborted()
      if (generation < _acceptedBootstrapGeneration) {
        throw new DOMException('The operation was aborted.', 'AbortError')
      }
      _acceptedBootstrapGeneration = generation
      applyBootstrapRuntimeMode(data)
      useSessionRoleStore.getState().setRole(productRoleFromBootstrap(data))
      syncBootstrapServiceStore(data)
      seedBootstrapDependentCaches(queryClient, data)
      return data
    },
    staleTime: 5 * 60 * 1000,
    gcTime: 30 * 60 * 1000,
    retry: (failureCount: number, error: unknown) => {
      if (error instanceof DOMException && error.name === 'AbortError') return false
      const err = error as { status?: number; response?: { status?: number } } | null
      const status = err?.status ?? err?.response?.status
      if (status !== undefined && status >= 400 && status < 500) return false
      return failureCount < 1
    },
    refetchInterval: query => {
      if (query.state.status === 'error') return 5000 + Math.floor(Math.random() * 2000)
      const settings = (query.state.data as { settings?: { initializing?: boolean } } | undefined)?.settings
      return settings?.initializing === true ? 2000 : false
    },
  })
}

export function useBootstrap() {
  const query = useBootstrapQuery()
  const activeServiceId = useServiceStore(state => state.activeServiceId)
  useBootstrapSyncEffects(query, activeServiceId)

  return query
}

/**
 * Returns the log fields catalog, optionally scoped to a service ID to include custom fields.
 */
export function useLogFieldsCatalog(serviceId?: string) {
  const effectiveSid = useEffectiveServiceId()
  const sid = serviceId ?? effectiveSid ?? undefined
  const bootstrapPending = useBootstrapPending()

  return useQuery({
    queryKey: queryKeys.logFieldsCatalog(sid),
    queryFn: async ({ signal }) => {
      return await unwrapClient(
        client.GET('/api/log-fields/catalog', {
          signal,
          params: { query: { service_id: sid } },
        }),
      )
    },
    staleTime: Infinity,
    enabled: !bootstrapPending,
  })
}

/**
 * Returns a function that maps a log field id to its human-readable label.
 */
export function useFieldLabel(): (colId: string) => string {
  const { data } = useLogFieldsCatalog()
  return useCallback(
    (colId: string) => data?.fields?.find((f) => f.id === colId)?.label ?? colId,
    [data],
  )
}

interface UseFieldValuesOptions {
  field: string
  search: string
  limit?: number
  enabled?: boolean
}

export function useFieldValues({ field, search, limit = 50, enabled = true }: UseFieldValuesOptions) {
  const queryClient = useQueryClient()
  const activeServiceId = useServiceStore(s => s.activeServiceId)
  const { startTime, endTime } = useFilterStore(
    useShallow(s => ({ startTime: s.startTime, endTime: s.endTime }))
  )
  const filterPayload = useDebouncedFilterPayload(true)
  const queryKey = useMemo(
    () => queryKeys.filtered('dashboard', 'field_values', activeServiceId, startTime, endTime, filterPayload, field, search, limit),
    [activeServiceId, startTime, endTime, filterPayload, field, search, limit],
  )

  useEffect(() => {
    if (!enabled) void queryClient.cancelQueries({ queryKey, exact: true })
  }, [enabled, queryClient, queryKey])

  return useQuery({
    queryKey,
    queryFn: async ({ signal }) => {
      return await unwrapClient(
        client.POST('/api/dashboard/field-values', {
          signal,
          body: {
            start_time: startTime,
            end_time: endTime,
            filters: filterPayload,
            field,
            search,
            limit,
          },
        }),
      )
    },
    enabled: !!activeServiceId && enabled,
  })
}

/**
 * Single source of truth for "is this log field / field-group actually enabled
 * for the active (or specified) service?" — derived from `bootstrap.services`
 * first so per-service switches/inspections stay cached with zero extra fetches,
 * falling back to `bootstrap.active_log_field_ids`.
 */
export function useActiveLogFields(serviceIdOverride?: string | null) {
  const { data: bootstrap } = useBootstrapQuery()
  const activeServiceId = useEffectiveServiceId()
  const effectiveSid = serviceIdOverride ?? activeServiceId ?? bootstrap?.active_service_id ?? null
  const { data: catalog } = useLogFieldsCatalog(effectiveSid ?? undefined)

  return useMemo(() => {
    const matchedSvc = effectiveSid
      ? bootstrap?.services?.find((s) => s.service_id === effectiveSid)
      : undefined
    const svcIds = (matchedSvc as { active_log_field_ids?: unknown } | undefined)?.active_log_field_ids
    const topLevelIds =
      !effectiveSid || effectiveSid === bootstrap?.active_service_id
        ? (bootstrap as { active_log_field_ids?: unknown } | undefined)?.active_log_field_ids
        : undefined
    const rawIds = Array.isArray(svcIds) ? svcIds : topLevelIds
    const ready = Array.isArray(rawIds)
    const activeIds = new Set<string>(ready ? (rawIds as string[]) : [])

    const isFieldActive = (id: string): boolean => !ready || activeIds.has(id)

    const groups = (catalog?.groups ?? []) as Array<{ id: string; fields: string[] }>
    const isGroupActive = (groupId: string): boolean => {
      if (!ready) return true
      const grp = groups.find((g) => g?.id === groupId)
      return grp ? grp.fields.some((f) => activeIds.has(f)) : false
    }

    return { ready, isFieldActive, isGroupActive }
  }, [bootstrap, catalog, effectiveSid])
}

/**
 * Whether the active (or specified) service is configured with `edge_only: true`,
 * meaning shield POPs do not emit request logs and edge→shield features should hide.
 */
export function useIsServiceEdgeOnly(serviceIdOverride?: string | null): boolean {
  const effectiveSid = useEffectiveServiceId()
  return useBootstrapCacheSelector(
    (data) => {
      const targetSid =
        serviceIdOverride ?? effectiveSid ?? (data?.active_service_id as string | null | undefined)
      const services = Array.isArray(data?.services)
        ? (data.services as Array<{ service_id?: unknown; edge_only?: unknown }>)
        : []
      const matched = targetSid ? services.find((s) => s?.service_id === targetSid) : services[0]
      return matched?.edge_only === true
    },
    false,
  )
}
