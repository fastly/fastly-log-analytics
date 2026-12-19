/**
 * @vitest-environment jsdom
 *
 * Consolidated hook tests:
 * - useBootstrap, useLogFieldsCatalog, useActiveLogFields
 * - useIsAnalyst, useMaskIps, useEnforceMaskedFilters, useIsDataReady, useAnalystHeartbeat
 * - useReportConfig, useInsightsDefaults, useAnalyticsReportQuery, useCardVisibility
 * - useSyncStatus, useLastSync, useHeaderBadgeStream
 * - useShareStatusBanner
 * - useHighScaleRequestFacts
 */
import React from 'react'
import { renderToString } from 'react-dom/server'
import { renderHook, waitFor, act } from '@testing-library/react'
import { hashKey, QueryClient } from '@tanstack/react-query'
import {
  createTestQueryClient,
  makeNeverClosingStreamResponse,
  makeQueryWrapper,
  makeStreamResponse,
  postOk,
} from '../helpers/page-smoke'
import { http, HttpResponse } from 'msw/http'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { server } from '@/__tests__/helpers/msw/handlers'
import { queryKeys, client } from "@/lib/api";
import { isCloudMode, setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { __resetForTests } from '@/lib/utils'
import {
  useActiveLogFields,
  useAnalystHeartbeat,
  useBootstrap,
  useCapabilities,
  useEnforceMaskedFilters,
  useIsAnalyst,
  useIsDataReady,
  useLogFieldsCatalog,
  useMaskIps,
  useUrlServiceSync,
} from '@/hooks/useBootstrap'
import {
  useAnalyticsReportQuery,
  useCardVisibility,
  useDashboardCards,
  useFilterPayload,
  useFilterUrlWriteback,
  useInsightsDefaults,
  useReportConfig,
  useServiceQuery,
  useTimeRange,
} from '@/hooks/useDashboardCards'
import {
  adminStreamHooks,
  EventStreamHttpError,
  runEventStream,
  useAdminEventStream,
  useEventStream,
  useHeaderBadgeStream,
  useLastSync,
  useServiceStream,
  useSSE,
  useSyncStatus,
  type EventStreamRequest,
} from '@/hooks/useSSE'
import { useShareStatusBanner } from '@/components/AppLayout'
import { useHighScaleRequestFacts } from '@/app/high-scale/request-facts/_sections/HighScaleRequestFactsClient'
import { useFilterStore } from '@/stores/filterStore'
import type { FiltersPayload } from '@/types/api'

const push = vi.fn()
const replace = vi.fn()
let currentPathname = '/dashboard'
let mockSearchParams = new URLSearchParams()
vi.mock('next/navigation', () => ({
  useRouter: () => ({ push, replace }),
  usePathname: () => currentPathname,
  useSearchParams: () => mockSearchParams,
}))

let mockUrlService: string | null = null
const mockSetUrlService = vi.fn((v: string | null) => {
  mockUrlService = v
})
vi.mock('nuqs', async (importOriginal) => ({
  ...(await importOriginal<typeof import('nuqs')>()),
  useQueryState: () => [mockUrlService, mockSetUrlService],
}))

let mockHydrated = true
let finishHydrationCb: (() => void) | null = null

const { mockSetServices, mockSetInitialized, mockSetActiveServiceId, mockServiceState } = vi.hoisted(() => {
  const mockSetServices = vi.fn()
  const mockSetInitialized = vi.fn()
  const mockSetActiveServiceId = vi.fn()
  const mockServiceState = {
    activeServiceId: null as string | null,
    services: [] as Array<{ id: string; name: string }>,
    isInitialized: false,
    setActiveServiceId: mockSetActiveServiceId,
    setServices: mockSetServices,
    setInitialized: mockSetInitialized,
  }
  return { mockSetServices, mockSetInitialized, mockSetActiveServiceId, mockServiceState }
})

vi.mock('@/stores/filterStore', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/stores/filterStore')>()
  const useServiceStore = Object.assign(
    vi.fn((selector?: (s: typeof mockServiceState) => unknown) =>
      selector ? selector(mockServiceState) : mockServiceState,
    ),
    {
      getState: () => mockServiceState,
      setState: (patch: Partial<typeof mockServiceState>) => Object.assign(mockServiceState, patch),
      persist: {
        hasHydrated: () => mockHydrated,
        onFinishHydration: (cb: () => void) => {
          finishHydrationCb = cb
          return () => { finishHydrationCb = null }
        },
        rehydrate: () => {},
        clearStorage: () => {},
      },
    },
  )
  return { ...actual, useServiceStore, __state: mockServiceState }
})

let mockUseBootstrap = false
let mockUseBootstrapSettled = false
let bootstrapSettled = true
const useBootstrapMock = vi.fn()
const useLogFieldsCatalogMock = vi.fn()

vi.mock('@/hooks/useBootstrap', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useBootstrap')>()
  return {
    ...actual,
    useBootstrap: (...args: Parameters<typeof actual.useBootstrap>) =>
      // eslint-disable-next-line react-hooks/rules-of-hooks
      mockUseBootstrap ? useBootstrapMock(...args) : actual.useBootstrap(...args),
    useLogFieldsCatalog: (...args: Parameters<typeof actual.useLogFieldsCatalog>) =>
      // eslint-disable-next-line react-hooks/rules-of-hooks
      mockUseBootstrap ? useLogFieldsCatalogMock(...args) : actual.useLogFieldsCatalog(...args),
    useBootstrapSettled: (...args: Parameters<typeof actual.useBootstrapSettled>) =>
      mockUseBootstrapSettled ? bootstrapSettled : actual.useBootstrapSettled(...args),
  }
})

const API_BASE = 'http://127.0.0.1:8000'

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

function wrapper() {
  return makeQueryWrapper(createTestQueryClient({ queries: { gcTime: 0 } }))
}

function catalogWrapper(catalogSeed?: unknown, bootstrapSeed?: unknown) {
  const qc = createTestQueryClient({ queries: { gcTime: Infinity, staleTime: 0 } })
  if (catalogSeed !== undefined) qc.setQueryData(queryKeys.logFieldsCatalog('svc-1'), catalogSeed)
  if (bootstrapSeed !== undefined) qc.setQueryData(queryKeys.bootstrap(), bootstrapSeed)
  return makeQueryWrapper(qc)
}

describe('useBootstrap (MSW)', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockServiceState.activeServiceId = null
    mockServiceState.services = []
    mockServiceState.isInitialized = false
    setCloudModeRuntime(false)
  })

  it('falls back to latest bootstrap active_service_id in stampClientContextHeaders and clears on empty/needs_login bootstrap', async () => {
    const { getLatestBootstrapActiveServiceId } = await import('@/lib/cloud-engine/bootstrap-scope')
    expect(typeof getLatestBootstrapActiveServiceId).toBe('function')

    mockServiceState.activeServiceId = null
    let seenServiceHeader: string | null = null
    let needsLoginResponse = false
    const events: Array<Record<string, unknown>> = []
    const listener = (event: Event) => events.push((event as CustomEvent).detail)
    window.addEventListener('fla:cloud-query', listener)
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        needsLoginResponse
          ? HttpResponse.json({
              runtime_mode: 'high_scale',
              active_service_id: null,
              services: [],
              settings: { needs_login: true },
            })
          : HttpResponse.json({
              runtime_mode: 'high_scale',
              active_service_id: 'svc-boot-123',
              services: [{ service_id: 'svc-boot-123', name: 'Demo' }],
            }),
      ),
      http.get(`${API_BASE}/api/sync-status`, ({ request }) => {
        seenServiceHeader = request.headers.get('x-service-id')
        return HttpResponse.json({ synced: true })
      }),
    )

    try {
      const qc = createTestQueryClient({ queries: { gcTime: Infinity } })
      renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(qc) })
      await waitFor(() => expect(getLatestBootstrapActiveServiceId()).toBe('svc-boot-123'))

      setCloudModeRuntime(true)
      mockServiceState.activeServiceId = null
      await client.GET('/api/sync-status')
      expect(seenServiceHeader).toBe('svc-boot-123')
      expect(
        events.some(
          (e) =>
            e.section === 'api./api/sync-status' &&
            e.serviceId === 'svc-boot-123',
        ),
      ).toBe(true)

      setCloudModeRuntime(false)
      needsLoginResponse = true
      await qc.invalidateQueries({ queryKey: queryKeys.bootstrap() })
      await waitFor(() => expect(getLatestBootstrapActiveServiceId()).toBeNull())
    } finally {
      setCloudModeRuntime(false)
      window.removeEventListener('fla:cloud-query', listener)
    }
  })

  it('calls setServices with mapped shape, sets active_service_id, and marks initialized', async () => {
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({
          services: [
            { service_id: 'svc-1', name: 'My CDN' },
            { service_id: 'svc-2', name: 'Staging' },
          ],
          active_service_id: 'svc-1',
        }),
      ),
    )
    renderHook(() => useBootstrap(), { wrapper: wrapper() })

    await waitFor(() => expect(mockSetServices).toHaveBeenCalled())
    const [mapped] = mockSetServices.mock.calls[0]
    expect(mapped).toEqual([
      { id: 'svc-1', name: 'My CDN', cmcdEnabled: undefined, rum_enabled: undefined },
      { id: 'svc-2', name: 'Staging', cmcdEnabled: undefined, rum_enabled: undefined },
    ])
    expect(mapped[1].service_id).toBeUndefined()
    expect(mockSetActiveServiceId).toHaveBeenCalledWith('svc-1')
    expect(mockSetInitialized).toHaveBeenCalledWith(true)
  })

  it('syncs activeServiceId and services synchronously before bootstrap success is observable', async () => {
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({
          runtime_mode: 'high_scale',
          services: [{ service_id: 'svc-1', name: 'My CDN' }],
          active_service_id: 'svc-1',
        }),
      ),
    )
    const queryClient = createTestQueryClient({ queries: { gcTime: 0 } })
    let serviceCallsAtSuccess = -1
    const unsubscribe = queryClient.getQueryCache().subscribe((event) => {
      if (event.query.queryKey[0] === 'bootstrap' && event.query.state.status === 'success') {
        serviceCallsAtSuccess = mockSetActiveServiceId.mock.calls.length
      }
    })
    try {
      const { result } = renderHook(() => useBootstrap(), {
        wrapper: makeQueryWrapper(queryClient),
      })
      await waitFor(() => expect(result.current.isSuccess).toBe(true))
      expect(serviceCallsAtSuccess).toBeGreaterThan(0)
      expect(mockSetActiveServiceId).toHaveBeenCalledWith('svc-1')
    } finally {
      unsubscribe()
    }
  })

  it('sets Cloud runtime mode before bootstrap success is observable', async () => {
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({
          runtime_mode: 'cloud',
          services: [{ service_id: 'svc-1', name: 'My CDN' }],
          active_service_id: 'svc-1',
        }),
      ),
    )
    const queryClient = createTestQueryClient({ queries: { gcTime: 0 } })
    let modeAtBootstrapSuccess: boolean | undefined
    const unsubscribe = queryClient.getQueryCache().subscribe((event) => {
      if (event.query.state.status === 'success') {
        modeAtBootstrapSuccess = isCloudMode()
      }
    })

    try {
      const { result } = renderHook(() => useBootstrap(), {
        wrapper: makeQueryWrapper(queryClient),
      })
      await waitFor(() => expect(result.current.isSuccess).toBe(true))
      expect(modeAtBootstrapSuccess).toBe(true)
      expect(isCloudMode()).toBe(true)
    } finally {
      unsubscribe()
      setCloudModeRuntime(false)
    }
  })

  it('hydrates Cloud dashboardCacheIdentity before syncOpsCacheForSession so activeOpsUser stays populated', async () => {
    const { activeOpsUser, clearOpsCaches } = await import('@/lib/cloud-engine/telemetry/sources')
    const { clearDashboardData } = await import('@/lib/cloud-engine/dashboard/client')
    const { dashboardCacheIdentity } = await import('@/lib/cloud-engine/dashboard/sources')
    await clearDashboardData()
    await clearOpsCaches()

    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({
          runtime_mode: 'cloud',
          user: { id: 'alice', role: 'admin' },
          settings: { needs_login: false, is_remote_analyst: false },
          services: [{ service_id: 'svc-1', name: 'My CDN' }],
          active_service_id: 'svc-1',
        }),
      ),
    )

    try {
      const { result } = renderHook(() => useBootstrap(), { wrapper: wrapper() })
      await waitFor(() => expect(result.current.isSuccess).toBe(true))
      await waitFor(() => expect(dashboardCacheIdentity()).toBe('alice:admin'))
      await new Promise((r) => setTimeout(r, 30))
      expect(activeOpsUser()).toBe('alice')
    } finally {
      await clearDashboardData()
      await clearOpsCaches()
      setCloudModeRuntime(false)
    }
  })

  it('handles empty services array gracefully and surfaces 500 fetch errors', async () => {
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({ services: [], active_service_id: null }),
      ),
    )
    const { unmount } = renderHook(() => useBootstrap(), { wrapper: wrapper() })
    await waitFor(() => expect(mockSetServices).toHaveBeenCalledWith([]))
    await waitFor(() => expect(mockSetInitialized).toHaveBeenCalledWith(true))
    unmount()

    vi.clearAllMocks()
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({ detail: 'boom' }, { status: 500 }),
      ),
    )
    const { result } = renderHook(() => useBootstrap(), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.isError).toBe(true), { timeout: 3000 })
    expect(mockSetServices).not.toHaveBeenCalled()
    expect(mockSetInitialized).not.toHaveBeenCalled()
  })

  it('reconcile: does NOT revert a selected service from a STALE snapshot, but reverts on a FRESH snapshot', async () => {
    mockServiceState.activeServiceId = 'svc-new'
    const qc = createTestQueryClient({ queries: { gcTime: 0 } })
    qc.setQueryData(
      ['bootstrap'],
      { services: [{ service_id: 'svc-old', name: 'Old' }], active_service_id: 'svc-old' },
      { updatedAt: Date.now() - 10 * 60 * 1000 },
    )
    server.use(http.get(`${API_BASE}/api/bootstrap`, () => new Promise(() => {})))
    const { unmount } = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(mockSetServices).toHaveBeenCalled())
    await new Promise((r) => setTimeout(r, 30))
    expect(mockSetActiveServiceId).not.toHaveBeenCalled()
    unmount()

    mockServiceState.activeServiceId = 'svc-dead'
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () =>
        HttpResponse.json({
          services: [{ service_id: 'svc-real', name: 'Real' }],
          active_service_id: 'svc-real',
        }),
      ),
    )
    renderHook(() => useBootstrap(), { wrapper: wrapper() })
    await waitFor(() => expect(mockSetActiveServiceId).toHaveBeenCalledWith('svc-real'))
  })

  it('recovers automatically after a 503 deploy and stops polling once succeeded', async () => {
    let failing = true
    let calls = 0
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () => {
        calls += 1
        if (failing) return new HttpResponse(null, { status: 503 })
        return HttpResponse.json({
          services: [{ service_id: 'svc-1', name: 'My CDN' }],
          active_service_id: 'svc-1',
        })
      }),
    )

    const { result } = renderHook(() => useBootstrap(), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.isError).toBe(true), { timeout: 10000 })
    failing = false
    await waitFor(() => expect(result.current.isSuccess).toBe(true), { timeout: 15000 })
    expect(mockSetServices).toHaveBeenCalled()

    const afterSuccess = calls
    await new Promise((r) => setTimeout(r, 100))
    expect(calls).toBe(afterSuccess)
  }, 30000)
})

const CATALOG = {
  groups: [
    { id: 'L', label: 'Origin Metrics', fields: ['ottfb', 'ottlb', 'oip', 'prid'] },
    { id: 'D', label: 'Geolocation', fields: ['country', 'city', 'region'] },
  ],
}

describe('useLogFieldsCatalog & useActiveLogFields', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockServiceState.activeServiceId = 'svc-1'
  })

  it('useLogFieldsCatalog threads service_id, returns catalog payload, and surfaces 500 errors', async () => {
    let observedSid: string | null = null
    server.use(
      http.get(`${API_BASE}/api/log-fields/catalog`, ({ request }) => {
        observedSid = new URL(request.url).searchParams.get('service_id')
        return HttpResponse.json({
          fields: [{ id: 'status', label: 'HTTP Status' }],
          custom_fields: [{ name: 'x-edge-ts', sql_type: 'VARCHAR' }],
          groups: [],
          presets: { default: { columns: ['status'] } },
        })
      }),
    )
    const { result, unmount } = renderHook(() => useLogFieldsCatalog(), { wrapper: catalogWrapper() })
    await waitFor(() => expect(result.current.data).toBeDefined())
    expect(observedSid).toBe('svc-1')
    expect(result.current.data?.fields).toEqual([{ id: 'status', label: 'HTTP Status' }])
    expect((result.current.data as { custom_fields?: unknown } | undefined)?.custom_fields).toEqual([
      { name: 'x-edge-ts', sql_type: 'VARCHAR' },
    ])
    unmount()

    server.use(http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json({ error: 'oops' }, { status: 500 })))
    const { result: errRes } = renderHook(() => useLogFieldsCatalog(), { wrapper: catalogWrapper() })
    await waitFor(() => expect(errRes.current.isError).toBe(true))
  })

  it('useActiveLogFields handles pending/empty/populated active_log_field_ids, groups, and missing catalog', () => {
    server.use(http.get(`${API_BASE}/api/bootstrap`, () => new Promise(() => {})))
    const { result: pending } = renderHook(() => useActiveLogFields(), { wrapper: catalogWrapper(CATALOG) })
    expect(pending.current.ready).toBe(false)
    expect(pending.current.isFieldActive('ottfb')).toBe(true)
    expect(pending.current.isGroupActive('L')).toBe(true)

    const { result: empty } = renderHook(() => useActiveLogFields(), {
      wrapper: catalogWrapper(CATALOG, { services: [], active_service_id: 'svc-1', active_log_field_ids: [] }),
    })
    expect(empty.current.ready).toBe(true)
    expect(empty.current.isFieldActive('ottfb')).toBe(false)

    const { result: populated } = renderHook(() => useActiveLogFields(), {
      wrapper: catalogWrapper(CATALOG, { services: [], active_service_id: 'svc-1', active_log_field_ids: ['ottfb', 'country'] }),
    })
    expect(populated.current.ready).toBe(true)
    expect(populated.current.isFieldActive('ottfb')).toBe(true)
    expect(populated.current.isFieldActive('ja3')).toBe(false)
    expect(populated.current.isGroupActive('D')).toBe(true)
    expect(populated.current.isGroupActive('ZZ')).toBe(false)

    server.use(http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json({ error: 'missing' }, { status: 500 })))
    const { result: noCat } = renderHook(() => useActiveLogFields(), {
      wrapper: catalogWrapper(undefined, { services: [], active_service_id: 'svc-1', active_log_field_ids: ['ottfb'] }),
    })
    expect(noCat.current.isFieldActive('ottfb')).toBe(true)
    expect(noCat.current.isGroupActive('L')).toBe(false)
  })

  it('resolves per-service active_log_field_ids from bootstrap.services with zero extra fetches and invalidates status caches', async () => {
    let bootstrapCalls = 0
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, () => {
        bootstrapCalls += 1
        return HttpResponse.json({
          services: [
            { service_id: 'svc-1', name: 'Primary', active_log_field_ids: ['elapsed', 'status'] },
            { service_id: 'svc-2', name: 'Secondary', active_log_field_ids: ['edge', 'cache'] },
          ],
          active_service_id: 'svc-1',
          active_log_field_ids: ['elapsed', 'status'],
        })
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () =>
        HttpResponse.json({ fields: [], groups: [] }),
      ),
    )

    const qc = createTestQueryClient({ queries: { gcTime: 60_000 } })
    const wrapperWithQc = makeQueryWrapper(qc)
    const { result: svc1Result } = renderHook(() => useActiveLogFields('svc-1'), { wrapper: wrapperWithQc })
    await waitFor(() => expect(svc1Result.current.ready).toBe(true))
    expect(svc1Result.current.isFieldActive('elapsed')).toBe(true)
    expect(svc1Result.current.isFieldActive('edge')).toBe(false)

    const { result: svc2Result } = renderHook(() => useActiveLogFields('svc-2'), { wrapper: wrapperWithQc })
    await waitFor(() => expect(svc2Result.current.ready).toBe(true))
    expect(svc2Result.current.isFieldActive('edge')).toBe(true)
    expect(svc2Result.current.isFieldActive('elapsed')).toBe(false)
    expect(bootstrapCalls).toBe(1)

    const { invalidateCloudConfigMetadata } = await import('@/lib/cloud-engine/metadata-cache')
    const invSpy = vi.spyOn(qc, 'invalidateQueries')
    act(() => {
      invalidateCloudConfigMetadata()
    })
    expect(invSpy).toHaveBeenCalledWith({ queryKey: ['rum-status'] })
    expect(invSpy).toHaveBeenCalledWith({ queryKey: ['scoring-status'] })
    invSpy.mockRestore()
  })
})

function settingsWrapper(opts: {
  role?: string | null
  isRemoteAnalyst?: boolean
  maskIps?: boolean
  bootstrapExtra?: Record<string, unknown>
} = {}) {
  const qc = createTestQueryClient()
  const settings: Record<string, unknown> = {}
  if (opts.isRemoteAnalyst !== undefined) settings.is_remote_analyst = opts.isRemoteAnalyst
  if (opts.maskIps !== undefined) settings.mask_ips = opts.maskIps
  const role = opts.role === undefined ? 'admin' : opts.role
  const user = role === null ? undefined : { role }
  if (role !== undefined || Object.keys(settings).length > 0 || opts.isRemoteAnalyst !== undefined || opts.bootstrapExtra) {
    qc.setQueryData(queryKeys.bootstrap(), { settings, user, ...opts.bootstrapExtra })
  }
  return makeQueryWrapper(qc)
}

describe('useIsAnalyst, useMaskIps, useEnforceMaskedFilters & useIsDataReady', () => {
  beforeEach(() => {
    mockServiceState.activeServiceId = null
    mockServiceState.services = []
    mockServiceState.isInitialized = false
    mockSearchParams = new URLSearchParams()
    setCloudModeRuntime(false)
    useFilterStore.getState().clearFilters()
  })

  it.each([
    ['missing role fails closed', 'svc-1', [{ id: 'svc-1', name: 'Test' }], null, undefined, true],
    ['admin role', 'svc-1', [{ id: 'svc-1', name: 'Test' }], 'admin', undefined, false],
    ['ordinary analyst', 'svc-1', [{ id: 'svc-1', name: 'Test' }], 'analyst', undefined, true],
    ['masked analyst', 'svc-1', [{ id: 'svc-1', name: 'Test' }], 'analyst_masked', undefined, true],
    ['legacy analyst flag', 'svc-missing', [{ id: 'svc-1', name: 'Test' }], null, true, true],
  ])('useIsAnalyst (%s) → %s', (_label, activeId, services, role, isRemoteAnalyst, expected) => {
    mockServiceState.activeServiceId = activeId
    mockServiceState.services = services
    const { result } = renderHook(() => useIsAnalyst(), {
      wrapper: settingsWrapper({ role, isRemoteAnalyst }),
    })
    expect(result.current).toBe(expected)
  })

  it('useMaskIps and useEnforceMaskedFilters strip IP filters only for analyst_masked', async () => {
    expect(renderHook(() => useMaskIps(), { wrapper: settingsWrapper({ role: 'analyst_masked' }) }).result.current).toBe(true)
    expect(renderHook(() => useMaskIps(), { wrapper: settingsWrapper({ role: 'analyst' }) }).result.current).toBe(false)
    expect(renderHook(() => useMaskIps(), { wrapper: settingsWrapper({ role: 'admin' }) }).result.current).toBe(false)
    expect(renderHook(() => useMaskIps(), { wrapper: settingsWrapper({ role: null }) }).result.current).toBe(true)

    useFilterStore.getState().addFilter('ip', '203.0.113.5', 'include')
    useFilterStore.getState().addFilter('country', 'US', 'include')
    renderHook(() => useEnforceMaskedFilters(), { wrapper: settingsWrapper({ role: 'analyst' }) })
    await new Promise((r) => setTimeout(r, 0))
    expect(useFilterStore.getState().filters.map((f) => f.column)).toContain('ip')

    renderHook(() => useEnforceMaskedFilters(), { wrapper: settingsWrapper({ role: 'analyst_masked' }) })
    await waitFor(() => {
      const cols = useFilterStore.getState().filters.map((f) => f.column)
      expect(cols).not.toContain('ip')
      expect(cols).toContain('country')
    })
  })

  it('useIsDataReady waits for bootstrap after resolving a store service', async () => {
    mockServiceState.activeServiceId = 'svc-from-store'
    const qc = createTestQueryClient()
    const { result } = renderHook(() => useIsDataReady(), {
      wrapper: makeQueryWrapper(qc),
    })

    expect(result.current).toBe(false)
    act(() => qc.setQueryData(queryKeys.bootstrap(), { services: [] }))
    await waitFor(() => expect(result.current).toBe(true))
  })

  it('useIsDataReady waits for bootstrap after resolving a URL service', async () => {
    mockSearchParams = new URLSearchParams('service=svc-from-url')
    const qc = createTestQueryClient()
    const { result } = renderHook(() => useIsDataReady(), {
      wrapper: makeQueryWrapper(qc),
    })

    expect(result.current).toBe(false)
    act(() => qc.setQueryData(queryKeys.bootstrap(), { services: [] }))
    await waitFor(() => expect(result.current).toBe(true))
  })

  it('useIsDataReady falls back to bootstrap.active_service_id after bootstrap resolves', () => {
    expect(renderHook(() => useIsDataReady(), { wrapper: settingsWrapper() }).result.current).toBe(false)
    expect(
      renderHook(() => useIsDataReady(), {
        wrapper: settingsWrapper({ bootstrapExtra: { active_service_id: 'svc-from-bootstrap' } }),
      }).result.current,
    ).toBe(true)
  })

  it.each([
    ['URL', 'svc-from-url', false],
    ['persisted store', 'svc-from-store', true],
  ])('applies hydrated Cloud mode before a %s service query starts', async (_label, serviceId, persisted) => {
    if (persisted) {
      mockServiceState.activeServiceId = serviceId
    } else {
      mockSearchParams = new URLSearchParams(`service=${serviceId}`)
    }
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'cloud',
      services: [{ service_id: serviceId, name: 'Test' }],
      active_service_id: serviceId,
    })
    let modeAtQueryStart: boolean | undefined

    const { result } = renderHook(
      () => useServiceQuery(
        ['hydrated-bootstrap', 'report', serviceId],
        async () => {
          modeAtQueryStart = isCloudMode()
          return 'ready'
        },
      ),
      { wrapper: makeQueryWrapper(qc) },
    )

    await waitFor(() => expect(result.current.data).toBe('ready'))
    expect(modeAtQueryStart).toBe(true)
  })

  it('keeps High-Scale queries ready when hydrated bootstrap resolves', async () => {
    mockServiceState.activeServiceId = 'svc-high-scale'
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'high_scale',
      services: [{ service_id: 'svc-high-scale', name: 'High Scale' }],
      active_service_id: 'svc-high-scale',
    })
    let modeAtQueryStart: boolean | undefined

    const { result } = renderHook(
      () => useServiceQuery(
        ['hydrated-bootstrap', 'report', 'svc-high-scale'],
        async () => {
          modeAtQueryStart = isCloudMode()
          return 'ready'
        },
      ),
      { wrapper: makeQueryWrapper(qc) },
    )

    await waitFor(() => expect(result.current.data).toBe('ready'))
    expect(modeAtQueryStart).toBe(false)
  })

  it('does not clear an already-enabled Cloud mode when bootstrap cache resolves', async () => {
    setCloudModeRuntime(true)
    mockServiceState.activeServiceId = 'svc-cloud'
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'high_scale',
      services: [{ service_id: 'svc-cloud', name: 'Cloud' }],
      active_service_id: 'svc-cloud',
    })
    let modeAtQueryStart: boolean | undefined

    try {
      const { result } = renderHook(
        () => useServiceQuery(
          ['hydrated-bootstrap', 'report', 'svc-cloud'],
          async () => {
            modeAtQueryStart = isCloudMode()
            return 'ready'
          },
        ),
        { wrapper: makeQueryWrapper(qc) },
      )

      await waitFor(() => expect(result.current.data).toBe('ready'))
      expect(modeAtQueryStart).toBe(true)
    } finally {
      setCloudModeRuntime(false)
    }
  })

  it('useIsDataReady reads SSR-hydrated bootstrap on the server without forcing a skeleton fallback', () => {
    const Probe = () => React.createElement('span', null, String(useIsDataReady()))
    const unseeded = createTestQueryClient()
    const UnseededWrapper = makeQueryWrapper(unseeded)
    expect(renderToString(React.createElement(UnseededWrapper, null, React.createElement(Probe)))).toContain('false')

    const seeded = createTestQueryClient()
    seeded.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'high_scale',
      active_service_id: 'svc-ssr',
      services: [{ service_id: 'svc-ssr', name: 'SSR Service' }],
    })
    const SeededWrapper = makeQueryWrapper(seeded)
    expect(renderToString(React.createElement(SeededWrapper, null, React.createElement(Probe)))).toContain('true')
  })

  it('useIsAnalyst reads SSR-hydrated admin bootstrap on the server without flashing analyst fallback', () => {
    const Probe = () => React.createElement('span', null, String(useIsAnalyst()))
    const unseeded = createTestQueryClient()
    const UnseededWrapper = makeQueryWrapper(unseeded)
    expect(renderToString(React.createElement(UnseededWrapper, null, React.createElement(Probe)))).toContain('true')

    const seeded = createTestQueryClient()
    seeded.setQueryData(queryKeys.bootstrap(), {
      settings: { role: 'admin', is_remote_analyst: false, mask_ips: false },
    })
    const SeededWrapper = makeQueryWrapper(seeded)
    expect(renderToString(React.createElement(SeededWrapper, null, React.createElement(Probe)))).toContain('false')
  })
})

describe('useReportConfig', () => {
  beforeEach(() => {
    useFilterStore.setState({ startTime: '', endTime: '' })
  })

  it('provides default configuration', () => {
    const { result } = renderHook(() => useReportConfig())
    expect(result.current).toMatchObject({ metric: 'requests', chartInterval: '1 second', trend: 'off' })
  })

  it.each([
    ['12h window restricts 1 day', 12 * 3600_000, '1 day' as const, '1 day' as const, false, '1 minute'],
    ['30m window restricts 1 hour', 30 * 60_000, '1 hour' as const, '1 hour' as const, false, '1 minute'],
    ['48h window allows 1 day', 48 * 3600_000, '1 day' as const, '1 day' as const, true, '1 day'],
    ['7d window defaults to 1 hour', 7 * 24 * 3600_000, undefined, '1 hour' as const, true, '1 hour'],
    ['30d window defaults to 1 day', 30 * 24 * 3600_000, undefined, '1 day' as const, true, '1 day'],
    ['24h window allows 1 hour', 24 * 3600_000, '1 hour' as const, '1 hour' as const, true, '1 hour'],
  ])('%s', (_label, spanMs, defaultInterval, checkInterval, isValid, expectedInterval) => {
    const now = new Date()
    useFilterStore.setState({
      startTime: new Date(now.getTime() - spanMs).toISOString(),
      endTime: now.toISOString(),
    })
    const { result } = renderHook(() => useReportConfig())
    if (isValid && defaultInterval) {
      act(() => result.current.setChartInterval(defaultInterval))
    }
    expect(result.current.config.validIntervals.has(checkInterval)).toBe(isValid)
    expect(result.current.chartInterval).toBe(expectedInterval)
  })

  it('gracefully falls back when user shrinks timeline while an invalid interval is selected', () => {
    const now = new Date()
    useFilterStore.setState({
      startTime: new Date(now.getTime() - 48 * 3600_000).toISOString(),
      endTime: now.toISOString(),
    })
    const { result, rerender } = renderHook(() => useReportConfig())
    act(() => result.current.setChartInterval('1 day'))
    expect(result.current.chartInterval).toBe('1 day')

    act(() => {
      useFilterStore.setState({
        startTime: new Date(now.getTime() - 6 * 3600_000).toISOString(),
        endTime: now.toISOString(),
      })
    })
    rerender()
    expect(result.current.config.validIntervals.has('1 day')).toBe(false)
    expect(result.current.chartInterval).toBe('1 minute')
  })
})

describe('useInsightsDefaults & useAnalyticsReportQuery', () => {
  beforeEach(() => {
    mockServiceState.activeServiceId = 'svc-1'
  })

  it('publishes Cloud readiness only after the actual report query passes its validation', async () => {
    const { setCloudModeRuntime } = await import('@/lib/cloud-engine/mode')
    setCloudModeRuntime(true)
    const events: Array<Record<string, unknown>> = []
    const listener = (event: Event) => events.push((event as CustomEvent).detail)
    window.addEventListener('fla:cloud-query', listener)
    const qc = createTestQueryClient({ queries: { gcTime: 0 } })
    qc.setQueryData(queryKeys.bootstrap(), { services: [] })
    try {
      const { result } = renderHook(() => useAnalyticsReportQuery({
        namespace: ['dashboard', 'bundle'], serviceId: 'svc-1', filterPayload: {},
        range: { relativeRange: '1h', isAutoRange: true, startTime: null, endTime: null, anchor: 'now' },
        queryFn: async () => { throw new Error('stale-view sentinel-private-body') },
        queryOptions: { retry: false },
      }), { wrapper: makeQueryWrapper(qc) })
      await waitFor(() => expect(result.current.isError).toBe(true))
      expect(events).toMatchObject([
        { state: 'pending', section: 'dashboard.bundle', search: 'range=1h' },
        { state: 'error', totalRows: null },
      ])
      expect(JSON.stringify(events)).not.toContain('sentinel')
    } finally {
      window.removeEventListener('fla:cloud-query', listener)
      setCloudModeRuntime(false)
    }
  })

  it('useInsightsDefaults adapts to extents, falls back when null, preserves user override, and resets on service switch', () => {
    const qc = createTestQueryClient({ queries: { gcTime: 0 } })
    const hoursAgo = (h: number) => new Date(Date.now() - h * 3_600_000).toISOString()
    qc.setQueryData(['log-extents', 'svc-a'], { earliest_log_at: hoursAgo(2), latest_log_at: hoursAgo(0) })
    qc.setQueryData(['log-extents', 'svc-b'], { earliest_log_at: hoursAgo(240), latest_log_at: hoursAgo(0) })

    const { result: nullRes } = renderHook(() => useInsightsDefaults(null), { wrapper: makeQueryWrapper(qc) })
    expect(nullRes.current).toMatchObject({ windowHours: '24', baselineHours: '168' })

    const { result, rerender } = renderHook(({ sid }) => useInsightsDefaults(sid), {
      wrapper: makeQueryWrapper(qc),
      initialProps: { sid: 'svc-a' },
    })
    expect(result.current).toMatchObject({ windowHours: '1', baselineHours: '1' })

    act(() => result.current.setBaselineHours('720'))
    expect(result.current).toMatchObject({ windowHours: '1', baselineHours: '720' })

    rerender({ sid: 'svc-b' })
    expect(result.current).toMatchObject({ windowHours: '24', baselineHours: '168' })
  })

  it('does not reuse a long-namespace placeholder after the service changes', async () => {
    let resolveSecond!: (value: { service: string }) => void
    const second = new Promise<{ service: string }>((resolve) => { resolveSecond = resolve })
    const qc = createTestQueryClient({ queries: { gcTime: 5_000 } })
    qc.setQueryData(queryKeys.bootstrap(), { services: [] })
    const { result, rerender } = renderHook(
      ({ serviceId }) => useAnalyticsReportQuery<{ service: string }>({
        namespace: ['network', 'health', 'shielding'],
        serviceId,
        filterPayload: {},
        range: {
          relativeRange: '24h',
          isAutoRange: true,
          startTime: null,
          endTime: null,
          anchor: '2026-06-29T12:00:00Z',
        },
        queryFn: () => serviceId === 'svc-a'
          ? Promise.resolve({ service: 'svc-a' })
          : second,
      }),
      {
        wrapper: makeQueryWrapper(qc),
        initialProps: { serviceId: 'svc-a' },
      },
    )
    await waitFor(() => expect(result.current.data).toEqual({ service: 'svc-a' }))
    rerender({ serviceId: 'svc-b' })
    expect(result.current.data).toBeUndefined()
    resolveSecond({ service: 'svc-b' })
    await waitFor(() => expect(result.current.data).toEqual({ service: 'svc-b' }))
  })

  it('useAnalyticsReportQuery matches SSR seed key in token mode, keys on abs: in custom mode, and forwards AbortSignal', async () => {
    const captured: Array<Record<string, unknown>> = []
    let seenSignal: AbortSignal | undefined
    const qc1 = createTestQueryClient({ queries: { gcTime: 5_000, staleTime: 0 } })
    qc1.setQueryData(queryKeys.bootstrap(), { services: [] })
    const { result: r1 } = renderHook(
      () =>
        useAnalyticsReportQuery<{ ok: true }>({
          namespace: ['origin', 'aggregates'],
          serviceId: 'svc-1',
          filterPayload: {},
          range: {
            relativeRange: null, isAutoRange: true,
            startTime: '2026-06-29T11:00:00Z', endTime: '2026-06-29T12:00:00Z', anchor: '2026-06-29T12:00:00Z',
          },
          keyParts: [60, 'ttfb', 'p95'],
          queryFn: async ({ rangeBody, rangeToken, signal }) => {
            captured.push({ rangeBody, rangeToken })
            seenSignal = signal
            return { ok: true }
          },
        }),
      { wrapper: makeQueryWrapper(qc1) },
    )
    await waitFor(() => expect(r1.current.data).toEqual({ ok: true }))
    expect(captured[0]).toMatchObject({ rangeToken: '24h', rangeBody: { range_token: '24h', anchor: '2026-06-29T12:00:00Z' } })
    expect(seenSignal).toBeInstanceOf(AbortSignal)
    const key1 = qc1.getQueryCache().getAll().find(
      query => Array.isArray(query.queryKey) && query.queryKey[0] === 'origin',
    )!.queryKey
    const ssrSeedKey = ['origin', 'aggregates', 'svc-1', '24h', '2026-06-29T12:00:00Z', {}, 60, 'ttfb', 'p95']
    expect(key1).toEqual(ssrSeedKey)
    expect(hashKey(key1)).toBe(hashKey(ssrSeedKey))

    const qc2 = createTestQueryClient({ queries: { gcTime: 5_000, staleTime: 0 } })
    qc2.setQueryData(queryKeys.bootstrap(), { services: [] })
    const { result: r2 } = renderHook(
      () =>
        useAnalyticsReportQuery<{ ok: true }>({
          namespace: ['performance', 'aggregates'],
          serviceId: 'svc-1',
          filterPayload: {},
          range: {
            relativeRange: null, isAutoRange: false,
            startTime: '2026-06-01T00:00:00Z', endTime: '2026-06-02T00:00:00Z', anchor: '2026-06-02T00:00:00Z',
          },
          keyParts: ['p99'],
          queryFn: async ({ rangeBody, rangeToken }) => {
            captured.push({ rangeBody, rangeToken })
            return { ok: true }
          },
        }),
      { wrapper: makeQueryWrapper(qc2) },
    )
    await waitFor(() => expect(r2.current.data).toEqual({ ok: true }))
    expect(captured[1]).toEqual({
      rangeToken: null,
      rangeBody: { start_time: '2026-06-01T00:00:00Z', end_time: '2026-06-02T00:00:00Z' },
    })
    expect(qc2.getQueryCache().getAll().find(
      query => Array.isArray(query.queryKey) && query.queryKey[0] === 'performance',
    )?.queryKey).toEqual([
      'performance', 'aggregates', 'svc-1', 'abs:2026-06-01T00:00:00Z|2026-06-02T00:00:00Z',
      '2026-06-02T00:00:00Z', {}, 'p99',
    ])
  })

  it('uses readinessRangeToken for Cloud readiness search when API window is clamped', async () => {
    const { setCloudModeRuntime } = await import('@/lib/cloud-engine/mode')
    setCloudModeRuntime(true)
    const events: Array<Record<string, unknown>> = []
    const listener = (event: Event) => events.push((event as CustomEvent).detail)
    window.addEventListener('fla:cloud-query', listener)
    const captured: Array<Record<string, unknown>> = []
    const qc = createTestQueryClient({ queries: { gcTime: 5_000, staleTime: 0 } })
    qc.setQueryData(queryKeys.bootstrap(), { services: [] })
    const startTime = '2026-11-29T18:00:00.000Z'
    const endTime = '2026-11-29T20:00:00.000Z'
    try {
      const { result: cleanRes } = renderHook(
        () => useAnalyticsReportQuery<{ aggregates: { total_rows: number } }>({
          namespace: ['dashboard', 'bundle'],
          serviceId: 'svc-1',
          filterPayload: {},
          range: { relativeRange: null, isAutoRange: false, startTime, endTime, anchor: '2026-11-29T20:00:00Z' },
          readinessRangeToken: '24h',
          queryFn: async ({ rangeBody, rangeToken }) => {
            captured.push({ rangeBody, rangeToken })
            return { aggregates: { total_rows: 12 } }
          },
        }),
        { wrapper: makeQueryWrapper(qc) },
      )
      await waitFor(() => expect(cleanRes.current.data).toEqual({ aggregates: { total_rows: 12 } }))
      expect(captured[0]).toEqual({
        rangeToken: null,
        rangeBody: { start_time: startTime, end_time: endTime },
      })
      expect(events).toMatchObject([
        { state: 'pending', section: 'dashboard.bundle', search: 'range=24h' },
        { state: 'success', section: 'dashboard.bundle', search: 'range=24h', totalRows: 12 },
      ])

      events.length = 0
      const qcFiltered = createTestQueryClient({ queries: { gcTime: 5_000, staleTime: 0 } })
      qcFiltered.setQueryData(queryKeys.bootstrap(), { services: [] })
      const filterPayload = { status_code: ['200'] }
      const { result: filteredRes } = renderHook(
        () => useAnalyticsReportQuery<{ aggregates: { total_rows: number } }>({
          namespace: ['dashboard', 'bundle'],
          serviceId: 'svc-1',
          filterPayload,
          range: { relativeRange: null, isAutoRange: false, startTime, endTime, anchor: '2026-11-29T20:00:00Z' },
          readinessRangeToken: '24h',
          queryFn: async () => ({ aggregates: { total_rows: 7 } }),
        }),
        { wrapper: makeQueryWrapper(qcFiltered) },
      )
      await waitFor(() => expect(filteredRes.current.data).toEqual({ aggregates: { total_rows: 7 } }))
      const expectedFilteredSearch = new URLSearchParams({
        range: '24h',
        filters: JSON.stringify(filterPayload),
      }).toString()
      expect(events).toMatchObject([
        { state: 'pending', section: 'dashboard.bundle', search: expectedFilteredSearch },
        { state: 'success', section: 'dashboard.bundle', search: expectedFilteredSearch, totalRows: 7 },
      ])
    } finally {
      window.removeEventListener('fla:cloud-query', listener)
      setCloudModeRuntime(false)
    }
  })
})

describe('useCardVisibility', () => {
  const STORAGE_KEY = 'test-card-visibility'
  const MIGRATION_KEY = `${STORAGE_KEY}_mv`
  const ALL_IDS = ['a', 'b', 'c', 'd']

  beforeEach(() => localStorage.clear())

  it('hydrates defaults or persisted set, and supports toggleCard, showAll, and reset', () => {
    expect([...renderHook(() => useCardVisibility(STORAGE_KEY, ALL_IDS)).result.current.visibleCards].sort()).toEqual(ALL_IDS)
    expect([...renderHook(() => useCardVisibility(STORAGE_KEY, ALL_IDS, ['a', 'b'])).result.current.visibleCards].sort()).toEqual(['a', 'b'])

    localStorage.setItem(STORAGE_KEY, JSON.stringify(['a']))
    const { result } = renderHook(() => useCardVisibility(STORAGE_KEY, ALL_IDS, ['a']))
    act(() => result.current.toggleCard('b'))
    expect([...result.current.visibleCards].sort()).toEqual(['a', 'b'])
    act(() => result.current.toggleCard('a'))
    expect([...result.current.visibleCards]).toEqual(['b'])
    act(() => result.current.showAll())
    expect([...result.current.visibleCards].sort()).toEqual(ALL_IDS)
    act(() => result.current.reset())
    expect([...result.current.visibleCards]).toEqual(['a'])
  })

  it('applies removeIds/addIds migrations when version advances, skips when up-to-date or fresh browser', () => {
    renderHook(() => useCardVisibility(STORAGE_KEY, ['a', 'b'], ['a'], { version: 1, addIds: ['b'] }))
    expect(localStorage.getItem(STORAGE_KEY)).toBeNull()
    expect(localStorage.getItem(MIGRATION_KEY)).toBeNull()

    localStorage.setItem(STORAGE_KEY, JSON.stringify(['method', 'status', 'bw', 'rid', 'prid', 'waf_sig', 'waf_req_id']))
    renderHook(() =>
      useCardVisibility(
        STORAGE_KEY,
        ['method', 'status', 'bw', 'rid', 'prid', 'waf_sig', 'waf_req_id', '_bot_name', '_ngwaf_bot_name', 'waf_sig_ind'],
        undefined,
        { version: 2, removeIds: ['bw', 'rid', 'prid', 'waf_sig', 'waf_req_id'], addIds: ['_bot_name', '_ngwaf_bot_name', 'waf_sig_ind'] },
      ),
    )
    expect(JSON.parse(localStorage.getItem(STORAGE_KEY)!).sort()).toEqual(['_bot_name', '_ngwaf_bot_name', 'method', 'status', 'waf_sig_ind'])
    expect(localStorage.getItem(MIGRATION_KEY)).toBe('2')

    localStorage.setItem(STORAGE_KEY, JSON.stringify(['a', 'b']))
    localStorage.setItem(MIGRATION_KEY, '5')
    const { result } = renderHook(() => useCardVisibility(STORAGE_KEY, ALL_IDS, undefined, { version: 5, removeIds: ['a'] }))
    expect(result.current.visibleCards.has('a')).toBe(true)
  })
})

function syncWrapper(opts: { staleSeed?: boolean; staleLastSyncSeed?: boolean; remoteAnalyst?: boolean } = {}) {
  const qc = createTestQueryClient({ queries: { gcTime: Infinity, staleTime: 0 } })
  qc.setQueryData(
    queryKeys.bootstrap(),
    opts.remoteAnalyst
      ? { user: { role: 'analyst' } }
      : { user: { role: 'admin' } },
  )
  if (opts.staleSeed) qc.setQueryData(queryKeys.syncStatus('svc-1'), null, { updatedAt: 0 })
  if (opts.staleLastSyncSeed) qc.setQueryData(queryKeys.lastSync('svc-1'), null, { updatedAt: 0 })
  return makeQueryWrapper(qc)
}

describe('useSyncStatus, useLastSync & useHeaderBadgeStream', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockServiceState.activeServiceId = 'svc-1'
    mockServiceState.services = [{ id: 'svc-1', name: 'Test' }]
  })

  afterEach(() => {
    vi.unstubAllGlobals()
  })

  it('useSyncStatus fetches with skip_fos=true for admins and is disabled for analysts', async () => {
    let observedSkipFos: string | null = null
    let calls = 0
    server.use(
      http.get(`${API_BASE}/api/sync-status`, ({ request }) => {
        calls += 1
        observedSkipFos = new URL(request.url).searchParams.get('skip_fos')
        return HttpResponse.json({
          latest_log_at: '2026-06-14T00:00:00Z', local_rows: 12345, fos_rows: null, last_sync_at: '2026-06-14T00:01:00Z',
        })
      }),
    )
    const { result, unmount } = renderHook(() => useSyncStatus(), { wrapper: syncWrapper() })
    await waitFor(() => expect(result.current.data?.local_rows).toBe(12345))
    expect(result.current.data?.latest_log_at).toBe('2026-06-14T00:00:00Z')
    expect(observedSkipFos).toBe('true')
    unmount()

    calls = 0
    const { result: analystRes } = renderHook(() => useSyncStatus(), { wrapper: syncWrapper({ staleSeed: true, remoteAnalyst: true }) })
    await act(async () => { await new Promise((r) => setTimeout(r, 30)) })
    expect(calls).toBe(0)
    expect(analystRes.current.data).toBeNull()
  })

  it('useSyncStatus in Cloud mode waits while bootstrap is pending so it does not fetch before activeServiceId resolves', async () => {
    setCloudModeRuntime(true)
    mockServiceState.activeServiceId = null
    mockServiceState.services = []
    mockServiceState.isInitialized = false
    const seenKeys: Array<string | null> = []
    server.use(
      http.get(`${API_BASE}/api/sync-status`, ({ request }) => {
        seenKeys.push(request.headers.get('x-service-id'))
        return HttpResponse.json({
          latest_log_at: '2026-06-14T00:00:00Z', local_rows: 10, fos_rows: null, last_sync_at: '2026-06-14T00:01:00Z',
        })
      }),
    )
    const qc = createTestQueryClient({ queries: { gcTime: Infinity, staleTime: 0 } })
    let resolveBootstrap!: (v: unknown) => void
    void qc.prefetchQuery({
      queryKey: queryKeys.bootstrap(),
      queryFn: () => new Promise((resolve) => { resolveBootstrap = resolve }),
    })

    try {
      const { rerender } = renderHook(() => useSyncStatus(), { wrapper: makeQueryWrapper(qc) })
      await act(async () => { await new Promise((r) => setTimeout(r, 30)) })
      expect(seenKeys).toHaveLength(0)

      mockServiceState.activeServiceId = 'svc-1'
      mockServiceState.isInitialized = true
      resolveBootstrap({
        runtime_mode: 'cloud',
        user: { role: 'admin' },
        services: [{ service_id: 'svc-1', name: 'My CDN' }],
        active_service_id: 'svc-1',
      })
      rerender()
      await waitFor(() => expect(seenKeys.length).toBe(1))
    } finally {
      setCloudModeRuntime(false)
    }
  })

  it('useLastSync returns latest log_discovery run, handles empty entries, and skips for analysts', async () => {
    let params: URLSearchParams | null = null
    let calls = 0
    server.use(
      http.get(`${API_BASE}/api/cron-runs`, ({ request }) => {
        calls += 1
        params = new URL(request.url).searchParams
        return HttpResponse.json({
          total: 1, page: 1, per_page: 1,
          entries: [{ id: 195883, task: 'sync', started_at: '2026-06-15T23:37:41Z', duration_s: 7.2, status: 'success', error_message: null, files_downloaded: 12, rows_ingested: 15 }],
        })
      }),
    )
    const { result, unmount } = renderHook(() => useLastSync(), { wrapper: syncWrapper() })
    await waitFor(() => expect(result.current.data?.started_at).toBe('2026-06-15T23:37:41Z'))
    expect(result.current.data).toMatchObject({ started_at: '2026-06-15T23:37:41Z', status: 'success', duration_s: 7.2 })
    expect(params!.get('task')).toBe('log_discovery')
    expect(params!.get('per_page')).toBe('1')
    expect(params!.get('skip_total')).toBe('true')
    unmount()

    server.use(http.get(`${API_BASE}/api/cron-runs`, () => HttpResponse.json({ total: 0, page: 1, per_page: 1, entries: [] })))
    const { result: emptyRes, unmount: u2 } = renderHook(() => useLastSync(), { wrapper: syncWrapper({ staleLastSyncSeed: true }) })
    await waitFor(() => expect(emptyRes.current.data).toEqual({ started_at: null, status: null, duration_s: null }))
    u2()

    calls = 0
    const { result: analystRes } = renderHook(() => useLastSync(), { wrapper: syncWrapper({ staleLastSyncSeed: true, remoteAnalyst: true }) })
    await act(async () => { await new Promise((r) => setTimeout(r, 30)) })
    expect(calls).toBe(0)
    expect(analystRes.current.data).toBeNull()
  })

  it('useLastSync skips /api/cron-runs in Cloud mode because /api/sync-status already provides last_sync_at', async () => {
    const { client } = await import('@/lib/api')
    const getSpy = vi.spyOn(client, 'GET')
    setCloudModeRuntime(true)
    try {
      const { result } = renderHook(() => useLastSync(), { wrapper: syncWrapper({ staleLastSyncSeed: true }) })
      await act(async () => { await new Promise((r) => setTimeout(r, 30)) })
      expect(getSpy).not.toHaveBeenCalled()
      expect(result.current.data).toBeNull()
    } finally {
      getSpy.mockRestore()
      setCloudModeRuntime(false)
    }
  })

  it.each([
    { latest_log_at: null, local_rows: null, request: null, rum: null },
    { latest_log_at: null, local_rows: 0, request: { latest_log_at: null, total_rows: 0 }, rum: { latest_log_at: null, total_rows: 0 } },
  ])('useHeaderBadgeStream preserves explicit clears: %j', async (cleared) => {
    vi.stubGlobal('fetch', vi.fn(async () => makeStreamResponse([`data: ${JSON.stringify(cleared)}\r\n\r\n`])))
    const seed = {
      settings: { is_remote_analyst: true },
      header_badge: {
        latest_log_at: '2026-06-15T22:00:00Z', local_rows: 1000,
        request: { latest_log_at: '2026-06-15T22:00:00Z', total_rows: 900 },
        rum: { latest_log_at: '2026-06-15T22:00:00Z', total_rows: 100 },
      },
    }
    const qc = createTestQueryClient({ queries: { gcTime: 60_000, staleTime: 0 } })
    qc.setQueryData(['bootstrap'], seed)
    renderHook(() => useHeaderBadgeStream(true), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(qc.getQueryData(['bootstrap'])).toEqual({ ...seed, header_badge: cleared }))
  })

  it('useHeaderBadgeStream merges sparse updates, respects enabled=false, uses /api/log-extents/stream, and aborts on unmount', async () => {
    const fetchMock = vi.fn()
    vi.stubGlobal('fetch', fetchMock)

    const qcOff = createTestQueryClient()
    qcOff.setQueryData(['bootstrap'], {})
    renderHook(() => useHeaderBadgeStream(false), { wrapper: makeQueryWrapper(qcOff) })
    await new Promise((r) => setTimeout(r, 20))
    expect(fetchMock).not.toHaveBeenCalled()

    const seed = {
      header_badge: {
        latest_log_at: '2026-06-15T22:00:00Z', local_rows: 1000,
        request: { latest_log_at: '2026-06-15T22:00:00Z', total_rows: 900 },
        rum: { latest_log_at: '2026-06-15T21:00:00Z', total_rows: 100 },
      },
    }
    const earlier = '2026-06-14T22:00:00Z'
    fetchMock.mockImplementationOnce(async () =>
      makeStreamResponse([`data: ${JSON.stringify({ latest_log_at: earlier, request: { latest_log_at: earlier } })}\r\n\r\n`]),
    )
    const qc = createTestQueryClient({ queries: { gcTime: 60_000, staleTime: 0 } })
    qc.setQueryData(['bootstrap'], seed)
    const { unmount } = renderHook(() => useHeaderBadgeStream(true), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => {
      expect(qc.getQueryData(['bootstrap'])).toEqual({
        header_badge: {
          ...seed.header_badge,
          latest_log_at: earlier,
          request: { ...seed.header_badge.request, latest_log_at: earlier },
        },
      })
    })
    expect(String(fetchMock.mock.calls[0][0])).toContain('/api/log-extents/stream')
    unmount()

    let abortSignal: AbortSignal | undefined
    fetchMock.mockImplementationOnce(async (_url: RequestInfo | URL, init?: RequestInit) => {
      abortSignal = init?.signal ?? undefined
      return makeNeverClosingStreamResponse()
    })
    const { unmount: u2 } = renderHook(() => useHeaderBadgeStream(true), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(abortSignal).toBeDefined())
    expect(abortSignal?.aborted).toBe(false)
    act(() => u2())
    expect(abortSignal?.aborted).toBe(true)
  })
})

function bannerWrapper(seedBootstrap?: unknown) {
  const qc = createTestQueryClient({ queries: { gcTime: Infinity } })
  qc.setQueryData(['bootstrap'], {
    user: { role: 'admin' },
    ...(seedBootstrap as Record<string, unknown> | undefined),
  })
  return makeQueryWrapper(qc)
}

describe('useShareStatusBanner', () => {
  beforeEach(() => {
    push.mockReset()
    mockServiceState.activeServiceId = 'svc-default'
    Object.defineProperty(document, 'hidden', { configurable: true, value: false })
  })

  it('seeds from bootstrap.share_banner without fetching, returns null when disabled, and polls on 5m cadence', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      let bannerHits = 0
      server.use(
        http.get(`${API_BASE}/api/admin/share/banner`, () => {
          bannerHits++
          return HttpResponse.json({ sharing_active: false, public_url: null })
        }),
      )
      const { result: offRes } = renderHook(() => useShareStatusBanner({ enabled: false }), { wrapper: bannerWrapper() })
      expect(offRes.current).toMatchObject({ sharingActive: false, node: null })

      const { result } = renderHook(() => useShareStatusBanner({ enabled: true }), {
        wrapper: bannerWrapper({ share_banner: { sharing_active: true, public_url: 'https://example.test/x' } }),
      })
      expect(result.current.sharingActive).toBe(true)
      expect(result.current.node).not.toBeNull()
      expect(bannerHits).toBe(0)

      await act(async () => { await vi.advanceTimersByTimeAsync(300_100) })
      await waitFor(() => expect(bannerHits).toBeGreaterThanOrEqual(1))
      await waitFor(() => expect(result.current.sharingActive).toBe(false))
    } finally {
      vi.useRealTimers()
    }
  })

  it('defers fetching while tab is hidden, starts when visible, and aborts/stops on unmount', async () => {
    let bannerHits = 0
    server.use(
      http.get(`${API_BASE}/api/admin/share/banner`, () => {
        bannerHits++
        return HttpResponse.json({ sharing_active: true, public_url: 'https://v.test' })
      }),
    )
    Object.defineProperty(document, 'hidden', { configurable: true, value: true })
    const { result, unmount } = renderHook(() => useShareStatusBanner({ enabled: true }), { wrapper: bannerWrapper() })
    await act(async () => { await new Promise((r) => setTimeout(r, 30)) })
    expect(bannerHits).toBe(0)

    Object.defineProperty(document, 'hidden', { configurable: true, value: false })
    await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
    await waitFor(() => expect(result.current.sharingActive).toBe(true))
    unmount()

    let aborted = false
    let started = false
    server.use(
      http.get(`${API_BASE}/api/admin/share/banner`, async ({ request }) => {
        started = true
        request.signal.addEventListener('abort', () => { aborted = true })
        await new Promise((r) => setTimeout(r, 300))
        return HttpResponse.json({ sharing_active: false, public_url: null })
      }),
    )
    const { unmount: u2 } = renderHook(() => useShareStatusBanner({ enabled: true }), { wrapper: bannerWrapper() })
    await waitFor(() => expect(started).toBe(true))
    u2()
    await waitFor(() => expect(aborted).toBe(true))
  })
})

describe('useAnalystHeartbeat & useHighScaleRequestFacts', () => {
  const IDLE = 1_000
  const INTERVAL = 5_000

  beforeEach(() => {
    vi.useFakeTimers({ shouldAdvanceTime: false })
    vi.setSystemTime(new Date('2026-05-27T00:00:00Z'))
    __resetForTests(Date.now())
    replace.mockReset()
    Object.defineProperty(document, 'hidden', { configurable: true, value: false })
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it.each(['mousemove', 'touchstart'] as const)('does not poll while user triggers %s inside idle window, or when enabled=false', async (evt) => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response(JSON.stringify({ ok: true }), { status: 200 }))
    const { unmount } = renderHook(() => useAnalystHeartbeat({ enabled: true, idleAfterMs: IDLE, intervalMs: INTERVAL }))
    for (let i = 0; i < 2; i++) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(INTERVAL - 1)
        window.dispatchEvent(new Event(evt))
        await vi.advanceTimersByTimeAsync(1)
      })
    }
    expect(fetchSpy).not.toHaveBeenCalled()
    unmount()

    renderHook(() => useAnalystHeartbeat({ enabled: false, idleAfterMs: IDLE, intervalMs: INTERVAL }))
    await act(async () => {
      vi.setSystemTime(Date.now() + INTERVAL * 3)
      await vi.advanceTimersByTimeAsync(INTERVAL * 3)
    })
    expect(fetchSpy).not.toHaveBeenCalled()
  })

  it('shows disconnect overlay after consecutive failures, clears on recovery, redirects on 401, and stops on unmount', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch')
    fetchSpy.mockRejectedValueOnce(new Error('blip'))
    fetchSpy.mockRejectedValueOnce(new Error('blip'))
    fetchSpy.mockResolvedValueOnce(new Response(JSON.stringify({ ok: true }), { status: 200 }))
    fetchSpy.mockResolvedValueOnce(new Response(JSON.stringify({ error: 'unauthenticated' }), { status: 401 }))

    const { result, unmount } = renderHook(() =>
      useAnalystHeartbeat({ enabled: true, idleAfterMs: IDLE, intervalMs: INTERVAL, failuresBeforeOverlay: 2 }),
    )
    expect(result.current.disconnected).toBe(false)

    vi.setSystemTime(Date.now() + IDLE + 1)
    await act(async () => { await vi.advanceTimersByTimeAsync(INTERVAL) })
    expect(result.current.disconnected).toBe(false)

    vi.setSystemTime(Date.now() + IDLE + 1)
    await act(async () => { await vi.advanceTimersByTimeAsync(INTERVAL) })
    expect(result.current.disconnected).toBe(true)

    vi.setSystemTime(Date.now() + IDLE + 1)
    await act(async () => { await vi.advanceTimersByTimeAsync(INTERVAL) })
    expect(result.current.disconnected).toBe(false)

    vi.setSystemTime(Date.now() + IDLE + 1)
    await act(async () => { await vi.advanceTimersByTimeAsync(INTERVAL) })
    expect(replace).toHaveBeenCalledWith('/share-login')

    const callsBeforeUnmount = fetchSpy.mock.calls.length
    unmount()
    await act(async () => {
      vi.setSystemTime(Date.now() + INTERVAL * 3)
      await vi.advanceTimersByTimeAsync(INTERVAL * 3)
    })
    expect(fetchSpy.mock.calls.length).toBe(callsBeforeUnmount)
  })

  it('useHighScaleRequestFacts advances and rewinds with server-issued cursors', async () => {
    vi.useRealTimers()
    const hsMetadata = {
      status: 'complete' as const, exact: true, coverage: 1, freshness_lag_seconds: 0,
      watermark: {
        service_id: 'service-1', domain: 'request', owner_epoch: 1,
        coverage_start: null, coverage_end: null, last_accepted_cursor: null,
        last_archived_event_id: null, last_visible_event_id: null, exact: true,
      },
      approximation_error: null, error: null,
    }
    const postSpy = vi.spyOn(client, 'POST')
      .mockResolvedValueOnce(postOk({ rows: [{ event_id: 'event-1', timestamp: '2026-09-11T00:00:01Z' }], metadata: hsMetadata, next_cursor: 'cursor-1', _is_cached: false }))
      .mockResolvedValueOnce(postOk({ rows: [{ event_id: 'event-2', timestamp: '2026-09-11T00:00:02Z' }], metadata: hsMetadata, next_cursor: null, _is_cached: false }))

    const { result } = renderHook(
      () => useHighScaleRequestFacts({ serviceId: 'service-1', startTime: '2026-09-11T00:00:00Z', endTime: '2026-09-11T01:00:00Z', pageSize: 1 }),
      { wrapper: makeQueryWrapper(createTestQueryClient()) },
    )
    await waitFor(() => expect(result.current.data?.rows[0]?.event_id).toBe('event-1'))
    expect(result.current).toMatchObject({ pageIndex: 0, canNextPage: true })

    await act(async () => { result.current.nextPage() })
    await waitFor(() => expect(result.current.data?.rows[0]?.event_id).toBe('event-2'))
    expect(result.current).toMatchObject({ pageIndex: 1, canPreviousPage: true })
    expect((postSpy.mock.calls[0]?.[1] as { body: { cursor: string | null } }).body.cursor).toBeNull()
    expect((postSpy.mock.calls[1]?.[1] as { body: { cursor: string | null } }).body.cursor).toBe('cursor-1')

    await act(async () => { result.current.previousPage() })
    expect(result.current.pageIndex).toBe(0)
  })
})

describe('useDashboardBundle, useSSE, useUrlServiceSync, useDashboardCards, useFilterUrlWriteback, useFilterPayload & useTimeRange', () => {
  const mockState = mockServiceState

  function makeClient() {
    return createTestQueryClient({ queries: { gcTime: 5_000, staleTime: 0 } })
  }

  function wrapperFor(qc: QueryClient) {
    qc.setQueryData(queryKeys.bootstrap(), { services: [] })
    return makeQueryWrapper(qc)
  }

  function findBundleQuery(qc: QueryClient) {
    return qc
      .getQueryCache()
      .getAll()
      .find(q => Array.isArray(q.queryKey) && q.queryKey[0] === 'dashboard' && q.queryKey[1] === 'bundle')
  }

  const baseArgs = {
    startTime: '2026-06-15T00:00:00Z',
    endTime: '2026-06-15T01:00:00Z',
    relativeRange: null as string | null,
    isAutoRange: true,
    anchor: '2026-06-15T00:00:00Z',
    filterPayload: {} as FiltersPayload,
    metric: 'requests',
    interval: '1m',
    fields: ['status'],
  }

  describe('useDashboardBundle', () => {
    beforeEach(() => {
      vi.clearAllMocks()
      Object.assign(mockState, {
        activeServiceId: 'svc-test',
        services: [],
        isInitialized: false,
        setActiveServiceId: mockSetActiveServiceId,
        setServices: mockSetServices,
        setInitialized: mockSetInitialized,
      })
    })

    it('does not fire the POST while enabled=false', async () => {
      let hits = 0
      server.use(http.post(`${API_BASE}/api/dashboard/bundle`, () => { hits++; return HttpResponse.json({}) }))
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      renderHook(() => useDashboardBundle({ ...baseArgs, enabled: false }), { wrapper: wrapperFor(makeClient()) })
      await new Promise(r => setTimeout(r, 30))
      expect(hits).toBe(0)
    })

    it('fires the POST, resolves data, and does NOT fan out into separate cache entries', async () => {
      let hits = 0
      server.use(
        http.post(`${API_BASE}/api/dashboard/bundle`, () => {
          hits++
          return HttpResponse.json({
            aggregates: { data: { status: { total: 2, top: [{ key: '200', count: 1 }] } } },
            top_bots: [{ name: 'curl', count: 7 }],
          })
        }),
      )
      const qc = makeClient()
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      const { result } = renderHook(() => useDashboardBundle({ ...baseArgs, enabled: true }), { wrapper: wrapperFor(qc) })
      await waitFor(() => expect(result.current.data).toBeDefined())
      expect(hits).toBe(1)
      expect(result.current.data?.aggregates).toEqual({ data: { status: { total: 2, top: [{ key: '200', count: 1 }] } } })
      expect(result.current.data?.top_bots).toEqual([{ name: 'curl', count: 7 }])

      const dashboardEntries = qc.getQueryCache().getAll()
        .filter(q => Array.isArray(q.queryKey) && q.queryKey[0] === 'dashboard')
        .map(q => (q.queryKey as unknown[])[1])
      expect(dashboardEntries).toEqual(['bundle'])
    })

    it('does not automatically refetch the live relative range', async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true })
      try {
        let hits = 0
        server.use(http.post(`${API_BASE}/api/dashboard/bundle`, () => { hits++; return HttpResponse.json({ aggregates: { data: {} }, top_bots: [] }) }))
        const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
        renderHook(() => useDashboardBundle({ ...baseArgs, enabled: true }), { wrapper: wrapperFor(makeClient()) })
        await waitFor(() => expect(hits).toBe(1))
        await vi.advanceTimersByTimeAsync(5_100)
        expect(hits).toBe(1)
      } finally {
        vi.useRealTimers()
      }
    })

    it('queryKey for the bundle is keyed on rangeKey + anchor (+ metric/interval/fields/sections)', async () => {
      server.use(http.post(`${API_BASE}/api/dashboard/bundle`, () => HttpResponse.json({ aggregates: { data: {} }, top_bots: [] })))
      const qc = makeClient()
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      const { result } = renderHook(() => useDashboardBundle({ ...baseArgs, enabled: true }), { wrapper: wrapperFor(qc) })
      await waitFor(() => expect(result.current.data).toBeDefined())
      expect(findBundleQuery(qc)?.queryKey).toEqual([
        'dashboard', 'bundle', 'svc-test', '24h', baseArgs.anchor,
        baseArgs.filterPayload, baseArgs.metric, baseArgs.interval, baseArgs.fields, undefined,
      ])
    })

    it('custom absolute range → body carries start/end (no range_token), keyed on abs:<start>|<end>', async () => {
      let capturedBody: Record<string, unknown> = {}
      server.use(
        http.post(`${API_BASE}/api/dashboard/bundle`, async ({ request }) => {
          capturedBody = (await request.json()) as Record<string, unknown>
          return HttpResponse.json({ aggregates: { data: {} }, top_bots: [] })
        }),
      )
      const qc = makeClient()
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      const { result } = renderHook(() => useDashboardBundle({ ...baseArgs, isAutoRange: false, enabled: true }), { wrapper: wrapperFor(qc) })
      await waitFor(() => expect(result.current.data).toBeDefined())
      expect(capturedBody.start_time).toBe(baseArgs.startTime)
      expect(capturedBody.end_time).toBe(baseArgs.endTime)
      expect(capturedBody.range_token).toBeUndefined()
      expect(findBundleQuery(qc)?.queryKey[3]).toBe(`abs:${baseArgs.startTime}|${baseArgs.endTime}`)
    })

    it('forwards the sections selector through to the POST body and queryKey', async () => {
      let capturedBody: Record<string, unknown> = {}
      server.use(
        http.post(`${API_BASE}/api/dashboard/bundle`, async ({ request }) => {
          capturedBody = (await request.json()) as Record<string, unknown>
          return HttpResponse.json({ aggregates: { data: {} }, top_bots: [] })
        }),
      )
      const qc = makeClient()
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      const { result } = renderHook(
        () => useDashboardBundle({ ...baseArgs, enabled: true, sections: ['core', 'topten', 'bots'] }),
        { wrapper: wrapperFor(qc) },
      )
      await waitFor(() => expect(result.current.data).toBeDefined())
      expect(capturedBody.sections).toEqual(['core', 'topten', 'bots'])
      expect(findBundleQuery(qc)?.queryKey[9]).toEqual(['core', 'topten', 'bots'])
    })

    it('retries when the bundle returns a stale-view aggregates response', async () => {
      let attempts = 0
      server.use(
        http.post(`${API_BASE}/api/dashboard/bundle`, () => {
          attempts++
          return attempts === 1
            ? HttpResponse.json({ aggregates: { latest_log_at: '2026-06-15T00:00:00Z', data: {} } })
            : HttpResponse.json({ aggregates: { data: { status: { total: 1, top: [] } } }, top_bots: [] })
        }),
      )
      const qc = makeClient()
      const { useDashboardBundle } = await import('@/app/dashboard/_sections/DashboardCore')
      const { result } = renderHook(() => useDashboardBundle({ ...baseArgs, enabled: true }), { wrapper: wrapperFor(qc) })
      await waitFor(() => expect(result.current.data).toBeDefined(), { timeout: 5_000 })
      expect(attempts).toBeGreaterThanOrEqual(2)
      expect(result.current.data?.aggregates?.data.status.total).toBe(1)
    })
  })

  describe('useSSE', () => {
    beforeEach(() => { vi.stubGlobal('fetch', vi.fn()) })
    afterEach(() => { vi.unstubAllGlobals() })

    async function runStream(messages: string[], opts?: { maxLines?: number; headers?: Record<string, string> }) {
      vi.mocked(fetch).mockResolvedValue(makeStreamResponse(messages))
      const { result } = renderHook(() => useSSE(opts?.maxLines ? { maxLines: opts.maxLines } : undefined))
      await act(async () => {
        await result.current.start('/api/some-stream', undefined, opts?.headers)
      })
      return result
    }

    it('starts in idle state with empty lines and resets cleanly after completion', async () => {
      const { result } = renderHook(() => useSSE())
      expect(result.current).toMatchObject({ status: 'idle', lines: [], error: null })

      vi.mocked(fetch).mockResolvedValue(makeStreamResponse(['data: {"type":"done"}\n\n']))
      await act(async () => { await result.current.start('/api/x') })
      expect(result.current.status).toBe('done')

      act(() => { result.current.reset() })
      expect(result.current).toMatchObject({ status: 'idle', lines: [], error: null })
    })

    it.each([
      ['LF boundaries', [
        'data: {"type":"status","message":"starting"}\n\n',
        'data: {"type":"file_done","file_name":"a.gz"}\n\n',
        'data: {"type":"done","message":"all good"}\n\n',
      ]],
      ['CRLF boundaries (sse-starlette wire format)', [
        'data: {"type":"status","message":"starting"}\r\n\r\n',
        'data: {"type":"file_done","file_name":"a.gz"}\r\n\r\n',
        'data: {"type":"done","message":"all good"}\r\n\r\n',
      ]],
    ])('captures data: events through to a terminal done event (%s)', async (_label, messages) => {
      const result = await runStream(messages)
      expect(result.current.status).toBe('done')
      expect(result.current.lines).toHaveLength(3)
      expect(result.current.lines[0]).toMatchObject({ type: 'status', message: 'starting' })
      expect(result.current.lines[1]).toMatchObject({ type: 'file_done', file_name: 'a.gz' })
      expect(result.current.lines[2]).toMatchObject({ type: 'done', message: 'all good' })
      expect(result.current.isDone).toBe(true)
    })

    it('keeps only the newest maxLines frames when a cap is given', async () => {
      const messages = [...[1, 2, 3, 4, 5].map(n => `data: {"type":"tick","n":${n}}\n\n`), 'data: {"type":"done"}\n\n']
      const result = await runStream(messages, { maxLines: 3 })
      expect(result.current.lines.map(l => l.n ?? l.type)).toEqual([4, 5, 'done'])
      expect(result.current.status).toBe('done')
    })

    it('merges caller-provided headers into the SSE request', async () => {
      await runStream(['data: {"type":"done"}\n\n'], { headers: { 'X-Page-Load-ID': 'page-123' } })
      expect(fetch).toHaveBeenCalledWith(
        expect.stringContaining('/api/some-stream'),
        expect.objectContaining({ headers: expect.objectContaining({ 'X-Page-Load-ID': 'page-123' }) }),
      )
    })

    it.each([
      ['ignore keepalive comments', [
        ':                              (keepalive)\n\n',
        'data: {"type":"status","message":"hello"}\n\n',
        ':                              (keepalive)\n\n',
        'data: {"type":"done"}\n\n',
      ], ['hello', undefined]],
      ['chunk split across read boundaries', [
        'data: {"type":"status","mes',
        'sage":"split"}\n\ndata: {"type":"done"}\n\n',
      ], ['split', undefined]],
      ['mixed CRLF and LF boundaries', [
        'data: {"type":"status","message":"crlf"}\r\n\r\ndata: {"type":"done"}\n\n',
      ], ['crlf', undefined]],
    ])('parses %s', async (_label, messages, expectedMessages) => {
      const result = await runStream(messages)
      expect(result.current.lines.map(l => l.message)).toEqual(expectedMessages)
      expect(result.current.status).toBe('done')
    })

    it.each([
      ['error event in stream', () => makeStreamResponse([
        'data: {"type":"status","message":"starting"}\n\n',
        'data: {"type":"error","message":"503 Service Unavailable"}\n\n',
      ]), '503 Service Unavailable'],
      ['unexpected EOF without done', () => makeStreamResponse([
        'data: {"type":"status","message":"starting"}\n\n',
      ]), 'Connection closed unexpectedly before completion.'],
      ['non-2xx HTTP status', () => new Response('nope', { status: 500 }), /500/],
      ['TypeError fetch failure', () => Promise.reject(new TypeError('Failed to fetch')), /Backend API unreachable/],
    ])('surfaces error on %s', async (_label, mockResp, expectedErr) => {
      vi.mocked(fetch).mockImplementation(() => Promise.resolve(mockResp() as Response))
      const { result } = renderHook(() => useSSE())
      await act(async () => { await result.current.start('/api/x') })
      expect(result.current.status).toBe('error')
      if (typeof expectedErr === 'string') {
        expect(result.current.error).toBe(expectedErr)
      } else {
        expect(result.current.error).toMatch(expectedErr)
      }
    })
  })

  describe('useUrlServiceSync', () => {
    beforeEach(() => {
      mockUrlService = null
      mockSetUrlService.mockReset()
      mockSetActiveServiceId.mockReset()
      Object.assign(mockState, {
        activeServiceId: null,
        services: [],
        isInitialized: false,
        setActiveServiceId: mockSetActiveServiceId,
        setServices: mockSetServices,
        setInitialized: mockSetInitialized,
      })
    })

    describe('URL → store', () => {
      it.each([
        ['writes ?service= URL param into the store on mount', null, 'svc-from-url', 'svc-from-url'],
        ['does nothing when there is no ?service= param', null, null, null],
        ['does not re-write when URL param matches store already', 'svc-1', 'svc-1', null],
      ])('%s', async (_label, storeSvc, urlSvc, expectedCall) => {
        mockState.activeServiceId = storeSvc
        mockUrlService = urlSvc
        renderHook(() => useUrlServiceSync())
        if (expectedCall) {
          expect(mockSetActiveServiceId).toHaveBeenCalledWith(expectedCall)
        } else {
          expect(mockSetActiveServiceId).not.toHaveBeenCalled()
        }
      })
    })

    describe('store → URL', () => {
      it.each([
        [
          'pushes activeServiceId into URL when it differs from current ?service',
          { activeServiceId: 'svc-new', services: [{ id: 'svc-new', name: 'New' }], isInitialized: true },
          null,
          'svc-new',
          null,
        ],
        [
          'strips ?service= from URL when services list is empty',
          { activeServiceId: 'svc-orphan', services: [], isInitialized: true },
          'svc-orphan',
          null,
          null,
        ],
        [
          'skips the store→URL sync until isInitialized is true',
          { activeServiceId: 'svc-1', services: [{ id: 'svc-1', name: 'S' }], isInitialized: false },
          null,
          undefined,
          null,
        ],
        [
          'does not re-write the URL when it already matches the store',
          { activeServiceId: 'svc-1', services: [{ id: 'svc-1', name: 'One' }], isInitialized: true },
          'svc-1',
          undefined,
          null,
        ],
        [
          'does NOT overwrite the URL when it names a different VALID service (prevents #185 swap loop)',
          { activeServiceId: 'svc-old', services: [{ id: 'svc-old', name: 'Old' }, { id: 'svc-new', name: 'New' }], isInitialized: true },
          'svc-new',
          undefined,
          'svc-new',
        ],
        [
          'DEFERS the stamp during a mid-switch (active id not yet in the list)',
          { activeServiceId: 'svc-new', services: [{ id: 'svc-old', name: 'Old' }], isInitialized: true },
          null,
          undefined,
          null,
        ],
        [
          'converges in a single stamp once the list lands and the URL is blank',
          { activeServiceId: 'svc-new', services: [{ id: 'svc-old', name: 'Old' }, { id: 'svc-new', name: 'New' }], isInitialized: true },
          null,
          'svc-new',
          null,
        ],
        [
          'still clears a STALE ?service that names no known service',
          { activeServiceId: 'svc-real', services: [{ id: 'svc-real', name: 'Real' }], isInitialized: true },
          'svc-dead',
          'svc-real',
          null,
        ],
      ])('%s', async (_label, statePatch, initialUrl, expectedUrlCall, expectedStoreCall) => {
        Object.assign(mockState, statePatch)
        mockUrlService = initialUrl
        const { rerender } = renderHook(() => useUrlServiceSync())
        act(() => { rerender() })
        if (expectedStoreCall) {
          expect(mockSetActiveServiceId).toHaveBeenCalledWith(expectedStoreCall)
        }
        if (expectedUrlCall === undefined) {
          expect(mockSetUrlService).not.toHaveBeenCalled()
        } else {
          expect(mockSetUrlService).toHaveBeenCalledWith(expectedUrlCall)
        }
      })
    })
  })

  function resetFilterStore() {
    act(() => {
      useFilterStore.setState({
        filters: [],
        edgeOnly: false,
        startTime: '2026-06-09T20:00:00.000Z',
        endTime: '2026-06-10T20:00:00.000Z',
        isAutoRange: true,
        compareMode: false,
        compareStartTime: null,
        compareEndTime: null,
      })
    })
  }

  describe('useDashboardCards', () => {
    beforeEach(() => {
      mockUseBootstrap = true
      useBootstrapMock.mockReset()
      useLogFieldsCatalogMock.mockReset()
    })

    afterEach(() => {
      mockUseBootstrap = false
    })

    it('returns [] until both catalog and bootstrap have data', () => {
      useBootstrapMock.mockReturnValue({ data: undefined })
      useLogFieldsCatalogMock.mockReturnValue({ data: undefined })
      const { result } = renderHook(() => useDashboardCards())
      expect(result.current).toEqual([])
    })

    it.each([
      [
        'excludes METRICS and INTERNAL groups',
        { active_log_field_ids: [] },
        [
          { id: 'status', label: 'Status', group: 'EDGE' },
          { id: 'm1', label: 'Metric', group: 'METRICS' },
          { id: 'i1', label: 'Internal', group: 'INTERNAL' },
        ],
        ['status'],
      ],
      [
        'excludes the hard-coded id list (timestamp, elapsed, req_bytes…)',
        { active_log_field_ids: [] },
        [
          { id: 'timestamp', label: 'T', group: 'EDGE' },
          { id: 'elapsed', label: 'E', group: 'EDGE' },
          { id: 'req_bytes', label: 'RB', group: 'EDGE' },
          { id: 'status', label: 'S', group: 'EDGE' },
        ],
        ['status'],
      ],
      [
        'force-hides noisy IDs (rid, prid, waf_sig, waf_req_id) even when active',
        { active_log_field_ids: ['rid', 'prid', 'waf_sig', 'waf_req_id', 'status'] },
        [
          { id: 'rid', label: 'RID', group: 'EDGE' },
          { id: 'prid', label: 'PRID', group: 'EDGE' },
          { id: 'waf_sig', label: 'Sig', group: 'EDGE' },
          { id: 'waf_req_id', label: 'WafR', group: 'EDGE' },
          { id: 'status', label: 'S', group: 'EDGE' },
        ],
        ['status'],
      ],
      [
        'appends custom_dashboard_cards and dedupes by id',
        {
          active_log_field_ids: [],
          custom_dashboard_cards: [
            { id: 'cf-1', label: 'Custom 1' },
            { id: 'lt_request_id', label: 'LT Request' },
            { id: 'status', label: 'dup-of-standard' },
          ],
        },
        [{ id: 'status', label: 'S', group: 'EDGE' }],
        ['status', 'cf-1'],
      ],
      [
        'filters out system custom fields, uncategorized built-in fields, non-dashboard user custom fields, and non-top-N metric fields',
        { active_log_field_ids: [], custom_dashboard_cards: [] },
        [
          { id: 'status', label: 'S', group: 'EDGE' },
          { id: 'ottfb', label: 'Origin TTFB', group: 'L' },
          { id: 'tcp_rtt', label: 'TCP RTT', group: 'F' },
          { id: 'io_input_bytes', label: 'IO Input', group: 'M' },
          { id: 'edge_score', label: 'Edge Score', group: 'custom', is_custom: true },
          { id: 'cmcd_version', label: 'CMCD Version', group: 'custom', is_custom: true },
          { id: 'rum_cid', label: 'RUM Session ID', group: 'custom', is_custom: true },
          { id: 'fastly_req_id', label: 'Fastly Req ID', group: 'custom', is_custom: true },
          { id: 'lt_run_id', label: 'LT Run', group: 'custom', is_custom: true, show_in_dashboard: true },
          { id: 'user_cf_1', label: 'My Custom Field', group: 'custom', is_custom: true, show_in_dashboard: true },
          { id: 'user_cf_2', label: 'Other Custom Field', group: 'custom', is_custom: true, show_in_dashboard: false },
        ],
        ['status', 'user_cf_1'],
      ],
    ])('%s', (_label, bootstrapData, fields, expectedIds) => {
      useBootstrapMock.mockReturnValue({ data: bootstrapData })
      useLogFieldsCatalogMock.mockReturnValue({ data: { fields } })
      const { result } = renderHook(() => useDashboardCards())
      expect(result.current.map(c => c.id)).toEqual(expectedIds)
    })

    it('marks standard cards inActiveFormat=true when active_log_field_ids is unset, inactive on empty [], and honours non-empty list + virtuals', () => {
      const fields = [
        { id: 'status', label: 'S', group: 'EDGE' },
        { id: 'method', label: 'M', group: 'EDGE' },
        { id: '_bot_name', label: 'Bot', group: 'EDGE' },
        { id: '_ngwaf_bot_name', label: 'NgBot', group: 'EDGE' },
        { id: 'waf_sig_ind', label: 'Sig', group: 'EDGE' },
      ]
      useLogFieldsCatalogMock.mockReturnValue({ data: { fields } })
      useBootstrapMock.mockReturnValue({ data: { ngwaf_configured: true } })
      const { result, rerender } = renderHook(() => useDashboardCards())
      expect(result.current.every(c => c.inActiveFormat)).toBe(true)

      useBootstrapMock.mockReturnValue({ data: { active_log_field_ids: [], ngwaf_configured: true } })
      rerender()
      expect(Object.fromEntries(result.current.map(c => [c.id, c.inActiveFormat]))).toEqual({
        status: false,
        method: false,
        _bot_name: false,
        _ngwaf_bot_name: false,
        waf_sig_ind: false,
      })

      useBootstrapMock.mockReturnValue({ data: { active_log_field_ids: ['status'], ngwaf_configured: true } })
      rerender()
      const byId = Object.fromEntries(result.current.map(c => [c.id, c.inActiveFormat]))
      expect(byId).toEqual({
        status: true,
        method: false,
        _bot_name: false,
        _ngwaf_bot_name: false,
        waf_sig_ind: false,
      })
    })

    it('requires the declared fields even when a virtual card id or its capability is active', () => {
      const fields = [
        { id: '_bot_name', label: 'Bot', group: 'VIRTUAL' },
        { id: '_ngwaf_bot_name', label: 'NGWAF Bot', group: 'VIRTUAL' },
        { id: 'waf_sig_ind', label: 'Signal', group: 'VIRTUAL' },
        { id: 'edge_score_reason_ind', label: 'Reason', group: 'VIRTUAL' },
      ]
      useLogFieldsCatalogMock.mockReturnValue({ data: { fields } })
      const bootstrap = {
        fastly_bots_available: true,
        ngwaf_configured: true,
        active_log_field_ids: fields.map(f => f.id),
      }
      useBootstrapMock.mockReturnValue({ data: bootstrap })
      const { result, rerender } = renderHook(() => useDashboardCards())
      expect(result.current.map(c => c.inActiveFormat)).toEqual([false, false, false, false])

      useBootstrapMock.mockReturnValue({
        data: { ...bootstrap, active_log_field_ids: ['ua', 'waf_req_id', 'edge_score_reason'] },
      })
      rerender()
      expect(result.current.map(c => c.inActiveFormat)).toEqual([true, true, false, true])

      useBootstrapMock.mockReturnValue({
        data: { ...bootstrap, active_log_field_ids: ['ua', 'waf_sig', 'edge_score_reason'] },
      })
      rerender()
      expect(result.current.map(c => c.inActiveFormat)).toEqual([true, true, true, true])

      useLogFieldsCatalogMock.mockReturnValue({ data: { fields: [] } })
      useBootstrapMock.mockReturnValue({
        data: { ...bootstrap, custom_dashboard_cards: [{ id: '_bot_name', label: 'Stale bot card' }] },
      })
      rerender()
      expect(result.current).toEqual([{ id: '_bot_name', label: 'Stale bot card', inActiveFormat: false }])
    })

    it.each([false, undefined])('excludes NGWAF cards when attachment is %s, even with WAF fields', (configured) => {
      useBootstrapMock.mockReturnValue({
        data: {
          ngwaf_configured: configured,
          active_log_field_ids: ['status', 'waf_req_id', 'waf_sig'],
          custom_dashboard_cards: [{ id: '_ngwaf_bot_name', label: 'Stale card' }],
        },
      })
      useLogFieldsCatalogMock.mockReturnValue({
        data: {
          fields: [
            { id: '_bot_name', label: 'Fastly Bots', group: 'VIRTUAL' },
            { id: '_ngwaf_bot_name', label: 'NGWAF Verified Bots', group: 'VIRTUAL' },
            { id: 'waf_sig_ind', label: 'NGWAF Signals', group: 'VIRTUAL' },
          ],
        },
      })
      const { result, rerender } = renderHook(() => useDashboardCards())
      expect(result.current.map(c => c.id)).toEqual(['_bot_name'])

      useBootstrapMock.mockReturnValue({ data: { ngwaf_configured: true, active_log_field_ids: [] } })
      rerender()
      expect(result.current.map(c => c.id)).toEqual(['_bot_name', '_ngwaf_bot_name', 'waf_sig_ind'])

      useBootstrapMock.mockReturnValue({ data: { ngwaf_configured: false, active_log_field_ids: [] } })
      rerender()
      expect(result.current.map(c => c.id)).toEqual(['_bot_name'])
    })

    it('defaults to the logged cards, and leaves out Fastly Bots only where bot classification is unavailable', () => {
      useLogFieldsCatalogMock.mockReturnValue({
        data: {
          fields: [
            { id: 'host', label: 'Host', group: 'A' },
            { id: 'pop', label: 'POP', group: 'C' },
            { id: 'ja3', label: 'JA3', group: 'H' },
            { id: 'c_type', label: 'Connection Type', group: 'G' },
            { id: 'edge_score_reason_ind', label: 'Score Reasons', group: 'VIRTUAL' },
            { id: '_bot_name', label: 'Fastly Bots', group: 'VIRTUAL' },
          ],
        },
      })
      const logged = { active_log_field_ids: ['host', 'pop', 'status'], ngwaf_configured: false }
      useBootstrapMock.mockReturnValue({ data: { ...logged, fastly_bots_available: false } })
      const { result, rerender } = renderHook(() => useDashboardCards())
      expect(Object.fromEntries(result.current.map(c => [c.id, c.inActiveFormat]))).toEqual({
        host: true,
        pop: true,
        ja3: false,
        c_type: false,
        edge_score_reason_ind: false,
      })

      for (const highScale of [logged, { ...logged, fastly_bots_available: true }]) {
        useBootstrapMock.mockReturnValue({ data: highScale })
        rerender()
        expect(result.current.find(c => c.id === '_bot_name')).toEqual({ id: '_bot_name', label: 'Fastly Bots', inActiveFormat: false })
      }
    })
  })

  describe('useFilterUrlWriteback, useFilterPayload & useTimeRange', () => {
    beforeEach(() => {
      currentPathname = '/dashboard'
      window.history.replaceState({}, '', '/dashboard')
      resetFilterStore()
    })

    it('round-trips the Edge Only toggle without adding a filter pill', () => {
      window.history.replaceState({}, '', '/dashboard?edge=true&range=1h')
      renderHook(() => useFilterUrlWriteback())
      expect(useFilterStore.getState()).toMatchObject({ edgeOnly: true, filters: [] })
      act(() => useFilterStore.getState().toggleEdgeOnly())
      expect(new URLSearchParams(window.location.search).has('edge')).toBe(false)
      act(() => useFilterStore.getState().toggleEdgeOnly())
      expect(new URLSearchParams(window.location.search).get('edge')).toBe('true')
    })

    it('re-hydrates filterStore on client-side pathname change (ingress)', () => {
      const { rerender } = renderHook(() => useFilterUrlWriteback())
      const filters = { country: { values: ['CA'], mode: 'include' } }
      window.history.replaceState({}, '', `/dashboard?filters=${encodeURIComponent(JSON.stringify(filters))}`)
      currentPathname = '/security'
      act(() => { rerender() })
      expect(useFilterStore.getState().filters).toEqual([
        expect.objectContaining({ column: 'country', value: 'CA', mode: 'include' }),
      ])
    })

    it('manages start_time, end_time, and filters URL params across range selection and resetAll', () => {
      renderHook(() => useFilterUrlWriteback())
      act(() => { useFilterStore.getState().toggleEdgeOnly() })
      let params = new URLSearchParams(window.location.search)
      expect(params.has('start_time')).toBe(false)
      expect(params.has('end_time')).toBe(false)

      act(() => {
        useFilterStore.getState().setRange('2026-06-09T17:36:00.000Z', '2026-06-10T17:36:00.000Z')
        useFilterStore.getState().addFilter('country', 'US', 'include')
      })
      params = new URLSearchParams(window.location.search)
      expect(params.get('start_time')).toBe('2026-06-09T17:36:00.000Z')
      expect(params.get('end_time')).toBe('2026-06-10T17:36:00.000Z')
      expect(params.has('filters')).toBe(true)

      act(() => { useFilterStore.getState().resetAll() })
      params = new URLSearchParams(window.location.search)
      expect(params.has('start_time')).toBe(false)
      expect(params.has('end_time')).toBe(false)
      expect(params.has('filters')).toBe(false)
    })

    it('resets stale auto range and prior unfiltered preset/custom ranges to fresh last 24h when navigating back to /dashboard, while preserving filtered ranges', () => {
      const staleEnd = new Date(Date.now() - 2 * 3600_000)
      const staleStart = new Date(staleEnd.getTime() - 24 * 3600_000)
      useFilterStore.setState({
        startTime: staleStart.toISOString(),
        endTime: staleEnd.toISOString(),
        isAutoRange: true,
        relativeRange: null,
        filters: [],
        edgeOnly: false,
      })

      const { rerender } = renderHook(() => useFilterUrlWriteback())
      currentPathname = '/admin'
      window.history.replaceState({}, '', '/admin')
      act(() => { rerender() })

      currentPathname = '/dashboard'
      window.history.replaceState({}, '', '/dashboard')
      const beforeReturnMs = Date.now()
      act(() => { rerender() })
      const afterReturn = useFilterStore.getState()
      expect(afterReturn.isAutoRange).toBe(true)
      expect(afterReturn.relativeRange).toBeNull()
      expect(Date.parse(afterReturn.endTime)).toBeGreaterThanOrEqual(beforeReturnMs - 1000)

      currentPathname = '/network'
      window.history.replaceState({}, '', '/network')
      act(() => {
        useFilterStore.getState().setRelativeRange(
          '1h',
          new Date(Date.now() - 3600_000).toISOString(),
          new Date().toISOString(),
        )
        rerender()
      })

      currentPathname = '/dashboard'
      window.history.replaceState({}, '', '/dashboard')
      act(() => { rerender() })
      const resetFromPreset = useFilterStore.getState()
      expect(resetFromPreset.relativeRange).toBeNull()
      expect(resetFromPreset.isAutoRange).toBe(true)
      expect(Date.parse(resetFromPreset.endTime) - Date.parse(resetFromPreset.startTime)).toBe(24 * 3600_000)

      currentPathname = '/network'
      window.history.replaceState({}, '', '/network')
      act(() => {
        useFilterStore.getState().setRange('2026-06-09T10:00:00.000Z', '2026-06-09T11:00:00.000Z')
        useFilterStore.getState().addFilter('country', 'US', 'include')
        rerender()
      })

      currentPathname = '/dashboard'
      window.history.replaceState({}, '', '/dashboard')
      act(() => { rerender() })
      const preserved = useFilterStore.getState()
      expect(preserved.isAutoRange).toBe(false)
      expect(preserved.startTime).toBe('2026-06-09T10:00:00.000Z')
      expect(preserved.endTime).toBe('2026-06-09T11:00:00.000Z')
    })

    it('skips redundant window.history.replaceState calls when the serialized URL is unchanged', () => {
      currentPathname = '/usage'
      window.history.replaceState({}, '', '/usage?service=svc-1')
      renderHook(() => useFilterUrlWriteback())
      const replaceSpy = vi.spyOn(window.history, 'replaceState')
      try {
        replaceSpy.mockClear()
        act(() => {
          useFilterStore.setState({
            startTime: '2026-11-29T16:00:00.000Z',
            endTime: '2026-11-30T16:00:00.000Z',
            isAutoRange: true,
            relativeRange: null,
          })
        })
        expect(replaceSpy).not.toHaveBeenCalled()

        act(() => {
          useFilterStore.getState().setRelativeRange('6h', '2026-11-30T10:00:00.000Z', '2026-11-30T16:00:00.000Z')
        })
        expect(replaceSpy).toHaveBeenCalledTimes(1)
        expect(new URLSearchParams(window.location.search).get('range')).toBe('6h')
      } finally {
        replaceSpy.mockRestore()
      }
    })

    it('does not emit transient window.history.replaceState ping-pong when navigating from a ?range=1h route to /dashboard', () => {
      currentPathname = '/usage'
      window.history.replaceState({}, '', '/usage?service=svc-1&range=1h')
      act(() => {
        useFilterStore.getState().setRelativeRange('1h', '2026-11-30T15:00:00.000Z', '2026-11-30T16:00:00.000Z')
      })
      const { rerender } = renderHook(() => useFilterUrlWriteback())

      window.history.pushState({}, '', '/dashboard?service=svc-1')
      currentPathname = '/dashboard'
      const replaceSpy = vi.spyOn(window.history, 'replaceState')
      try {
        replaceSpy.mockClear()
        act(() => {
          rerender()
        })
        expect(replaceSpy).not.toHaveBeenCalled()
        expect(window.location.search).toBe('?service=svc-1')
        expect(useFilterStore.getState().relativeRange).toBeNull()
        expect(useFilterStore.getState().isAutoRange).toBe(true)
      } finally {
        replaceSpy.mockRestore()
      }
    })

    it('useFilterPayload formats filter pills, handles includeEdgeOnly, and memoizes across renders', () => {
      const { result, rerender } = renderHook(({ includeEdge }) => useFilterPayload(includeEdge), {
        initialProps: { includeEdge: false },
      })
      expect(result.current).toEqual({})

      act(() => {
        useFilterStore.getState().addFilter('country', 'US', 'include')
        useFilterStore.getState().addFilter('status', '500', 'exclude')
        useFilterStore.setState({ edgeOnly: true })
      })
      expect(result.current.country).toEqual({ mode: 'include', values: ['US'] })
      expect(result.current.status).toEqual({ mode: 'exclude', values: ['500'] })
      expect(result.current).not.toHaveProperty('edge')

      const prevRef = result.current
      rerender({ includeEdge: false })
      expect(result.current).toBe(prevRef)

      rerender({ includeEdge: true })
      expect(result.current.edge).toEqual({ mode: 'include', values: ['true'] })

      act(() => { useFilterStore.setState({ edgeOnly: false }) })
      expect(result.current).not.toHaveProperty('edge')
    })

    it('useTimeRange returns and tracks the current time window from filterStore', () => {
      act(() => {
        useFilterStore.setState({
          startTime: '2026-07-01T00:00:00Z',
          endTime: '2026-07-02T00:00:00Z',
          compareMode: false,
          compareStartTime: null,
          compareEndTime: null,
        })
      })
      const { result } = renderHook(() => useTimeRange())
      expect(result.current).toMatchObject({
        startTime: '2026-07-01T00:00:00Z',
        endTime: '2026-07-02T00:00:00Z',
        compareMode: false,
        compareStartTime: null,
        compareEndTime: null,
      })

      act(() => {
        useFilterStore.setState({
          startTime: '2026-06-01T00:00:00Z',
          endTime: '2026-06-15T00:00:00Z',
          compareMode: true,
          compareStartTime: '2026-05-01T00:00:00Z',
          compareEndTime: '2026-05-15T00:00:00Z',
        })
      })
      expect(result.current).toMatchObject({
        startTime: '2026-06-01T00:00:00Z',
        compareMode: true,
        compareStartTime: '2026-05-01T00:00:00Z',
      })
    })
  })

  describe('AbortSignal propagation in shared hooks', () => {
    it('propagates AbortSignal from useLogFieldsCatalog, useInsightsDefaults, and useRumStatus', async () => {
      const getSpy = vi.spyOn(client, 'GET').mockResolvedValue({
        data: { fields: [], groups: [], earliest_log_at: null } as never,
        response: new Response(null, { status: 200 }),
      })
      const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValue(
        Response.json({ enabled: true }),
      )

      const { useRumStatus } = await import('@/hooks/useDashboardCards')
      const qc = createTestQueryClient()
      qc.setQueryData(queryKeys.bootstrap(), {})
      const wrapper = makeQueryWrapper(qc)

      const { result: catalog } = renderHook(() => useLogFieldsCatalog('svc-sig'), { wrapper })
      const { result: insights } = renderHook(() => useInsightsDefaults('svc-sig'), { wrapper })
      const { result: rum } = renderHook(() => useRumStatus('svc-sig'), { wrapper })

      await waitFor(() => {
        expect(catalog.current.isSuccess).toBe(true)
        expect(insights.current.windowHours).toBeTruthy()
        expect(rum.current.data).toEqual({ enabled: true })
      })

      const getCalls = getSpy.mock.calls as Array<Array<unknown>>
      expect(getCalls.some(([p, o]) => p === '/api/log-fields/catalog' && (o as { signal?: AbortSignal })?.signal instanceof AbortSignal)).toBe(true)
      expect(getCalls.some(([p, o]) => p === '/api/log-extents' && (o as { signal?: AbortSignal })?.signal instanceof AbortSignal)).toBe(true)
      expect(fetchSpy.mock.calls.some(([req]) => req instanceof Request && req.url.includes('/rum/status') && req.signal instanceof AbortSignal)).toBe(true)
    })
  })
})

describe('runEventStream, useEventStream, useServiceStream & useAdminEventStream', () => {
  beforeEach(() => {
    vi.stubGlobal('fetch', vi.fn())
    mockServiceState.activeServiceId = 'svc-1'
    mockHydrated = true
    finishHydrationCb = null
    bootstrapSettled = true
  })

  afterEach(() => {
    vi.unstubAllGlobals()
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  describe('runEventStream', () => {
    it('parses CRLF-separated frames (sse-starlette emits \\r\\n\\r\\n)', async () => {
      const frames: string[] = []
      const fetchImpl = vi
        .fn<typeof fetch>()
        .mockResolvedValue(makeStreamResponse(['data: a\r\n\r\n', 'data: b\r\n\r\n']))
      await runEventStream({
        url: 'http://test/stream',
        signal: new AbortController().signal,
        onFrame: (f) => frames.push(f),
        fetchImpl: fetchImpl,
      })
      expect(frames).toEqual(['data: a', 'data: b'])
    })

    it('parses LF and old-Mac boundaries too', async () => {
      const frames: string[] = []
      const fetchImpl = vi
        .fn<typeof fetch>()
        .mockResolvedValue(makeStreamResponse(['data: lf\n\n', 'data: mac\r\r']))
      await runEventStream({
        url: 'http://test/stream',
        signal: new AbortController().signal,
        onFrame: (f) => frames.push(f),
        fetchImpl: fetchImpl,
      })
      expect(frames).toEqual(['data: lf', 'data: mac'])
    })

    it('reassembles a frame split across chunks', async () => {
      const frames: string[] = []
      const fetchImpl = vi
        .fn<typeof fetch>()
        .mockResolvedValue(makeStreamResponse(['data: hel', 'lo\r\n\r\n']))
      await runEventStream({
        url: 'http://test/stream',
        signal: new AbortController().signal,
        onFrame: (f) => frames.push(f),
        fetchImpl: fetchImpl,
      })
      expect(frames).toEqual(['data: hello'])
    })

    it('throws EventStreamHttpError with the status on a non-2xx response', async () => {
      const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 503 }))
      await expect(
        runEventStream({
          url: 'http://test/stream',
          signal: new AbortController().signal,
          onFrame: () => {},
          fetchImpl: fetchImpl,
        }),
      ).rejects.toMatchObject({ status: 503 })
    })

    it('preserves the historical useSSE error message text', () => {
      expect(new EventStreamHttpError(500).message).toBe('HTTP error! status: 500')
    })

    it('includes API error detail in EventStreamHttpError when present in a non-2xx body', async () => {
      const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(
        new Response(JSON.stringify({ detail: { error: 'attach_endpoint_name_reserved' } }), {
          status: 400,
          headers: { 'content-type': 'application/json' },
        }),
      )
      await expect(
        runEventStream({
          url: 'http://test/stream',
          signal: new AbortController().signal,
          onFrame: () => {},
          fetchImpl: fetchImpl,
        }),
      ).rejects.toMatchObject({
        status: 400,
        message: 'HTTP error! status: 400: attach_endpoint_name_reserved',
      })
    })

    it('stops dispatching frames once isActive() goes false', async () => {
      const frames: string[] = []
      let live = true
      const fetchImpl = vi
        .fn<typeof fetch>()
        .mockResolvedValue(makeStreamResponse(['data: first\r\n\r\n', 'data: second\r\n\r\n']))
      await runEventStream({
        url: 'http://test/stream',
        signal: new AbortController().signal,
        onFrame: (f) => {
          frames.push(f)
          live = false
        },
        isActive: () => live,
        fetchImpl: fetchImpl,
      })
      expect(frames).toEqual(['data: first'])
    })

    it('fires onOpen after the reader is obtained', async () => {
      const onOpen = vi.fn()
      const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(makeStreamResponse(['data: x\r\n\r\n']))
      await runEventStream({
        url: 'http://test/stream',
        signal: new AbortController().signal,
        onOpen,
        onFrame: () => {},
        fetchImpl: fetchImpl,
      })
      expect(onOpen).toHaveBeenCalledTimes(1)
    })
  })

  describe('useEventStream', () => {
    const req: EventStreamRequest = { url: 'http://test/stream' }

    it('releases each expired retry listener before waiting again', async () => {
      vi.useFakeTimers()
      vi.mocked(fetch).mockImplementation(async () => new Response(null, { status: 503 }))
      const { unmount } = renderHook(() => useEventStream(true, req, () => {}))
      const signal = vi.mocked(fetch).mock.calls[0][1]!.signal!
      const add = vi.spyOn(signal, 'addEventListener')
      const remove = vi.spyOn(signal, 'removeEventListener')
      await act(async () => { await vi.advanceTimersByTimeAsync(3000) })
      expect(fetch).toHaveBeenCalledTimes(3)
      expect(add.mock.calls.length).toBeGreaterThanOrEqual(2)
      for (const [type, listener] of add.mock.calls.slice(0, 2)) {
        expect(remove).toHaveBeenCalledWith(type, listener)
      }
      unmount()
      await act(async () => { await vi.advanceTimersByTimeAsync(30_000) })
      expect(fetch).toHaveBeenCalledTimes(3)
    })

    it('does not fetch while disabled', async () => {
      const f = vi.fn()
      vi.stubGlobal('fetch', f)
      renderHook(() => useEventStream(false, req, () => {}))
      await new Promise((r) => setTimeout(r, 20))
      expect(f).not.toHaveBeenCalled()
    })

    it('delivers each data payload (trimmed, data: stripped) to onEvent', async () => {
      vi.stubGlobal(
        'fetch',
        vi.fn().mockResolvedValue(makeStreamResponse(['data: hello\r\n\r\n'])),
      )
      const onEvent = vi.fn()
      renderHook(() => useEventStream(true, req, onEvent))
      await waitFor(() => expect(onEvent).toHaveBeenCalledWith('hello'))
    })

    it('reaches open state on a successful connect', async () => {
      vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeNeverClosingStreamResponse(['data: x\r\n\r\n'])))
      const { result } = renderHook(() => useEventStream(true, req, () => {}))
      await waitFor(() => expect(result.current.state).toBe('open'))
    })

    it('does NOT reconnect on 401/403 (terminal auth failure)', async () => {
      const f = vi.fn().mockResolvedValue(new Response(null, { status: 403 }))
      vi.stubGlobal('fetch', f)
      renderHook(() => useEventStream(true, req, () => {}))
      await new Promise((r) => setTimeout(r, 50))
      expect(f).toHaveBeenCalledTimes(1)
    })

    it('resets to idle after a terminal auth failure', async () => {
      vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(null, { status: 401 })))
      const { result } = renderHook(() => useEventStream(true, req, () => {}))
      await waitFor(() => expect(result.current.state).toBe('idle'))
    })

    it('cancels and ignores an older request after the latest request starts', async () => {
      let resolveFirst!: (response: Response) => void
      const first = new Promise<Response>((resolve) => { resolveFirst = resolve })
      vi.stubGlobal('fetch', vi.fn()
        .mockImplementationOnce(() => first)
        .mockImplementationOnce(() => Promise.resolve(
          makeNeverClosingStreamResponse(['data: latest\r\n\r\n']),
        )))
      const events: string[] = []
      const { rerender } = renderHook(
        ({ url }) => useEventStream(true, { url }, raw => events.push(raw)),
        { initialProps: { url: 'http://test/first' } },
      )
      await waitFor(() => expect(fetch).toHaveBeenCalledTimes(1))
      rerender({ url: 'http://test/second' })
      await waitFor(() => expect(events).toEqual(['latest']))

      const staleCancel = vi.fn()
      resolveFirst(new Response(new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('data: stale\r\n\r\n'))
        },
        cancel: staleCancel,
      })))
      await act(async () => { await Promise.resolve(); await Promise.resolve() })
      expect(events).toEqual(['latest'])
      expect(staleCancel).toHaveBeenCalled()
    })

    it('reconnects with exponential backoff after a dropped connection', async () => {
      vi.useFakeTimers()
      const f = vi.fn().mockImplementation(() => Promise.resolve(new Response(null, { status: 500 })))
      vi.stubGlobal('fetch', f)
      renderHook(() => useEventStream(true, req, () => {}))

      await vi.waitFor(() => expect(f).toHaveBeenCalledTimes(1))
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000)
      })
      await vi.waitFor(() => expect(f).toHaveBeenCalledTimes(2))
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000)
      })
      expect(f).toHaveBeenCalledTimes(2)
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000)
      })
      await vi.waitFor(() => expect(f).toHaveBeenCalledTimes(3))
    })

    it('aborts the in-flight connection on unmount', async () => {
      let capturedSignal: AbortSignal | undefined
      vi.stubGlobal(
        'fetch',
        vi.fn().mockImplementation((_url: string, init: RequestInit) => {
          capturedSignal = init.signal as AbortSignal
          return Promise.resolve(makeStreamResponse(['data: x\r\n\r\n']))
        }),
      )
      const { unmount } = renderHook(() => useEventStream(true, req, () => {}))
      await waitFor(() => expect(capturedSignal).toBeDefined())
      unmount()
      expect(capturedSignal?.aborted).toBe(true)
    })
  })

  describe('useServiceStream', () => {
    it('short-circuits when enabled=false (no fetch fired)', async () => {
      renderHook(() => useServiceStream(false, '/api/x', () => {}))
      await new Promise(r => setTimeout(r, 20))
      expect(fetch).not.toHaveBeenCalled()
    })

    it('short-circuits when activeServiceId is null (no fetch fired)', async () => {
      mockServiceState.activeServiceId = null
      renderHook(() => useServiceStream(true, '/api/x', () => {}))
      await new Promise(r => setTimeout(r, 20))
      expect(fetch).not.toHaveBeenCalled()
    })

    it('parses LF (\\n\\n) event boundaries', async () => {
      vi.mocked(fetch).mockImplementation(async () =>
        makeStreamResponse(['data: alpha\n\ndata: beta\n\n']),
      )
      const events: string[] = []
      renderHook(() => useServiceStream(true, '/api/x', raw => events.push(raw)))
      await waitFor(() => expect(events).toEqual(['alpha', 'beta']))
    })

    it('parses old-Mac (\\r\\r) event boundaries', async () => {
      vi.mocked(fetch).mockImplementation(async () =>
        makeStreamResponse(['data: one\r\rdata: two\r\r']),
      )
      const events: string[] = []
      renderHook(() => useServiceStream(true, '/api/x', raw => events.push(raw)))
      await waitFor(() => expect(events).toEqual(['one', 'two']))
    })

    it('aborts the in-flight stream on unmount', async () => {
      let signal: AbortSignal | undefined
      vi.mocked(fetch).mockImplementation(async (_url, init) => {
        signal = init?.signal as AbortSignal
        return makeNeverClosingStreamResponse()
      })
      const { unmount } = renderHook(() => useServiceStream(true, '/api/x', () => {}))

      await waitFor(() => expect(fetch).toHaveBeenCalled())
      expect(signal?.aborted).toBe(false)
      act(() => unmount())
      expect(signal?.aborted).toBe(true)
    })

    it('aborts the prior stream and opens a new one when activeServiceId changes', async () => {
      const signals: AbortSignal[] = []
      const ids: string[] = []
      vi.mocked(fetch).mockImplementation(async (_url, init) => {
        const ri = init ?? {}
        signals.push(ri.signal as AbortSignal)
        ids.push((ri.headers as Record<string, string>)['x-service-id'])
        return makeNeverClosingStreamResponse()
      })
      const { rerender } = renderHook(() => useServiceStream(true, '/api/x', () => {}))

      await waitFor(() => expect(signals.length).toBe(1))
      expect(signals[0].aborted).toBe(false)

      mockServiceState.activeServiceId = 'svc-2'
      rerender()

      await waitFor(() => expect(signals.length).toBe(2))
      expect(signals[0].aborted).toBe(true)
      expect(signals[1].aborted).toBe(false)
      expect(ids).toEqual(['svc-1', 'svc-2'])
    })

    it('exponential backoff: roughly doubles per failure, capped at 30s', async () => {
      vi.useFakeTimers()
      let calls = 0
      vi.mocked(fetch).mockImplementation(async () => {
        calls += 1
        return new Response('nope', { status: 500 })
      })
      renderHook(() => useServiceStream(true, '/api/x', () => {}))

      await act(async () => { await vi.advanceTimersByTimeAsync(0) })
      expect(calls).toBe(1)

      await act(async () => { await vi.advanceTimersByTimeAsync(1_100) })
      expect(calls).toBeGreaterThanOrEqual(2)
      const afterFirstBackoff = calls

      await act(async () => { await vi.advanceTimersByTimeAsync(2_100) })
      expect(calls).toBeGreaterThan(afterFirstBackoff)
      const afterSecondBackoff = calls

      await act(async () => { await vi.advanceTimersByTimeAsync(2_500) })
      expect(calls).toBe(afterSecondBackoff)
      await act(async () => { await vi.advanceTimersByTimeAsync(1_600) })
      expect(calls).toBeGreaterThan(afterSecondBackoff)

      await act(async () => { await vi.advanceTimersByTimeAsync(8_500) })
      await act(async () => { await vi.advanceTimersByTimeAsync(16_500) })
      const callsBeforeCap = calls
      await act(async () => { await vi.advanceTimersByTimeAsync(31_000) })
      expect(calls).toBeGreaterThan(callsBeforeCap)
    })

    describe('optionalService', () => {
      it('connects with NO x-service-id when activeServiceId is null', async () => {
        mockServiceState.activeServiceId = null
        let headers: Record<string, string> | undefined
        vi.mocked(fetch).mockImplementation(async (_url, init) => {
          headers = init?.headers as Record<string, string>
          return makeNeverClosingStreamResponse()
        })
        renderHook(() => useServiceStream(true, '/api/x', () => {}, { optionalService: true }))

        await waitFor(() => expect(fetch).toHaveBeenCalled())
        expect(headers && 'x-service-id' in headers).toBe(false)
      })

      it('sends x-service-id when a service IS selected', async () => {
        mockServiceState.activeServiceId = 'svc-1'
        let headers: Record<string, string> | undefined
        vi.mocked(fetch).mockImplementation(async (_url, init) => {
          headers = init?.headers as Record<string, string>
          return makeNeverClosingStreamResponse()
        })
        renderHook(() => useServiceStream(true, '/api/x', () => {}, { optionalService: true }))

        await waitFor(() => expect(fetch).toHaveBeenCalled())
        expect(headers?.['x-service-id']).toBe('svc-1')
      })

      it('reconnects WITH the header when a service is added (null → svc-1)', async () => {
        mockServiceState.activeServiceId = null
        const signals: AbortSignal[] = []
        const ids: (string | undefined)[] = []
        vi.mocked(fetch).mockImplementation(async (_url, init) => {
          const ri = init ?? {}
          signals.push(ri.signal as AbortSignal)
          ids.push((ri.headers as Record<string, string>)['x-service-id'])
          return makeNeverClosingStreamResponse()
        })
        const { rerender } = renderHook(() =>
          useServiceStream(true, '/api/x', () => {}, { optionalService: true }),
        )

        await waitFor(() => expect(signals.length).toBe(1))
        expect(signals[0].aborted).toBe(false)

        mockServiceState.activeServiceId = 'svc-1'
        rerender()

        await waitFor(() => expect(signals.length).toBe(2))
        expect(signals[0].aborted).toBe(true)
        expect(signals[1].aborted).toBe(false)
        expect(ids).toEqual([undefined, 'svc-1'])
      })

      it('waits for the persisted store to rehydrate, then connects ONCE already scoped', async () => {
        mockHydrated = false
        mockServiceState.activeServiceId = null
        const ids: (string | undefined)[] = []
        vi.mocked(fetch).mockImplementation(async (_url, init) => {
          const ri = init ?? {}
          ids.push((ri.headers as Record<string, string>)['x-service-id'])
          return makeNeverClosingStreamResponse()
        })
        renderHook(() => useServiceStream(true, '/api/x', () => {}, { optionalService: true }))

        await new Promise(r => setTimeout(r, 20))
        expect(fetch).not.toHaveBeenCalled()

        mockHydrated = true
        mockServiceState.activeServiceId = 'svc-1'
        act(() => { finishHydrationCb?.() })

        await waitFor(() => expect(fetch).toHaveBeenCalledTimes(1))
        expect(ids).toEqual(['svc-1'])
      })
    })

    it('a successful reconnect resets the backoff counter', async () => {
      vi.useFakeTimers()
      let calls = 0
      vi.mocked(fetch).mockImplementation(async () => {
        calls += 1
        if (calls < 3) return new Response('x', { status: 500 })
        if (calls === 3) return makeStreamResponse(['data: ok\n\n'])
        return new Response('x', { status: 500 })
      })

      renderHook(() => useServiceStream(true, '/api/x', () => {}))

      await act(async () => { await vi.advanceTimersByTimeAsync(0) })
      await act(async () => { await vi.advanceTimersByTimeAsync(1_100) })
      await act(async () => { await vi.advanceTimersByTimeAsync(2_100) })
      expect(calls).toBe(3)

      await act(async () => { await vi.advanceTimersByTimeAsync(1_500) })
      expect(calls).toBe(4)
    })
  })

  function makeQc() {
    return createTestQueryClient({ queries: { gcTime: 60_000, staleTime: 0 } })
  }

  describe('useAdminEventStream', () => {
    let capturedOnEvent: ((raw: string) => void) | null = null
    let lastEnabled: boolean | undefined
    let lastPath: string | undefined
    let lastOpts: Record<string, unknown> | undefined
    let cronApply: ReturnType<typeof vi.fn<(data: unknown) => void>>
    let cronCleanup: ReturnType<typeof vi.fn<() => void>>

    beforeEach(() => {
      mockUseBootstrapSettled = true
      capturedOnEvent = null
      lastEnabled = undefined
      lastPath = undefined
      lastOpts = undefined
      bootstrapSettled = true
      mockServiceState.activeServiceId = 'svc-1'
      cronApply = vi.fn<(data: unknown) => void>()
      cronCleanup = vi.fn<() => void>()
      vi.spyOn(adminStreamHooks, 'applyShare').mockImplementation(() => {})
      vi.spyOn(adminStreamHooks, 'applySyncStatus').mockImplementation(() => {})
      vi.spyOn(adminStreamHooks, 'applySystemMetrics').mockImplementation(() => {})
      vi.spyOn(adminStreamHooks, 'makeCronRunsApplier').mockImplementation(() => ({
        apply: cronApply,
        cleanup: cronCleanup,
      }))
      vi.spyOn(adminStreamHooks, 'useServiceStream').mockImplementation(
        (enabled, path, onEvent, opts) => {
          lastEnabled = enabled
          lastPath = path
          capturedOnEvent = onEvent
          lastOpts = opts as Record<string, unknown> | undefined
          return { state: 'open' as const }
        },
      )
    })

    afterEach(() => {
      mockUseBootstrapSettled = false
    })

    it('connects to /api/admin/events/stream with sorted channels + optionalService opts', () => {
      renderHook(() => useAdminEventStream(true, ['sync-status', 'cron-runs', 'system-metrics']), {
        wrapper: makeQueryWrapper(makeQc()),
      })
      expect(lastEnabled).toBe(true)
      expect(lastPath).toBe('/api/admin/events/stream?channels=cron-runs,sync-status,system-metrics')
      expect(lastOpts).toMatchObject({ optionalService: true, cache: 'no-store' })
    })

    it('holds the stream disabled until bootstrap settles', () => {
      bootstrapSettled = false
      renderHook(() => useAdminEventStream(true, ['sync-status']), { wrapper: makeQueryWrapper(makeQc()) })
      expect(lastEnabled).toBe(false)
    })

    it('forwards enabled=false', () => {
      renderHook(() => useAdminEventStream(false, ['sync-status']), { wrapper: makeQueryWrapper(makeQc()) })
      expect(lastEnabled).toBe(false)
    })

    it('demuxes sync-status envelope to applySyncStatus(qc, serviceId, data)', () => {
      renderHook(() => useAdminEventStream(true, ['sync-status']), { wrapper: makeQueryWrapper(makeQc()) })
      const data = { local_rows: 5 }
      act(() => capturedOnEvent!(JSON.stringify({ channel: 'sync-status', data })))
      expect(adminStreamHooks.applySyncStatus).toHaveBeenCalledWith(expect.anything(), 'svc-1', data)
    })

    it('demuxes system-metrics envelope to applySystemMetrics(qc, serviceId, data)', () => {
      renderHook(() => useAdminEventStream(true, ['system-metrics']), { wrapper: makeQueryWrapper(makeQc()) })
      const data = { health_snapshot: { status: 'ok' } }
      act(() => capturedOnEvent!(JSON.stringify({ channel: 'system-metrics', data })))
      expect(adminStreamHooks.applySystemMetrics).toHaveBeenCalledWith(expect.anything(), 'svc-1', data)
    })

    it('demuxes cron-runs envelope to the cron applier', () => {
      renderHook(() => useAdminEventStream(true, ['cron-runs']), { wrapper: makeQueryWrapper(makeQc()) })
      const data = { task: 'sync', status: 'success' }
      act(() => capturedOnEvent!(JSON.stringify({ channel: 'cron-runs', data })))
      expect(cronApply).toHaveBeenCalledWith(data)
    })

    it('demuxes share envelope to applyShare(qc, data)', () => {
      renderHook(() => useAdminEventStream(true, ['share']), { wrapper: makeQueryWrapper(makeQc()) })
      const data = { sharing_active: true, active_session_count: 1 }
      act(() => capturedOnEvent!(JSON.stringify({ channel: 'share', data })))
      expect(adminStreamHooks.applyShare).toHaveBeenCalledWith(expect.anything(), data)
    })

    it('ignores malformed envelopes and unknown channels without throwing', () => {
      renderHook(() => useAdminEventStream(true, ['sync-status']), { wrapper: makeQueryWrapper(makeQc()) })
      expect(() => act(() => capturedOnEvent!('not-json'))).not.toThrow()
      expect(() => act(() => capturedOnEvent!(JSON.stringify({ channel: 'mystery', data: {} })))).not.toThrow()
      expect(adminStreamHooks.applySyncStatus).not.toHaveBeenCalled()
      expect(adminStreamHooks.applySystemMetrics).not.toHaveBeenCalled()
      expect(cronApply).not.toHaveBeenCalled()
    })

    it('omits service header for global-only channels so activeServiceId hydration does not reconnect SSE', () => {
      renderHook(() => useAdminEventStream(true, ['ingest-status']), { wrapper: makeQueryWrapper(makeQc()) })
      expect(adminStreamHooks.useServiceStream).toHaveBeenCalledWith(
        true,
        '/api/admin/events/stream?channels=ingest-status',
        expect.any(Function),
        { cache: 'no-store', optionalService: true, omitService: true },
      )
    })

    it('sets optionalService=false for service-scoped channels when bootstrap lists services', () => {
      const qc = makeQc()
      qc.setQueryData(queryKeys.bootstrap(), {
        services: [{ service_id: 'svc-1', name: 'One' }],
        active_service_id: 'svc-1',
      })
      renderHook(() => useAdminEventStream(true, ['cron-runs', 'sync-status']), {
        wrapper: makeQueryWrapper(qc),
      })
      expect(lastOpts).toMatchObject({ optionalService: false, cache: 'no-store' })
    })
  })

  describe('useAnalystLogout', () => {
    it('wipes Cloud dashboard and ops caches both immediately AND after /api/auth/logout settles', async () => {
      const { useAnalystLogout } = await import('@/hooks/useAnalystAndServiceHooks')
      const clientMod = await import('@/lib/cloud-engine/dashboard/client')
      const opsMod = await import('@/lib/cloud-engine/telemetry/sources')

      const events: string[] = []
      let releaseServerLogout!: () => void
      const serverLogoutStarted = new Promise<void>((resolve) => {
        vi.mocked(globalThis.fetch).mockImplementation(async (input, init) => {
          const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
          expect(url).toBe('/api/auth/logout')
          expect(init?.method).toBe('POST')
          events.push('logout:request')
          resolve()
          await new Promise<void>((r) => {
            releaseServerLogout = r
          })
          events.push('logout:response')
          return Response.json({ ok: true })
        })
      })

      const clearDashSpy = vi.spyOn(clientMod, 'clearDashboardData').mockImplementation(async () => {
        events.push('clearDashboardData')
      })
      const clearOpsSpy = vi.spyOn(opsMod, 'clearOpsCaches').mockImplementation(async () => {
        events.push('clearOpsCaches')
      })
      const origLocation = window.location
      Object.defineProperty(window, 'location', {
        configurable: true,
        value: { ...origLocation, assign: vi.fn() },
      })

      setCloudModeRuntime(true)
      try {
        const { result } = renderHook(() => useAnalystLogout())
        let logoutDone = false
        let logoutPromise!: Promise<void>
        act(() => {
          logoutPromise = result.current.logout().then(() => {
            logoutDone = true
          })
        })

        await Promise.race([
          serverLogoutStarted,
          new Promise<never>((_, reject) =>
            setTimeout(() => reject(new Error('Expected /api/auth/logout to start')), 1000),
          ),
        ])
        await new Promise((r) => setTimeout(r, 15))
        // Immediate wipe ran while server logout is still in flight:
        expect(clearDashSpy).toHaveBeenCalledTimes(1)
        expect(clearOpsSpy).toHaveBeenCalledTimes(1)
        expect(logoutDone).toBe(false)

        releaseServerLogout()
        await act(async () => {
          await logoutPromise
        })

        // Post-logout final wipe MUST run AFTER server session revocation settles!
        expect(clearDashSpy).toHaveBeenCalledTimes(2)
        expect(clearOpsSpy).toHaveBeenCalledTimes(2)
        const respIdx = events.indexOf('logout:response')
        expect(respIdx).toBeGreaterThanOrEqual(0)
        expect(events.lastIndexOf('clearDashboardData')).toBeGreaterThan(respIdx)
        expect(events.lastIndexOf('clearOpsCaches')).toBeGreaterThan(respIdx)
      } finally {
        setCloudModeRuntime(false)
        clearDashSpy.mockRestore()
        clearOpsSpy.mockRestore()
        Object.defineProperty(window, 'location', {
          configurable: true,
          value: origLocation,
        })
      }
    })
  })

  describe('useCapabilities', () => {
    it('returns bootstrapData.capabilities when present and falls back to isCloudMode defaults before bootstrap settles', () => {
      setCloudModeRuntime(false)
      const qc1 = createTestQueryClient({ queries: { gcTime: Infinity } })
      const { result: hsDefault } = renderHook(() => useCapabilities(), {
        wrapper: makeQueryWrapper(qc1),
      })
      expect(hsDefault.current).toMatchObject({
        edition: 'high_scale',
        auth_mode: 'share_passcode_oauth',
        heartbeat_required: true,
        alerts: true,
      })

      setCloudModeRuntime(true)
      const qc2 = createTestQueryClient({ queries: { gcTime: Infinity } })
      const { result: cloudDefault } = renderHook(() => useCapabilities(), {
        wrapper: makeQueryWrapper(qc2),
      })
      expect(cloudDefault.current).toMatchObject({
        edition: 'cloud',
        auth_mode: 'passkey',
        heartbeat_required: false,
        alerts: false,
        ngwaf_workspaces: true,
      })

      setCloudModeRuntime(false)
      const qc3 = createTestQueryClient({ queries: { gcTime: Infinity } })
      qc3.setQueryData(queryKeys.bootstrap(), {
        capabilities: {
          edition: 'cloud',
          auth_mode: 'passkey',
          alerts: false,
          operational_logs: false,
          postgres_metadata_storage: false,
          ngwaf_workspaces: true,
          sqlite_debug_profiler: false,
          fos_multi_service_restore: false,
          heartbeat_required: false,
          browser_parquet_cache: true,
          realtime_error_sse: false,
          quarantine_line_evidence: false,
          query_engine: 'duckdb_wasm',
          inprocess_ingest_scheduler: false,
          cdn_proxy_provisioning: false,
          native_service_reconcile: true,
          min_log_period_seconds: 60,
          analytics_rollup_first: true,
        },
      })
      const { result: fromBootstrap } = renderHook(() => useCapabilities(), {
        wrapper: makeQueryWrapper(qc3),
      })
      expect(fromBootstrap.current).toMatchObject({
        edition: 'cloud',
        auth_mode: 'passkey',
        heartbeat_required: false,
      })
    })
  })
})
