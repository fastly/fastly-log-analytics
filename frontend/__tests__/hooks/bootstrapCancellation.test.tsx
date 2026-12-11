import { act, renderHook, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw/http'
import { afterEach, expect, it, vi } from 'vitest'
import { createTestQueryClient, makeQueryWrapper } from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'
import { useBootstrap } from '@/hooks/useBootstrap'
import { client, queryKeys } from '@/lib/api'
import { dashboardCacheIdentity } from '@/lib/cloud-engine/dashboard/sources'
import { clearDashboardData } from '@/lib/cloud-engine/dashboard/client'
import { fetchCloudMetadata, resetCloudMetadataCache } from '@/lib/cloud-engine/metadata-cache'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { opsCacheName, syncOpsCacheForSession } from '@/lib/cloud-engine/telemetry/sources'
import { useServiceStore, useSessionRoleStore } from '@/stores/filterStore'

const API_BASE = 'http://127.0.0.1:8000'
const catalog = { fields: [], groups: [] }

afterEach(async () => {
  useServiceStore.setState({ activeServiceId: null, services: [], isInitialized: false })
  useSessionRoleStore.setState({ role: undefined })
  setCloudModeRuntime(false)
  resetCloudMetadataCache()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  await clearDashboardData()
})

it.each([
  ['admin', 'canceled'], ['analyst', 'canceled'],
  ['admin', 'superseded'], ['analyst', 'superseded'],
  ['admin', 'invalid'], ['analyst', 'invalid'],
] as const)(
  'keeps current Cloud %s state after an older %s response',
  async (role, outcome) => {
    let releaseBody = () => {}
    let bodyStarted = () => {}
    const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
    const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
    let identity = 'first'
    let holdNext = true
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
      const response = await fetch(url, init)
      if (holdNext) {
        holdNext = false
        const clone = response.clone.bind(response)
        response.clone = () => {
          const copy = clone()
          const json = copy.json.bind(copy)
          copy.json = async () => {
            const parsed = await json()
            bodyStarted()
            await bodyGate
            return outcome === 'invalid' ? {} : parsed
          }
          return copy
        }
      }
      return response
    })
    server.use(http.get(`${API_BASE}/api/bootstrap`, () => HttpResponse.json({
      runtime_mode: 'cloud',
      user: { id: identity, role },
      settings: { needs_login: false },
      debug_state: {},
      log_fields_catalog: catalog,
      views: [],
      build_sha: 'test-build',
      services: [{ service_id: identity, name: identity }],
      active_service_id: identity,
      active_log_field_ids: [],
      ngwaf_configured: false,
      fastly_bots_available: true,
    })))
    setCloudModeRuntime(true)
    const controller = new AbortController()
    const old = client.GET('/api/bootstrap', { signal: controller.signal }).catch(error => error)
    await bodyReady
    if (outcome === 'canceled') controller.abort()
    identity = 'second'
    await client.GET('/api/bootstrap')
    const currentIdentity = dashboardCacheIdentity()
    releaseBody()
    await old
    expect(dashboardCacheIdentity()).toEqual(currentIdentity)
    const services = await fetchCloudMetadata('/api/services', new AbortController().signal)
    expect(await services.json()).toMatchObject({ services: [{ service_id: 'second' }] })
  },
)

it.each(['admin', 'analyst'] as const)(
  'keeps the newer High-Scale %s bootstrap stores after a canceled response',
  async (role) => {
    let releaseBody = () => {}
    let bodyStarted = () => {}
    const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
    const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
    let requestCount = 0
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
      const response = await fetch(url, init)
      if (++requestCount === 1) {
        const json = response.json.bind(response)
        response.json = async () => {
          const parsed = await json()
          bodyStarted()
          await bodyGate
          return parsed
        }
      }
      return response
    })
    server.use(http.get(`${API_BASE}/api/bootstrap`, () => {
      const first = requestCount === 0
      const id = first ? 'first' : 'second'
      const currentRole = first ? (role === 'admin' ? 'analyst' : 'admin') : role
      return HttpResponse.json({
        settings: { needs_login: false, is_remote_analyst: currentRole === 'analyst', role: currentRole },
        services: [{ service_id: id, name: id }],
        active_service_id: id,
        active_log_field_ids: [],
      })
    }))
    const qc = createTestQueryClient()
    const calls = vi.spyOn(client, 'GET')
    const { result, unmount } = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(qc) })
    await bodyReady
    const old = calls.mock.results[0].value
    await act(async () => { await qc.cancelQueries({ queryKey: queryKeys.bootstrap() }) })
    await act(async () => { await qc.invalidateQueries({ queryKey: queryKeys.bootstrap() }) })
    await waitFor(() => expect(result.current.data?.active_service_id).toBe('second'))
    await act(async () => { releaseBody(); await old })
    expect(result.current.data?.active_service_id).toBe('second')
    expect(useServiceStore.getState().services.map(service => service.id)).toEqual(['second'])
    expect(useSessionRoleStore.getState().role).toBe(role)
    unmount()
    qc.clear()
  },
)

it.each(['canceled', '503'] as const)(
  'lets an independent valid Cloud bootstrap complete when a newer request returns %s',
  async (outcome) => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  let releaseNew = () => {}
  let newStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  const newGate = new Promise<void>(resolve => { releaseNew = resolve })
  const newReady = new Promise<void>(resolve => { newStarted = resolve })
  let holdNext = true
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (holdNext) {
      holdNext = false
      const clone = response.clone.bind(response)
      response.clone = () => {
        const copy = clone()
        const json = copy.json.bind(copy)
        copy.json = async () => {
          const parsed = await json()
          bodyStarted()
          await bodyGate
          return parsed
        }
        return copy
      }
    } else {
      newStarted()
      await newGate
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => !holdNext && outcome === '503'
    ? HttpResponse.json({ detail: 'unavailable' }, { status: 503 })
    : HttpResponse.json({
    runtime_mode: 'cloud',
    user: { id: 'independent', role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services: [{ service_id: 'svc', name: 'svc' }],
    active_service_id: 'svc',
    active_log_field_ids: [],
    ngwaf_configured: false,
    fastly_bots_available: true,
    })))
  setCloudModeRuntime(true)
  const old = client.GET('/api/bootstrap')
  await bodyReady
  const controller = new AbortController()
  const canceled = client.GET('/api/bootstrap', { signal: controller.signal }).catch(error => error)
  await newReady
  if (outcome === 'canceled') controller.abort()
  releaseNew()
  await canceled
  releaseBody()
  expect((await old).response.status).toBe(200)
  expect(dashboardCacheIdentity()).toBe('independent:analyst')
  },
)

it('does not process a canceled High-Scale bootstrap error after its body is read', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    const text = response.text.bind(response)
    response.text = async () => {
      const body = await text()
      bodyStarted()
      await bodyGate
      return body
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () =>
    HttpResponse.json({ detail: { error: 'read_only' } }, { status: 403 }),
  ))
  const controller = new AbortController()
  const request = client.GET('/api/bootstrap', { signal: controller.signal }).catch(error => error)
  await bodyReady
  controller.abort()
  releaseBody()
  expect(await request).toMatchObject({ name: 'AbortError' })
})

it('does not process an older High-Scale bootstrap error after a newer success', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  let requests = 0
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (++requests === 1) {
      const text = response.text.bind(response)
      response.text = async () => {
        const body = await text()
        bodyStarted()
        await bodyGate
        return body
      }
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => requests === 0
    ? HttpResponse.json({ detail: { error: 'read_only' } }, { status: 403 })
    : HttpResponse.json({ settings: { needs_login: false }, services: [], active_service_id: null }),
  ))
  const old = client.GET('/api/bootstrap').catch(error => error)
  await bodyReady
  await client.GET('/api/bootstrap')
  releaseBody()
  expect(await old).toMatchObject({ name: 'AbortError' })
})

it('does not apply an older High-Scale bootstrap from a separate query client', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  let requests = 0
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (++requests === 1) {
      const json = response.json.bind(response)
      response.json = async () => {
        const parsed = await json()
        bodyStarted()
        await bodyGate
        return parsed
      }
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => {
    const first = requests === 0
    const role = first ? 'admin' : 'analyst'
    const id = first ? 'first' : 'second'
    return HttpResponse.json({
      settings: { needs_login: false, is_remote_analyst: !first, role },
      services: [{ service_id: id, name: id }],
      active_service_id: id,
      active_log_field_ids: [],
    })
  }))
  const oldClient = createTestQueryClient()
  const old = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(oldClient) })
  await bodyReady
  const newClient = createTestQueryClient()
  const newer = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(newClient) })
  await waitFor(() => expect(newer.result.current.data?.active_service_id).toBe('second'))
  await act(async () => { releaseBody() })
  await waitFor(() => expect(old.result.current.fetchStatus).toBe('idle'))
  expect(useSessionRoleStore.getState().role).toBe('analyst')
  expect(useServiceStore.getState().services.map(service => service.id)).toEqual(['second'])
  old.unmount()
  newer.unmount()
  oldClient.clear()
  newClient.clear()
})

it('does not delete a newer ops cache when an obsolete cleanup completes late', async () => {
  let releaseDelete = () => {}
  let deleteStarted = () => {}
  const gate = new Promise<void>(resolve => { releaseDelete = resolve })
  const ready = new Promise<void>(resolve => { deleteStarted = resolve })
  let holdNext = true
  await syncOpsCacheForSession({ userId: 'original', role: 'admin' })
  const oldBucket = opsCacheName('first', 'admin')
  const buckets = new Set([oldBucket])
  vi.stubGlobal('caches', {
    keys: async () => [...buckets],
    delete: async (key: string) => {
      if (holdNext) {
        holdNext = false
        deleteStarted()
        await gate
      }
      return buckets.delete(key)
    },
  })
  let current = true
  const old = syncOpsCacheForSession({ userId: 'first', role: 'admin' }, () => {
    if (!current) throw new DOMException('The operation was aborted.', 'AbortError')
  }).catch(error => error)
  await ready
  current = false
  await syncOpsCacheForSession({ userId: 'second', role: 'analyst' })
  const newBucket = opsCacheName('second', 'analyst')
  expect(newBucket).not.toBe(oldBucket)
  buckets.add(newBucket)
  releaseDelete()
  await old
  expect(buckets.has(newBucket)).toBe(true)
})

it('does not restore a Cloud session after logout while its bootstrap body is pending', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    const clone = response.clone.bind(response)
    response.clone = () => {
      const copy = clone()
      const json = copy.json.bind(copy)
      copy.json = async () => {
        const parsed = await json()
        bodyStarted()
        await bodyGate
        return parsed
      }
      return copy
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => HttpResponse.json({
    runtime_mode: 'cloud',
    user: { id: 'logged-out', role: 'admin' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services: [{ service_id: 'svc', name: 'svc' }],
    active_service_id: 'svc',
    active_log_field_ids: [],
    ngwaf_configured: false,
    fastly_bots_available: true,
  })))
  setCloudModeRuntime(true)
  const request = client.GET('/api/bootstrap').catch(error => error)
  await bodyReady
  await clearDashboardData()
  releaseBody()
  await request
  expect(dashboardCacheIdentity()).not.toBe('logged-out:admin')
})

it('does not suppress an older valid useBootstrap response when a newer refetch fails', async () => {
  let releaseFirst = () => {}
  let firstStarted = () => {}
  const firstGate = new Promise<void>(resolve => { releaseFirst = resolve })
  const firstReady = new Promise<void>(resolve => { firstStarted = resolve })
  let requests = 0
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (++requests === 1) {
      const json = response.json.bind(response)
      response.json = async () => {
        const parsed = await json()
        firstStarted()
        await firstGate
        return parsed
      }
    }
    return response
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => requests === 0
    ? HttpResponse.json({
        settings: { needs_login: false, is_remote_analyst: false, role: 'admin' },
        services: [{ service_id: 'svc-valid', name: 'svc-valid' }],
        active_service_id: 'svc-valid',
        active_log_field_ids: ['timestamp'],
      })
    : HttpResponse.json({ detail: 'unavailable' }, { status: 503 }),
  ))
  const oldClient = createTestQueryClient()
  const { result, unmount } = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(oldClient) })
  await firstReady

  const newerClient = createTestQueryClient()
  const newer = renderHook(() => useBootstrap(), { wrapper: makeQueryWrapper(newerClient) })
  await waitFor(() => expect(newer.result.current.isError).toBe(true), { timeout: 5000 })

  await act(async () => { releaseFirst() })
  await waitFor(() => expect(result.current.data?.active_service_id).toBe('svc-valid'))
  expect(useServiceStore.getState().services.map(service => service.id)).toEqual(['svc-valid'])
  expect(useSessionRoleStore.getState().role).toBe('admin')
  unmount()
  newer.unmount()
  oldClient.clear()
  newerClient.clear()
})
