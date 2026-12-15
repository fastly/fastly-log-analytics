import { act, renderHook, waitFor } from '@testing-library/react'
import { http, HttpResponse } from 'msw/http'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { createTestQueryClient, makeQueryWrapper } from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'
import { useCommonFilterFields } from '@/components/FilterBar/TokenAutocomplete'
import { useDashboardCards } from '@/hooks/useDashboardCards'
import { useBootstrap, useLogFieldsCatalog, useNgwafCapability } from '@/hooks/useBootstrap'
import { client, queryKeys } from '@/lib/api'
import { dashboardCacheIdentity } from '@/lib/cloud-engine/dashboard/sources'
import { resetCloudMetadataCache, resetCloudMetadataPaths } from '@/lib/cloud-engine/metadata-cache'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { useServiceStore } from '@/stores/filterStore'

vi.mock('next/navigation', () => ({
  useSearchParams: () => new URLSearchParams(),
  usePathname: () => '/dashboard',
}))

const API_BASE = 'http://127.0.0.1:8000'
const enabled = 'svc-enabled'
const disabled = 'svc-disabled'
const fields = ['waf_sig']
const catalog = {
  fields: [
    { id: '_ngwaf_bot_name', label: 'NGWAF Bot', group: 'VIRTUAL' },
    { id: 'waf_sig_ind', label: 'Signal', group: 'VIRTUAL' },
  ],
  groups: [],
}

afterEach(() => {
  useServiceStore.setState({ activeServiceId: null, services: [], isInitialized: false })
  setCloudModeRuntime(false)
  resetCloudMetadataCache()
  vi.restoreAllMocks()
})

it.each(['cloud', 'high_scale'] as const)('uses the selected %s service’s custom cards and filter fields', async edition => {
  const custom = [
    { name: 'response_1', label: 'Response header', sql_type: 'VARCHAR', show_in_dashboard: true },
    { name: 'score', label: 'Numeric score', duckdb_type: 'DOUBLE', show_in_dashboard: true },
    { name: 'filter_only', label: 'Filter only', show_in_dashboard: false },
    { name: 'card_only', label: 'Card only', show_in_dashboard: true, filterable: false },
    { name: 'removed', label: 'Removed', show_in_dashboard: true, enabled: false },
  ]
  const active = custom.filter(field => field.enabled !== false)
  const ids = active.map(field => field.name)
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: ids,
      ...(edition === 'cloud' && { log_fields: { custom_fields: custom } }) },
    { service_id: disabled, name: disabled, active_log_field_ids: ['other_field'] },
  ]
  const selectedCatalog = {
    groups: [],
    fields: active.map(field => ({
      ...field, id: field.name, group: 'custom', is_custom: true, sql_type: field.sql_type ?? field.duckdb_type ?? 'VARCHAR',
    })),
  }
  const bootstrap = {
    runtime_mode: edition, user: { id: 'test-user', role: 'admin' }, settings: { needs_login: false },
    services, active_service_id: enabled, active_log_field_ids: ids,
    log_fields_catalog: edition === 'cloud' ? { groups: [], fields: [] } : selectedCatalog,
    ...(edition === 'high_scale' && { custom_dashboard_cards: [{ id: 'response_1', label: 'Response header' }] }),
    debug_state: {}, views: [], build_sha: 'test-build', ngwaf_configured: false, fastly_bots_available: true,
  }
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
    fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
  )
  server.use(http.get(`${API_BASE}/api/bootstrap`, () => HttpResponse.json(bootstrap)))
  setCloudModeRuntime(edition === 'cloud')
  useServiceStore.setState({
    activeServiceId: enabled, isInitialized: true, services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  qc.setQueryData(queryKeys.logFieldsCatalog(disabled), {
    fields: [{ id: 'other_field', label: 'Other', group: 'custom', show_in_dashboard: true }],
  })
  const { result, unmount } = renderHook(() => ({
    cards: useDashboardCards(),
    filters: useCommonFilterFields().commonFields,
    catalog: useLogFieldsCatalog().data,
  }), { wrapper: makeQueryWrapper(qc) })
  await waitFor(() => expect(result.current.catalog).toBeDefined())
  expect(result.current.cards.map(card => [card.id, card.label, card.inActiveFormat])).toEqual([
    ['response_1', 'Response header', true], ['score', 'Numeric score', true], ['card_only', 'Card only', true],
  ])
  expect(result.current.filters.map(field => field.value)).toEqual(['response_1', 'score', 'filter_only'])
  expect(result.current.catalog?.fields?.find(field => field.id === 'score')?.sql_type).toBe('DOUBLE')
  act(() => useServiceStore.getState().setActiveServiceId(disabled))
  await waitFor(() => expect(result.current.filters.map(field => field.value)).toEqual(['other_field']))
  expect(result.current.cards).toEqual([{ id: 'other_field', label: 'Other', inActiveFormat: true }])
  unmount()
  qc.clear()
})

it('does not request capability for a service outside the bootstrap service list', () => {
  const qc = createTestQueryClient()
  qc.setQueryData(queryKeys.bootstrap(), {
    active_service_id: 'allowed',
    ngwaf_configured: true,
    services: [{ service_id: 'allowed', name: 'Allowed', active_log_field_ids: fields }],
  })
  useServiceStore.setState({
    activeServiceId: 'allowed', isInitialized: true, services: [{ id: 'allowed', name: 'Allowed' }],
  })
  const fetch = vi.spyOn(globalThis, 'fetch')
  const { result, unmount } = renderHook(
    () => useNgwafCapability(useBootstrap().data, 'not-allowed'),
    { wrapper: makeQueryWrapper(qc) },
  )
  expect(result.current).toBeNull()
  expect(fetch).not.toHaveBeenCalled()
  unmount()
  qc.clear()
})

it('does not use a Cloud capability returned for a different session', async () => {
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
    fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
  )
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const bootstrap = {
    runtime_mode: 'cloud',
    user: { id: 'first', role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services,
    active_service_id: enabled,
    active_log_field_ids: fields,
    ngwaf_configured: true,
    fastly_bots_available: true,
  }
  const scopedHeaders: Array<string | null> = []
  server.use(http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
    const scoped = new URL(request.url).searchParams.has('service_id')
    if (scoped) scopedHeaders.push(request.headers.get('x-fla-scoped-bootstrap'))
    return HttpResponse.json(scoped
      ? { ...bootstrap, user: { id: 'second', role: 'analyst' }, active_service_id: disabled }
      : bootstrap)
  }))
  setCloudModeRuntime(true)
  useServiceStore.setState({
    activeServiceId: disabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  const identity = dashboardCacheIdentity()
  qc.setQueryData(queryKeys.bootstrap(), bootstrap)
  const { result, unmount } = renderHook(
    () => useNgwafCapability(useBootstrap().data, disabled),
    { wrapper: makeQueryWrapper(qc) },
  )
  await waitFor(() => expect(qc.getQueryCache().findAll({ queryKey: ['ngwaf-bootstrap', disabled] })
    .some(query => query.state.status === 'success')).toBe(true))
  expect(result.current).toBeNull()
  expect(dashboardCacheIdentity()).toBe(identity)
  expect(scopedHeaders).toEqual([null])
  unmount()
  qc.clear()
})

it.each([
  ['Cloud', 'expired'],
  ['Cloud', 'changed'],
  ['High-Scale', 'expired'],
  ['High-Scale', 'changed'],
] as const)('refreshes shared %s bootstrap when a scoped response reports a %s session', async (edition, change) => {
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
    fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
  )
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const bootstrap = {
    ...(edition === 'Cloud' ? {
      runtime_mode: 'cloud',
      user: { id: 'first', role: 'analyst' },
      settings: { needs_login: false },
    } : {
      settings: { needs_login: false, is_remote_analyst: true, analyst_email: 'first', role: 'analyst' },
    }),
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services,
    active_service_id: enabled,
    active_log_field_ids: fields,
    ngwaf_configured: true,
    fastly_bots_available: true,
  }
  const nextSession = {
    ...bootstrap,
    ...(edition === 'Cloud' ? {
      user: change === 'expired' ? null : { id: 'second', role: 'analyst' },
      settings: { needs_login: change === 'expired' },
    } : {
      settings: change === 'expired'
        ? { needs_login: true, is_remote_analyst: true }
        : { needs_login: false, is_remote_analyst: true, analyst_email: 'second', role: 'analyst' },
    }),
    services: change === 'expired' ? [] : services,
    active_service_id: change === 'expired' ? null : enabled,
    active_log_field_ids: change === 'expired' ? [] : fields,
    ngwaf_configured: false,
  }
  const requests: string[] = []
  server.use(http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
    const scoped = new URL(request.url).searchParams.has('service_id')
    requests.push(scoped ? 'scoped' : 'shared')
    if (requests.length === 1) return HttpResponse.json(bootstrap)
    return HttpResponse.json(scoped && change === 'changed'
      ? { ...nextSession, active_service_id: disabled }
      : nextSession)
  }))
  setCloudModeRuntime(edition === 'Cloud')
  useServiceStore.setState({
    activeServiceId: disabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  qc.setQueryData(queryKeys.bootstrap(), bootstrap)
  const { result, unmount } = renderHook(
    () => useNgwafCapability(useBootstrap().data, disabled),
    { wrapper: makeQueryWrapper(qc) },
  )
  if (change === 'expired') {
    await waitFor(() => expect(qc.getQueryData<{ settings: { needs_login: boolean } }>(queryKeys.bootstrap())
      ?.settings.needs_login).toBe(true))
    expect(requests).toEqual(['shared', 'scoped', 'shared'])
  } else {
    await waitFor(() => {
      const current = qc.getQueryData<{
        user?: { id: string }
        settings: { analyst_email?: string }
      }>(queryKeys.bootstrap())
      expect(edition === 'Cloud' ? current?.user?.id : current?.settings.analyst_email).toBe('second')
    })
    await waitFor(() => expect(result.current).toBe(false))
    expect(requests).toEqual(['shared', 'scoped', 'shared', 'scoped'])
  }
  unmount()
  qc.clear()
})

it('does not abort an unrelated Cloud catalog request when resolving a capability', async () => {
  let releaseCatalog = () => {}
  const catalogGate = new Promise<void>(resolve => { releaseCatalog = resolve })
  let catalogRequested = false
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
    fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
  )
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const bootstrap = {
    runtime_mode: 'cloud',
    user: { id: 'test-user', role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services,
    active_service_id: enabled,
    active_log_field_ids: fields,
    ngwaf_configured: true,
    fastly_bots_available: true,
  }
  server.use(
    http.get(`${API_BASE}/api/log-fields/catalog`, async () => {
      catalogRequested = true
      await catalogGate
      return HttpResponse.json(catalog)
    }),
    http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
      const active = request.headers.get('x-service-id') ?? enabled
      return HttpResponse.json({ ...bootstrap, active_service_id: active, ngwaf_configured: active === enabled })
    }),
  )
  setCloudModeRuntime(true)
  useServiceStore.setState({
    activeServiceId: enabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  qc.setQueryData(queryKeys.bootstrap(), bootstrap)
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  resetCloudMetadataPaths(['/api/log-fields/catalog'])
  const catalogResult = client.GET('/api/log-fields/catalog').then(
    result => result,
    error => error,
  )
  await waitFor(() => expect(catalogRequested).toBe(true))
  act(() => useServiceStore.getState().setActiveServiceId(disabled))
  const { result, unmount } = renderHook(
    () => useNgwafCapability(useBootstrap().data, disabled),
    { wrapper: makeQueryWrapper(qc) },
  )
  await waitFor(() => expect(result.current).toBe(false))
  await act(async () => { releaseCatalog() })
  expect(await catalogResult).toMatchObject({ data: catalog })
  unmount()
  qc.clear()
})

it.each(['first', 'second'] as const)('reconciles a Cloud session change without cancelling an in-flight %s bootstrap', async (inFlightIdentity) => {
  let releaseOld = () => {}
  const gate = new Promise<void>(resolve => { releaseOld = resolve })
  let oldSignal: AbortSignal | undefined
  let sharedRequests = 0
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
    fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
  )
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const payload = (identity: string, active: string) => ({
    runtime_mode: 'cloud',
    user: { id: identity, role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services: identity === 'second'
      ? services.map(service => ({ ...service, ngwaf_configured: false }))
      : services,
    active_service_id: active,
    active_log_field_ids: fields,
    ngwaf_configured: false,
    fastly_bots_available: true,
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, async ({ request }) => {
    if (new URL(request.url).searchParams.has('service_id')) {
      return HttpResponse.json(payload('second', disabled))
    }
    sharedRequests += 1
    if (sharedRequests === 2) {
      oldSignal = request.signal
      await gate
      return HttpResponse.json(payload(inFlightIdentity, enabled))
    }
    return HttpResponse.json(payload(sharedRequests === 1 ? 'first' : 'second', enabled))
  }))
  setCloudModeRuntime(true)
  useServiceStore.setState({
    activeServiceId: enabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  const invalidations = vi.spyOn(qc, 'invalidateQueries')
  const { unmount } = renderHook(() => {
    const serviceId = useServiceStore(state => state.activeServiceId)
    return useNgwafCapability(useBootstrap().data, serviceId)
  }, { wrapper: makeQueryWrapper(qc) })
  await waitFor(() => expect(qc.getQueryData(queryKeys.bootstrap())).toBeDefined())
  act(() => { void qc.invalidateQueries({ queryKey: queryKeys.bootstrap() }) })
  await waitFor(() => expect(oldSignal).toBeDefined())
  act(() => useServiceStore.getState().setActiveServiceId(disabled))
  await waitFor(() => expect(invalidations).toHaveBeenCalledTimes(2))
  const aborted = oldSignal?.aborted
  await act(async () => { releaseOld() })
  expect(aborted).toBe(false)
  await waitFor(() => expect(qc.getQueryData<{ user: { id: string } }>(queryKeys.bootstrap())?.user.id)
    .toBe('second'))
  expect(sharedRequests).toBe(inFlightIdentity === 'first' ? 3 : 2)
  unmount()
  qc.clear()
})

it('does not restore an obsolete Cloud identity after a scoped request is cancelled', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  let identity = 'first'
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (new URL(String(url)).searchParams.has('service_id')) {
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
    }
    return response
  })
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const payload = (active: string) => ({
    runtime_mode: 'cloud',
    user: { id: identity, role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services,
    active_service_id: active,
    active_log_field_ids: fields,
    ngwaf_configured: active === enabled,
    fastly_bots_available: true,
  })
  server.use(http.get(`${API_BASE}/api/bootstrap`, ({ request }) =>
    HttpResponse.json(payload(request.headers.get('x-service-id') ?? enabled)),
  ))
  setCloudModeRuntime(true)
  useServiceStore.setState({
    activeServiceId: enabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  qc.setQueryData(queryKeys.bootstrap(), payload(enabled))
  const requests = vi.spyOn(client, 'GET')
  const { unmount } = renderHook(() => {
    const serviceId = useServiceStore(state => state.activeServiceId)
    return useNgwafCapability(useBootstrap().data, serviceId)
  }, { wrapper: makeQueryWrapper(qc) })
  act(() => useServiceStore.getState().setActiveServiceId(disabled))
  await bodyReady
  const oldRequest = requests.mock.results.at(-1)?.value
  expect(oldRequest).toBeDefined()
  act(() => useServiceStore.getState().setActiveServiceId(enabled))
  identity = 'second'
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  const newIdentity = dashboardCacheIdentity()
  let oldOutcome: unknown
  await act(async () => {
    releaseBody()
    oldOutcome = await oldRequest?.then((value: unknown) => value, (error: unknown) => error)
  })
  expect(oldOutcome).toMatchObject({ name: 'AbortError' })
  expect(dashboardCacheIdentity()).toEqual(newIdentity)
  unmount()
  qc.clear()
})

it('does not cancel unrelated Cloud metadata when a scoped response is aborted', async () => {
  let releaseBody = () => {}
  let bodyStarted = () => {}
  const bodyGate = new Promise<void>(resolve => { releaseBody = resolve })
  const bodyReady = new Promise<void>(resolve => { bodyStarted = resolve })
  let releaseCatalog = () => {}
  const catalogGate = new Promise<void>(resolve => { releaseCatalog = resolve })
  let catalogRequested = false
  const fetch = globalThis.fetch
  vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
    const url = typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input
    const response = await fetch(url, init)
    if (new URL(String(url)).searchParams.has('service_id')) {
      const clone = response.clone.bind(response)
      response.clone = () => {
        const copy = clone()
        const json = copy.json.bind(copy)
        copy.json = async () => {
          bodyStarted()
          await bodyGate
          return json()
        }
        return copy
      }
    }
    return response
  })
  const services = [
    { service_id: enabled, name: enabled, active_log_field_ids: fields },
    { service_id: disabled, name: disabled, active_log_field_ids: fields },
  ]
  const bootstrap = {
    runtime_mode: 'cloud',
    user: { id: 'test-user', role: 'analyst' },
    settings: { needs_login: false },
    debug_state: {},
    log_fields_catalog: catalog,
    views: [],
    build_sha: 'test-build',
    services,
    active_service_id: enabled,
    active_log_field_ids: fields,
    ngwaf_configured: true,
    fastly_bots_available: true,
  }
  server.use(
    http.get(`${API_BASE}/api/log-fields/catalog`, async () => {
      catalogRequested = true
      await catalogGate
      return HttpResponse.json(catalog)
    }),
    http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
      const active = request.headers.get('x-service-id') ?? enabled
      return HttpResponse.json({ ...bootstrap, active_service_id: active, ngwaf_configured: active === enabled })
    }),
  )
  setCloudModeRuntime(true)
  useServiceStore.setState({
    activeServiceId: enabled, isInitialized: true,
    services: services.map(service => ({ id: service.service_id, name: service.name })),
  })
  const qc = createTestQueryClient()
  await client.GET('/api/bootstrap', { headers: { 'x-service-id': enabled } })
  qc.setQueryData(queryKeys.bootstrap(), bootstrap)
  const requests = vi.spyOn(client, 'GET')
  const { unmount } = renderHook(() => {
    const serviceId = useServiceStore(state => state.activeServiceId)
    return useNgwafCapability(useBootstrap().data, serviceId)
  }, { wrapper: makeQueryWrapper(qc) })
  act(() => useServiceStore.getState().setActiveServiceId(disabled))
  await bodyReady
  const oldRequest = requests.mock.results.at(-1)?.value
  expect(oldRequest).toBeDefined()
  resetCloudMetadataPaths(['/api/log-fields/catalog'])
  const catalogResult = client.GET('/api/log-fields/catalog').then(result => result, error => error)
  await waitFor(() => expect(catalogRequested).toBe(true))
  act(() => useServiceStore.getState().setActiveServiceId(enabled))
  let oldOutcome: unknown
  await act(async () => {
    releaseBody()
    oldOutcome = await oldRequest?.then((value: unknown) => value, (error: unknown) => error)
    releaseCatalog()
  })
  expect(oldOutcome).toMatchObject({ name: 'AbortError' })
  expect(await catalogResult).toMatchObject({ data: catalog })
  unmount()
  qc.clear()
})

describe.each([
  ['High-Scale admin', 'high-scale', 'admin'],
  ['High-Scale analyst', 'high-scale', 'analyst'],
  ['Cloud admin', 'cloud', 'admin'],
  ['Cloud analyst', 'cloud', 'analyst'],
] as const)('%s dashboard capability on service switch', (_name, edition, role) => {
  it.each([
    [disabled, enabled],
    [enabled, disabled],
  ])('resolves %s to %s on an in-place switch', async (initial, target) => {
    const service = (id: string) => {
      const base = { service_id: id, name: id, active_log_field_ids: fields }
      if (edition === 'high-scale' && role === 'admin') {
        return { ...base, ngwaf_workspace_id: id === enabled ? 'workspace' : null }
      }
      if (edition === 'cloud' && role === 'admin') {
        return id === enabled ? { ...base, ngwaf_workspace_id: 'workspace' } : base
      }
      if (edition === 'cloud') return { ...base, ngwaf_configured: id === enabled }
      return base
    }
    const services = [service(enabled), service(disabled)]
    const bootstrapRequests: Array<{ header: string | null; query: string | null }> = []
    let holdResponse = false
    let releaseResponse = () => {}
    const responseGate = new Promise<void>(resolve => { releaseResponse = resolve })
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
      fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
    )
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, async ({ request }) => {
        const sid = request.headers.get('x-service-id')
        const query = new URL(request.url).searchParams.get('service_id')
        bootstrapRequests.push({ header: sid, query })
        if (holdResponse) await responseGate
        return HttpResponse.json({
          ...(edition === 'cloud' ? {
            runtime_mode: 'cloud',
            user: { id: 'test-user', role },
            settings: { needs_login: false },
            debug_state: {},
            log_fields_catalog: catalog,
            views: [],
            build_sha: 'test-build',
          } : {}),
          services,
          active_service_id: sid,
          active_log_field_ids: fields,
          ngwaf_configured: sid === enabled,
          fastly_bots_available: true,
        })
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(catalog)),
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
    )
    setCloudModeRuntime(edition === 'cloud')
    useServiceStore.setState({
      activeServiceId: initial,
      isInitialized: true,
      services: [{ id: enabled, name: enabled }, { id: disabled, name: disabled }],
    })
    const qc = createTestQueryClient()
    const { result, unmount } = renderHook(() => ({
      cards: useDashboardCards(),
      filters: useCommonFilterFields(),
    }), { wrapper: makeQueryWrapper(qc) })
    const cardStates = () => result.current.cards.map(card => [card.id, card.inActiveFormat])
    const ngwafFilters = () => result.current.filters.commonFields
      .filter(field => field.value === '_ngwaf_bot_name' || field.value === 'waf_sig_ind')
      .map(field => field.value)
      .sort()
    const enabledCards = [['_ngwaf_bot_name', true], ['waf_sig_ind', true]]
    const unknownCards: Array<[string, boolean]> = []

    await waitFor(() => {
      expect(bootstrapRequests).toEqual([{ header: initial, query: null }])
      expect(cardStates()).toEqual(initial === enabled ? enabledCards : [])
      expect(ngwafFilters()).toEqual(initial === enabled ? ['_ngwaf_bot_name', 'waf_sig_ind'] : [])
    })

    holdResponse = true
    act(() => useServiceStore.getState().setActiveServiceId(target))
    await waitFor(() => expect(qc.getQueryData(queryKeys.logFieldsCatalog(target))).toBeDefined())
    const knownPerService = role === 'admin' && edition === 'high-scale' || role === 'analyst' && edition === 'cloud' || target === enabled && edition === 'cloud' && role === 'admin'
    const cachedExpected = knownPerService ? (target === enabled ? enabledCards : []) : unknownCards
    await waitFor(() => expect(cardStates()).toEqual(cachedExpected), { timeout: 2000 })
    expect(ngwafFilters()).toEqual(knownPerService && target === enabled ? ['_ngwaf_bot_name', 'waf_sig_ind'] : [])
    if (!knownPerService) {
      await waitFor(() => expect(bootstrapRequests).toEqual([
        { header: initial, query: null },
        { header: target, query: target },
      ]), { timeout: 2000 })
      expect(cardStates()).toEqual(unknownCards)
      expect(ngwafFilters()).toEqual([])
      await act(async () => { releaseResponse() })
    } else {
      expect(bootstrapRequests).toEqual([{ header: initial, query: null }])
    }
    await waitFor(() => expect(cardStates()).toEqual(target === enabled ? enabledCards : []))
    expect(ngwafFilters()).toEqual(target === enabled ? ['_ngwaf_bot_name', 'waf_sig_ind'] : [])
    unmount()
    qc.clear()
  })
})

describe.each(['high-scale', 'cloud'] as const)('%s scoped bootstrap safety', (edition) => {
  const initial = 'svc-initial'
  const pending = 'svc-pending'
  const latest = 'svc-latest'
  const services = [
    { service_id: initial, name: initial, active_log_field_ids: fields },
    { service_id: pending, name: pending, active_log_field_ids: fields },
    { service_id: latest, name: latest, active_log_field_ids: fields,
      ...(edition === 'cloud' ? { ngwaf_workspace_id: 'workspace' } : {}) },
  ]
  const payload = (sid: string) => ({
    ...(edition === 'cloud' ? {
      runtime_mode: 'cloud',
      user: { id: 'test-user', role: 'admin' },
      settings: { needs_login: false },
      debug_state: {},
      log_fields_catalog: catalog,
      views: [],
      build_sha: 'test-build',
    } : {}),
    services,
    active_service_id: sid,
    active_log_field_ids: fields,
    ngwaf_configured: sid === latest,
    fastly_bots_available: true,
  })

  it('does not refresh bootstrap when no dashboard card or filter needs NGWAF', async () => {
    const plainCatalog = { fields: [{ id: 'status', label: 'Status', group: 'EDGE' }], groups: [] }
    const requests: string[] = []
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
      fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
    )
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
        const sid = request.headers.get('x-service-id') ?? initial
        requests.push(sid)
        return HttpResponse.json({ ...payload(sid), log_fields_catalog: plainCatalog })
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(plainCatalog)),
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
    )
    setCloudModeRuntime(edition === 'cloud')
    useServiceStore.setState({
      activeServiceId: initial, isInitialized: true,
      services: services.map(service => ({ id: service.service_id, name: service.name })),
    })
    const qc = createTestQueryClient()
    const { result, unmount } = renderHook(() => ({
      cards: useDashboardCards(),
      filters: useCommonFilterFields(),
    }), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(result.current.cards.map(c => c.id)).toEqual(['status']))
    act(() => useServiceStore.getState().setActiveServiceId(pending))
    await waitFor(() => expect(qc.getQueryData(queryKeys.logFieldsCatalog(pending))).toBeDefined())
    expect(result.current.cards.map(c => c.id)).toEqual(['status'])
    expect(requests).toEqual([initial])
    unmount()
    qc.clear()
  })

  it('cancels the obsolete request when the service changes again', async () => {
    let releasePending = () => {}
    const gate = new Promise<void>(resolve => { releasePending = resolve })
    let pendingSignal: AbortSignal | undefined
    const requests: string[] = []
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
      fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
    )
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, async ({ request }) => {
        const sid = request.headers.get('x-service-id') ?? initial
        requests.push(sid)
        if (sid === pending) {
          pendingSignal = request.signal
          await gate
        }
        return HttpResponse.json(payload(sid))
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(catalog)),
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
    )
    setCloudModeRuntime(edition === 'cloud')
    useServiceStore.setState({
      activeServiceId: initial, isInitialized: true,
      services: services.map(service => ({ id: service.service_id, name: service.name })),
    })
    const qc = createTestQueryClient()
    const { result, unmount } = renderHook(() => ({
      cards: useDashboardCards(),
      filters: useCommonFilterFields(),
    }), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(requests).toEqual([initial]))
    act(() => useServiceStore.getState().setActiveServiceId(pending))
    await waitFor(() => expect(requests).toEqual([initial, pending]))
    act(() => useServiceStore.getState().setActiveServiceId(latest))
    await waitFor(() => expect(pendingSignal?.aborted).toBe(true))
    await waitFor(() => expect(result.current.cards.map(c => c.inActiveFormat)).toEqual([true, true]))
    await act(async () => { releasePending() })
    expect(result.current.cards.map(c => c.inActiveFormat)).toEqual([true, true])
    expect(result.current.filters.commonFields.some(f => f.value === '_ngwaf_bot_name')).toBe(true)
    expect(requests).toEqual(edition === 'cloud' ? [initial, pending] : [initial, pending, latest])
    unmount()
    qc.clear()
  })

  it('does not duplicate a scoped refresh when an older shared bootstrap finishes', async () => {
    let releaseOld = () => {}
    const gate = new Promise<void>(resolve => { releaseOld = resolve })
    const requests: string[] = []
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
      fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
    )
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, async ({ request }) => {
        const sid = request.headers.get('x-service-id') ?? initial
        requests.push(sid)
        if (sid === initial && requests.length > 1) {
          await gate
          return HttpResponse.json({ ...payload(sid), build_sha: 'changed-build' })
        }
        return HttpResponse.json(payload(sid))
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(catalog)),
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
    )
    setCloudModeRuntime(edition === 'cloud')
    useServiceStore.setState({
      activeServiceId: initial, isInitialized: true,
      services: services.map(service => ({ id: service.service_id, name: service.name })),
    })
    const qc = createTestQueryClient()
    const { result, unmount } = renderHook(() => ({
      cards: useDashboardCards(),
      filters: useCommonFilterFields(),
    }), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(qc.getQueryData(queryKeys.bootstrap())).toBeDefined())
    act(() => { void qc.invalidateQueries({ queryKey: queryKeys.bootstrap() }) })
    await waitFor(() => expect(requests).toEqual([initial, initial]))
    act(() => useServiceStore.getState().setActiveServiceId(pending))
    await waitFor(() => expect(requests).toEqual([initial, initial, pending]))
    await waitFor(() => expect(qc.getQueryCache().findAll({ queryKey: ['ngwaf-bootstrap', pending] })
      .some(query => query.queryKey[2] !== 0 && query.state.status === 'success')).toBe(true))
    expect(result.current.cards).toEqual([])
    await act(async () => { releaseOld() })
    await waitFor(() => expect(qc.getQueryState(queryKeys.bootstrap())?.fetchStatus).toBe('idle'))
    expect(result.current.cards).toEqual([])
    expect(requests).toEqual([initial, initial, pending])
    unmount()
    qc.clear()
  })

  it('does not reuse a capability after the bootstrap identity changes', async () => {
    let identity = 'first'
    const requests: string[] = []
    const fetch = globalThis.fetch
    vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
      fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
    )
    server.use(
      http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
        const sid = request.headers.get('x-service-id') ?? initial
        requests.push(`${identity}:${sid}`)
        if (sid === pending && identity === 'second') {
          return HttpResponse.json({ detail: { error: 'service_forbidden' } }, { status: 403 })
        }
        return HttpResponse.json({
          ...payload(sid),
          ...(edition === 'cloud' ? { user: { id: identity, role: 'analyst' } } : {}),
          settings: { needs_login: false, analyst_name: identity },
          ngwaf_configured: sid === pending,
        })
      }),
      http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(catalog)),
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
    )
    setCloudModeRuntime(edition === 'cloud')
    useServiceStore.setState({
      activeServiceId: initial, isInitialized: true,
      services: services.map(service => ({ id: service.service_id, name: service.name })),
    })
    const qc = createTestQueryClient()
    const { result, unmount } = renderHook(() => useDashboardCards(), { wrapper: makeQueryWrapper(qc) })
    await waitFor(() => expect(qc.getQueryData(queryKeys.bootstrap())).toBeDefined())
    act(() => useServiceStore.getState().setActiveServiceId(pending))
    await waitFor(() => expect(result.current.map(c => c.inActiveFormat)).toEqual([true, true]))
    identity = 'second'
    act(() => {
      qc.setQueryData<Record<string, unknown>>(queryKeys.bootstrap(), old => ({
        ...old,
        ...(edition === 'cloud' ? { user: { id: identity, role: 'analyst' } } : {}),
        settings: { needs_login: false, analyst_name: identity },
      }))
    })
    await waitFor(() => expect(requests).toEqual([
      `first:${initial}`, `first:${pending}`, `second:${pending}`,
    ]))
    await waitFor(() => expect(result.current).toEqual([]))
    unmount()
    qc.clear()
  })

  it.each(['denied', 'different-service'] as const)(
    'does not use %s scoped response or retry it on rerender',
    async (responseKind) => {
      const sentinel = 'synthetic-private-error-detail'
      const requests: string[] = []
      const fetch = globalThis.fetch
      vi.spyOn(globalThis, 'fetch').mockImplementation((input, init) =>
        fetch(typeof input === 'string' && input.startsWith('/') ? new URL(input, API_BASE) : input, init),
      )
      server.use(
        http.get(`${API_BASE}/api/bootstrap`, ({ request }) => {
          const sid = request.headers.get('x-service-id') ?? initial
          requests.push(sid)
          if (sid === pending) {
            return responseKind === 'denied'
              ? HttpResponse.json({ detail: { error: 'service_forbidden', message: sentinel } }, { status: 403 })
              : HttpResponse.json(payload(latest))
          }
          return HttpResponse.json(payload(sid))
        }),
        http.get(`${API_BASE}/api/log-fields/catalog`, () => HttpResponse.json(catalog)),
        http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services })),
      )
      setCloudModeRuntime(edition === 'cloud')
      useServiceStore.setState({
        activeServiceId: initial, isInitialized: true,
        services: services.map(service => ({ id: service.service_id, name: service.name })),
      })
      const qc = createTestQueryClient()
      const { result, rerender, unmount } = renderHook(() => ({
        cards: useDashboardCards(),
        filters: useCommonFilterFields(),
        bootstrap: useBootstrap().data,
      }), { wrapper: makeQueryWrapper(qc) })
      await waitFor(() => expect(requests).toEqual([initial]))
      act(() => useServiceStore.getState().setActiveServiceId(pending))
      await waitFor(() => {
        const queries = qc.getQueryCache().findAll({ queryKey: ['ngwaf-bootstrap', pending] })
          .filter(query => query.queryKey[2] !== 0)
        expect(queries).toHaveLength(1)
        expect(queries[0].state.fetchStatus).toBe('idle')
        expect(queries[0].state.status).toBe(responseKind === 'denied' ? 'error' : 'success')
      })
      expect(result.current.cards).toEqual([])
      expect(result.current.filters.commonFields.some(f => f.value === '_ngwaf_bot_name')).toBe(false)
      expect(JSON.stringify(qc.getQueryCache().findAll({ queryKey: ['ngwaf-bootstrap'] }).map(q => q.state)))
        .not.toContain(sentinel)
      if (responseKind === 'denied') {
        const query = qc.getQueryCache().findAll({ queryKey: ['ngwaf-bootstrap', pending] })
          .find(item => item.queryKey[2] !== 0)
        expect(query?.state.error).toMatchObject({ message: 'Unable to resolve selected service capability' })
      }
      await act(async () => {
        qc.setQueryData<{ services: Array<{ service_id: string }> }>(queryKeys.bootstrap(), old => old && ({
          ...old,
          services: old.services.map(service =>
            service.service_id === pending ? { ...service, status: { rows: 1 } } : service,
          ),
        }))
      })
      await waitFor(() => {
        const service = result.current.bootstrap?.services?.find(item => item.service_id === pending)
        expect(service && Reflect.get(service, 'status')).toEqual({ rows: 1 })
      })
      rerender()
      rerender()
      expect(requests).toEqual([initial, pending])
      unmount()
      qc.clear()
    },
  )
})
