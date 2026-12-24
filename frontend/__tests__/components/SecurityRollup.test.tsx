/**
 * @vitest-environment jsdom
 */
import { createTestQueryClient, renderWithQuery } from '@/__tests__/helpers/page-smoke'
import { cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { server } from '@/__tests__/helpers/msw/handlers'
import { getApiBase } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import SecurityClient from '@/app/security/_sections/SecurityClient'
import { useFilterStore, useServiceStore, useTimezoneStore } from '@/stores/filterStore'

const layout = vi.hoisted(() => ({ filterPayload: {} as Record<string, unknown> }))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>{props.children({
      activeServiceId: 'svc-1', startTime: '2027-01-15T08:00:00Z', endTime: '2027-01-15T10:00:00Z',
      filterPayload: layout.filterPayload, timezone: 'UTC', intervalButtons: null, bucketSeconds: 3600,
    })}</div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))
vi.mock('@/lib/cloud-engine/dashboard/client', () => ({ setDashboardCacheIdentity: vi.fn() }))

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: ({ data }: { data: Array<{ x?: unknown[]; y?: unknown[] }> }) => (
    <div data-testid="plot">{data.map((trace) => JSON.stringify([trace.x, trace.y])).join('|')}</div>
  ),
}))

const ALL_SECTIONS = [
  'ngwaf_verified_bots', 'ngwaf_verified_bots_ts', 'wellknown_bots', 'bot_efficiency', 'tls_fingerprints',
  'fingerprint_coverage', 'req_size_dist', 'top_ips_header', 'ipv6_adoption', 'proxy_dist', 'conn_reuse_dist', 'proxies',
]
const WAF_ACTIVITY_SECTIONS = ALL_SECTIONS.filter((s) => s !== 'proxies')

const summaryAnswer = {
  ngwaf_configured: false, ngwaf_verified_bots: [], ngwaf_verified_bots_ts: [],
  wellknown_bots: [], bot_efficiency: [], top_ips_header: [],
  tls_fingerprints: [{ fingerprint: 'abc123', ip_count: 12, request_count: 1234 }],
  fingerprint_coverage: { tls_ciphers_sha: 0.5 },
  req_size_dist: [{ bucket: '0-256B', count: 7 }],
  ipv6_adoption: [{ time: '2027-01-15T08:00:00.000Z', pct: 12.5 }],
  proxy_dist: [{ type: 'vpn', count: 9 }],
  conn_reuse_dist: [{ bucket: '2-5', count: 3 }],
}

const meta = {
  data_from: '2027-01-15T08:00:00.000Z', data_through: '2027-01-15T09:45:00.000Z',
  approximate: ['tls_fingerprints.ip_count', 'bot_efficiency.referrals'],
  lower_bound: ['tls_fingerprints.request_count', 'req_size_dist', 'proxy_dist', 'wellknown_bots'],
}

function recordPosts(answer: (sections: string[] | undefined) => Promise<unknown> | unknown) {
  const sections: (string[] | undefined)[] = []
  server.use(http.post(`${getApiBase()}/api/security/aggregates`, async ({ request }) => {
    const body = await request.json() as { sections?: string[] }
    sections.push(body.sections)
    return HttpResponse.json(await answer(body.sections) as Record<string, unknown>)
  }))
  return sections
}

beforeEach(() => {
  useTimezoneStore.setState({ timezone: 'UTC' })
  layout.filterPayload = {}
  window.history.replaceState(null, '', '/security')
})

afterEach(() => {
  setCloudModeRuntime(false)
  cleanup()
})

describe('SecurityClient on Cloud', () => {
  it('fetches all WAF Activity sections in a single POST with ≈ and ≥ marks', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts(() => ({ ...summaryAnswer, rollup: meta }))
    renderWithQuery(<SecurityClient />, { withNuqs: true })

    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(slot).toBeEmptyDOMElement()
    expect(await within(slot).findByText(/Data through 09:45/)).toBeInTheDocument()
    const row = (await screen.findByText('abc123')).closest('tr')!
    expect(within(row).getByText('≈12')).toBeInTheDocument()
    expect(within(row).getByText('≥1,234')).toBeInTheDocument()
    expect(screen.getByText('Well-Known Bots (≥ counts)')).toBeInTheDocument()
    expect(screen.getByText('Bot & Crawler Cost vs. Referrals (≈ referrals)')).toBeInTheDocument()
    expect(screen.getByText('Request Header Size Distribution (≥ counts)')).toBeInTheDocument()
    expect(screen.getByText('Proxy/Anonymizer Breakdown (≥ counts)')).toBeInTheDocument()
    expect(screen.getByText('Connection Reuse (Requests per Connection)')).toBeInTheDocument()
    expect(screen.getAllByTestId('plot').map((plot) => plot.textContent)).toContain(JSON.stringify([['0-256B'], [7]]))
    expect(sections).toEqual([WAF_ACTIVITY_SECTIONS])
  })

  it('keeps one raw read, with no summary labels, when a filter is applied', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const sections = recordPosts(() => ({ ...summaryAnswer, wellknown_bots: [], bot_efficiency: [], top_ips_header: [] }))
    renderWithQuery(<SecurityClient />, { withNuqs: true })

    const row = (await screen.findByText('abc123')).closest('tr')!
    expect(within(row).getByText('12')).toBeInTheDocument()
    expect(within(row).getByText('1,234')).toBeInTheDocument()
    expect(screen.getByText('Request Header Size Distribution')).toBeInTheDocument()
    expect(sections).toEqual([WAF_ACTIVITY_SECTIONS])
    expect(screen.queryByText(/Data through/)).not.toBeInTheDocument()
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
  })

  it('defers proxies section until the Proxy Watchdog tab is active on Cloud', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const sections = recordPosts(() => ({ ...summaryAnswer, wellknown_bots: [], bot_efficiency: [], top_ips_header: [], proxies: [] }))
    renderWithQuery(<SecurityClient />, { withNuqs: true })

    await screen.findByText('abc123')
    expect(sections).toEqual([WAF_ACTIVITY_SECTIONS])
    fireEvent.click(screen.getByRole('tab', { name: 'VPN & Proxy Watchdog' }))
    await waitFor(() => {
      expect(sections).toContainEqual(['proxies'])
    })
  })

  it('waits for pending bootstrap active log fields before fetching /api/security/aggregates so opt-in tls_ciphers does not cause duplicate fetches', async () => {
    setCloudModeRuntime(true)
    useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true })
    const queryClient = createTestQueryClient({ queries: { retry: false, staleTime: 60_000 } })
    let releaseBootstrap!: () => void
    const bootstrapGate = new Promise<void>((resolve) => { releaseBootstrap = resolve })
    const sections: (string[] | undefined)[] = []
    server.use(
      http.get(`${getApiBase()}/api/bootstrap`, async () => {
        await bootstrapGate
        return HttpResponse.json({
          runtime_mode: 'cloud',
          active_service_id: 'svc-1',
          services: [{ service_id: 'svc-1', name: 'Demo', active_log_field_ids: ['tls_cipher', 'tls_ciphers_sha'] }],
          settings: {},
        })
      }),
      http.post(`${getApiBase()}/api/security/aggregates`, async ({ request }) => {
        const body = await request.json() as { sections?: string[] }
        sections.push(body.sections)
        return HttpResponse.json({ ...summaryAnswer, tls_ciphers: [], rollup: meta })
      }),
    )

    try {
      renderWithQuery(<SecurityClient />, { queryClient, withNuqs: true })
      await new Promise((r) => setTimeout(r, 20))
      expect(sections).toEqual([])

      releaseBootstrap()
      await screen.findByText('abc123')
      expect(sections).toEqual([[...WAF_ACTIVITY_SECTIONS, 'tls_ciphers']])
    } finally {
      useServiceStore.setState({ activeServiceId: null, isInitialized: false })
    }
  })
})

describe('SecurityClient High-Scale SSR key alignment', () => {
  it('reuses the SSR-seeded main security cache when tls_cipher is active and fetches only tls_ciphers', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2027-01-15T10:00:00Z') })
    setCloudModeRuntime(false)
    useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true })
    const prevFilterState = useFilterStore.getState()
    useFilterStore.setState({
      relativeRange: '24h',
      isAutoRange: true,
      startTime: '2027-01-14T10:00:00Z',
      endTime: '2027-01-15T10:00:00Z',
    })
    const queryClient = createTestQueryClient({ queries: { retry: false, staleTime: 60_000 } })
    queryClient.setQueryData(
      ['bootstrap'],
      {
        runtime_mode: 'high_scale',
        active_service_id: 'svc-1',
        services: [{ service_id: 'svc-1', name: 'Demo', active_log_field_ids: ['tls_cipher', 'tls_ciphers_sha'] }],
        settings: {},
      },
    )
    const nowIso = '2027-01-15T10:00:00Z'
    queryClient.setQueryData(
      ['security', 'aggregates', 'svc-1', '24h', nowIso, {}, 3600, false],
      summaryAnswer,
    )
    const bundleCalls: (string[] | null)[] = []
    server.use(
      http.get(`${getApiBase()}/api/security/bundle`, ({ request }) => {
        const url = new URL(request.url)
        bundleCalls.push(url.searchParams.getAll('sections'))
        return HttpResponse.json({
          tls_ciphers: [{ cipher: 'TLS_AES_128_GCM_SHA256', ip_count: 4, request_count: 40, share_pct: 100 }],
        })
      }),
    )

    try {
      renderWithQuery(<SecurityClient nowServerStr="2027-01-15T10:00:00.000Z" />, { queryClient, withNuqs: true })
      expect(await screen.findByText('TLS_AES_128_GCM_SHA256')).toBeInTheDocument()
      expect(bundleCalls).toEqual([['tls_ciphers']])
    } finally {
      vi.useRealTimers()
      useFilterStore.setState(prevFilterState)
      useServiceStore.setState({ activeServiceId: null, isInitialized: false })
    }
  })

  it('preserves seeded core security sections when High-Scale optInQuery resolves with default-empty fields', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2027-01-15T10:00:00Z') })
    setCloudModeRuntime(false)
    useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true })
    const prevFilterState = useFilterStore.getState()
    useFilterStore.setState({
      relativeRange: '24h',
      isAutoRange: true,
      startTime: '2027-01-14T10:00:00Z',
      endTime: '2027-01-15T10:00:00Z',
    })
    const queryClient = createTestQueryClient({ queries: { retry: false, staleTime: 60_000 } })
    queryClient.setQueryData(
      ['bootstrap'],
      {
        runtime_mode: 'high_scale',
        active_service_id: 'svc-1',
        services: [{ service_id: 'svc-1', name: 'Demo', active_log_field_ids: ['tls_cipher'] }],
        settings: {},
      },
    )
    const nowIso = '2027-01-15T10:00:00Z'
    queryClient.setQueryData(
      ['security', 'aggregates', 'svc-1', '24h', nowIso, {}, 3600, false],
      {
        ...summaryAnswer,
        wellknown_bots: [{ id: 'googlebot', name: 'Googlebot', category: 'Search', request_count: 15, verified_count: 15, impersonator_count: 0, unverified_count: 0, pending_count: 0, verification_coverage: 100 }],
      },
    )
    server.use(
      http.get(`${getApiBase()}/api/security/bundle`, () =>
        HttpResponse.json({
          // FastAPI SecurityAggregatesResponse serializes unrequested sections as default empties.
          ...summaryAnswer,
          tls_fingerprints: [],
          wellknown_bots: [],
          proxy_dist: [],
          req_size_dist: [],
          verified_bots_ts: [],
          tls_ciphers: [{ cipher: 'TLS_CHACHA20_POLY1305_SHA256', ip_count: 3, request_count: 25, share_pct: 100 }],
        }),
      ),
    )

    try {
      renderWithQuery(<SecurityClient nowServerStr="2027-01-15T10:00:00.000Z" />, { queryClient, withNuqs: true })
      expect(await screen.findByText('TLS_CHACHA20_POLY1305_SHA256')).toBeInTheDocument()
      expect(screen.getByText('abc123')).toBeInTheDocument()
      expect(screen.getByText('Googlebot')).toBeInTheDocument()
    } finally {
      vi.useRealTimers()
      useFilterStore.setState(prevFilterState)
      useServiceStore.setState({ activeServiceId: null, isInitialized: false })
    }
  })

  it('merges opt-in tls_ciphers into the single High-Scale bundle request when no base cache is seeded', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date('2027-01-15T10:00:00Z') })
    setCloudModeRuntime(false)
    useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true })
    const prevFilterState = useFilterStore.getState()
    useFilterStore.setState({
      relativeRange: '7d',
      isAutoRange: true,
      startTime: '2027-01-08T10:00:00Z',
      endTime: '2027-01-15T10:00:00Z',
    })
    const queryClient = createTestQueryClient({ queries: { retry: false, staleTime: 60_000 } })
    let releaseBootstrap!: () => void
    const bootstrapGate = new Promise<void>((resolve) => { releaseBootstrap = resolve })
    const bundleCalls: string[][] = []
    server.use(
      http.get(`${getApiBase()}/api/bootstrap`, async () => {
        await bootstrapGate
        return HttpResponse.json({
          runtime_mode: 'high_scale',
          active_service_id: 'svc-1',
          services: [{ service_id: 'svc-1', name: 'Demo', active_log_field_ids: ['tls_cipher', 'tls_ciphers_sha'] }],
          settings: {},
        })
      }),
      http.get(`${getApiBase()}/api/security/bundle`, ({ request }) => {
        const url = new URL(request.url)
        bundleCalls.push(url.searchParams.getAll('sections'))
        return HttpResponse.json({
          ...summaryAnswer,
          tls_ciphers: [{ cipher: 'TLS_AES_128_GCM_SHA256', ip_count: 4, request_count: 40, share_pct: 100 }],
        })
      }),
    )

    try {
      renderWithQuery(<SecurityClient nowServerStr="2027-01-15T10:00:00.000Z" />, { queryClient, withNuqs: true })
      await new Promise((r) => setTimeout(r, 20))
      expect(bundleCalls).toEqual([])

      releaseBootstrap()
      expect(await screen.findByText('TLS_AES_128_GCM_SHA256')).toBeInTheDocument()
      expect(screen.getByText('abc123')).toBeInTheDocument()
      expect(bundleCalls).toEqual([[...WAF_ACTIVITY_SECTIONS, 'tls_ciphers']])
    } finally {
      vi.useRealTimers()
      useFilterStore.setState(prevFilterState)
      useServiceStore.setState({ activeServiceId: null, isInitialized: false })
    }
  })
})
