/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { act, cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { withNuqsTestingAdapter } from 'nuqs/adapters/testing'
import { http, HttpResponse } from 'msw/http'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { server } from '@/__tests__/helpers/msw/handlers'
import {
  createTestQueryClient,
  renderWithQuery,
  stubGetAnimations,
  stubIntersectionObserver,
  stubPointerCaptureAndScroll,
  stubResizeObserver,
} from '@/__tests__/helpers/page-smoke'
import { getApiBase, queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { useFilterStore, useServiceStore, useTimezoneStore } from '@/stores/filterStore'
import DashboardPageClient from '@/app/dashboard/_sections/DashboardPageClient'
import { FieldSearchDialog } from '@/components/Dashboard/TopTenTable'
import { TokenAutocomplete } from '@/components/FilterBar/TokenAutocomplete'
import { NetworkClient } from '@/app/network/_sections/NetworkClient'
import PerformanceClient from '@/app/performance/_sections/PerformanceClient'
import OriginClient from '@/app/origin/_sections/OriginClient'
import StreamingClient from '@/app/streaming/_sections/StreamingClient'
import { RumClient } from '@/app/rum/_sections/RumClient'
import FastlyValueClient from '@/app/fastly-value/_sections/FastlyValueClient'
import SessionDetailModal from '@/components/SessionDetailModal'
import SessionDetailPage from '@/app/sessions/detail/page'
import StreamDetailPage from '@/app/sessions/stream/page'

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
  stubGetAnimations()
})

const navState = vi.hoisted(() => ({
  search: '',
  pathname: '/dashboard',
}))

vi.mock('next/navigation', () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn(), prefetch: vi.fn(), back: vi.fn() }),
  useSearchParams: () => new URLSearchParams(navState.search),
  usePathname: () => navState.pathname,
}))

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())
vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))

const layoutState = vi.hoisted(() => ({
  enabled: false,
  interval: '1 hour',
  filterPayload: {} as Record<string, unknown>,
  startTime: '2027-01-15T08:00:00Z',
  endTime: '2027-01-15T10:00:00Z',
}))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: React.ComponentProps<typeof actual.ReportLayout>) => {
    if (!layoutState.enabled) return <actual.ReportLayout {...props} />
    return (
      <div>
        <div data-testid="header-actions">{props.headerActions}</div>
        {props.children({
          activeServiceId: 'svc-1',
          startTime: layoutState.startTime,
          endTime: layoutState.endTime,
          filterPayload: layoutState.filterPayload,
          timezone: 'UTC',
          trend: 'off',
          setTrend: () => {},
          intervalButtons: null,
          config: {
            spanHours: 2,
            effectiveInterval: layoutState.interval,
            validIntervals: new Set(['1 second', '1 minute', '1 hour']),
            validTrends: new Set(['off']),
          },
        } as unknown as Parameters<typeof props.children>[0])}
      </div>
    )
  }
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: ({ data }: { data: unknown[] }) => <div data-testid="plotly">{data.length}</div>,
}))

vi.mock('@/components/Map/ChoroplethMap', () => ({
  ChoroplethMap: ({ data }: { data: Array<{ country: string; count: number }> }) => (
    <div data-testid="choropleth-map">{data.length}</div>
  ),
}))

vi.mock('@/components/Map/NetworkMap', () => ({
  NetworkMap: ({
    data,
    onBucketChange,
    onAsnChange,
  }: {
    data?: { cities?: unknown[] }
    onBucketChange?: (b: number) => void
    onAsnChange?: (a: string) => void
  }) => (
    <div data-testid="network-map">
      <span>{data?.cities?.length ?? 0} cities</span>
      <button type="button" onClick={() => onBucketChange?.(900)}>change-bucket</button>
      <button type="button" onClick={() => onAsnChange?.('64500')}>change-asn</button>
    </div>
  ),
}))

function seedBootstrap(queryClient: ReturnType<typeof createTestQueryClient>, cloud = false) {
  queryClient.setQueryData(queryKeys.bootstrap(), {
    runtime_mode: cloud ? 'cloud' : 'high_scale',
    active_service_id: 'svc-1',
    services: [{ service_id: 'svc-1', name: 'Test Service', active_log_field_ids: ['status', 'country', 'url', 'pop', 'ottfb', 'oip'] }],
    active_log_field_ids: ['status', 'country', 'url', 'pop', 'ottfb', 'oip'],
    user: { role: 'admin' },
    settings: {},
  })
  queryClient.setQueryData(queryKeys.logFieldsCatalog('svc-1'), {
    fields: [
      { id: 'requests', label: 'Requests', group: 'METRICS', unit: 'reqs' },
      { id: '5xx', label: '5xx Errors', group: 'METRICS', unit: 'reqs' },
      { id: 'status', label: 'HTTP Status', group: 'HTTP' },
      { id: 'country', label: 'Country', group: 'GEO' },
    ],
    groups: [{ id: 'METRICS', label: 'Metrics', fields: ['requests', '5xx'] }],
  })
}

beforeEach(() => {
  setCloudModeRuntime(false)
  layoutState.enabled = false
  layoutState.interval = '1 hour'
  layoutState.filterPayload = {}
  layoutState.startTime = '2027-01-15T08:00:00Z'
  layoutState.endTime = '2027-01-15T10:00:00Z'
  navState.search = ''
  navState.pathname = '/dashboard'
  useTimezoneStore.setState({ timezone: 'UTC' })
  useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true, services: [{ id: 'svc-1', name: 'Test Service' }] })
  useFilterStore.getState().resetAll()
  useFilterStore.setState({
    startTime: '2027-01-15T08:00:00Z',
    endTime: '2027-01-15T10:00:00Z',
    filters: [],
    isAutoRange: false,
    relativeRange: null,
    compareMode: false,
  })
})

afterEach(() => {
  setCloudModeRuntime(false)
  vi.useRealTimers()
  vi.unstubAllGlobals()
  server.resetHandlers()
  cleanup()
})

describe('Phase 3 refetch optimizations', () => {
  it('P3-1: switching dashboard chart metric fetches /api/dashboard/aggregates without refetching /api/dashboard/bundle', async () => {
    const user = userEvent.setup()
    const qc = createTestQueryClient()
    seedBootstrap(qc)
    let bundleCount = 0
    const aggBodies: Array<Record<string, unknown>> = []
    server.use(
      http.post(`${getApiBase()}/api/dashboard/bundle`, () => {
        bundleCount += 1
        return HttpResponse.json({
          aggregates: {
            data: { status: { total: 10, top: [{ value: '200', count: 10 }] } },
            time_series: [{ time: '2027-01-15T08:00:00Z', value: 10 }],
            map_data: [{ country: 'US', count: 10 }],
            interval: '1 hour',
            metric: 'requests',
            total_rows: 10,
            total_rows_total: 10,
            where_clause: '1=1',
          },
          top_bots: { bots: [], ngwaf_bots: [] },
        })
      }),
      http.post(`${getApiBase()}/api/dashboard/aggregates`, async ({ request }) => {
        const body = (await request.json()) as Record<string, unknown>
        aggBodies.push(body)
        return HttpResponse.json({
          data: {},
          time_series: [{ time: '2027-01-15T08:00:00Z', value: 2 }],
          map_data: [],
          interval: String(body.chart_interval ?? '1 hour'),
          metric: String(body.chart_metric ?? '5xx'),
          total_rows: 2,
          total_rows_total: 10,
          where_clause: '1=1',
        })
      }),
    )

    const NuqsWrapper = withNuqsTestingAdapter()
    renderWithQuery(<NuqsWrapper><DashboardPageClient /></NuqsWrapper>, { queryClient: qc })
    expect(await screen.findByText('200')).toBeInTheDocument()
    expect(bundleCount).toBe(1)

    await user.click(screen.getByRole('button', { name: '5xx' }))
    await waitFor(() => expect(aggBodies).toHaveLength(1))
    expect(bundleCount).toBe(1)
    expect(aggBodies[0]).toMatchObject({
      chart_metric: '5xx',
      fields: [],
      include_time_series: true,
      include_map_data: false,
    })
  })

  it('P3-2: FieldSearchDialog and TokenAutocomplete share the limit=50 field_values cache entry', async () => {
    const user = userEvent.setup()
    const qc = createTestQueryClient()
    seedBootstrap(qc)
    const calls: Array<{ field: string; search: string; limit: number }> = []
    server.use(
      http.post(`${getApiBase()}/api/dashboard/field-values`, async ({ request }) => {
        const body = (await request.json()) as { field: string; search: string; limit: number }
        calls.push(body)
        return HttpResponse.json({
          field: body.field,
          values: Array.from({ length: 15 }, (_, idx) => ({ value: `host-${idx}.example`, count: 100 - idx })),
        })
      }),
    )

    const { rerender } = renderWithQuery(
      <div>
        <FieldSearchDialog field="host" title="Host" />
        <TokenAutocomplete
          field="host"
          value="host"
          valueRegister={{ name: 'value', onChange: async () => {}, onBlur: async () => {}, ref: () => {} }}
          commonFields={[{ value: 'host', label: 'Host' }]}
          onFieldChange={() => {}}
          onSelectSuggestion={() => {}}
        />
      </div>,
      { queryClient: qc },
    )

    await waitFor(() => expect(calls).toHaveLength(1))
    expect(calls[0]).toMatchObject({ field: 'host', search: 'host', limit: 50 })
    // TokenAutocomplete displays at most 10 items even though 50 were fetched and cached.
    expect(screen.getAllByRole('button', { name: /host-\d+\.example/ })).toHaveLength(10)

    await user.click(screen.getByRole('button', { name: 'Search Host' }))
    await user.type(screen.getByPlaceholderText('Search for a Host...'), 'host')
    await waitFor(() => expect(screen.getByText('host-14.example')).toBeInTheDocument())
    expect(calls.filter((c) => c.search === 'host')).toHaveLength(1)
    rerender(<div />)
  })

  it('P3-3: NetworkClient keeps bundleQuery isolated from animBucketSeconds/regionCountry and omits buckets from unfiltered Cloud mapQuery', async () => {
    const observer = stubIntersectionObserver()
    setCloudModeRuntime(true)
    layoutState.enabled = true
    const qc = createTestQueryClient()
    seedBootstrap(qc, true)
    const bundleCalls: Array<Record<string, unknown>> = []
    const healthCalls: Array<Record<string, unknown>> = []
    const qualityCalls: Array<Record<string, unknown>> = []

    const baseHealth = {
      available: true,
      has_data: true,
      summary: { total_requests: 100, global_health_score: 90, avg_rtt_ms: 20 },
      leaderboard: [],
      metro_leaderboard: [],
      heatmap: [],
      buckets: ['2027-01-15T08:00:00Z'],
      rollup: { data_from: '2027-01-15T08:00:00Z', data_through: '2027-01-15T09:45:00Z', approximate: [], lower_bound: [] },
    }
    server.use(
      http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
        bundleCalls.push((await request.json()) as Record<string, unknown>)
        return HttpResponse.json({
          available: true,
          health: baseHealth,
          pop_health: [],
          transport: { has_transport_data: false, protocol_distribution: [] },
        })
      }),
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        healthCalls.push((await request.json()) as Record<string, unknown>)
        return HttpResponse.json({
          ...baseHealth,
          cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }],
          map_buckets: [],
        })
      }),
      http.post(`${getApiBase()}/api/network-quality`, async ({ request }) => {
        qualityCalls.push((await request.json()) as Record<string, unknown>)
        return HttpResponse.json({
          available: true,
          has_data: true,
          by_country: [],
          by_asn: [],
          by_region: [],
          by_pop: [],
          countries: ['US', 'GB'],
          scatter: [],
        })
      }),
    )

    renderWithQuery(<NetworkClient />, { queryClient: qc, withNuqs: true })
    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(bundleCalls).toHaveLength(1)
    expect(healthCalls).toMatchObject([{ sections: ['cities', 'map_buckets'], bucket_seconds: 300 }])
    expect(qualityCalls).toHaveLength(1)

    fireEvent.click(screen.getByRole('button', { name: 'change-bucket' }))
    await waitFor(() => expect(healthCalls).toMatchObject([
      { sections: ['cities', 'map_buckets'], bucket_seconds: 300 },
      { sections: ['cities', 'map_buckets'], bucket_seconds: 900 },
    ]))
    expect(bundleCalls).toHaveLength(1)

    fireEvent.change(await screen.findByLabelText('Region breakdown country'), { target: { value: 'GB' } })
    await waitFor(() => expect(qualityCalls).toHaveLength(2))
    expect(qualityCalls[1]?.region_country).toBe('GB')
    expect(healthCalls).toHaveLength(2)
    expect(bundleCalls).toHaveLength(1)

    act(() => observer.fire(true))
    await waitFor(() => expect(healthCalls).toHaveLength(3))
    expect(healthCalls[2]?.sections).toEqual(['shielding_analysis'])
    expect(bundleCalls).toHaveLength(1)
  })

  it('P3-4: PerformanceClient uses topUrlsOverrideQuery (sections: [top_urls]) for non-p50 sort_by without refetching other sections', async () => {
    layoutState.enabled = true
    const qc = createTestQueryClient({ queries: { staleTime: 60_000 } })
    seedBootstrap(qc)
    const perfCalls: Array<{ sections?: string[]; sort_by?: string }> = []
    server.use(
      http.post(`${getApiBase()}/api/performance/aggregates`, async ({ request }) => {
        const body = (await request.json()) as { sections?: string[]; sort_by?: string }
        perfCalls.push(body)
        if (body.sections?.includes('top_urls')) {
          return HttpResponse.json({
            top_urls: [
              { url: '/high-avg', requests: 20, avg: 250, p50: 200, p95: 300, p99: 320 },
              { url: '/high-p50', requests: 20, avg: 100, p50: 400, p95: 420, p99: 500 },
            ],
          })
        }
        return HttpResponse.json({
          top_urls: [
            { url: '/high-p50', requests: 20, avg: 100, p50: 400, p95: 420, p99: 500 },
          ],
          top_asns: [],
          ttl_dist: [],
          scatter: [],
          waterfall: { avg: null },
        })
      }),
    )

    const NuqsAvg = withNuqsTestingAdapter({ searchParams: '?sort_by=avg' })
    renderWithQuery(<NuqsAvg><PerformanceClient /></NuqsAvg>, { queryClient: qc })
    await waitFor(() => expect(screen.getByText('/high-avg')).toBeInTheDocument())
    expect(perfCalls).toHaveLength(2)
    expect(perfCalls.find((c) => c.sections === undefined)).toMatchObject({ sort_by: 'p50' })
    expect(perfCalls.find((c) => c.sections?.includes('top_urls'))).toMatchObject({ sort_by: 'avg', sections: ['top_urls'] })

    const rows = screen.getAllByRole('row')
    expect(within(rows[1]).getByText('/high-avg')).toBeInTheDocument()
    expect(within(rows[2]).getByText('/high-p50')).toBeInTheDocument()

    // Changing to sort_by=p50 in the same queryClient hits the cached distQuery entry (0 extra POSTs).
    cleanup()
    const NuqsP50 = withNuqsTestingAdapter({ searchParams: '?sort_by=p50' })
    renderWithQuery(<NuqsP50><PerformanceClient /></NuqsP50>, { queryClient: qc })
    await waitFor(() => expect(screen.getByText('/high-p50')).toBeInTheDocument())
    expect(perfCalls).toHaveLength(2)
    const p50Rows = screen.getAllByRole('row')
    expect(within(p50Rows[1]).getByText('/high-p50')).toBeInTheDocument()

    // Changing to sort_by=p95 fetches ONLY sections: ['top_urls'] without refetching distQuery.
    cleanup()
    const NuqsP95 = withNuqsTestingAdapter({ searchParams: '?sort_by=p95' })
    renderWithQuery(<NuqsP95><PerformanceClient /></NuqsP95>, { queryClient: qc })
    await waitFor(() => expect(perfCalls).toHaveLength(3))
    expect(perfCalls[2]).toMatchObject({ sort_by: 'p95', sections: ['top_urls'] })
  })

  it('P3-5: OriginClient keeps summary sections in rollupQuery when 1 second interval is selected', async () => {
    setCloudModeRuntime(true)
    layoutState.enabled = true
    layoutState.interval = '1 hour'
    const qc = createTestQueryClient()
    seedBootstrap(qc, true)
    const calls: Array<{ sections?: string[]; bucket_minutes?: number }> = []
    server.use(
      http.post(`${getApiBase()}/api/origin/aggregates`, async ({ request }) => {
        const body = (await request.json()) as { sections?: string[]; bucket_minutes?: number }
        calls.push(body)
        return HttpResponse.json({
          has_data: true,
          summary: { has_data: true, total_misses: 5, total_passes: 0, ottfb_p50_ms: 20, ottfb_p95_ms: 80 },
          timeseries: { has_data: true, series: [{ time: '2027-01-15T08:00:00Z', value: 80 }] },
          slow_urls: { has_data: false, rows: [] },
          status_codes: { has_data: false, rows: [] },
          path_breakdown: { has_data: false, shielding_detected: false, rows: [] },
          pop_latency: { has_data: false, requires_group_c: false, rows: [] },
          ip_health: { has_data: false, rows: [] },
          rollup: { data_from: '2027-01-15T08:00:00Z', data_through: '2027-01-15T09:45:00Z', approximate: [], lower_bound: [] },
        })
      }),
    )

    const { rerender } = renderWithQuery(<OriginClient />, { queryClient: qc, withNuqs: true })
    await waitFor(() => expect(calls).toHaveLength(1))
    expect(calls[0]?.sections).toHaveLength(7)

    layoutState.interval = '1 second'
    rerender(<OriginClient />)
    await waitFor(() => expect(calls).toHaveLength(2))
    expect(calls[1]?.sections).toEqual(['timeseries'])
  })

  it('P3-6: StreamingClient disables 30s background polling on extendedQuery', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    layoutState.enabled = true
    const qc = createTestQueryClient()
    seedBootstrap(qc)
    const sectionCalls: Array<string[] | undefined> = []
    server.use(
      http.post(`${getApiBase()}/api/cmcd/aggregates`, async ({ request }) => {
        const body = (await request.json()) as { sections?: string[] }
        sectionCalls.push(body.sections)
        if (body.sections?.includes('bitrate_ladder')) {
          return HttpResponse.json({
            available: true,
            has_data: true,
            bitrate_ladder: [{ tier: '1080p', session_count: 1, request_count: 5, avg_bitrate: 3000, rebuffer_rate: 0 }],
            stream_type_dist: [{ stream_type: 'v', session_count: 1, request_count: 5 }],
          })
        }
        return HttpResponse.json({
          available: true,
          has_data: true,
          overview: { active_sessions: 1, peak_viewers: 1, avg_session_duration: 10, rebuffer_rate: 0, avg_bitrate: 3000, avg_buffer_length: 1000, median_throughput: 5000 },
          bitrate_ladder: [],
          stream_type_dist: [],
          partial_sections: ['bitrate_ladder', 'stream_type_dist'],
        })
      }),
    )

    renderWithQuery(<StreamingClient />, { queryClient: qc, withNuqs: true })
    await waitFor(() => expect(sectionCalls.some((s) => s?.includes('bitrate_ladder'))).toBe(true))
    const initialExtendedCount = sectionCalls.filter((s) => s?.includes('bitrate_ladder')).length
    expect(initialExtendedCount).toBe(1)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(65_000)
    })
    const afterExtendedCount = sectionCalls.filter((s) => s?.includes('bitrate_ladder')).length
    expect(afterExtendedCount).toBe(1)
  })

  it('P3-7: RumClient skips redundant resources_only=1 scan when analytics already provides resource timings', async () => {
    setCloudModeRuntime(true)
    const qc = createTestQueryClient()
    seedBootstrap(qc, true)
    const analyticsQueries: string[] = []
    server.use(
      http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({ enabled: true, enabled_at: '2026-01-01T00:00:00Z' }),
      ),
      http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
        analyticsQueries.push(request.url)
        return HttpResponse.json({
          no_data: false,
          beacon_count: 25,
          pageview_count: 20,
          interaction_count: 5,
          error_count: 0,
          vitals: {
            lcp: { p75: 1.5, distribution: { good: 90, needs_improvement: 10, poor: 0 } },
            cls: { p75: 0.05, distribution: { good: 95, needs_improvement: 5, poor: 0 } },
            inp: { p75: 120, distribution: { good: 90, needs_improvement: 10, poor: 0 } },
            fcp: { p75: 1.0, distribution: { good: 90, needs_improvement: 10, poor: 0 } },
            ttfb: { p75: 0.3, distribution: { good: 95, needs_improvement: 5, poor: 0 } },
          },
          trends: { timestamps: [], lcp: [], cls: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
          worst_pages: [],
          errors: [],
          environments: { browsers: {}, os: {}, devices: {} },
          slowest_urls: [{ url: '/bundle.js', requests: 10, avg: 100, p50: 90, p95: 150, p99: 180 }],
          slowest_networks: [],
        })
      }),
      http.get('/api/services/:service_id/rum/live-events', () => HttpResponse.json([])),
    )

    renderWithQuery(
      <RumClient
        serviceId="svc-1"
        startTime="2027-01-15T08:00:00Z"
        endTime="2027-01-15T10:00:00Z"
        filterPayload={{}}
        relativeRange={null}
        isAutoRange={false}
        anchor="2027-01-15T10:00:00Z"
      />,
      { queryClient: qc },
    )

    expect(await screen.findByText('/bundle.js')).toBeInTheDocument()
    await act(async () => {
      await new Promise((r) => setTimeout(r, 30))
    })
    expect(analyticsQueries).toHaveLength(1)
    expect(analyticsQueries.some((u) => new URL(u).searchParams.get('resources_only') === '1')).toBe(false)
  })

  it('P3-9: FastlyValueClient strips overview from rawSections when filteredRollup handles overview', async () => {
    setCloudModeRuntime(true)
    layoutState.enabled = true
    layoutState.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const qc = createTestQueryClient()
    seedBootstrap(qc, true)
    const sectionRequests: string[][] = []
    server.use(
      http.post(`${getApiBase()}/api/value/summary`, async ({ request }) => {
        const body = (await request.json()) as { sections: string[] }
        sectionRequests.push(body.sections)
        if (body.sections.length === 1 && body.sections[0] === 'overview') {
          return HttpResponse.json({
            overview: { total_requests: 500, origin_offload_pct: 80, total_bandwidth_bytes: 1024 },
            rollup: { data_from: '2027-01-15T08:00:00Z', data_through: '2027-01-15T09:45:00Z', approximate: [], lower_bound: [] },
          })
        }
        return HttpResponse.json({ caching: null, network: { http3_pct: 50 } })
      }),
    )

    renderWithQuery(<FastlyValueClient />, { queryClient: qc, withNuqs: true })
    await waitFor(() => expect(sectionRequests).toHaveLength(2))
    expect(sectionRequests).toEqual(expect.arrayContaining([['overview'], ['caching', 'network']]))
    expect(sectionRequests.find((s) => s.includes('caching'))).not.toContain('overview')
  })

  it('P3-10: SessionDetailModal, SessionDetailPage, and StreamDetailPage share unified query key and send x-service-id header', async () => {
    const qc = createTestQueryClient({ queries: { staleTime: 60_000 } })
    seedBootstrap(qc)
    const detailHeaders: Array<string | null> = []
    let detailPosts = 0
    server.use(
      http.post(`${getApiBase()}/api/sessions/detail`, ({ request }) => {
        detailPosts += 1
        detailHeaders.push(request.headers.get('x-service-id'))
        return HttpResponse.json({
          columns: ['timestamp', 'status', 'url', 'host', 'method', 'edge', 'cmcd_ot', 'cmcd_br', 'cmcd_bl'],
          data: [{
            timestamp: '2027-01-15T08:00:00Z',
            status: 200,
            url: '/seg1.m4s',
            host: 'video.example',
            method: 'GET',
            edge: '1',
            cmcd_ot: 'v',
            cmcd_br: 3000,
            cmcd_bl: 1200,
          }],
        })
      }),
    )

    navState.search = 'token=tok-unified&service=svc-1'
    renderWithQuery(<StreamDetailPage />, { queryClient: qc })
    await waitFor(() => expect(detailPosts).toBe(1))
    expect(detailHeaders[0]).toBe('svc-1')
    expect(qc.getQueryData(queryKeys.sessions.detail('svc-1', 'tok-unified'))).toBeDefined()

    cleanup()
    renderWithQuery(<SessionDetailPage />, { queryClient: qc })
    expect(await screen.findByRole('heading', { name: 'Request trace' })).toBeInTheDocument()

    cleanup()
    const NuqsWrapper = withNuqsTestingAdapter()
    renderWithQuery(
      <NuqsWrapper>
        <SessionDetailModal
          selectedSession={{
            ip: '192.0.2.1',
            session_token: 'tok-unified',
            session_start: '2027-01-15T08:00:00Z',
            session_end: '2027-01-15T08:05:00Z',
            is_streaming: true,
            req_count: 1,
            flagged: false,
          }}
          setSelectedSession={() => {}}
          activeServiceId="svc-1"
          data={undefined}
          labels={[]}
          labelBySid={new Map()}
          onFlagged={() => {}}
        />
      </NuqsWrapper>,
      { queryClient: qc },
    )
    expect(detailPosts).toBe(1)
  })
})
