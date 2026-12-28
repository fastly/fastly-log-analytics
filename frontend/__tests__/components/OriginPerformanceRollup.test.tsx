/**
 * @vitest-environment jsdom
 */
import { createTestQueryClient, renderWithQuery } from '@/__tests__/helpers/page-smoke'
import { cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { withNuqsTestingAdapter } from 'nuqs/adapters/testing'
import { server } from '@/__tests__/helpers/msw/handlers'
import { getApiBase, queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import OriginClient from '@/app/origin/_sections/OriginClient'
import PerformanceClient from '@/app/performance/_sections/PerformanceClient'
import { useTimezoneStore } from '@/stores/filterStore'

const layout = vi.hoisted(() => ({ filterPayload: {} as Record<string, unknown>, interval: '1 hour' }))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>{props.children({
      activeServiceId: 'svc-1', startTime: '2027-01-15T08:00:00Z', endTime: '2027-01-15T10:00:00Z',
      filterPayload: layout.filterPayload, timezone: 'UTC', trend: 'off', setTrend: () => {}, intervalButtons: null,
      config: { spanHours: 2, effectiveInterval: layout.interval, validIntervals: new Set([layout.interval]), validTrends: new Set(['off']) },
    })}</div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: ({ data }: { data: Array<{ x?: unknown[]; y?: unknown[] }> }) => (
    <div data-testid="plot">{data.map((trace) => JSON.stringify([trace.x, trace.y])).join('|')}</div>
  ),
}))

const ORIGIN_SECTIONS = ['summary', 'timeseries', 'slow_urls', 'status_codes', 'path_breakdown', 'pop_latency', 'ip_health']

const meta = (approximate: string[], lowerBound: string[]) => ({
  data_from: '2027-01-15T08:00:00.000Z', data_through: '2027-01-15T09:45:00.000Z',
  approximate, lower_bound: lowerBound,
})

function recordPosts(path: string, answer: (sections: string[] | undefined) => Promise<unknown> | unknown) {
  const sections: (string[] | undefined)[] = []
  server.use(http.post(`${getApiBase()}${path}`, async ({ request }) => {
    const body = await request.json() as { sections?: string[] }
    sections.push(body.sections)
    return HttpResponse.json(await answer(body.sections) as Record<string, unknown>)
  }))
  return sections
}

const ipRow = { oip: '203.0.113.1', requests: 1234, p50_ms: 45, p95_ms: 120, error_pct: 0.5 }

const originRaw = {
  has_data: true,
  summary: { has_data: true, total_misses: 10, total_passes: 0, ottfb_p50_ms: 40, ottfb_p95_ms: 90 },
  timeseries: { has_data: false, series: [] },
  slow_urls: { has_data: false, rows: [] },
  status_codes: { has_data: false, rows: [] },
  path_breakdown: { has_data: false, shielding_detected: false, rows: [] },
  pop_latency: { has_data: false, requires_group_c: false, rows: [] },
  ip_health: { has_data: true, rows: [ipRow] },
}

beforeEach(() => {
  useTimezoneStore.setState({ timezone: 'UTC' })
  layout.filterPayload = {}
  layout.interval = '1 hour'
  window.history.replaceState(null, '', '/')
})

afterEach(() => {
  setCloudModeRuntime(false)
  cleanup()
})

describe('OriginClient on Cloud', () => {
  it('answers every unfiltered origin section from one summary read, with ≈ and ≥ marks', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/origin/aggregates', () => ({
      ...originRaw,
      summary: { ...originRaw.summary, _approx: true, _approx_note: 'Percentiles are estimated from summary histograms (≈).' },
      ip_health: { ...originRaw.ip_health, _approx: true, _approx_note: 'Percentiles are estimated from summary histograms (≈).' },
      slow_urls: { has_data: true, _approx: true, _approx_note: 'Percentiles are estimated from summary histograms (≈).', rows: [{ url: '/slow', requests: 77, p50_ms: 10, p95_ms: 300, p99_ms: 400 }] },
      rollup: meta(
        ['summary.ottfb_p50_ms', 'slow_urls.p95_ms', 'ip_health.p50_ms', 'ip_health.p95_ms', 'timeseries.value'],
        ['slow_urls.requests', 'ip_health.requests'],
      ),
    }))
    renderWithQuery(<OriginClient />, { withNuqs: true })

    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(await within(slot).findByText(/Data through 09:45/)).toBeInTheDocument()
    const row = (await screen.findByText('203.0.113.1')).closest('tr')!
    expect(within(row).getByText('≥1,234')).toBeInTheDocument()
    expect(within(row).getByText('≈45.0ms')).toBeInTheDocument()
    expect(await screen.findByText('/slow')).toBeInTheDocument()
    expect(screen.getAllByText('Approximate').length).toBeGreaterThanOrEqual(2)
    expect(sections).toHaveLength(1)
    expect(sections[0]!.toSorted()).toEqual(ORIGIN_SECTIONS.toSorted())
  })

  it.each([true, false])('shows and requests one minute for short ranges, not unsupported seconds (Cloud: %s)', async (cloud) => {
    setCloudModeRuntime(cloud)
    layout.interval = '1 second'
    const requests: unknown[] = []
    server.use(http.post(`${getApiBase()}/api/origin/aggregates`, async ({ request }) => {
      requests.push(await request.json())
      return HttpResponse.json(originRaw)
    }))
    renderWithQuery(<OriginClient />, { withNuqs: true })

    await screen.findByText('203.0.113.1')
    expect(screen.getByRole('button', { name: 'Chart bucket size: 1s' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Chart bucket size: 1m', pressed: true })).toBeEnabled()
    expect(requests).toEqual([expect.objectContaining({ bucket_minutes: 1, sections: expect.arrayContaining(ORIGIN_SECTIONS) })])
  })

  it('keeps one raw read, with no summary labels, when a filter is applied', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const sections = recordPosts('/api/origin/aggregates', () => originRaw)
    renderWithQuery(<OriginClient />, { withNuqs: true })

    const row = (await screen.findByText('203.0.113.1')).closest('tr')!
    expect(within(row).getByText('1,234')).toBeInTheDocument()
    expect(within(row).getByText('45.0ms')).toBeInTheDocument()
    expect(sections).toEqual([ORIGIN_SECTIONS])
    expect(screen.queryByText(/Data through/)).not.toBeInTheDocument()
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
  })

  it('statically renders sections and reserves CLS slots while empty states stay compact', async () => {
    setCloudModeRuntime(false)
    let resolvePost: ((value: Response) => void) | undefined
    server.use(http.post(`${getApiBase()}/api/origin/aggregates`, () => new Promise<Response>((resolve) => {
      resolvePost = resolve
    })))
    renderWithQuery(<OriginClient />, { withNuqs: true })

    // Static section imports render immediately on initial mount instead of dynamic skeleton swaps.
    expect(screen.getByText('Origin Latency')).toBeInTheDocument()
    expect(screen.getByText('Slowest URLs at Origin')).toBeInTheDocument()
    expect(screen.getByTestId('origin-report-shell').className).toContain('min-h-[960px]')
    expect(screen.getByTestId('origin-aggregates-slot').className).toContain('min-h-[338px]')

    await waitFor(() => expect(resolvePost).toBeDefined())
    resolvePost!(HttpResponse.json({
      has_data: true,
      summary: { has_data: false },
      status_codes: { has_data: true, rows: [{ status: 502, count: 4 }] },
    }))
    await waitFor(() => expect(screen.queryByText('Loading Origin TTFB (P50)...')).toBeNull())
    expect(screen.queryByText('Origin TTFB (P50)')).toBeNull()
    expect(screen.getByTestId('origin-aggregates-slot').className).toContain('min-h-[338px]')

    cleanup()
    server.use(http.post(`${getApiBase()}/api/origin/aggregates`, () => HttpResponse.json({
      has_data: false,
      summary: { has_data: false },
    })))
    renderWithQuery(<OriginClient />, { withNuqs: true })
    const heading = await screen.findByText('No Origin Metrics Yet')
    expect(heading.className).toContain('text-xs')
  })
})

const waterfall = { avg: { edge_processing: 1.5, origin_wait: 40, origin_download: 3, client_download: 7 } }
const ttlDist = [{ bucket: '< 60s', count: 9 }, { bucket: '> 1d', count: 4 }]

function seededCloudQueryClient() {
  const queryClient = createTestQueryClient()
  queryClient.setQueryData(queryKeys.bootstrap(), {
    runtime_mode: 'cloud',
    active_service_id: 'svc-1',
    services: [{ service_id: 'svc-1', name: 'Test Service' }],
  })
  return queryClient
}

describe('PerformanceClient on Cloud', () => {
  it('distinguishes unavailable timing from a measured zero', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { avg: {
        edge_processing: null, origin_wait: 0, origin_download: null, client_download: null,
      } }, top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Some timing components are unavailable for this range.')).toBeInTheDocument()
    const plots = screen.getAllByTestId('plot').map((plot) => plot.textContent)
    expect(plots.some((plot) => plot?.includes(JSON.stringify([[null], ['Edge Processing']])))).toBe(true)
    expect(plots.some((plot) => plot?.includes(JSON.stringify([[0], ['Origin TTFB Wait']])))).toBe(true)
  })

  it('omits the waterfall chart when all timing components are unavailable', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { avg: {
        edge_processing: null, origin_wait: null, origin_download: null, client_download: null,
      } }, top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Timing components are unavailable for this range.')).toBeInTheDocument()
    const plots = screen.getAllByTestId('plot').map((plot) => plot.textContent)
    expect(plots.some((plot) => plot?.includes('Edge Processing'))).toBe(false)
  })

  it('notes how many requests have known origin timing', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { ...waterfall, total_requests: 200, first_byte_requests: 150, last_byte_requests: 146 },
      top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Origin timing known for 75% of requests with TTFB and elapsed time.')).toBeInTheDocument()
    expect(screen.queryByText(/download timing/)).not.toBeInTheDocument()
  })

  it('adds last-byte coverage to the note when it differs materially from first-byte coverage', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { ...waterfall, total_requests: 200, first_byte_requests: 150, last_byte_requests: 100 },
      top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Origin timing known for 75% of requests with TTFB and elapsed time (download timing for 50%).')).toBeInTheDocument()
  })

  it('does not round incomplete origin coverage up to 100%', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { ...waterfall, total_requests: 1000, first_byte_requests: 999, last_byte_requests: 999 },
      top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Origin timing known for >99% of requests with TTFB and elapsed time.')).toBeInTheDocument()
  })

  it('shows no coverage note when the response carries no request counts', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall, top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    await waitFor(() => expect(screen.getAllByTestId('plot').some((plot) => plot.textContent?.includes('Origin TTFB Wait'))).toBe(true))
    expect(screen.queryByText(/Origin timing known for/)).not.toBeInTheDocument()
  })

  it('keeps the unavailable message, with no coverage note, when no request has origin timing', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: [], waterfall: { avg: {
        edge_processing: null, origin_wait: null, origin_download: null, client_download: null,
      }, total_requests: 12, first_byte_requests: 0, last_byte_requests: 0 },
      top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })
    expect(await screen.findByText('Timing components are unavailable for this range.')).toBeInTheDocument()
    expect(screen.queryByText(/Origin timing known for/)).not.toBeInTheDocument()
  })

  it('paints the waterfall, TTL buckets, rankings and origin-vs-edge time-series from one summary read', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: ttlDist,
      waterfall: {
        ...waterfall,
        timeseries: [
          { bucket: '2026-01-01T00:00:00Z', edge_processing: 10, origin_wait: 40, origin_download: 15, client_download: 5, total_requests: 10, first_byte_requests: 10, last_byte_requests: 10 },
        ],
      },
      _approx: true,
      top_urls: [{ url: '/slow/report', requests: 42, avg: 310, p50: 250, p95: 900, p99: 1200 }],
      top_asns: [{ asn: '64512', label: 'AS64512', requests: 77, avg: 120, p50: 100, p95: 300, p99: 450 }],
      scatter: [],
      rollup: meta(['top_urls.p99', 'top_asns.p99'], ['ttl_dist', 'top_urls.requests']),
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })

    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(slot).toBeEmptyDOMElement()
    expect(await within(slot).findByText(/Data through 09:45/)).toBeInTheDocument()
    expect(await screen.findByText('Cache TTL Distribution (≥ counts)')).toBeInTheDocument()
    const plots = screen.getAllByTestId('plot').map((plot) => plot.textContent)
    expect(plots).toContain(JSON.stringify([['< 60s', '> 1d'], [9, 4]]))
    expect(plots.some((plot) => plot?.includes(JSON.stringify([[40], ['Origin TTFB Wait']])))).toBe(true)
    expect(plots.some((plot) => plot?.includes(JSON.stringify([10])) && plot?.includes(JSON.stringify([40])) && plot?.includes(JSON.stringify([15])))).toBe(true)
    expect(sections).toEqual([undefined])
    expect(await screen.findByText('/slow/report')).toBeInTheDocument()
    expect(screen.getByText('Slowest URLs (≥ counts)')).toBeInTheDocument()
    expect(screen.getByText('Slowest Networks')).toBeInTheDocument()
    for (const rowUrlOrAsn of ['/slow/report', 'AS64512']) {
      const table = screen.getByText(rowUrlOrAsn).closest('table')!
      expect(within(table).getByRole('columnheader', { name: 'P50' })).toHaveAttribute('aria-sort', 'descending')
    }
    const approxBadges = screen.getAllByText('Approximate')
    expect(approxBadges).toHaveLength(2)
    for (const badge of approxBadges) {
      expect(badge).toHaveAttribute('title', expect.stringMatching(/summary histograms/))
    }
    expect(screen.queryByText('Profiling origin vs edge latency...')).not.toBeInTheDocument()
    expect(screen.getByText('Origin vs Edge Latency (ms)')).toBeInTheDocument()
  })

  it('keeps one raw read, with no summary labels, when a filter is applied', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const sections = recordPosts('/api/performance/aggregates', () => ({
      ttl_dist: ttlDist, waterfall, top_urls: [], top_asns: [], scatter: [], _approx: false,
    }))
    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })

    expect(await screen.findByText(JSON.stringify([['< 60s', '> 1d'], [9, 4]]))).toBeInTheDocument()
    expect(screen.getByText('Cache TTL Distribution')).toBeInTheDocument()
    expect(sections).toEqual([undefined])
    expect(screen.getByText('Origin vs Edge Latency (ms)')).toBeInTheDocument()
    expect(screen.queryByText(/Data through/)).not.toBeInTheDocument()
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
  })

  it('refetches both rankings for non-p50 sort_by without refetching the other three sections', async () => {
    setCloudModeRuntime(true)
    window.history.replaceState(null, '', '/performance?sort_by=avg')
    const calls: Array<{ sections?: string[]; sort_by?: string }> = []
    server.use(http.post(`${getApiBase()}/api/performance/aggregates`, async ({ request }) => {
      const body = await request.json() as { sections?: string[]; sort_by?: string }
      calls.push(body)
      if (body.sections?.includes('top_urls')) {
        return HttpResponse.json({
          top_urls: [
            { url: '/outside-p50-top20-high-avg', requests: 20, avg: 400, p50: 350, p95: 420, p99: 450 },
          ],
          _approx: false,
        })
      }
      return HttpResponse.json({
        ttl_dist: ttlDist,
        waterfall,
        top_urls: [{ url: '/high-p50', requests: 20, avg: 10, p50: 800, p95: 850, p99: 900 }],
        top_asns: [],
        scatter: [],
        _approx: true,
        rollup: meta(['top_urls.p50'], []),
      })
    }))

    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })

    expect(await screen.findByText('/outside-p50-top20-high-avg')).toBeInTheDocument()
    expect(screen.queryByText('/high-p50')).not.toBeInTheDocument()
    expect(calls).toHaveLength(2)
    expect(calls.find((c) => c.sections === undefined)).toMatchObject({ sort_by: 'p50' })
    expect(calls.find((c) => c.sections?.includes('top_urls'))).toMatchObject({ sort_by: 'avg', sections: ['top_urls', 'top_asns'] })
  })

  it('selects a new server shortlist when the network P99 header is clicked', async () => {
    setCloudModeRuntime(true)
    server.use(http.post(`${getApiBase()}/api/performance/aggregates`, async ({ request }) => {
      const body = await request.json() as { sections?: string[]; sort_by?: string }
      const tail = body.sort_by === 'p99' && body.sections?.includes('top_asns')
      return HttpResponse.json({
        ttl_dist: ttlDist, waterfall, top_urls: [], scatter: [],
        top_asns: [{
          asn: tail ? '64513' : '64512', label: tail ? 'Tail network' : 'Median network',
          requests: 50, avg: 100, p50: 80, p95: 400, p99: tail ? 1200 : 900,
        }],
      })
    }))
    renderWithQuery(<PerformanceClient />, {
      wrapper: withNuqsTestingAdapter({ hasMemory: true }),
      queryClient: seededCloudQueryClient(),
    })
    const table = (await screen.findByText('Median network')).closest('table')!
    fireEvent.click(within(table).getByText('P99'))
    expect(await screen.findByText('Tail network')).toBeInTheDocument()
    expect(screen.queryByText('Median network')).not.toBeInTheDocument()
  })

  it('re-sorts Slowest Networks by sort_by with asn ascending tiebreaker', async () => {
    setCloudModeRuntime(true)
    window.history.replaceState(null, '', '/performance?sort_by=avg')
    server.use(http.post(`${getApiBase()}/api/performance/aggregates`, async ({ request }) => {
      const body = await request.json() as { sections?: string[] }
      if (!body.sections?.includes('top_asns')) {
        return HttpResponse.json({ top_urls: [], top_asns: [], _approx: false })
      }
      return HttpResponse.json({
        ttl_dist: ttlDist,
        waterfall,
        top_urls: [],
        top_asns: [
          { asn: '64512', label: 'AS64512', requests: 50, avg: 100, p50: 80, p95: 400, p99: 900 },
          { asn: '64515', label: 'AS64515', requests: 50, avg: 200, p50: 150, p95: 350, p99: 500 },
          { asn: '64514', label: 'AS64514', requests: 50, avg: 200, p50: 150, p95: 350, p99: 500 },
          { asn: '64513', label: 'AS64513', requests: 50, avg: 300, p50: 250, p95: 350, p99: 400 },
        ],
        scatter: [],
        _approx: false,
      })
    }))

    renderWithQuery(<PerformanceClient />, { withNuqs: true, queryClient: seededCloudQueryClient() })

    await screen.findByText('AS64513')
    const table = screen.getByText('AS64513').closest('table')!
    const bodyRows = within(table).getAllByRole('row').slice(1)
    expect(bodyRows.map((row) => within(row).getAllByRole('cell')[0].textContent)).toEqual([
      'AS64513',
      'AS64514',
      'AS64515',
      'AS64512',
    ])
  })
})
