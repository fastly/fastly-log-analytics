/**
 * @vitest-environment jsdom
 */
import { renderWithQuery, stubIntersectionObserver } from '@/__tests__/helpers/page-smoke'
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { server } from '@/__tests__/helpers/msw/handlers'
import { getApiBase, queryKeys } from '@/lib/api'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import AssetsClient, { buildAssetFilterQueryString } from '@/app/assets-shield/_sections/AssetsClient'
import { AssetsOverviewGrid } from '@/app/assets-shield/_sections/AssetsSummaryAndHelp'
import { compileFilters } from '@/lib/cloud-engine/dashboard/filters'
import { filtersPayloadToPredicates } from '@/lib/cloud-engine/query-params'
import FastlyValueClient from '@/app/fastly-value/_sections/FastlyValueClient'
import { useFilterStore, useServiceStore, useTimezoneStore } from '@/stores/filterStore'

const layout = vi.hoisted(() => ({
  filterPayload: {} as Record<string, unknown>,
  startTime: '2027-01-15T08:00:00Z' as string | null,
  endTime: '2027-01-15T10:00:00Z' as string | null,
}))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>{props.children({
      activeServiceId: 'svc-1', startTime: layout.startTime, endTime: layout.endTime,
      filterPayload: layout.filterPayload, timezone: 'UTC', trend: 'off', setTrend: () => {}, intervalButtons: null,
      config: { spanHours: 2, effectiveInterval: '1 hour', validIntervals: new Set(['1 hour']), validTrends: new Set(['off']) },
    })}</div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))

vi.mock('@/components/PlotlyChart', () => ({ PlotlyChart: () => <div data-testid="plot" /> }))

const meta = {
  data_from: '2027-01-15T08:00:00.000Z', data_through: '2027-01-15T09:45:00.000Z', approximate: [], lower_bound: [],
}

const never = () => new Promise<never>(() => {})

function renderBootstrapped(ui: React.ReactElement, _opts?: unknown, bootstrap: Record<string, unknown> = {}) {
  const queryClient = createTestQueryClient({ queries: { retry: false } })
  queryClient.setQueryData(queryKeys.bootstrap(), {
    runtime_mode: 'cloud',
    active_service_id: 'svc-1',
    services: [{ service_id: 'svc-1', name: 'Demo' }],
    settings: {},
    ...bootstrap,
  })
  return renderWithQuery(ui, { queryClient, withNuqs: true })
}

function recordPosts(path: string, answer: (sections: string[] | undefined) => Promise<unknown> | unknown) {
  const sections: (string[] | undefined)[] = []
  server.use(http.post(`${getApiBase()}${path}`, async ({ request }) => {
    const body = await request.json() as { sections?: string[] }
    sections.push(body.sections)
    return HttpResponse.json(await answer(body.sections) as Record<string, unknown>)
  }))
  return sections
}

const imagesRow = {
  asset_type: 'Images', requests: 4321, bytes: 1000, total_bytes: 1000, egress_bytes: 1000, pct_requests: 100,
  cache_hit_ratio: 0.9, hit_ratio_pct: 90, compression_rate: 0, avg_ttfb_ms: 12,
}

const assetsSummary = {
  missing_fields: [],
  summary: { total_requests: 4321, total_bytes: 1000, overall_hit_ratio: 0.9, overall_hit_ratio_pct: 90, avg_ttfb_ms: 12, avg_origin_ms: 0 },
  asset_type_breakdown: [imagesRow], cache_performance: [], compression_performance: [],
}

beforeEach(() => {
  useTimezoneStore.setState({ timezone: 'UTC' })
  useServiceStore.setState({ activeServiceId: 'svc-1', isInitialized: true })
  layout.filterPayload = {}
  layout.startTime = '2027-01-15T08:00:00Z'
  layout.endTime = '2027-01-15T10:00:00Z'
  window.history.replaceState(null, '', '/')
})

afterEach(() => {
  setCloudModeRuntime(false)
  vi.unstubAllGlobals()
  useServiceStore.setState({ activeServiceId: null, isInitialized: false })
  cleanup()
})

describe('AssetsClient on Cloud', () => {
  it.each([
    ['Images', '/app/p.JpG?size=2#first', '/api?image=p.jpg'],
    ['Documents', '/invoice.XlsX#page-1', '/file.docx/path'],
    ['JavaScript/CSS', '/chunks/app.Mjs?v=1', '/fonts#file.js'],
    ['Fonts', '/font.WoFf2?x=1', '/fontwoff2'],
    ['Video', '/file.m4S#1', '/file.mp4.json'],
    ['API/Dynamic', '/api?image=p.jpg', '/app/p.JpG?size=2#first'],
  ])('drills into %s by the URL path, ignoring query and fragment', (category, yes, no) => {
    const filters = new URLSearchParams(buildAssetFilterQueryString(category)).get('filters')
    const predicate = compileFilters(filtersPayloadToPredicates(filters))
    expect([yes, no].filter(url => predicate?.accepts(() => url))).toEqual([yes])
  })

  it('preserves edge scope, typed pills and exclusions in category and URL drilldowns', async () => {
    setCloudModeRuntime(true)
    const url = '/app/a.jpg?x=42&z=3'
    const status = { mode: '>=', values: ['400'] }
    const blocked = { mode: 'exclude', values: ['/blocked.jpg'] }
    layout.filterPayload = { status, url: blocked, edge: { mode: 'include', values: ['true'] } }
    act(() => useFilterStore.setState({ edgeOnly: true }))
    try {
      recordPosts('/api/assets/aggregates', () => ({
        ...assetsSummary, low_ttl_assets: [{ url, requests: 1, avg_ttl: 6, asset_type: 'Images' }],
      }))
      renderBootstrapped(<AssetsClient />)
      for (const name of ['4,321 reqs', url]) {
        const link = await screen.findByRole('link', { name })
        const params = new URL(link.getAttribute('href')!, window.location.href).searchParams
        expect(params.get('service')).toBe('svc-1')
        expect(params.get('edge')).toBe('true')
        const payload = JSON.parse(params.get('filters')!)
        expect(payload.status).toEqual(status)
        expect(payload.url).toContainEqual(blocked)
        const predicate = compileFilters(filtersPayloadToPredicates({ url: payload.url }))
        const urls = [url, '/other.jpg', '/blocked.jpg', '/api']
        expect(urls.filter(u => predicate?.accepts(() => u))).toEqual(name === url ? [url] : [url, '/other.jpg'])
      }
    } finally {
      act(() => useFilterStore.setState({ edgeOnly: false }))
    }
  })

  it('narrows exact URL choices instead of widening them with an OR', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { url: { mode: 'include', values: ['/one.JPG?v=1', '/two.js'] } }
    recordPosts('/api/assets/aggregates', () => assetsSummary)
    renderBootstrapped(<AssetsClient />)
    const link = await screen.findByRole('link', { name: '4,321 reqs' })
    const params = new URL(link.getAttribute('href')!, window.location.href).searchParams
    expect(JSON.parse(params.get('filters')!).url).toEqual({ mode: 'include', values: ['/one.JPG?v=1'] })
  })

  it('does not offer a broader category link when a URL regex cannot be intersected', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { url: { mode: '~', values: ['^/subdir/'] } }
    recordPosts('/api/assets/aggregates', () => assetsSummary)
    renderBootstrapped(<AssetsClient />)
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: '4,321 reqs' })).not.toBeInTheDocument()
  })

  it('does not report a clean scan or run URL queries without TTL and encoding capture', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/assets/aggregates', () => ({
      ...assetsSummary, missing_fields: ['ttl', 'resp_header_content_encoding'],
    }))
    renderBootstrapped(<AssetsClient />)
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(screen.getByTestId('assets-overview-grid')).toHaveTextContent('Compression—')
    expect(screen.getByTestId('assets-compression-card')).toHaveTextContent(/unavailable.*resp_header_content_encoding/i)
    expect(screen.getByTestId('assets-uncompressed-card')).toHaveTextContent(/unavailable.*resp_header_content_encoding/i)
    expect(screen.getByTestId('assets-low-ttl-card')).toHaveTextContent(/unavailable.*ttl/i)
    expect(sections).toEqual([['summary']])
  })

  it('still scans for uncompressed assets when only TTL is missing', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary')
      ? { ...assetsSummary, missing_fields: ['ttl'] }
      : { large_uncompressed_assets: [] })
    renderBootstrapped(<AssetsClient />)
    expect(await screen.findByText('No uncompressed static assets detected! Nice work.')).toBeInTheDocument()
    expect(screen.getByTestId('assets-low-ttl-card')).toHaveTextContent(/unavailable.*ttl/i)
    expect(sections).toEqual([['summary'], ['large_uncompressed_assets']])
  })

  it('keeps the raw scan coverage warning even when the earlier summary reported full capture', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary')
      ? assetsSummary
      : { missing_fields: ['ttl'], large_uncompressed_assets: [], low_ttl_assets: [] })
    renderBootstrapped(<AssetsClient />)
    expect(await screen.findByText('No uncompressed static assets detected! Nice work.')).toBeInTheDocument()
    expect(screen.getByTestId('assets-low-ttl-card')).toHaveTextContent(/unavailable.*ttl/i)
    expect(screen.queryByText('No cache miss hot spots detected.')).not.toBeInTheDocument()
  })

  it('paints the summary-served breakdowns while the URL hotspots load raw', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? { ...assetsSummary, rollup: meta } : never())
    renderBootstrapped(<AssetsClient />, { withNuqs: true })

    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(await within(slot).findByText(/Data through 09:45/)).toBeInTheDocument()
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(sections).toEqual(expect.arrayContaining([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
    expect(sections).toHaveLength(2)
  })

  it('reads the raw URL hotspots only once their panel nears the viewport', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    let answerTables: (body: unknown) => void = () => {}
    const tables = new Promise((resolve) => { answerTables = resolve })
    const sections = recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? { ...assetsSummary, rollup: meta } : tables)
    const { container } = renderBootstrapped(<AssetsClient />, { withNuqs: true })

    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(sections).toEqual([['summary']])
    expect(screen.getByText('Scroll to scan uncompressed static assets.')).toBeInTheDocument()
    expect(screen.getByText('Scroll to detect low cache-TTL hotspots.')).toBeInTheDocument()
    expect(screen.queryByText('Scanning uncompressed static assets...')).not.toBeInTheDocument()
    expect(screen.queryByText('No uncompressed static assets detected! Nice work.')).not.toBeInTheDocument()
    expect(screen.queryByText('No cache miss hot spots detected.')).not.toBeInTheDocument()
    expect(screen.getByTestId('assets-uncompressed-card').querySelector('.animate-spin')).toBeNull()
    expect(screen.getByTestId('assets-low-ttl-card').querySelector('.animate-spin')).toBeNull()
    act(() => observer.fire(true))
    await waitFor(() => expect(sections).toEqual([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
    expect(screen.getByText('Scanning uncompressed static assets...')).toBeInTheDocument()
    expect(container.querySelector('.opacity-60')).toBeNull()
    answerTables({ large_uncompressed_assets: [], low_ttl_assets: [] })
    expect(await screen.findByText('No uncompressed static assets detected! Nice work.')).toBeInTheDocument()
  })

  it('defers raw URL hotspots until intersection even when the window is <= 1h', async () => {
    setCloudModeRuntime(true)
    layout.startTime = '2027-01-15T09:00:00Z'
    layout.endTime = '2027-01-15T10:00:00Z'
    const observer = stubIntersectionObserver()
    const sections = recordPosts('/api/assets/aggregates', (asked) =>
      asked?.includes('summary')
        ? { ...assetsSummary, rollup: meta }
        : { large_uncompressed_assets: [], low_ttl_assets: [] },
    )
    renderBootstrapped(<AssetsClient />, { withNuqs: true })

    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(sections).toEqual([['summary']])
    expect(screen.getByText('Scroll to scan uncompressed static assets.')).toBeInTheDocument()
    act(() => observer.fire(true))
    await waitFor(() => expect(sections).toEqual([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
    expect(await screen.findByText('No uncompressed static assets detected! Nice work.')).toBeInTheDocument()
  })

  it('defers raw URL hotspots with a non-spinning prompt for both relativeRange 1h and 24h', async () => {
    setCloudModeRuntime(true)
    const prevRelativeRange = useFilterStore.getState().relativeRange
    layout.startTime = null
    layout.endTime = null
    try {
      useFilterStore.setState({ relativeRange: '1h' })
      const observer1h = stubIntersectionObserver()
      const eagerSections = recordPosts('/api/assets/aggregates', (asked) =>
        asked?.includes('summary')
          ? { ...assetsSummary, rollup: meta }
          : { large_uncompressed_assets: [], low_ttl_assets: [] },
      )
      const { unmount } = renderBootstrapped(<AssetsClient />, { withNuqs: true })

      expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
      expect(eagerSections).toEqual([['summary']])
      expect(screen.getByText('Scroll to scan uncompressed static assets.')).toBeInTheDocument()
      act(() => observer1h.fire(true))
      await waitFor(() => expect(eagerSections).toEqual([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
      unmount()

      useFilterStore.setState({ relativeRange: '24h' })
      const observer = stubIntersectionObserver()
      const deferredSections = recordPosts('/api/assets/aggregates', (asked) =>
        asked?.includes('summary')
          ? { ...assetsSummary, rollup: meta }
          : { large_uncompressed_assets: [], low_ttl_assets: [] },
      )
      renderBootstrapped(<AssetsClient />, { withNuqs: true })

      expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
      expect(deferredSections).toEqual([['summary']])
      expect(screen.getByText('Scroll to scan uncompressed static assets.')).toBeInTheDocument()
      expect(screen.getByText('Scroll to detect low cache-TTL hotspots.')).toBeInTheDocument()
      expect(screen.getByTestId('assets-uncompressed-card').querySelector('.animate-spin')).toBeNull()
      expect(screen.getByTestId('assets-low-ttl-card').querySelector('.animate-spin')).toBeNull()

      act(() => observer.fire(true))
      await waitFor(() => expect(deferredSections).toEqual([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
      expect(await screen.findByText('No uncompressed static assets detected! Nice work.')).toBeInTheDocument()
    } finally {
      useFilterStore.setState({ relativeRange: prevRelativeRange })
    }
  })

  it('observes hotspots against the nearest overflow-auto scroll container with 0px rootMargin', async () => {
    setCloudModeRuntime(true)
    const observed: Array<IntersectionObserverInit | undefined> = []
    class RecordingObserver {
      constructor(_cb: IntersectionObserverCallback, options?: IntersectionObserverInit) {
        observed.push(options)
      }
      observe() {}
      disconnect() {}
      unobserve() {}
    }
    vi.stubGlobal('IntersectionObserver', RecordingObserver)
    recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? { ...assetsSummary, rollup: meta } : never())

    const { container } = renderBootstrapped(
      <main id="main" style={{ overflow: 'auto', height: '600px' }}>
        <AssetsClient />
      </main>,
      { withNuqs: true },
    )
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    const mainEl = container.querySelector('main#main')
    expect(mainEl).not.toBeNull()
    expect(observed).toContainEqual(expect.objectContaining({ root: mainEl, rootMargin: '0px' }))
  })

  it('waits for the rollup summary to succeed before observing or reading raw URL hotspots', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    let answerSummary: (body: unknown) => void = () => {}
    const summary = new Promise((resolve) => { answerSummary = resolve })
    const sections = recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? summary : never())
    renderBootstrapped(<AssetsClient />, { withNuqs: true })

    await waitFor(() => expect(sections).toEqual([['summary']]))
    act(() => observer.fire(true))
    await Promise.resolve()
    expect(sections).toEqual([['summary']])

    act(() => answerSummary({ ...assetsSummary, rollup: meta }))
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(sections).toEqual([['summary']])

    act(() => observer.fire(true))
    await waitFor(() => expect(sections).toEqual([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
  })

  it('names the asset fields the service log settings leave off, whatever the response says', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? { ...assetsSummary, rollup: meta } : never())
    const { unmount } = renderBootstrapped(<AssetsClient />, { withNuqs: true }, { active_log_field_ids: ['url', 'cache', 'status'] })
    const banner = await screen.findByTestId('missing-asset-fields-banner')
    expect(banner).toHaveTextContent('ttl, resp_header_content_encoding')
    unmount()

    renderBootstrapped(<AssetsClient />, { withNuqs: true }, { active_log_field_ids: ['url', 'ttl', 'resp_header_content_encoding'] })
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(screen.queryByTestId('missing-asset-fields-banner')).not.toBeInTheDocument()
  })

  it('splits a cache-status filter too, but keeps one raw read for any other filter', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { cache: { mode: 'include', values: ['HIT'] } }
    const split = recordPosts('/api/assets/aggregates', (asked) => asked?.includes('summary') ? assetsSummary : never())
    const { unmount } = renderBootstrapped(<AssetsClient />, { withNuqs: true })
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(split).toEqual(expect.arrayContaining([['summary'], ['large_uncompressed_assets', 'low_ttl_assets']]))
    unmount()

    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const one = recordPosts('/api/assets/aggregates', () => ({ ...assetsSummary, large_uncompressed_assets: [], low_ttl_assets: [] }))
    renderBootstrapped(<AssetsClient />, { withNuqs: true })
    expect(await screen.findByText('4,321 reqs')).toBeInTheDocument()
    expect(one).toEqual([undefined])
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
  })

  it('keeps stable card heights to prevent CLS', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/assets/aggregates', (asked) =>
      asked?.includes('summary') ? { ...assetsSummary, rollup: meta } : { large_uncompressed_assets: [], low_ttl_assets: [] },
    )
    renderBootstrapped(<AssetsClient />, { withNuqs: true })

    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(await within(slot).findByText(/Data through 09:45/)).toBeInTheDocument()
    expect(screen.getByTestId('assets-overview-grid').className).not.toContain('content-visibility:auto')
    expect(screen.getByTestId('assets-cache-efficiency-card').className).toContain('min-h-[540px]')
    expect(screen.getByTestId('assets-compression-card').className).toContain('min-h-[540px]')
  })
})

const overview = {
  total_requests: 4321, total_bandwidth_bytes: 1000, origin_offload_pct: 90, cache_acceleration_factor: 3,
  threats_blocked: null, edge_hit_requests: 3889, origin_requests: 432,
}
const network = { total_requests: 4321, http3_pct: 12.5, h2_pct: 80, tls_pct: null, ipv6_pct: null, protocol_time_series: [] }

describe('FastlyValueClient on Cloud', () => {
  it('reads every summary-tab section in one summary read, with no raw read', async () => {
    setCloudModeRuntime(true)
    const sections = recordPosts('/api/value/summary', () => ({ overview, network, caching: null, rollup: meta }))
    renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

    expect(await screen.findByText('4.3k')).toBeInTheDocument()
    expect(screen.getByText('12.5%')).toBeInTheDocument()
    expect(within(screen.getByTestId('rollup-data-through-slot')).getByText(/Data through 09:45/)).toBeInTheDocument()
    expect(sections).toEqual([['overview', 'caching', 'network']])
  })

  it('marks an estimated P99 on the performance tab', async () => {
    setCloudModeRuntime(true)
    const performance = {
      cache_accel_factor: 3, avg_hit_latency_ms: 5, avg_miss_latency_ms: 15, p99_latency_ms: 120, latency_time_series: [],
    }
    recordPosts('/api/value/summary', () => ({
      overview, network, caching: null, performance,
      rollup: { ...meta, approximate: ['performance.p99_latency_ms'] },
    }))
    renderBootstrapped(<FastlyValueClient />, { withNuqs: true })
    await screen.findByText('4.3k')
    const user = (await import('@testing-library/user-event')).default.setup()
    await user.click(screen.getByRole('tab', { name: /Performance/ }))

    expect(await screen.findByText(/^≈120/)).toBeInTheDocument()
  })

  it('keeps SUMMARY_SECTIONS together on the rollup leg for a single low-cardinality filter, and keeps one raw read for other filters', async () => {
    setCloudModeRuntime(true)
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const combined = recordPosts('/api/value/summary', () => ({
      overview: { ...overview, threats_blocked: null, cache_acceleration_factor: null },
      network,
      caching: null,
      rollup: meta,
    }))
    const { unmount } = renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

    expect(await screen.findByText('4.3k')).toBeInTheDocument()
    expect(combined).toEqual([['overview', 'caching', 'network']])
    expect(within(screen.getByTestId('rollup-data-through-slot')).getByText(/Data through 09:45/)).toBeInTheDocument()
    unmount()

    layout.filterPayload = { url: { mode: 'include', values: ['/api/*'] } }
    const one = recordPosts('/api/value/summary', () => ({ overview, network, caching: null }))
    renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

    expect(await screen.findByText('4.3k')).toBeInTheDocument()
    expect(one).toEqual([['overview', 'caching', 'network']])
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
  })

  it('keeps the rollup leg for unaligned and fixed relative 24h ranges, and keeps a single raw read for auto', async () => {
    setCloudModeRuntime(true)
    const prevRelativeRange = useFilterStore.getState().relativeRange
    const prevAutoRange = useFilterStore.getState().isAutoRange
    const prevEndTime = useFilterStore.getState().endTime
    try {
      layout.filterPayload = { cache: { mode: 'include', values: ['HIT'] } }
      layout.startTime = '2027-01-15T08:15:00Z'
      layout.endTime = '2027-01-15T10:15:00Z'
      const unaligned = recordPosts('/api/value/summary', () => ({ overview, network, caching: null, rollup: meta }))
      const { unmount } = renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

      expect(await screen.findByText('4.3k')).toBeInTheDocument()
      expect(unaligned).toEqual([['overview', 'caching', 'network']])
      expect(within(screen.getByTestId('rollup-data-through-slot')).getByText(/Data through 09:45/)).toBeInTheDocument()
      unmount()

      layout.filterPayload = { status: { mode: 'include', values: ['200'] } }
      layout.startTime = null
      layout.endTime = null
      act(() => useFilterStore.setState({ relativeRange: '24h', isAutoRange: false, endTime: '2027-01-15T10:17:26Z' }))
      const relative = recordPosts('/api/value/summary', () => ({ overview, network, caching: null, rollup: meta }))
      const { unmount: unmountRelative } = renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

      expect(await screen.findByText('4.3k')).toBeInTheDocument()
      expect(relative).toEqual([['overview', 'caching', 'network']])
      expect(within(screen.getByTestId('rollup-data-through-slot')).getByText(/Data through 09:45/)).toBeInTheDocument()
      unmountRelative()

      layout.startTime = null
      layout.endTime = null
      act(() => useFilterStore.setState({ relativeRange: null, isAutoRange: true, endTime: undefined }))
      const autoRange = recordPosts('/api/value/summary', () => ({ overview, network, caching: null }))
      renderBootstrapped(<FastlyValueClient />, { withNuqs: true })

      expect(await screen.findByText('4.3k')).toBeInTheDocument()
      expect(autoRange).toEqual([['overview', 'caching', 'network']])
      expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
    } finally {
      act(() => useFilterStore.setState({ relativeRange: prevRelativeRange, isAutoRange: prevAutoRange, endTime: prevEndTime }))
    }
  })

  it('shows an error card instead of silent dashes when /api/value/summary fails', async () => {
    setCloudModeRuntime(true)
    server.use(
      http.post(`${getApiBase()}/api/value/summary`, () =>
        HttpResponse.json({ detail: 'boom' }, { status: 500 }),
      ),
    )
    renderBootstrapped(<FastlyValueClient />)
    expect(await screen.findByText('Service Summary unavailable')).toBeInTheDocument()
  })

  it('formats near-zero negative Fastly reported deltas as +0.0% rather than −0.0%', async () => {
    setCloudModeRuntime(true)
    recordPosts('/api/value/summary', () => ({
      overview,
      network,
      caching: null,
      fastly_reported: {
        window_start: '2027-01-15T08:00:00Z',
        window_end: '2027-01-15T09:00:00Z',
        requests: 100_000,
        logged_requests: 99_990,
        sample_rate: 100,
      },
      rollup: meta,
    }))
    renderBootstrapped(<FastlyValueClient />)
    expect(await screen.findByText(/logs \+0\.0%/)).toBeInTheDocument()
    expect(screen.queryByText(/−0\.0%/)).not.toBeInTheDocument()
  })
})

describe('Assets overview cards', () => {
  it('draws a new card instead of moving its placeholder up when other types have no data', () => {
    const grid = (props: Partial<React.ComponentProps<typeof AssetsOverviewGrid>>) => (
      <AssetsOverviewGrid
        breakdown={[]}
        isLoading={false}
        activeServiceId="svc-1"
        getTimeQueryString={() => ''}
        getFilterQueryString={() => ''}
        onSelectHelp={() => {}}
        {...props}
      />
    )
    const { rerender } = render(grid({ isLoading: true }))
    const cards = () => screen.getByTestId('assets-overview-grid').children
    const placeholder = cards()[5]
    expect(placeholder).toHaveTextContent('API/Dynamic')
    rerender(grid({ breakdown: [{
      asset_type: 'API/Dynamic', requests: 10, egress_bytes: 1, hit_ratio: 0, compression_rate: 0, avg_latency_ms: 1,
    } as never] }))
    expect(cards()).toHaveLength(1)
    expect(cards()[0]).toHaveTextContent('API/Dynamic')
    expect(placeholder).not.toBeInTheDocument()
  })
})
