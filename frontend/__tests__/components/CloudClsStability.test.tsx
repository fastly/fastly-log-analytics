/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { cleanup, render, screen, waitFor, within } from '@testing-library/react'
import { http, HttpResponse } from 'msw/http'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { server } from '@/__tests__/helpers/msw/handlers'
import { createTestQueryClient, renderWithQuery, stubIntersectionObserver } from '@/__tests__/helpers/page-smoke'
import { getApiBase, queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { useServiceStore, useTimezoneStore } from '@/stores/filterStore'
import { SessionsClient } from '@/app/sessions/_sections/SessionsClient'
import SessionsLoading from '@/app/sessions/loading'
import { ScoringControls, SessionsTable } from '@/app/sessions/_sections/SessionsTable'
import { ReportShell } from '@/components/ReportLayout'
import PerformanceClient from '@/app/performance/_sections/PerformanceClient'
import OriginClient from '@/app/origin/_sections/OriginClient'
import AssetsClient from '@/app/assets-shield/_sections/AssetsClient'
import { AssetsEfficiencySection, AssetsOverviewGrid } from '@/app/assets-shield/_sections/AssetsSummaryAndHelp'
import { AssetsHotspotsSection } from '@/app/assets-shield/_sections/AssetsTables'
import FastlyValueClient from '@/app/fastly-value/_sections/FastlyValueClient'

const layout = vi.hoisted(() => ({
  filterPayload: {} as Record<string, unknown>,
}))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>{props.children({
      activeServiceId: 'svc-1',
      startTime: '2027-01-15T08:00:00Z',
      endTime: '2027-01-15T10:00:00Z',
      filterPayload: layout.filterPayload,
      timezone: 'UTC',
      trend: 'off',
      setTrend: () => {},
      intervalButtons: null,
      config: { spanHours: 2, effectiveInterval: '1 hour', validIntervals: new Set(['1 hour']), validTrends: new Set(['off']) },
    })}</div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())
vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))
vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: () => <div data-testid="plot" />,
}))
vi.mock('@/components/SessionScoring/scoringHooks', () => ({
  useScoringLabels: () => ({ labelBySid: new Map(), idBySid: new Map(), labels: [] }),
}))

const meta = {
  data_from: '2027-01-15T08:00:00.000Z',
  data_through: '2027-01-15T09:45:00.000Z',
  approximate: [],
  lower_bound: [],
}

function seededCloudClient() {
  const qc = createTestQueryClient({ queries: { retry: false } })
  qc.setQueryData(queryKeys.bootstrap(), {
    runtime_mode: 'cloud',
    active_service_id: 'svc-1',
    services: [{ service_id: 'svc-1', name: 'Demo', active: true }],
    settings: {},
  })
  return qc
}

beforeEach(() => {
  layout.filterPayload = {}
  useTimezoneStore.setState({ timezone: 'UTC' })
  useServiceStore.setState({
    services: [{ id: 'svc-1', name: 'Demo', active: true, cmcdEnabled: false, capabilities: {} }] as never,
    activeServiceId: 'svc-1',
    isInitialized: true,
  })
  window.history.replaceState(null, '', '/')
})

afterEach(() => {
  setCloudModeRuntime(false)
  vi.unstubAllGlobals()
  useServiceStore.setState({ services: [], activeServiceId: null, isInitialized: false })
  cleanup()
})

describe('Cloud CLS stability across report routes', () => {
  it('keeps /sessions UpdatingBadge and error alert inside the reserved table shell', async () => {
    server.use(
      http.post(`${getApiBase()}/api/sessions`, () =>
        HttpResponse.json({ detail: 'timeout' }, { status: 500 }),
      ),
    )
    renderWithQuery(<SessionsClient />, { queryClient: seededCloudClient(), withNuqs: true })

    const alert = await screen.findByRole('alert')
    const tableContainer = screen.getByTestId('sessions-table-container')
    const controls = screen.getByTestId('sessions-scoring-controls')
    expect(tableContainer.contains(alert)).toBe(true)
    expect(controls.compareDocumentPosition(tableContainer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(tableContainer.className).toContain('min-h-[min(774px,calc(100dvh-26px))]')
    expect(screen.getByTestId('sessions-pagination-slot').className).toContain('min-h-[46px]')
    expect(screen.getByTestId('user-sessions-explorer').firstElementChild).toBe(controls)

    cleanup()
    render(
      <SessionsTable
        data={{
          _is_cached: false,
          asn_names: {},
          sessions: [],
          total: 0,
          page: 1,
          limit: 100,
          has_rtt: false,
          has_ja4: false,
          has_edge: false,
          has_edge_sid: false,
          has_cmcd: false,
        }}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={true}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={() => {}}
        onRowClick={() => {}}
      />,
    )
    expect(within(screen.getByTestId('sessions-table-container')).getByText('Updating')).toBeInTheDocument()
  })

  it('keeps /sessions left controls and Refresh anchored when CMCD toggles on', () => {
    const base = {
      flaggedOnly: false,
      setFlaggedOnly: () => {},
      streamingOnly: false,
      setStreamingOnly: () => {},
      minReqs: '' as const,
      setMinReqs: () => {},
      min4xxPct: '' as const,
      setMin4xxPct: () => {},
      data: undefined,
      isFetching: false,
      isLoadingInitial: false,
      refetch: () => {},
    }
    const { rerender } = render(<ScoringControls {...base} cmcdEnabled={false} />)
    const controls = screen.getByTestId('sessions-scoring-controls')
    expect(controls.className).toContain('min-h-[58px]')
    expect(controls.className).toContain('h-[58px]')
    expect(controls.className).toContain('flex-nowrap')
    expect(controls.className).toContain('overflow-x-auto')
    expect(screen.queryByTestId('streaming-only-switch')).toBeNull()

    rerender(<ScoringControls {...base} cmcdEnabled={true} flaggedOnly={true} />)
    const labels = Array.from(controls.querySelectorAll('label')).map((el) => el.textContent?.trim())
    expect(labels.slice(0, 4)).toEqual(['Flagged only', 'Min. requests', 'Min. 4xx%', 'Streaming sessions'])
    expect(controls.lastElementChild).toContainElement(screen.getByRole('button', { name: 'Clear filters' }))
    expect(controls.lastElementChild).toContainElement(screen.getByRole('button', { name: 'Refresh' }))
  })

  it('hides /sessions table headers during initial load until optional column flags arrive', () => {
    render(
      <SessionsTable
        data={undefined}
        activeServiceId="svc-1"
        isLoadingInitial={true}
        isFetching={true}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={() => {}}
        onRowClick={() => {}}
      />,
    )
    const headerRow = screen.getByTestId('sessions-table-container').querySelector('thead tr')
    expect(headerRow?.className).toContain('invisible')
  })

  it('reserves /sessions optional columns during initial load when expectedColumns are known and matches data afterwards', () => {
    const baseProps = {
      activeServiceId: 'svc-1',
      labelBySid: new Map(),
      idBySid: new Map(),
      onFlagged: () => {},
      onRowClick: () => {},
    }
    const { rerender } = render(
      <SessionsTable
        {...baseProps}
        data={undefined}
        isLoadingInitial={true}
        isFetching={true}
        expectedColumns={{ hasRtt: true, hasJa4: true, hasEdge: true, hasEdgeSid: true }}
      />,
    )
    const container = screen.getByTestId('sessions-table-container')
    const headerRow = container.querySelector('thead tr')
    expect(headerRow?.className).toContain('invisible')
    const loadingHeaders = Array.from(container.querySelectorAll('thead th')).map((th) => th.textContent?.trim())
    expect(loadingHeaders).toEqual(expect.arrayContaining(['Med. RTT', 'JA4', 'Edge / Shield', 'Flag']))

    rerender(
      <SessionsTable
        {...baseProps}
        data={{
          _is_cached: false,
          asn_names: {},
          sessions: [],
          total: 0,
          page: 1,
          limit: 100,
          has_rtt: false,
          has_ja4: true,
          has_edge: false,
          has_edge_sid: false,
          has_cmcd: false,
        }}
        isLoadingInitial={false}
        isFetching={false}
        expectedColumns={{ hasRtt: true, hasJa4: true, hasEdge: true, hasEdgeSid: true }}
      />,
    )
    const loadedHeaders = Array.from(container.querySelectorAll('thead th')).map((th) => th.textContent?.trim())
    expect(loadedHeaders).toContain('JA4')
    expect(loadedHeaders).not.toContain('Med. RTT')
    expect(loadedHeaders).not.toContain('Edge / Shield')
    expect(loadedHeaders).not.toContain('Flag')
  })

  it('keeps /sessions optional columns stable across warm reload gaps and matches fixed row height and intrinsic size', () => {
    const baseProps = {
      activeServiceId: 'svc-1',
      labelBySid: new Map(),
      idBySid: new Map(),
      onFlagged: () => {},
      onRowClick: () => {},
    }
    const { rerender } = render(
      <SessionsTable
        {...baseProps}
        data={{
          _is_cached: false,
          asn_names: {},
          sessions: [],
          total: 0,
          page: 1,
          limit: 100,
          has_rtt: true,
          has_ja4: true,
          has_edge: false,
          has_edge_sid: true,
          has_cmcd: false,
        }}
        isLoadingInitial={false}
        isFetching={false}
      />,
    )
    const container = screen.getByTestId('sessions-table-container')
    expect(container.className).toContain('[contain-intrinsic-size:774px]')
    expect(container.querySelector('table')?.className).toContain('[&_tbody_tr[tabindex]]:h-[48px]')

    // Warm reload without expectedColumns preserves previously resolved columns on the same service.
    rerender(
      <SessionsTable
        {...baseProps}
        data={undefined}
        isLoadingInitial={true}
        isFetching={true}
      />,
    )
    const warmHeaders = Array.from(container.querySelectorAll('thead th')).map((th) => th.textContent?.trim())
    expect(warmHeaders).toEqual(expect.arrayContaining(['Med. RTT', 'JA4', 'Flag']))
    expect(warmHeaders).not.toContain('Edge / Shield')

    // Switching service resets cached optional columns.
    rerender(
      <SessionsTable
        {...baseProps}
        activeServiceId="svc-2"
        data={undefined}
        isLoadingInitial={true}
        isFetching={true}
      />,
    )
    const switchedHeaders = Array.from(container.querySelectorAll('thead th')).map((th) => th.textContent?.trim())
    expect(switchedHeaders).not.toContain('Med. RTT')
    expect(switchedHeaders).not.toContain('JA4')
    expect(switchedHeaders).not.toContain('Flag')
  })

  it('renders session-shaped skeleton matching controls, table, and pagination slots during loading', () => {
    const { unmount } = render(<SessionsLoading hideHeader />)
    const skeleton = screen.getByTestId('sessions-skeleton')
    expect(skeleton.innerHTML).toContain('min-h-[58px]')
    expect(skeleton.innerHTML).toContain('min-h-[min(774px,calc(100dvh-26px))]')
    expect(skeleton.innerHTML).toContain('min-h-[46px]')
    unmount()

    renderWithQuery(
      <ReportShell
        title="User Sessions"
        isReadyOverride={false}
        requireService={false}
        loadingFallback={<SessionsLoading hideHeader />}
      >
        <div>Loaded</div>
      </ReportShell>,
      { queryClient: seededCloudClient(), withNuqs: true },
    )
    expect(screen.getByTestId('sessions-skeleton')).toBeInTheDocument()
    expect(screen.queryByTestId('skeleton')).toBeNull()
  })

  it('reserves /performance waterfall note line and caps ranking cards to min-h-[560px]', async () => {
    setCloudModeRuntime(true)
    server.use(
      http.post(`${getApiBase()}/api/performance/aggregates`, () =>
        HttpResponse.json({
          ttl_dist: [],
          waterfall: {
            avg: { edge_processing: 1, origin_wait: 10, origin_download: 2, client_download: 3 },
            total_requests: 100,
            first_byte_requests: 80,
            last_byte_requests: 80,
          },
          top_urls: Array.from({ length: 20 }, (_, i) => ({
            url: `/path/${i}`, requests: 20, avg: 50, p50: 40, p95: 80, p99: 120,
          })),
          top_asns: [],
          scatter: [],
          rollup: meta,
        }),
      ),
    )
    const { container } = renderWithQuery(<PerformanceClient />, {
      queryClient: seededCloudClient(),
      withNuqs: true,
    })

    const notesSlot = await screen.findByTestId('waterfall-notes-slot')
    expect(notesSlot.className).toContain('min-h-9')
    expect(notesSlot.className).toContain('lg:min-h-5')
    expect(container.querySelector('[class*="content-visibility:auto"]')).toBeNull()
    const scrollBox = (await screen.findByText('/path/0')).closest('div.overflow-auto')
    expect(scrollBox?.className).toContain('max-h-[400px]')
  })

  it('reserves responsive /origin aggregates height and keeps RollupDataThroughSlot on empty', async () => {
    setCloudModeRuntime(true)
    server.use(
      http.post(`${getApiBase()}/api/origin/aggregates`, () =>
        HttpResponse.json({ has_data: false, summary: { has_data: false }, rollup: meta }),
      ),
    )
    renderWithQuery(<OriginClient />, { queryClient: seededCloudClient(), withNuqs: true })

    expect(screen.getByTestId('origin-aggregates-slot').className).toContain('mb-6')
    expect(screen.getByTestId('origin-aggregates-slot').className).toContain('md:min-h-[660px]')
    expect(screen.getByTestId('origin-aggregates-slot').className).toContain('lg:min-h-[338px]')

    expect(await screen.findByText('No Origin Metrics Yet')).toBeInTheDocument()
    expect(screen.getByTestId('rollup-data-through-slot')).toBeInTheDocument()
  })

  it('keeps /assets-shield summary sections painted when deferred hotspots fail and reserves banner slot', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    server.use(
      http.post(`${getApiBase()}/api/assets/aggregates`, async ({ request }) => {
        const body = await request.json() as { sections?: string[] }
        if (body.sections?.includes('summary')) {
          return HttpResponse.json({
            missing_fields: [],
            asset_type_breakdown: [{
              asset_type: 'Images', requests: 100, bytes: 1000, total_bytes: 1000, egress_bytes: 1000,
              pct_requests: 100, cache_hit_ratio: 0.9, hit_ratio_pct: 90, compression_rate: 0.5, avg_ttfb_ms: 10,
            }],
            cache_performance: [],
            compression_performance: [],
            rollup: meta,
          })
        }
        return HttpResponse.json({ detail: 'boom' }, { status: 500 })
      }),
    )

    renderWithQuery(<AssetsClient />, { queryClient: seededCloudClient(), withNuqs: true })
    expect(await screen.findByText('100 reqs')).toBeInTheDocument()
    expect(screen.getByTestId('missing-asset-fields-slot').className).toContain('min-h-[92px]')
    expect(screen.queryByTestId('missing-asset-fields-banner')).not.toBeInTheDocument()

    observer.fire(true)
    await waitFor(() => {
      expect(within(screen.getByTestId('assets-uncompressed-card')).getByRole('alert')).toBeInTheDocument()
      expect(within(screen.getByTestId('assets-low-ttl-card')).getByRole('alert')).toBeInTheDocument()
    })
    expect(screen.getByText('100 reqs')).toBeInTheDocument()
    expect(screen.queryByText('Error Loading Assets Data')).toBeNull()
  })

  it('matches /assets-shield card heights across md/lg and keeps efficiency/hotspot cards off content-visibility', () => {
    render(
      <>
        <AssetsOverviewGrid
          breakdown={[]}
          isLoading={true}
          activeServiceId="svc-1"
          getTimeQueryString={() => ''}
          getFilterQueryString={() => ''}
          onSelectHelp={() => {}}
        />
        <AssetsEfficiencySection
          breakdown={[]}
          cachePerf={[]}
          compPerf={[]}
          isLoading={true}
          activeServiceId="svc-1"
          getTimeQueryString={() => ''}
          getFilterQueryString={() => ''}
          onSelectHelp={() => {}}
        />
        <AssetsHotspotsSection
          largeUncompressed={[]}
          lowTtl={[]}
          isLoading={true}
          urlFilterHrefPrefix="/dashboard?service=svc-1"
          filters={{}}
          onSelectHelp={() => {}}
        />
      </>,
    )
    expect(screen.getByTestId('assets-overview-grid').className).toContain('md:min-h-[468px]')
    expect(screen.getByTestId('assets-overview-grid').className).toContain('lg:min-h-[304px]')
    expect(screen.getByTestId('assets-cache-efficiency-card').className).not.toContain('content-visibility:auto')
    expect(screen.getByTestId('assets-compression-card').className).not.toContain('content-visibility:auto')
    expect(screen.getByTestId('assets-uncompressed-card').className).toContain('min-h-[420px]')
    expect(screen.getByTestId('assets-low-ttl-card').className).toContain('min-h-[420px]')
    expect(screen.getByTestId('assets-uncompressed-card').className).not.toContain('content-visibility:auto')
  })

  it('keeps /assets-shield full-shell height when summary query fails', async () => {
    setCloudModeRuntime(true)
    server.use(
      http.post(`${getApiBase()}/api/assets/aggregates`, () =>
        HttpResponse.json({ detail: 'boom' }, { status: 500 }),
      ),
    )
    renderWithQuery(<AssetsClient />, { queryClient: seededCloudClient(), withNuqs: true })
    const shell = await screen.findByTestId('assets-error-shell')
    expect(shell.className).toContain('min-h-[1260px]')
    expect(within(shell).getByText('Error Loading Assets Data')).toBeInTheDocument()
  })

  it('stacks /fastly-value RollupDataThroughSlot below TabsList and reserves error height', async () => {
    setCloudModeRuntime(true)
    server.use(
      http.post(`${getApiBase()}/api/value/summary`, () =>
        HttpResponse.json({ detail: 'boom' }, { status: 500 }),
      ),
    )
    renderWithQuery(<FastlyValueClient />, { queryClient: seededCloudClient(), withNuqs: true })

    const tablist = screen.getByRole('tablist')
    const slot = screen.getByTestId('rollup-data-through-slot')
    expect(tablist.parentElement?.className).toContain('space-y-3')
    expect(tablist.parentElement?.contains(slot)).toBe(true)

    const errorSlot = await screen.findByTestId('fastly-value-error-slot')
    expect(errorSlot.className).toContain('min-h-[608px]')
    expect(within(errorSlot).getByText('Service Summary unavailable')).toBeInTheDocument()
    expect(screen.getByTestId('fastly-value-content-slot').className).toContain('min-h-[820px]')
  })
})
