/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { act, cleanup, screen, waitFor } from '@testing-library/react'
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
import { RumClient } from '@/app/rum/_sections/RumClient'
import { RumClientResourceTablesSection } from '@/app/rum/_sections/RumTablesSection'
import { TopFlaggedTable } from '@/components/SessionScoring/TopFlaggedTable'
import { SessionScoringClient } from '@/app/admin/session-scoring/_sections/SessionScoringClient'
import SessionsClient, { SessionsTable } from '@/app/sessions/_sections/SessionsClient'
import { useFilterStore, useServiceStore, useTimezoneStore } from '@/stores/filterStore'

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
  stubGetAnimations()
})

vi.mock('next/navigation', () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn(), prefetch: vi.fn(), back: vi.fn() }),
  useSearchParams: () => new URLSearchParams('service=svc-1'),
  usePathname: () => '/sessions',
}))

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())
vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>
      {props.children({
        activeServiceId: 'svc-1',
        startTime: '2027-01-15T08:00:00Z',
        endTime: '2027-01-15T10:00:00Z',
        filterPayload: {},
        timezone: 'UTC',
        trend: 'off',
        setTrend: () => {},
        intervalButtons: null,
        config: { spanHours: 2, effectiveInterval: '1 hour', validIntervals: new Set(['1 hour']), validTrends: new Set(['off']) },
      })}
    </div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: () => <div data-testid="plotly" />,
}))

function seedAdminBootstrap(qc: ReturnType<typeof createTestQueryClient>, cloud = false) {
  qc.setQueryData(queryKeys.bootstrap(), {
    runtime_mode: cloud ? 'cloud' : 'high_scale',
    active_service_id: 'svc-1',
    services: [{ service_id: 'svc-1', name: 'Test Service', cmcd_enabled: false }],
    user: { role: 'admin' },
    settings: {},
  })
}

beforeEach(() => {
  setCloudModeRuntime(false)
  useTimezoneStore.setState({ timezone: 'UTC' })
  useServiceStore.setState({
    activeServiceId: 'svc-1',
    isInitialized: true,
    services: [{ id: 'svc-1', name: 'Test Service', cmcdEnabled: false }],
  })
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
  vi.unstubAllGlobals()
  server.resetHandlers()
  cleanup()
})

describe('P1-4 UI coverage flags', () => {
  it('shows capped notice on RumClientResourceTablesSection when capped is true and hides when false', () => {
    const { rerender } = renderWithQuery(
      <RumClientResourceTablesSection
        slowestUrls={[{ url: '/app.js', requests: 10, avg: 50, p50: 40, p95: 80, p99: 100, matched_requests: 5 }]}
        slowestNetworks={[]}
        capped
      />,
    )
    expect(screen.getByTestId('rum-resources-capped-notice')).toHaveTextContent(
      'Results capped at 10,000 request IDs; choose a shorter range or add a filter for exact coverage.',
    )

    rerender(
      <RumClientResourceTablesSection
        slowestUrls={[{ url: '/app.js', requests: 10, avg: 50, p50: 40, p95: 80, p99: 100, matched_requests: 5 }]}
        slowestNetworks={[]}
        capped={false}
      />,
    )
    expect(screen.queryByTestId('rum-resources-capped-notice')).not.toBeInTheDocument()
  })

  it('reads capped from Cloud resources_only=1 response in RumClient and displays the amber notice', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    const qc = createTestQueryClient()
    seedAdminBootstrap(qc, true)
    server.use(
      http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({ enabled: true, enabled_at: '2026-01-01T00:00:00Z' }),
      ),
      http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
        const isResourcesOnly = new URL(request.url).searchParams.get('resources_only') === '1'
        if (isResourcesOnly) {
          return HttpResponse.json({
            capped: true,
            slowest_urls: [{ url: '/capped.js', requests: 12, avg: 100, p50: 90, p95: 150, p99: 190, matched_requests: 12 }],
            slowest_networks: [],
          })
        }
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
            fid: { p75: 10, fcp: 1.0, ttfb: 0.3 },
          },
          trends: { timestamps: [], lcp: [], cls: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
          worst_pages: [],
          errors: [],
          environments: { browsers: {}, os: {}, devices: {} },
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

    await waitFor(() => expect(screen.getByText('Worst Performing Pages')).toBeInTheDocument())
    act(() => observer.fire(true))
    const loadResourcesButton = await screen.findByRole('button', { name: 'Load resource timings' })
    act(() => { loadResourcesButton.click() })
    expect(await screen.findByText('/capped.js')).toBeInTheDocument()
    expect(screen.getByTestId('rum-resources-capped-notice')).toHaveTextContent(
      'Results capped at 10,000 request IDs; choose a shorter range or add a filter for exact coverage.',
    )
  })

  it('displays partial enrichment warning in TopFlaggedTable when enrichment_partial is true on /scoring/top-flagged', async () => {
    const qc = createTestQueryClient()
    server.use(
      http.get(`${getApiBase()}/api/services/:service_id/scoring/labels`, () =>
        HttpResponse.json({ labels: [], counts: { good: 0, bad: 0, neutral: 0 } }),
      ),
      http.get(`${getApiBase()}/api/services/:service_id/scoring/top-flagged`, () =>
        HttpResponse.json({
          since_hours: 24,
          enrichment_partial: true,
          rows: [
            { timestamp: '2027-01-15T09:00:00Z', edge_sid: 'sid-1', edge_score: 90, ip: null, ua: null, url: null },
          ],
        }),
      ),
    )

    renderWithQuery(<TopFlaggedTable serviceId="svc-1" sinceHours={24} />, { queryClient: qc })
    expect(await screen.findByTestId('top-flagged-enrichment-partial-badge')).toHaveTextContent('Partial enrichment')
    expect(screen.getByTestId('top-flagged-enrichment-partial-alert')).toHaveTextContent(
      'Some rows could not be fully enriched within budget.',
    )
  })

  it('propagates enrichment_partial from /scoring/analytics in SessionScoringClient to TopFlaggedTable', async () => {
    const qc = createTestQueryClient()
    seedAdminBootstrap(qc)
    server.use(
      http.get(`${getApiBase()}/api/services/:service_id/scoring/config`, () =>
        HttpResponse.json({
          status: { enabled: true, capture: 'managed', scoring_fields_enabled: true },
          threshold: { threshold: 75, set_at: null, enforced: false },
          exclude_regex: { current: '', is_default: true, default: '', effective: '' },
          enforce_status_code: { current: 403, default: 403, effective: 403, min: 400, max: 499, is_default: true },
        }),
      ),
      http.get(`${getApiBase()}/api/services/:service_id/scoring/analytics`, () =>
        HttpResponse.json({
          enrichment_partial: true,
          health: { since_hours: 24, total_edge_rows: 100, scored_rows: 10, fire_rate_pct: 10, distinct_sids: 5 },
          top_flagged: {
            since_hours: 24,
            rows: [
              { timestamp: '2027-01-15T09:00:00Z', edge_sid: 'sid-2', edge_score: 85, ip: null, ua: null, url: null },
            ],
          },
          score_distribution: { since_hours: 24, rows: [] },
          latency_timeseries: { since_hours: 24, rows: [], has_latency: false },
          compliance_breakdown: { since_hours: 24, rows: [] },
          evaluation_per_reason: { buckets: [] },
          evaluation: { n_good: 0, n_bad: 0 },
        }),
      ),
      http.get(`${getApiBase()}/api/services/:service_id/scoring/labels`, () =>
        HttpResponse.json({ labels: [], counts: { good: 0, bad: 0, neutral: 0 } }),
      ),
    )

    renderWithQuery(<SessionScoringClient />, { queryClient: qc })
    expect(await screen.findByTestId('top-flagged-enrichment-partial-alert')).toHaveTextContent(
      'Some rows could not be fully enriched within budget.',
    )
    expect(screen.getByTestId('top-flagged-enrichment-partial-badge')).toHaveTextContent('Partial enrichment')
  })

  it('labels pager and table total explicitly when total_scope is loaded_slice and omits it for full', async () => {
    const qc = createTestQueryClient()
    seedAdminBootstrap(qc, true)
    const row = {
      ip: '198.51.100.1',
      country: 'US',
      asn: 64512,
      session_start: '2027-01-15T09:00:00Z',
      session_end: '2027-01-15T09:05:00Z',
      req_count: 50,
      reqs_4xx: 0,
      flagged: false,
    }
    let scope: 'loaded_slice' | 'full' = 'loaded_slice'
    server.use(
      http.get(`${getApiBase()}/api/services/:service_id/scoring/labels`, () =>
        HttpResponse.json({ labels: [], counts: { good: 0, bad: 0, neutral: 0 } }),
      ),
      http.post(`${getApiBase()}/api/sessions`, () =>
        HttpResponse.json({
          sessions: [row],
          asn_names: {},
          total: 250,
          total_scope: scope,
          page: 1,
          limit: 100,
          has_rtt: false,
          has_ja4: false,
          has_edge: false,
          has_edge_sid: false,
          has_cmcd: false,
          _is_cached: false,
        }),
      ),
    )

    renderWithQuery(<SessionsClient />, { queryClient: qc, withNuqs: true })
    expect(await screen.findByText(/Showing 1–100 of 250 sessions in loaded slice \(Page 1 of 3\)/)).toBeInTheDocument()
    expect(screen.getByTestId('sessions-loaded-slice-badge')).toHaveTextContent('250 in loaded slice')

    cleanup()
    scope = 'full'
    const qcFull = createTestQueryClient()
    seedAdminBootstrap(qcFull, true)
    renderWithQuery(<SessionsClient />, { queryClient: qcFull, withNuqs: true })
    expect(await screen.findByText(/Showing 1–100 of 250 sessions \(Page 1 of 3\)/)).toBeInTheDocument()
    expect(screen.queryByText(/in loaded slice/)).not.toBeInTheDocument()
    expect(screen.queryByTestId('sessions-loaded-slice-badge')).not.toBeInTheDocument()
  })

  it('shows loaded slice badge in SessionsTable directly when total_scope is loaded_slice', () => {
    renderWithQuery(
      <SessionsTable
        data={{
          sessions: [],
          asn_names: {},
          total: 42,
          total_scope: 'loaded_slice',
          page: 1,
          limit: 100,
          has_rtt: false,
          has_ja4: false,
          has_edge: false,
          has_edge_sid: false,
          has_cmcd: false,
          _is_cached: false,
        }}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={false}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={vi.fn()}
        onRowClick={vi.fn()}
      />,
    )
    expect(screen.getByTestId('sessions-loaded-slice-badge')).toHaveTextContent('42 in loaded slice')
  })
})
