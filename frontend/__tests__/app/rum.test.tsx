import { act, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw/http'
import { describe, expect, it, vi, beforeAll, beforeEach, afterEach } from 'vitest'
import { useServiceStore, useFilterStore } from '@/stores/filterStore'
import { server } from '@/__tests__/helpers/msw/handlers'
import {
  createTestQueryClient, makeQueryWrapper,
  stubResizeObserver, stubPointerCaptureAndScroll, stubGetAnimations,
  createUseSSEMock, type ReportLayoutChildArgs, type InteractiveDataTableMockProps,
} from '../helpers/page-smoke'

import { getApiBase, queryKeys } from '@/lib/api'
import RumPageClient, { RumFaroVersionCard, RumStatusPanel } from '@/app/rum/_sections/RumClient'
import { RumEnvironmentAndBeaconsSection, RumVitalsTopSection } from '@/app/rum/_sections/RumVitalsSection'
import {
  RumClientResourceTablesSection,
  RumLiveActivitySection,
  RumWorstPagesAndErrorsSection,
} from '@/app/rum/_sections/RumTablesSection'
import { RumSettingsDialog } from '@/components/Rum/RumSettingsDialog'
import { DisableRumDialog } from '@/components/Rum/RumLifecycleDialogs'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import type { PlotlyChart } from '@/components/PlotlyChart'
import React, { type ComponentProps } from 'react'
import { renderToString } from 'react-dom/server'

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
})

const { state: sseState, start: mockStart, resetState } = createUseSSEMock()
vi.mock('@/hooks/useSSE', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSSE')>()),
  useSSE: () => sseState,
}))

vi.mock('../../playwright.config', () => ({ E2E_BACKEND_PORT: 18004, E2E_FRONTEND_PORT: 13004 }))
vi.mock('@tanstack/react-virtual', async () => (await import('../helpers/page-smoke')).reactVirtualModuleMock())
vi.mock('next-themes', () => ({ useTheme: vi.fn(() => ({ theme: 'light' })) }))

let mockPathname = '/dashboard'
vi.mock('next/navigation', async () => (await import('@/__tests__/helpers/page-smoke')).locationSearchNavigationModuleMock(() => mockPathname))

vi.mock('@uiw/react-codemirror', async () => {
  const R = await import('react')
  return {
    default: R.forwardRef(function MockCodeMirror(
      { value, onChange }: { value: string; onChange: (v: string) => void },
      ref: React.Ref<HTMLTextAreaElement>,
    ) {
      return <textarea ref={ref} data-testid="mock-editor" value={value} onChange={(e) => onChange(e.target.value)} />
    }),
  }
})

let useRealApiClient = false
let useMockAdminFetch = false
const {
  mockGet, mockPost, mockDelete,
  mockAdminFetch, realAdminFetchRef, plotlyMock, dataTableMock, securityActiveFields,
} = vi.hoisted(() => ({
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  mockGet: vi.fn<(...args: any[]) => any>(),
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  mockPost: vi.fn<(...args: any[]) => any>(),
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  mockDelete: vi.fn<(...args: any[]) => any>(),
  useFactsMock: vi.fn(),
  mockAdminFetch: vi.fn(),
  realAdminFetchRef: { current: null as ((...args: unknown[]) => Promise<Response>) | null },
  plotlyMock: vi.fn<(props: ComponentProps<typeof PlotlyChart>) => void>(),
  dataTableMock: vi.fn<(props: InteractiveDataTableMockProps) => void>(),
  securityActiveFields: new Set<string>(),
}))

vi.mock('@/lib/api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/lib/api')>()
  realAdminFetchRef.current = actual.adminFetch as (...args: unknown[]) => Promise<Response>
  const wrap = (fn: unknown, mock: (...a: unknown[]) => unknown) =>
    vi.fn((...args: unknown[]) => (useRealApiClient ? (fn as (...a: unknown[]) => unknown)(...args) : mock(...args)))
  return {
    ...actual,
    adminFetch: (...args: unknown[]) => (useMockAdminFetch ? mockAdminFetch(...args) : realAdminFetchRef.current!(...args)),
    client: {
      GET: wrap(actual.client.GET, mockGet),
      POST: wrap(actual.client.POST, mockPost),
      DELETE: wrap(actual.client.DELETE, mockDelete),
      use: actual.client.use,
    },
    extractApiError: vi.fn((...args: Parameters<typeof actual.extractApiError>) =>
      useRealApiClient ? actual.extractApiError(...args) : String(args[0]),
    ),
    getApiBase: vi.fn((...args: Parameters<typeof actual.getApiBase>) =>
      useRealApiClient ? actual.getApiBase(...args) : 'http://test',
    ),
  }
})

let reportLayoutChildArgs: ReportLayoutChildArgs | null = null
let useMockDataTable = false
let useInteractiveDataTableMock = false
let useMockAnalyticsCard = false
let useMockActiveLogFields = false
let useSecurityActiveFields = false
let mockIsDataReady: boolean | null = null
let useMockHighScaleBootstrap = false
let mockIsAnalyst: boolean | null = null

afterEach(() => { mockIsAnalyst = null })

vi.mock('@/hooks/useBootstrap', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useBootstrap')>()
  return {
    ...actual,
    useActiveLogFields: (...args: Parameters<typeof actual.useActiveLogFields>) =>
      useSecurityActiveFields
        ? {
            ready: true,
            isFieldActive: (id: string) => securityActiveFields.has(id),
            isGroupActive: () => false,
            activeFields: securityActiveFields,
          }
        : useMockActiveLogFields
          ? { ready: true, isFieldActive: vi.fn(() => true), isGroupActive: () => true, activeFields: new Set(['ottfb', 'pop', 'oip']) }
          : actual.useActiveLogFields(...args),
    useIsDataReady: (...args: Parameters<typeof actual.useIsDataReady>) =>
      mockIsDataReady !== null ? mockIsDataReady : actual.useIsDataReady(...args),
    useIsAnalyst: () => (mockIsAnalyst !== null ? mockIsAnalyst : actual.useIsAnalyst()),
    useEffectiveServiceId: (...args: Parameters<typeof actual.useEffectiveServiceId>) =>
      useMockHighScaleBootstrap ? 'service-1' : actual.useEffectiveServiceId(...args),
    useBootstrapResolved: (...args: Parameters<typeof actual.useBootstrapResolved>) =>
      useMockHighScaleBootstrap ? true : actual.useBootstrapResolved(...args),
  }
})

vi.mock('@/hooks/useDashboardCards', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useDashboardCards')>()
  return {
    ...actual,
    useTimeRange: (...args: Parameters<typeof actual.useTimeRange>) =>
      useMockHighScaleBootstrap
        ? { startTime: '2026-09-11T00:00:00Z', endTime: '2026-09-11T01:00:00Z' }
        : actual.useTimeRange(...args),
  }
})

vi.mock('@/components/CostCalculator/CostCalculator', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/components/CostCalculator/CostCalculator')>()),
  CostCalculator: () => <div data-testid="cost-calculator" />,
}))

function resetDefaultStores() {
  useRealApiClient = false
  useMockAdminFetch = false
  useInteractiveDataTableMock = false
  useMockActiveLogFields = false
  useSecurityActiveFields = false
  mockIsDataReady = null
  useMockHighScaleBootstrap = false
  mockPathname = '/dashboard'
  useServiceStore.setState({ activeServiceId: 'test-svc', isInitialized: true, services: [{ id: 'test-svc', name: 'Test' }] })
  useFilterStore.getState().resetAll()
  useFilterStore.setState({
    startTime: '2026-01-01T00:00:00Z', endTime: '2026-01-01T01:00:00Z',
    filters: [], isAutoRange: false, compareMode: false,
  })
}

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const WrappedReportLayout = (props: any) =>
    !reportLayoutChildArgs ? (
      <actual.ReportLayout {...props} />
    ) : (
      <div>
        <h1>{props.title}</h1>
        <div data-testid="header-actions">{props.headerActions}</div>
        {props.children(reportLayoutChildArgs)}
      </div>
    )
  return { ...actual, default: WrappedReportLayout, ReportLayout: WrappedReportLayout }
})

vi.mock('@/components/DataTable', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/DataTable')>()
  const interactive = await (await import('../helpers/page-smoke')).interactiveDataTableModuleMock(dataTableMock)
  return {
    ...actual,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    DataTable: (props: any) =>
      useInteractiveDataTableMock
        ? interactive.DataTable(props)
        : useMockDataTable
          ? <div data-testid="data-table" />
          : <actual.DataTable {...props} />,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    FilterValueCell: (props: any) =>
      useInteractiveDataTableMock
        ? interactive.FilterValueCell(props)
        : useMockDataTable
          ? <span>{props.display ?? props.filters?.[0]?.value}</span>
          : <actual.FilterValueCell {...props} />,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    ColumnVisibilityDropdown: (props: any) =>
      useInteractiveDataTableMock
        ? interactive.ColumnVisibilityDropdown(props)
        : useMockDataTable
          ? null
          : <actual.ColumnVisibilityDropdown {...props} />,
  }
})

vi.mock('@/components/PlotlyChart', async () => (await import('../helpers/page-smoke')).plotlyChartModuleMock(plotlyMock))
vi.mock('@/components/AnalyticsCard', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/AnalyticsCard')>()
  return {
    ...actual,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    AnalyticsCard: (props: any) =>
      !useMockAnalyticsCard ? (
        <actual.AnalyticsCard {...props} />
      ) : (
        <div data-testid="analytics-card">
          <h3>{props.title}</h3>
          {props.error ? <div role="alert">card error</div> : null}
          {props.children}
        </div>
      ),
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    LazyMount: (props: any) => (useMockAnalyticsCard ? <>{props.children}</> : <actual.LazyMount {...props} />),
    TimeSeriesChart: () => <div data-testid="timeseries-chart">TimeSeriesChart</div>,
  }
})
vi.mock('@/components/Map/ChoroplethMap', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/components/Map/ChoroplethMap')>()),
  ChoroplethMap: () => <div data-testid="choropleth-map">ChoroplethMap</div>,
}))
vi.mock('@/components/Map/NetworkMap', () => ({ NetworkMap: () => <div data-testid="network-map" /> }))
vi.mock('@/components/Map/ShieldingMap', () => ({ ShieldingMap: () => <div data-testid="shielding-map" /> }))

describe('RumClient, RumFaroVersionCard, RumSettingsDialog & RumStatusPanel', () => {
  beforeAll(() => {
    stubGetAnimations()
  })
  const SVC = 'svc-rum-client'
  const SVC_FARO = 'svc-faro-card'
  const SVC_PANEL = 'svc-rum-panel'
  const DEFAULT_DIALOG_PROPS = {
    serviceId: 'svc-1',
    open: true,
    availableVersions: ['1.9.0', '1.8.0', '1.7.0'],
    currentVersion: '1.8.0',
    latestVersion: '1.9.0',
  }

  beforeEach(() => {
    setCloudModeRuntime(false)
    resetDefaultStores()
    useRealApiClient = true
    useMockAdminFetch = false
    useMockDataTable = false
    useMockAnalyticsCard = false
    reportLayoutChildArgs = null
  })

  afterEach(() => {
    setCloudModeRuntime(false)
    server.resetHandlers()
  })

  function analytics(overrides: Record<string, unknown> = {}) {
    return {
      no_data: false,
      is_mock: false,
      beacon_count: 42,
      pageview_count: 30,
      interaction_count: 10,
      error_count: 2,
      vitals: {
        lcp: { p75: 2.1, distribution: { good: 80, needs_improvement: 15, poor: 5 } },
        cls: { p75: 0.05, distribution: { good: 90, needs_improvement: 8, poor: 2 } },
        inp: { p75: 150, distribution: { good: 85, needs_improvement: 10, poor: 5 } },
      },
      trends: { timestamps: [], lcp: [], cls: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
      worst_pages: [],
      errors: [],
      environments: { browsers: {}, os: {}, devices: {} },
      ...overrides,
    }
  }

  function versions(overrides: Record<string, unknown> = {}) {
    return {
      available: ['1.9.0', '1.8.0'],
      current: '1.8.0',
      latest: '1.9.0',
      update_available: true,
      ...overrides,
    }
  }

  function mockRumEndpoints({
    versionsHandler,
    analyticsOverrides,
  }: { versionsHandler?: () => Response | Promise<Response>; analyticsOverrides?: Record<string, unknown> } = {}) {
    const apiBase = getApiBase()
    server.use(
      http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({ enabled: true, enabled_at: '2026-01-01T00:00:00Z' }),
      ),
      http.get('/api/services/:service_id/rum/analytics', () => HttpResponse.json(analytics(analyticsOverrides))),
      http.get('/api/services/:service_id/rum/live-events', () => HttpResponse.json([])),
      http.get(`${apiBase}/api/services/:service_id/rum/versions`, () =>
        versionsHandler ? versionsHandler() : HttpResponse.json(versions()),
      ),
    )
  }

  function seededClient() {
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), { active_service_id: SVC, user: { role: 'admin' } })
    return qc
  }

  function renderClient() {
    const qc = seededClient()
    return render(
      <RumPageClient initialServiceId={SVC} />,
      { wrapper: makeQueryWrapper(qc) },
    )
  }

  describe('RUM query failures', () => {
    it('replaces failed analytics skeletons with a retry that recovers the report', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints()
      let failed = true
      server.use(http.get('/api/services/:service_id/rum/analytics', () =>
        failed ? HttpResponse.json({ error: 'unavailable' }, { status: 503 }) : HttpResponse.json(analytics()),
      ))
      renderClient()

      expect(await screen.findByText('RUM analytics unavailable')).toBeInTheDocument()
      failed = false
      await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      expect(screen.queryByText('RUM analytics unavailable')).not.toBeInTheDocument()
    })

    it('does not disguise failed live events as an empty activity table', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints()
      let failed = true
      server.use(http.get('/api/services/:service_id/rum/live-events', () =>
        failed ? HttpResponse.json({ error: 'unavailable' }, { status: 503 }) : HttpResponse.json([]),
      ))
      renderClient()

      expect(await screen.findByText('Live activity unavailable')).toBeInTheDocument()
      expect(screen.getByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      failed = false
      await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
      await waitFor(() => expect(screen.queryByText('Live activity unavailable')).not.toBeInTheDocument())
    })
  })

  describe('RumClient — Faro version card placement', () => {
    it('admin: renders the Faro version card alongside the vitals dashboard when RUM is enabled', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints()

      renderClient()

      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      expect(await screen.findByText(/faro sdk:/i)).toBeInTheDocument()
      expect(await screen.findByText('1.8.0')).toBeInTheDocument()
      expect(screen.getByText('RUM Settings')).toBeInTheDocument()
      expect(screen.getByText('Installation Instructions')).toBeInTheDocument()
    })

    it('analyst: does not render the version card, and never calls /rum/versions', async () => {
      mockIsAnalyst = true
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      let versionsCalled = false
      mockRumEndpoints({
        versionsHandler: () => {
          versionsCalled = true
          return HttpResponse.json(versions())
        },
      })

      renderClient()

      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      expect(screen.queryByText(/faro sdk:/i)).not.toBeInTheDocument()
      expect(screen.queryByText('Installation Instructions')).not.toBeInTheDocument()

      await new Promise((r) => setTimeout(r, 50))
      expect(versionsCalled).toBe(false)
    })

    it('a 503 from /rum/versions leaves the dashboard usable', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints({
        versionsHandler: () => HttpResponse.json({ error: 'faro_registry_unavailable' }, { status: 503 }),
      })

      renderClient()

      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      await waitFor(() => {
        expect(screen.getByText(/versions offline/i)).toBeInTheDocument()
      })
      expect(screen.getByText('Cumulative Layout Shift (CLS)')).toBeInTheDocument()
      expect(screen.getByText('Interaction to Next Paint (INP)')).toBeInTheDocument()
      expect(screen.getByText('First Contentful Paint (FCP)')).toBeInTheDocument()
      expect(screen.getByText('Time to First Byte (TTFB)')).toBeInTheDocument()
    })
  })

  describe('RumClient — worst pages table', () => {
    it('renders worst pages through the shared table with formatted vitals', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints({
        analyticsOverrides: {
          worst_pages: [
            { path: '/checkout', views: 12, avg_load_time: 3.456, lcp_p75: 4.2, cls_p75: 0.123 },
            { path: '/home', views: 3, avg_load_time: null, lcp_p75: null, cls_p75: null },
          ],
        },
      })

      renderClient()

      expect(await screen.findByText('/checkout')).toBeInTheDocument()
      for (const name of ['Path', 'Pageviews', 'Avg Load (s)', 'LCP p75', 'CLS p75']) {
        expect(screen.getByRole('columnheader', { name })).toBeInTheDocument()
      }
      expect(screen.getByText('3.5s')).toBeInTheDocument()
      expect(screen.getByText('4.20s')).toBeInTheDocument()
      expect(screen.getByText('0.12')).toBeInTheDocument()
      expect(screen.getByText('/home')).toBeInTheDocument()
    })

    it('sanitizes Unknown metadata in Live Activity Monitor rows to clean em-dashes', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints()
      server.use(
        http.get('/api/services/:service_id/rum/live-events', () =>
          HttpResponse.json([
            {
              time: '2026-10-29T12:00:00Z',
              type: 'vital',
              path: '/checkout',
              desc: 'Metric LCP: 1850ms (GOOD)',
              browser: 'Chrome',
              os: 'Mac OS',
              raw_log: {
                city: 'Denver',
                region: 'CO',
                country: 'US',
                pop: 'DEN',
                tls: '1.3',
                ttfb: 145,
              },
            },
            {
              time: '2026-10-29T12:01:00Z',
              type: 'error',
              path: '/broken',
              desc: 'ReferenceError: x is not defined',
              browser: 'Unknown',
              os: 'Unknown',
              raw_log: {
                city: 'Unknown',
                region: 'Unknown',
                country: 'Unknown',
                pop: 'Unknown',
                tls: 'Unknown',
                ttfb: null,
              },
            },
          ]),
        ),
      )

      renderClient()

      expect(await screen.findByText('Denver, CO, US')).toBeInTheDocument()
      expect(screen.getByText('Chrome on Mac OS')).toBeInTheDocument()
      expect(screen.getByText('DEN')).toBeInTheDocument()
      expect(screen.getByText('TLS 1.3')).toBeInTheDocument()
      expect(screen.getByText('145ms')).toBeInTheDocument()
      expect(screen.queryByText('Unknown, Unknown, Unknown')).not.toBeInTheDocument()
      expect(screen.queryByText('TLS Unknown')).not.toBeInTheDocument()
      expect(screen.queryByText('Unknown on Unknown')).not.toBeInTheDocument()
    })

    it('renders Slowest URLs & Networks cards and Matching Edge Request Log inside Beacon Details', async () => {
      const user = userEvent.setup()
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints({
        analyticsOverrides: {
          estimated: true,
          slowest_urls: [
            {
              url: '/api/high-p99-low-p50',
              requests: 40,
              avg: 500,
              p50: 300,
              p95: 1500,
              p99: 1950,
              matched_requests: 20,
              edge_avg: 120,
              edge_p50: 90,
              edge_p95: 400,
              edge_p99: 500,
            },
            {
              url: '/api/slow-checkout',
              requests: 40,
              avg: 820,
              p50: 700,
              p95: 1450,
              p99: 1900,
              matched_requests: 20,
              edge_avg: 310,
              edge_p50: 280,
              edge_p95: 600,
              edge_p99: 800,
            },
          ],
          slowest_networks: [
            {
              asn: 'AS15169',
              label: 'AS15169 (GOOGLE)',
              requests: 40,
              avg: 820,
              p50: 700,
              p95: 1450,
              p99: 1900,
              matched_requests: 20,
              edge_avg: 310,
              edge_p50: 280,
              edge_p95: 600,
              edge_p99: 800,
            },
          ],
        },
      })
      server.use(
        http.get('/api/services/:service_id/rum/live-events', () =>
          HttpResponse.json([
            {
              time: '2026-10-29T12:02:00Z',
              type: 'resource',
              path: '/checkout',
              desc: 'Resource TTLB (/api/slow-checkout): 1450ms',
              browser: 'Chrome',
              os: 'macOS',
              req_id: 'rid-ui-1',
              resource_url: '/api/slow-checkout',
              raw_log: {
                city: 'Austin',
                region: 'TX',
                country: 'US',
                pop: 'DFW',
                tls: '1.3',
                ttfb: 25,
              },
            },
          ]),
        ),
        http.get('/api/services/:service_id/rum/request-log', ({ request }) => {
          const rid = new URL(request.url).searchParams.get('req_id')
          return HttpResponse.json({
            found: true,
            req_id: rid,
            request: {
              timestamp: '2026-10-29T12:01:59Z',
              method: 'GET',
              url: '/api/slow-checkout',
              status: 200,
              pop: 'DFW',
              elapsed_ms: 310,
              asn: '15169',
            },
          })
        }),
      )

      renderClient()

      expect(await screen.findByText('Slowest URLs (Client TTLB vs Edge)')).toBeInTheDocument()
      expect(screen.getByText('Slowest Networks (Client TTLB vs Edge)')).toBeInTheDocument()
      const slowUrlsTable = screen.getByRole('table', { name: 'Slowest URLs by client TTLB' })
      const slowUrlRows = within(slowUrlsTable).getAllByRole('row')
      expect(within(slowUrlRows[1]).getByText('/api/slow-checkout')).toBeInTheDocument()
      expect(screen.getAllByRole('combobox', { name: 'Sort client latency' })[0]).toHaveTextContent('Sort: P50')
      expect(screen.getByText('AS15169 (GOOGLE)')).toBeInTheDocument()

      await user.click(screen.getByText('Resource TTLB (/api/slow-checkout): 1450ms'))
      expect(await screen.findByText('Matching Edge Request Log')).toBeInTheDocument()
      expect(await screen.findByText(/310ms/)).toBeInTheDocument()
    })

    it('renders help ? buttons on all 4 KPI tiles and all 16 AnalyticsCards and opens explanation modals', async () => {
      const user = userEvent.setup()
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumEndpoints({
        analyticsOverrides: {
          slowest_urls: [
            {
              url: '/api/slow',
              requests: 10,
              avg: 500,
              p50: 450,
              p95: 800,
              p99: 950,
              matched_requests: 5,
              edge_avg: 120,
              edge_p50: 100,
              edge_p95: 200,
              edge_p99: 250,
            },
          ],
          slowest_networks: [
            {
              asn: 'AS15169',
              label: 'AS15169 (GOOGLE)',
              requests: 10,
              avg: 500,
              p50: 450,
              p95: 800,
              p99: 950,
              matched_requests: 5,
              edge_avg: 120,
              edge_p50: 100,
              edge_p95: 200,
              edge_p99: 250,
            },
          ],
          worst_pages: [{ path: '/checkout', views: 12, avg_load_time: 2.1, lcp_p75: 2.3, cls_p75: 0.04 }],
          errors: [{ message: 'TypeError: x', source: '/app.js', lineno: 10, colno: 2, count: 3 }],
          environments: { browsers: { Chrome: 10 }, os: { macOS: 10 }, devices: { Desktop: 10 } },
        },
      })

      renderClient()

      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()

      const kpiLabels = ['Total Beacons', 'Pageviews', 'Interactions', 'JavaScript Errors'] as const
      for (const label of kpiLabels) {
        expect(screen.getByRole('button', { name: `About ${label}` })).toBeInTheDocument()
      }

      // All 16 AnalyticsCards on the RUM dashboard expose "About this chart"
      const chartHelpButtons = screen.getAllByRole('button', { name: /about this chart/i })
      expect(chartHelpButtons).toHaveLength(16)

      await user.click(screen.getByRole('button', { name: 'About Total Beacons' }))
      let dialog = await screen.findByRole('dialog')
      expect(within(dialog).getByRole('heading', { name: 'Total Beacons' })).toBeInTheDocument()
      expect(within(dialog).getByText(/Faro telemetry payloads/i)).toBeInTheDocument()
      await user.keyboard('{Escape}')

      await user.click(chartHelpButtons[0]!)
      dialog = await screen.findByRole('dialog')
      expect(within(dialog).getByRole('heading', { name: 'Largest Contentful Paint (LCP)' })).toBeInTheDocument()
      expect(within(dialog).getByText(/2\.50s/)).toBeInTheDocument()
      await user.keyboard('{Escape}')

      await user.click(chartHelpButtons[15]!)
      dialog = await screen.findByRole('dialog')
      expect(within(dialog).getByRole('heading', { name: 'Live Activity Monitor' })).toBeInTheDocument()
      expect(within(dialog).getByText(/req_id/i)).toBeInTheDocument()
    })

    it('exposes all 20 dashboard RUM help triggers in Cloud mode as well', () => {
      setCloudModeRuntime(true)
      const qc = createTestQueryClient()
      const slowestUrls = [{ url: '/a', requests: 1, avg: 10, p50: 10, p95: 10, p99: 10, matched_requests: 0, edge_avg: null, edge_p50: null, edge_p95: null, edge_p99: null }]
      const slowestNetworks = [{ asn: 'AS1', label: 'AS1', requests: 1, avg: 10, p50: 10, p95: 10, p99: 10, matched_requests: 0, edge_avg: null, edge_p50: null, edge_p95: null, edge_p99: null }]
      const data = analytics({ slowest_urls: slowestUrls, slowest_networks: slowestNetworks })

      render(
        <>
          <RumVitalsTopSection
            analytics={data as never}
            startTime="2026-10-29T00:00:00Z"
            endTime="2026-10-29T12:00:00Z"
            timezone="UTC"
          />
          <RumClientResourceTablesSection
            slowestUrls={slowestUrls as never}
            slowestNetworks={slowestNetworks as never}
          />
          <RumWorstPagesAndErrorsSection worstPages={[]} errors={[]} />
          <RumEnvironmentAndBeaconsSection
            analytics={data as never}
            startTime="2026-10-29T00:00:00Z"
            endTime="2026-10-29T12:00:00Z"
            timezone="UTC"
          />
          <RumLiveActivitySection liveEvents={[]} isLiveEventsLoading={false} timezone="UTC" serviceId={SVC} />
        </>,
        { wrapper: makeQueryWrapper(qc) },
      )
      expect(screen.getByRole('button', { name: 'About Total Beacons' })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: 'About Pageviews' })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: 'About Interactions' })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: 'About JavaScript Errors' })).toBeInTheDocument()
      expect(screen.getAllByRole('button', { name: /about this chart/i })).toHaveLength(16)
    })
  })

  describe('RumClient — range wire', () => {
    it('sends range_token+anchor on the default window and keys the query [rum-analytics, svc, token, anchor, filters]', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      useFilterStore.getState().resetAll()
      mockRumEndpoints()
      let seen: URLSearchParams | null = null
      server.use(
        http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
          seen = new URL(request.url).searchParams
          return HttpResponse.json(analytics())
        }),
      )

      const qc = seededClient()
      render(<RumPageClient initialServiceId={SVC} />, { wrapper: makeQueryWrapper(qc) })
      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()

      const params = seen as URLSearchParams | null
      expect(params?.get('range_token')).toBe('24h')
      expect(params?.get('anchor')).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00Z$/)

      const key = qc
        .getQueryCache()
        .getAll()
        .map((q) => q.queryKey as unknown[])
        .find((k) => k[0] === 'rum-analytics')
      expect(key).toEqual(['rum-analytics', SVC, '24h', params?.get('anchor'), {}])
    })

    it('sends matching range_token+anchor on /rum/live-events on default cold 24h loads', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      useFilterStore.getState().resetAll()
      mockRumEndpoints()
      let analyticsParams: URLSearchParams | null = null
      let liveParams: URLSearchParams | null = null
      server.use(
        http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
          analyticsParams = new URL(request.url).searchParams
          return HttpResponse.json(analytics())
        }),
        http.get('/api/services/:service_id/rum/live-events', ({ request }) => {
          liveParams = new URL(request.url).searchParams
          return HttpResponse.json([])
        }),
      )

      const qc = seededClient()
      render(<RumPageClient initialServiceId={SVC} />, { wrapper: makeQueryWrapper(qc) })
      await waitFor(() => expect(liveParams).not.toBeNull())

      const live = liveParams as unknown as URLSearchParams
      const anal = analyticsParams as unknown as URLSearchParams
      expect(live.get('range_token')).toBe(anal.get('range_token'))
      expect(live.get('anchor')).toBe(anal.get('anchor'))
    })

    it('hydrates a cold 1h load without first fetching the default 24h window', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      useFilterStore.getState().resetAll()
      const now = Date.now()
      useFilterStore.getState().setRelativeRange('1h', new Date(now - 3_600_000).toISOString(), new Date(now).toISOString())
      mockRumEndpoints()
      const analyticsTokens: (string | null)[] = []
      const liveEventSpans: number[] = []
      server.use(
        http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
          analyticsTokens.push(new URL(request.url).searchParams.get('range_token'))
          return HttpResponse.json(analytics())
        }),
        http.get('/api/services/:service_id/rum/live-events', ({ request }) => {
          const params = new URL(request.url).searchParams
          liveEventSpans.push(Date.parse(params.get('end_time') ?? '') - Date.parse(params.get('start_time') ?? ''))
          return HttpResponse.json([])
        }),
      )
      const seededClient = () => {
        const qc = createTestQueryClient()
        qc.setQueryData(queryKeys.bootstrap(), { active_service_id: SVC })
        return qc
      }
      const ui = <RumPageClient initialServiceId={SVC} />
      const container = document.createElement('div')
      const ServerWrapper = makeQueryWrapper(seededClient())
      container.innerHTML = renderToString(<ServerWrapper>{ui}</ServerWrapper>)
      document.body.appendChild(container)
      const onRecoverableError = vi.fn()

      try {
        render(ui, { container, hydrate: true, onRecoverableError, wrapper: makeQueryWrapper(seededClient()) })
        expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
        await waitFor(() => expect(liveEventSpans.length).toBeGreaterThanOrEqual(1))

        expect(onRecoverableError).not.toHaveBeenCalled()
        expect(analyticsTokens).toEqual(['1h'])
        expect(liveEventSpans.every((span) => span === 3_600_000)).toBe(true)
      } finally {
        container.remove()
      }
    })

    it('drops filter fields RUM has no column for so a status filter carried over from another page cannot 400 the report', async () => {
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      useFilterStore.getState().resetAll()
      useFilterStore.getState().addFilter('status', '200', 'include')
      useFilterStore.getState().addFilter('country', 'US', 'include')
      mockRumEndpoints()
      const seen: string[] = []
      server.use(
        http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
          seen.push(new URL(request.url).searchParams.get('filters') ?? '')
          return HttpResponse.json(analytics())
        }),
        http.get('/api/services/:service_id/rum/live-events', ({ request }) => {
          seen.push(new URL(request.url).searchParams.get('filters') ?? '')
          return HttpResponse.json([])
        }),
      )

      const qc = seededClient()
      render(<RumPageClient initialServiceId={SVC} />, { wrapper: makeQueryWrapper(qc) })
      expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
      await waitFor(() => expect(seen.length).toBeGreaterThanOrEqual(2))

      for (const raw of seen) {
        const filters = JSON.parse(raw) as Record<string, unknown>
        expect(Object.keys(filters)).toEqual(['country'])
      }
    })

    it('defers rum/live-events and resource-timing scan until scrolled into view and sends defer_resources=1 in Cloud mode', async () => {
      setCloudModeRuntime(true)
      const cloudAdapter = await import('@/lib/cloud-engine/adapter')
      const adapterSpy = vi
        .spyOn(cloudAdapter, 'handleCloudAnalyticalRequest')
        .mockImplementation(async (req) => fetch(req))
      const observers: Array<{ target: Element | null; cb: IntersectionObserverCallback }> = []
      vi.stubGlobal('IntersectionObserver', class {
        cb: IntersectionObserverCallback
        target: Element | null = null
        constructor(cb: IntersectionObserverCallback) { this.cb = cb }
        observe(el: Element) { this.target = el; observers.push({ target: el, cb: this.cb }) }
        disconnect() {}
      })
      useServiceStore.setState({
        activeServiceId: SVC,
        services: [{ id: SVC, name: 'Test Service' }],
        isInitialized: true,
      })
      useFilterStore.getState().resetAll()
      mockRumEndpoints()
      const analyticsUrls: string[] = []
      let liveCalls = 0
      server.use(
        http.get('/api/services/:service_id/rum/analytics', ({ request }) => {
          analyticsUrls.push(request.url)
          return HttpResponse.json(analytics())
        }),
        http.get('/api/services/:service_id/rum/live-events', () => {
          liveCalls += 1
          return HttpResponse.json([])
        }),
      )

      try {
        const qc = seededClient()
        const { container } = render(<RumPageClient initialServiceId={SVC} />, { wrapper: makeQueryWrapper(qc) })
        expect(await screen.findByText('Largest Contentful Paint (LCP)')).toBeInTheDocument()
        expect(analyticsUrls.length).toBe(1)
        expect(new URL(analyticsUrls[0]).searchParams.get('defer_resources')).toBe('1')
        expect(liveCalls).toBe(0)
        expect(screen.queryByText(/Waiting for real-time RUM user events/i)).toBeNull()
        expect(screen.queryByText(/No data in this time range yet/i)).toBeNull()
        const pendingPanels = container.querySelectorAll('[data-lazy-panel="pending"]')
        expect(pendingPanels.length).toBe(1)
        expect(pendingPanels[0]?.className).toContain('min-h-[460px]')

        act(() => {
          for (const obs of observers) {
            if (obs.target) {
              obs.cb([{ isIntersecting: true, target: obs.target } as IntersectionObserverEntry], {} as IntersectionObserver)
            }
          }
        })
        await waitFor(() => expect(liveCalls).toBe(1))
        expect(analyticsUrls.some((u) => new URL(u).searchParams.get('resources_only') === '1')).toBe(false)
        const pendingAfterScroll = container.querySelectorAll('[data-lazy-panel="pending"]')
        expect(pendingAfterScroll.length).toBe(0)

        const loadResourcesButton = screen.getByRole('button', { name: 'Load resource timings' })
        act(() => { loadResourcesButton.click() })
        await waitFor(() => expect(analyticsUrls.some((u) => new URL(u).searchParams.get('resources_only') === '1')).toBe(true))
        await waitFor(() => expect(container.querySelectorAll('[data-lazy-panel="ready"]').length).toBe(2))
        const readyPanels = container.querySelectorAll('[data-lazy-panel="ready"]')
        expect(readyPanels[0]?.className).toContain('min-h-[393px]')
        expect(readyPanels[1]?.className).toContain('min-h-[460px]')
      } finally {
        adapterSpy.mockRestore()
        setCloudModeRuntime(false)
        vi.unstubAllGlobals()
      }
    })
  })

  function renderCard(rumEnabled = true) {
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), { active_service_id: SVC_FARO, user: { role: 'admin' } })
    server.use(
      http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({ enabled: rumEnabled }),
      ),
    )
    return render(<RumFaroVersionCard serviceId={SVC_FARO} />, {
      wrapper: makeQueryWrapper(qc),
    })
  }

  function faroVersions(overrides: Record<string, unknown> = {}) {
    return {
      available: ['1.9.0', '1.8.0', '1.7.0'],
      current: '1.8.0',
      latest: '1.9.0',
      update_available: true,
      ...overrides,
    }
  }

  describe('RumFaroVersionCard', () => {
    beforeEach(() => {
      sseState.status = 'idle'
      mockStart.mockClear()
      server.use(
        http.post('/api/services/:service_id/rum/settings', () =>
          HttpResponse.json({ ok: true }),
        ),
      )
    })

    it('renders the pinned and latest version', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json(faroVersions()),
        ),
      )
      renderCard()
      expect(await screen.findByText('1.8.0')).toBeInTheDocument()
    })

    it('surfaces the update-available affordance and enables Upgrade', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json(faroVersions({ current: '1.8.0', latest: '1.9.0', update_available: true })),
        ),
      )
      renderCard()
      expect(await screen.findByText(/update available/i)).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /rum settings/i })).toBeEnabled()
    })

    it('allows changing version/re-deploying when already current', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json(faroVersions({ current: '1.9.0', latest: '1.9.0', update_available: false })),
        ),
      )
      renderCard()
      expect(await screen.findByRole('button', { name: /rum settings/i })).toBeEnabled()
    })

    it('hides the RUM settings/upgrade button when managed externally', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json({
            ...faroVersions({ current: '2.18.0', latest: '2.17.0', update_available: false }),
            managed_externally: true,
          }),
        ),
      )
      renderCard()
      expect(await screen.findByText('2.18.0')).toBeInTheDocument()
      expect(screen.getByText(/managed externally/i)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /rum settings/i })).toBeNull()
    })

    it('degrades gracefully on a registry 503 without breaking the page', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json({ error: 'faro_registry_unavailable' }, { status: 503 }),
        ),
      )
      renderCard()
      expect(await screen.findByText(/versions offline/i)).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /retry/i })).toBeEnabled()
    })

    it('shows an empty-list state distinct from an error', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json({ available: [], current: null, latest: null, update_available: false }),
        ),
      )
      renderCard()
      expect(await screen.findByText(/not pinned/i)).toBeInTheDocument()
      expect(screen.queryByText(/versions offline/i)).not.toBeInTheDocument()
    })

    it('skips the fetch entirely and does not invite an upgrade when RUM is not enabled', async () => {
      let called = false
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () => {
          called = true
          return HttpResponse.json(faroVersions())
        }),
      )
      renderCard(false)
      expect(screen.queryByText(/faro sdk/i)).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /upgrade/i })).not.toBeInTheDocument()
      expect(called).toBe(false)
    })

    it('opens the upgrade dialog defaulting the target to latest (Confirm enabled, not a no-op)', async () => {
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () =>
          HttpResponse.json(faroVersions({ current: '1.8.0', latest: '1.9.0', update_available: true })),
        ),
      )
      const user = userEvent.setup()
      renderCard()
      await user.click(await screen.findByRole('button', { name: /rum settings/i }))
      expect(await screen.findByText(/rum tracking settings/i)).toBeInTheDocument()
      expect(await screen.findByText('Core Web Vitals')).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /apply settings/i })).toBeEnabled()
    })

    it('invalidates the versions query once settings with changed version completes, without a manual reload', async () => {
      let versionCalls = 0
      useMockAdminFetch = true
      mockAdminFetch.mockReset()
      mockAdminFetch.mockResolvedValue({
        ok: true,
        status: 200,
        json: async () => ({ ok: true, message: 'Settings and Faro SDK updated' }),
      })
      server.use(
        http.get(`${getApiBase()}/api/services/:service_id/rum/versions`, () => {
          versionCalls += 1
          return HttpResponse.json(faroVersions({ current: null, latest: '1.9.0', update_available: true }))
        }),
      )
      const user = userEvent.setup()
      renderCard()

      await waitFor(() => expect(versionCalls).toBe(1))
      await user.click(await screen.findByRole('button', { name: /rum settings/i }))
      await screen.findByText('Core Web Vitals')
      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      await waitFor(() => {
        expect(mockAdminFetch).toHaveBeenCalledWith(
          `/api/services/${SVC_FARO}/rum/settings`,
          expect.objectContaining({
            method: 'POST',
            body: expect.stringContaining('"faro_version":"1.9.0"'),
          }),
        )
      })
      expect(mockStart).not.toHaveBeenCalled()

      await waitFor(() => expect(versionCalls).toBe(2))
    })
  })

  function renderDialog(props: Partial<React.ComponentProps<typeof RumSettingsDialog>> = {}) {
    const onOpenChange = vi.fn()
    const onComplete = vi.fn()
    const qc = createTestQueryClient({ queries: { staleTime: Infinity } })
    const svcId = props.serviceId !== undefined ? props.serviceId : DEFAULT_DIALOG_PROPS.serviceId
    if (svcId) {
      qc.setQueryData(queryKeys.rumStatus(svcId), {
        enabled: true,
        capture_vitals: true,
        capture_performance: true,
        capture_errors: true,
        capture_events: true,
      })
    }
    const utils = render(
      <RumSettingsDialog
        {...DEFAULT_DIALOG_PROPS}
        onOpenChange={onOpenChange}
        onComplete={onComplete}
        {...props}
      />,
      { wrapper: makeQueryWrapper(qc) },
    )
    return { ...utils, onOpenChange, onComplete, qc }
  }

  describe('RumSettingsDialog', () => {
    beforeEach(() => {
      resetState()
      useMockAdminFetch = true
      mockAdminFetch.mockReset()
      mockAdminFetch.mockResolvedValue({
        ok: true,
        status: 200,
        json: async () => ({ ok: true, message: 'Settings saved' }),
      })
    })

    it('renders all capture toggle switches and defaults targeted version', () => {
      renderDialog()
      expect(screen.getByText('Core Web Vitals')).toBeInTheDocument()
      expect(screen.getByText('Performance Timings')).toBeInTheDocument()
      expect(screen.getByText('JavaScript Errors')).toBeInTheDocument()
      expect(screen.getByText('Custom Events')).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /apply settings/i })).toBeEnabled()
    })

    it('submits toggles via POST settings endpoint on Confirm when version is unchanged', async () => {
      const user = userEvent.setup()
      const { onComplete } = renderDialog({ currentVersion: '1.9.0', latestVersion: '1.9.0' })

      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      expect(mockAdminFetch).toHaveBeenCalledWith('/api/services/svc-1/rum/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          capture_vitals: true,
          capture_performance: true,
          capture_errors: true,
          capture_events: true,
          capture_resources: true,
          sample_rate: 1,
          error_sample_rate: 1,
          resource_sample_rate: 0.1,
          custom_condition: '',
        }),
      })

      await waitFor(() => expect(onComplete).toHaveBeenCalledTimes(1))
    })

    it('submits settings with faro_version in one POST request when target version changes', async () => {
      const user = userEvent.setup()
      renderDialog({ currentVersion: null })

      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      expect(mockAdminFetch).toHaveBeenCalledWith('/api/services/svc-1/rum/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          capture_vitals: true,
          capture_performance: true,
          capture_errors: true,
          capture_events: true,
          capture_resources: true,
          sample_rate: 1,
          error_sample_rate: 1,
          resource_sample_rate: 0.1,
          custom_condition: '',
          faro_version: '1.9.0',
        }),
      })
      expect(mockStart).not.toHaveBeenCalled()
    })

    it('shows execution screen during progress', async () => {
      let resolveReq!: (v: unknown) => void
      mockAdminFetch.mockImplementationOnce(
        () => new Promise((resolve) => { resolveReq = resolve }),
      )
      const user = userEvent.setup()
      renderDialog({ currentVersion: null })

      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      expect(await screen.findByText(/applying rum settings/i)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /cancel/i })).not.toBeInTheDocument()
      resolveReq({ ok: true, status: 200, json: async () => ({ ok: true, message: 'Settings updated' }) })
    })

    it('calculates and displays estimated uncompressed log line size based on active toggles', async () => {
      const user = userEvent.setup()
      renderDialog()

      expect(screen.getByText(/2\.84 KB/i)).toBeInTheDocument()

      await user.click(screen.getByRole('switch', { name: /javascript errors/i }))
      await user.click(screen.getByRole('switch', { name: /custom events/i }))
      await user.click(screen.getByRole('switch', { name: /performance timings/i }))
      await user.click(screen.getByRole('switch', { name: /resource timing/i }))

      expect(screen.getByText(/423 B/i)).toBeInTheDocument()
    })

    it('submits the zero-capture configuration and surfaces settings errors', async () => {
      const user = userEvent.setup()
      const { onComplete } = renderDialog({ currentVersion: '1.9.0', latestVersion: '1.9.0' })

      for (const label of [/core web vitals/i, /performance timings/i, /javascript errors/i, /custom events/i]) {
        await user.click(screen.getByRole('switch', { name: label }))
      }
      expect(screen.getByText(/Est\. ~1\.15 KB/i)).toBeInTheDocument()
      await user.click(screen.getByRole('switch', { name: /resource timing/i }))
      expect(screen.getByText(/Est\. ~0 B/i)).toBeInTheDocument()

      mockAdminFetch.mockResolvedValueOnce({
        ok: false,
        status: 422,
        json: async () => ({ detail: 'At least one capture category must remain enabled' }),
      })
      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      expect(mockAdminFetch).toHaveBeenCalledWith('/api/services/svc-1/rum/settings', expect.objectContaining({
        body: JSON.stringify({
          capture_vitals: false,
          capture_performance: false,
          capture_errors: false,
          capture_events: false,
          capture_resources: false,
          sample_rate: 1,
          error_sample_rate: 1,
          resource_sample_rate: 0.1,
          custom_condition: '',
        }),
      }))
      expect(await screen.findByText(/At least one capture category must remain enabled/i)).toBeInTheDocument()
      expect(onComplete).not.toHaveBeenCalled()
    })

    it('hydrates log_period and retention_days from status and only submits them when modified', async () => {
      const user = userEvent.setup()
      const qc = createTestQueryClient({ queries: { staleTime: Infinity } })
      qc.setQueryData(queryKeys.rumStatus('svc-1'), {
        enabled: true,
        capture_vitals: true,
        capture_performance: true,
        capture_errors: true,
        capture_events: true,
        capture_resources: true,
        log_period: 600,
        retention_days: 90,
      })
      render(
        <RumSettingsDialog
          {...DEFAULT_DIALOG_PROPS}
          currentVersion="1.9.0"
          latestVersion="1.9.0"
          onOpenChange={vi.fn()}
          onComplete={vi.fn()}
        />,
        { wrapper: makeQueryWrapper(qc) },
      )

      await screen.findByText('RUM Log Period')
      const [periodTrigger, retentionTrigger] = screen.getAllByRole('combobox')
      expect(periodTrigger).toHaveAttribute('id', 'rum-log-period')
      expect(periodTrigger).toHaveTextContent('10 minutes')
      expect(retentionTrigger).toHaveAttribute('id', 'rum-retention-days')
      expect(retentionTrigger).toHaveTextContent('90 days')

      await user.click(periodTrigger)
      await user.click(await screen.findByRole('option', { name: '15 minutes' }))

      await user.click(retentionTrigger)
      await user.click(await screen.findByRole('option', { name: '180 days' }))

      await user.click(screen.getByRole('button', { name: /apply settings/i }))

      expect(mockAdminFetch).toHaveBeenCalledWith('/api/services/svc-1/rum/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          capture_vitals: true,
          capture_performance: true,
          capture_errors: true,
          capture_events: true,
          capture_resources: true,
          sample_rate: 1,
          error_sample_rate: 1,
          resource_sample_rate: 0.1,
          custom_condition: '',
          log_period: 900,
          retention_days: 180,
        }),
      })
    })

    it('returns null without a serviceId', () => {
      const { container } = renderDialog({ serviceId: null })
      expect(container).toBeEmptyDOMElement()
    })
  })

  function renderPanel() {
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), { active_service_id: SVC_PANEL, user: { role: 'admin' } })
    return render(<RumStatusPanel />, { wrapper: makeQueryWrapper(qc) })
  }

  function mockRumStatus(enabled: boolean) {
    server.use(
      http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({ enabled, enabled_at: enabled ? '2026-01-01T00:00:00Z' : null }),
      ),
      http.get('/api/services', () =>
        HttpResponse.json({
          services: [{ service_id: SVC_PANEL, name: 'Test Service' }],
        }),
      ),
    )
  }

  describe('RumStatusPanel', () => {
    beforeEach(() => {
      useMockAdminFetch = false
      useServiceStore.setState({ activeServiceId: null, services: [], isInitialized: false })
    })

    it('lists resource timing when it is the only enabled collector', async () => {
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumStatus(true)
      server.use(http.get('/api/services/:service_id/rum/status', () =>
        HttpResponse.json({
          enabled: true, capture_vitals: false, capture_performance: false,
          capture_errors: false, capture_events: false, capture_resources: true,
        }),
      ))
      renderPanel()
      expect(await screen.findByTestId('admin-rum-capture-summary')).toHaveTextContent('Collectors: Resource Timing')
    })

    it('analyst + RUM not enabled: shows the empty state, not Enable/Disable controls', async () => {
      mockIsAnalyst = true
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumStatus(false)

      renderPanel()

      expect(await screen.findByText(/rum not enabled/i)).toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /enable rum/i })).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /disable rum/i })).not.toBeInTheDocument()
    })

    it('admin + RUM not enabled: still shows Enable/Disable controls', async () => {
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumStatus(false)

      renderPanel()

      expect(await screen.findByRole('button', { name: /enable rum/i })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /disable rum/i })).toBeInTheDocument()
      expect(screen.queryByText(/rum not enabled/i)).not.toBeInTheDocument()
    })

    it('hides storage purge controls when supports_storage_purge is false', async () => {
      server.use(
        http.get('/api/services/:service_id/rum/status', () =>
          HttpResponse.json({ enabled: true, supports_storage_purge: false }),
        ),
      )
      sseState.status = 'idle'
      mockStart.mockClear()
      const qc = createTestQueryClient()
      render(
        <DisableRumDialog
          service={{ service_id: SVC_PANEL, name: 'Cloud Service', logging_enabled: false }}
          open
          onOpenChange={vi.fn()}
        />,
        { wrapper: makeQueryWrapper(qc) },
      )
      expect(await screen.findByRole('status')).toHaveTextContent(/preserves retained RUM data/i)
      expect(screen.queryByRole('switch', { name: /delete/i })).not.toBeInTheDocument()
      await userEvent.click(screen.getByRole('button', { name: 'Disable RUM' }))
      expect(mockStart).toHaveBeenLastCalledWith(`/api/services/${SVC_PANEL}/rum/disable`, {})
    })

    it('High-Scale disable retains its supported resource-removal options', async () => {
      sseState.status = 'idle'
      mockStart.mockClear()
      const qc = createTestQueryClient()
      render(
        <DisableRumDialog
          service={{ service_id: SVC_PANEL, name: 'High-Scale Service', logging_enabled: false }}
          open
          onOpenChange={vi.fn()}
        />,
        { wrapper: makeQueryWrapper(qc) },
      )
      expect(screen.getByRole('switch', { name: 'Delete RUM cloud files' })).toBeChecked()
      expect(screen.getByRole('switch', { name: 'Delete FOS bucket and all data' })).not.toBeChecked()
      await userEvent.click(screen.getByRole('button', { name: 'Disable RUM' }))
      expect(mockStart).toHaveBeenLastCalledWith(`/api/services/${SVC_PANEL}/rum/disable`, {
        remove_cloud_files: true, remove_bucket: false,
      })
    })

    it('renders the ? help trigger on RumStatusPanel and opens the RUM Status explanation dialog', async () => {
      const user = userEvent.setup()
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      mockRumStatus(true)

      renderPanel()

      expect(await screen.findByText('RUM Status')).toBeInTheDocument()
      await user.click(screen.getByRole('button', { name: /about this chart/i }))
      const dialog = await screen.findByRole('dialog')
      expect(within(dialog).getByRole('heading', { name: 'RUM Status' })).toBeInTheDocument()
      expect(within(dialog).getByText(/VCL drift/i)).toBeInTheDocument()
    })

    it('renders Re-apply button when vcl_drift is true for admin, posts settings and refreshes status', async () => {
      const user = userEvent.setup()
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      let drift = true
      let postedBody: Record<string, unknown> | null = null
      server.use(
        http.get('/api/services/:service_id/rum/status', () =>
          HttpResponse.json({
            enabled: true,
            enabled_at: '2026-01-01T00:00:00Z',
            vcl_drift: drift,
            capture_vitals: true,
            capture_performance: false,
            capture_errors: true,
            capture_events: true,
            capture_resources: false,
            sample_rate: 0.75,
            error_sample_rate: 1.0,
            resource_sample_rate: 0.2,
            custom_condition: 'req.http.X-Test == "1"',
            log_period: 600,
            retention_days: 90,
          }),
        ),
        http.get('/api/services', () =>
          HttpResponse.json({
            services: [{ service_id: SVC_PANEL, name: 'Test Service' }],
          }),
        ),
        http.post(`/api/services/${SVC_PANEL}/rum/settings`, async ({ request }) => {
          postedBody = (await request.json()) as Record<string, unknown>
          drift = false
          return HttpResponse.json({ ok: true })
        }),
      )

      renderPanel()

      expect(await screen.findByTestId('admin-rum-vcl-drift')).toHaveTextContent(/Yes/)
      const reapplyBtn = screen.getByTestId('admin-rum-reapply-btn')
      expect(reapplyBtn).toBeEnabled()

      await user.click(reapplyBtn)

      await waitFor(() => {
        expect(postedBody).toEqual({
          capture_vitals: true,
          capture_performance: false,
          capture_errors: true,
          capture_events: true,
          capture_resources: false,
          sample_rate: 0.75,
          error_sample_rate: 1.0,
          resource_sample_rate: 0.2,
          custom_condition: 'req.http.X-Test == "1"',
          log_period: 600,
          retention_days: 90,
        })
      })
      await waitFor(() => expect(screen.getByTestId('admin-rum-vcl-drift')).toHaveTextContent(/No/))
      expect(screen.queryByTestId('admin-rum-reapply-btn')).not.toBeInTheDocument()
    })

    it('hides Re-apply button for analysts even when vcl_drift is true, and surfaces re-apply errors', async () => {
      const user = userEvent.setup()
      useServiceStore.setState({
        activeServiceId: SVC_PANEL,
        services: [{ id: SVC_PANEL, name: 'Test Service' }],
        isInitialized: true,
      })
      server.use(
        http.get('/api/services/:service_id/rum/status', () =>
          HttpResponse.json({
            enabled: true,
            enabled_at: '2026-01-01T00:00:00Z',
            vcl_drift: true,
          }),
        ),
        http.get('/api/services', () =>
          HttpResponse.json({
            services: [{ service_id: SVC_PANEL, name: 'Test Service' }],
          }),
        ),
        http.post(`/api/services/${SVC_PANEL}/rum/settings`, () =>
          HttpResponse.json({ detail: 'reconcile_conflict' }, { status: 409 }),
        ),
      )

      mockIsAnalyst = true
      const { unmount } = renderPanel()
      expect(await screen.findByTestId('admin-rum-vcl-drift')).toHaveTextContent(/Yes/)
      expect(screen.queryByTestId('admin-rum-reapply-btn')).not.toBeInTheDocument()
      unmount()

      mockIsAnalyst = false
      renderPanel()
      await user.click(await screen.findByTestId('admin-rum-reapply-btn'))
      expect(await screen.findByRole('alert')).toHaveTextContent('reconcile_conflict')
    })
  })
})

describe('RUM estimate and cap disclosures', () => {
  it('renders honest disclosures for HLL/histogram estimates, proportional env scaling, and top-5/top-3 caps', () => {
    const analytics = {
      beacon_count: 10,
      pageview_count: 4,
      interaction_count: 4,
      error_count: 2,
      estimated: true,
      vitals: {
        lcp: { p75: 2.1, distribution: { good: 80, needs_improvement: 20, poor: 0 } },
        cls: { p75: 0.05, distribution: { good: 90, needs_improvement: 10, poor: 0 } },
        inp: { p75: 120, distribution: { good: 95, needs_improvement: 5, poor: 0 } },
        fcp: { p75: 1.2, distribution: { good: 85, needs_improvement: 15, poor: 0 } },
        ttfb: { p75: 0.4, distribution: { good: 90, needs_improvement: 10, poor: 0 } },
      },
      trends: { timestamps: [], lcp: [], cls: [], fcp: [], ttfb: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
      environments: { browsers: { Chrome: 4 }, os: { macOS: 4 }, devices: { Desktop: 4 } },
      worst_pages: [{ path: '/checkout', views: 4, avg_load_time: 1.5, lcp_p75: 2.1, cls_p75: 0.05, error_rate: 0 }],
      errors: [{ message: 'Boom', file: 'app.js', line: 1, col: 1, count: 2 }],
    }
    render(
      <>
        <RumVitalsTopSection analytics={analytics as never} startTime={null} endTime={null} timezone="UTC" />
        <RumEnvironmentAndBeaconsSection analytics={analytics as never} startTime={null} endTime={null} timezone="UTC" />
        <RumWorstPagesAndErrorsSection worstPages={analytics.worst_pages as never} errors={analytics.errors as never} estimated />
      </>,
      { wrapper: makeQueryWrapper(createTestQueryClient()) },
    )
    expect(screen.getByText(/HyperLogLog sketches/i)).toBeInTheDocument()
    expect(screen.getByText(/proportionally scaled to match pageviews/i)).toBeInTheDocument()
    expect(screen.getByText(/Top 5 pages in this window · p75 values estimated from histograms/i)).toBeInTheDocument()
    expect(screen.getByText(/Top 3 exceptions by count in this window/i)).toBeInTheDocument()
  })
})
