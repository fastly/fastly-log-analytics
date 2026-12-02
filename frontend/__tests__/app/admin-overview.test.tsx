import { act, render, renderHook, screen, waitFor, fireEvent } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { axe } from 'vitest-axe'
import { http, HttpResponse } from 'msw/http'
import { withNuqsTestingAdapter, type OnUrlUpdateFunction } from 'nuqs/adapters/testing'
import {
  createTestQueryClient, renderWithQuery, renderWithQueryClient,
  stubMatchMedia, stubResizeObserver, stubGetAnimations, stubPointerCaptureAndScroll,

} from '../helpers/page-smoke'
import { describe, expect, it, test, vi, beforeAll, beforeEach, afterEach } from 'vitest'
import React from 'react'
import { renderToString } from 'react-dom/server'
import { hydrateRoot } from 'react-dom/client'
import { QueryClientProvider } from '@tanstack/react-query'
import type { PlotlyLayout, PlotlyTrace } from '@/types/api'
import { useServiceStore } from '@/stores/filterStore'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'

let mockSearchParamsString = 'service=svc-test'
let mockScoringSubcomponents = false
let useMockInsightsApi = false
let useMockReportLayout = false
let useMockSessionApi = false
let useMockShareSearchParams = false
let mockPathname = '/admin'
const mockSearchParams = new URLSearchParams()

type ApiResult = { data: unknown }
type PostOpts = { body?: { window_size_hrs?: number; baseline_hours?: number; force_refresh?: boolean } }

const {
  adminFetchSpy, adminJsonSpy, adminJsonResultSpy, clientGetSpy, clientPostSpy,
  realApiRef, notFoundMock, apiGet, apiPost, postMock, pushSpy, replaceSpy,
} = vi.hoisted(() => ({
  adminFetchSpy: vi.fn(),
  adminJsonSpy: vi.fn(),
  adminJsonResultSpy: vi.fn(),
  clientGetSpy: vi.fn(),
  clientPostSpy: vi.fn(),
  apiGet: vi.fn<(url: string, opts?: unknown) => Promise<ApiResult>>(),
  apiPost: vi.fn<(url: string, opts?: PostOpts) => Promise<ApiResult>>(),
  postMock: vi.fn(),
  pushSpy: vi.fn(),
  replaceSpy: vi.fn(),
  locationAssignSpy: vi.fn(),
  notFoundMock: vi.fn(() => { throw new Error('NEXT_HTTP_ERROR_FALLBACK;404') }),
  realApiRef: {
    adminFetch: null as ((...args: unknown[]) => Promise<Response>) | null,
    adminJson: null as ((...args: unknown[]) => Promise<unknown>) | null,
    adminJsonResult: null as ((...args: unknown[]) => Promise<unknown>) | null,
    clientGet: null as ((...args: unknown[]) => Promise<unknown>) | null,
    clientPost: null as ((...args: unknown[]) => Promise<unknown>) | null,
  },
}))

vi.mock('@/components/Insights/InsightCard', () => ({
  InsightCard: ({ insight }: { insight: { name?: string; title?: string } }) => (
    <div data-testid="insight-card">{insight.name || insight.title}</div>
  ),
  SEVERITY_BADGE_CLASS: { clean: '', info: '', warning: '', critical: '', error: '' },
}))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const mockMod = await (await import('../helpers/page-smoke')).reportLayoutModuleMock({
    activeServiceId: 'test-svc', startTime: null, endTime: null, filterPayload: {},
  })
  const Wrapped = (props: React.ComponentProps<typeof actual.ReportLayout>) =>
    useMockReportLayout ? mockMod.ReportLayout(props as never) : actual.ReportLayout(props)
  return { ...actual, default: Wrapped, ReportLayout: Wrapped }
})

const plotlyChartCalls: Array<{ data: PlotlyTrace[]; layout: PlotlyLayout | undefined }> = []

vi.mock('@/components/PlotlyChart', async () =>
  (await import('../helpers/page-smoke')).plotlyChartModuleMock((props) => {
    plotlyChartCalls.push({ data: props.data, layout: props.layout })
  }),
)

vi.mock('@/hooks/useBootstrap', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useBootstrap')>()),
  useLogFieldsCatalog: vi.fn(() => ({
    data: {
      fields: [
        { id: 'requests', unit: '', precision: 0 },
        { id: 'origin_latency_ms', unit: 'ms', precision: 1 },
      ],
    },
  })),
  useFieldLabel: () => (id: string) => id,
}))

vi.mock('@/lib/api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/lib/api')>()
  realApiRef.adminFetch = actual.adminFetch as (...args: unknown[]) => Promise<Response>
  realApiRef.clientGet = actual.client.GET as (...args: unknown[]) => Promise<unknown>
  realApiRef.clientPost = actual.client.POST as (...args: unknown[]) => Promise<unknown>
  realApiRef.adminJsonResult = actual.adminJsonResult as (...args: unknown[]) => Promise<unknown>
  const defaultAdminJson = async (...args: unknown[]): Promise<unknown> => {
    const [, url, init, errorMessage] = args as [unknown, unknown, unknown, ((status: number) => string) | undefined]
    const r = await adminFetchSpy(url, init)
    if (!r.ok) throw new Error((errorMessage ?? ((status: number) => `status ${status}`))(r.status))
    return r.json()
  }
  realApiRef.adminJson = defaultAdminJson
  adminFetchSpy.mockImplementation(realApiRef.adminFetch)
  adminJsonSpy.mockImplementation(defaultAdminJson)
  adminJsonResultSpy.mockImplementation(realApiRef.adminJsonResult)
  clientGetSpy.mockImplementation(realApiRef.clientGet)
  clientPostSpy.mockImplementation(realApiRef.clientPost)
  return {
    ...actual,
    adminFetch: (...args: unknown[]) => adminFetchSpy(...args),
    adminJson: (...args: unknown[]) => adminJsonSpy(...args),
    adminJsonResult: (...args: unknown[]) => adminJsonResultSpy(...args),
    client: new Proxy(actual.client, {
      get(target, prop, receiver) {
        if (prop === 'GET') {
          return (...args: unknown[]) => (useMockInsightsApi ? apiGet(...(args as [string, unknown])) : clientGetSpy(...args))
        }
        if (prop === 'POST') {
          return (...args: unknown[]) => {
            if (useMockInsightsApi) return apiPost(...(args as [string, PostOpts]))
            if (useMockSessionApi) return postMock(...args)
            return clientPostSpy(...args)
          }
        }
        return Reflect.get(target, prop, receiver)
      },
    }),
    extractApiError: (e: unknown) => (useMockInsightsApi || useMockSessionApi ? String(e) : actual.extractApiError(e)),
    getApiBase: () => (useMockInsightsApi ? 'http://test' : actual.getApiBase()),
  }
})

vi.mock('@/hooks/useSSE', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSSE')>()),
  useAdminEventStream: () => ({ state: 'open' as const }),
}))

vi.mock('@/components/SessionScoring/ScoringAdminPanels', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/ScoringAdminPanels')>()
  function wrap<T extends (...args: never[]) => unknown>(fn: T) {
    return (...args: Parameters<T>) => (mockScoringSubcomponents ? null : fn(...args))
  }
  return {
    ...actual,
    ScoringHealthCard: wrap(actual.ScoringHealthCard),
    ScorerFailOpenBreakdownCard: wrap(actual.ScorerFailOpenBreakdownCard),
    MatrixVersionsCard: wrap(actual.MatrixVersionsCard),
    AuditLogTab: wrap(actual.AuditLogTab),
    ExcludeRegexCard: wrap(actual.ExcludeRegexCard),
    RetrainButton: wrap(actual.RetrainButton),
    RotateKeyButton: wrap(actual.RotateKeyButton),
    ThresholdSlider: wrap(actual.ThresholdSlider),
  }
})

vi.mock('@/components/SessionScoring/ExcludeRegexCard', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/ExcludeRegexCard')>()
  function wrap<T extends (...args: never[]) => unknown>(fn: T) {
    return (...args: Parameters<T>) => (mockScoringSubcomponents ? null : fn(...args))
  }
  return {
    ...actual,
    ScoringHealthCard: wrap(actual.ScoringHealthCard),
    ScorerFailOpenBreakdownCard: wrap(actual.ScorerFailOpenBreakdownCard),
    ExcludeRegexCard: wrap(actual.ExcludeRegexCard),
  }
})

vi.mock('@/components/SessionScoring/ThresholdSlider', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/ThresholdSlider')>()
  return {
    ...actual,
    ThresholdSlider: (...args: Parameters<typeof actual.ThresholdSlider>) =>
      mockScoringSubcomponents ? null : actual.ThresholdSlider(...args),
  }
})

vi.mock('@/components/SessionScoring/MatrixVersionsCard', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/MatrixVersionsCard')>()
  return {
    ...actual,
    MatrixVersionsCard: (...args: Parameters<typeof actual.MatrixVersionsCard>) =>
      mockScoringSubcomponents ? null : actual.MatrixVersionsCard(...args),
  }
})

vi.mock('@/components/SessionScoring/ScoringOperationsAndAudit', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/ScoringOperationsAndAudit')>()
  function wrap<T extends (...args: never[]) => unknown>(fn: T) {
    return (...args: Parameters<T>) => (mockScoringSubcomponents ? null : fn(...args))
  }
  return {
    ...actual,
    RetrainButton: wrap(actual.RetrainButton),
    RotateKeyButton: wrap(actual.RotateKeyButton),
    AuditLogTab: wrap(actual.AuditLogTab),
  }
})

vi.mock('@/components/SessionScoring/StatusPanel', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/StatusPanel')>()
  function wrap<T extends (...args: never[]) => unknown>(fn: T) {
    return (...args: Parameters<T>) => (mockScoringSubcomponents ? null : fn(...args))
  }
  return {
    ...actual,
    StatusPanel: (props: React.ComponentProps<typeof actual.StatusPanel>) =>
      mockScoringSubcomponents ? <div data-testid="admin-session-scoring-status-card">Status for {props.serviceId}</div> : actual.StatusPanel(props),
    L2EnforcementCard: wrap(actual.L2EnforcementCard),
    RocPrCurves: wrap(actual.RocPrCurves),
    PerReasonAucCard: wrap(actual.PerReasonAucCard),
    ScoreDistChart: wrap(actual.ScoreDistChart),
    ComplianceChart: wrap(actual.ComplianceChart),
    StackedHourlyBarChart: wrap(actual.StackedHourlyBarChart),
    ScorerLatencyChart: wrap(actual.ScorerLatencyChart),
    ScorerErrorsChart: wrap(actual.ScorerErrorsChart),
    ScorerSeriesCard: wrap(actual.ScorerSeriesCard),
  }
})


vi.mock('@/components/SessionScoring/TopFlaggedTable', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/SessionScoring/TopFlaggedTable')>()
  return {
    ...actual,
    TopFlaggedTable: (...args: Parameters<typeof actual.TopFlaggedTable>) => mockScoringSubcomponents ? null : actual.TopFlaggedTable(...args),
    FlagSessionPopover: (...args: Parameters<typeof actual.FlagSessionPopover>) =>
      useMockSessionApi ? <span data-testid="flag-popover" /> : actual.FlagSessionPopover(...args),
  }
})

import AdminPage from '@/app/admin/page'
import Loading from '@/app/admin/loading'
import AdminQueuePage from '@/app/admin/queue/page'
import QueueLoading from '@/app/admin/queue/loading'
import ShareDashboardPage from '@/app/admin/share/page'
import SessionScoringPage from '@/app/admin/session-scoring/page'
import RumAdminPage from '@/app/admin/rum/page'
import RumLoading from '@/app/admin/rum/loading'
import QueryMonitorPage from '@/app/admin/queries/page'
import QueriesLoading from '@/app/admin/queries/loading'
import ClickHouseLoading from '@/app/admin/clickhouse/loading'
import ClickHouseAdminPage from '@/app/admin/clickhouse/page'
import { ClickHouseAdminClient, ClickHouseStatusNotice } from '@/app/admin/clickhouse/page'
import { OperationsOverview } from '@/app/admin/_sections/AdminOverviewCards'
import { AdminTrendsClient } from '@/app/admin/_sections/AdminTrendsSection'
import { ServicesTable } from '@/app/admin/_sections/AdminServicesTable'
import {
  DeferredGlobalSettings,
  DeferredPricingSettings,
  DeferredQuarantineSection,
  DeferredSystemHealthCard,
} from '@/app/admin/_sections/AdminDeferredSections'
import { QuarantineSection } from '@/app/control-room/_sections/ControlRoomClient'
import { QuarantineSection as ExtractedQuarantineSection } from '@/app/control-room/_sections/QuarantineSection'
import ControlRoomPage from '@/app/control-room/page'
import ControlRoomLoading from '@/app/control-room/loading'
import TrendsLoading from '@/app/admin/trends/loading'
import AdminTrendsPage from '@/app/admin/trends/page'
import { getApiBase, queryKeys } from '@/lib/api'
import { server } from '@/__tests__/helpers/msw/handlers'
import { InvitationsPanel } from '@/app/admin/share/InvitationsPanel'
import { CreateInviteDialog } from '@/app/admin/share/CreateInviteDialog'
import { AuditLogPanel } from '@/app/admin/share/SharingControlPanel'
import { useTableSort, type ShareStatus, type SortAccessors } from '@/app/admin/share/types'
import { StatusPanel, L2EnforcementCard } from '@/components/SessionScoring/StatusPanel'
import { LabelsTab, AuditLogTab, MatrixVersionsCard, ThresholdSlider, useScorerTimeseries } from '@/components/SessionScoring/ScoringAdminPanels'
import { PricingSettings } from '@/app/admin/_sections/AdminGlobalSettings'

stubMatchMedia()
window.HTMLElement.prototype.scrollIntoView = vi.fn()

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
  stubGetAnimations()
})

const API_BASE = getApiBase()

vi.mock('next/navigation', async () => ({
  ...(await import('../helpers/page-smoke')).navigationModuleMock('/admin'),
  usePathname: vi.fn(() => mockPathname),
  useSearchParams: vi.fn(() => (useMockShareSearchParams ? mockSearchParams : new URLSearchParams(mockSearchParamsString))),
  useRouter: vi.fn(() => ({ push: pushSpy, replace: replaceSpy, back: vi.fn(), forward: vi.fn(), refresh: vi.fn(), prefetch: vi.fn() })),
  notFound: () => notFoundMock(),
}))
vi.mock('@tanstack/react-virtual', async () => (await import('../helpers/page-smoke')).reactVirtualModuleMock())

beforeEach(() => {
  vi.clearAllMocks()
  mockPathname = '/admin'
  mockSearchParamsString = 'service=svc-test'
  useMockShareSearchParams = false
  mockScoringSubcomponents = false
  useMockInsightsApi = false
  useMockReportLayout = false
  useMockSessionApi = false
  if (realApiRef.adminFetch) adminFetchSpy.mockImplementation(realApiRef.adminFetch)
  if (realApiRef.adminJson) adminJsonSpy.mockImplementation(realApiRef.adminJson)
  if (realApiRef.adminJsonResult) adminJsonResultSpy.mockImplementation(realApiRef.adminJsonResult)
  if (realApiRef.clientGet) clientGetSpy.mockImplementation(realApiRef.clientGet)
  if (realApiRef.clientPost) clientPostSpy.mockImplementation(realApiRef.clientPost)
  useServiceStore.setState({ activeServiceId: 'test-svc', isInitialized: true })
})

test('Loading skeleton and AdminPage render zero-CLS contain-intrinsic-size reservations', () => {
  const { unmount } = render(<Loading />)
  expect(screen.getByTestId('admin-overview-loading')).toBeInTheDocument()
  expect(screen.getByText('Inspecting background scheduler state...')).toBeInTheDocument()
  expect(screen.getByText('Loading service configs...')).toBeInTheDocument()
  unmount()

  const queryClient = createTestQueryClient({ queries: { staleTime: 0 } })
  const { container } = renderWithQuery(<AdminPage />, { queryClient })
  for (const id of [
    'admin-overview-root', 'admin-operations-reservation', 'admin-services-reservation',
    'admin-health-reservation', 'admin-quarantine-reservation',
    'admin-global-settings-reservation', 'admin-pricing-reservation',
  ]) {
    expect(screen.getByTestId(id)).toBeInTheDocument()
  }
  expect(container.querySelectorAll('[class*="contain-intrinsic-size"]').length).toBeGreaterThanOrEqual(6)
})

test('OperationsOverview renders accessible card help buttons without nested interactive elements', async () => {
  const user = userEvent.setup()
  const qc = createTestQueryClient({ queries: { staleTime: 0 } })
  const { container } = renderWithQuery(<OperationsOverview />, { queryClient: qc })
  const helpBtn = await screen.findByRole('button', { name: 'Live Queries help' })
  expect(screen.getByRole('button', { name: 'Ingest Gap help' })).toBeInTheDocument()
  expect(await axe(container, { rules: { 'nested-interactive': { enabled: true } } })).toHaveNoViolations()
  await user.click(helpBtn)
  expect(await screen.findByText(/When to Drill In/i)).toBeInTheDocument()
})

test('ControlRoomPage streams synchronously behind Suspense and AdminPage wraps sections in Suspense', () => {
  expect(QuarantineSection).toBe(ExtractedQuarantineSection)

  const controlRoomEl = ControlRoomPage() as React.ReactElement<{ fallback: React.ReactElement; children: React.ReactElement }>
  expect(controlRoomEl).not.toBeInstanceOf(Promise)
  expect(controlRoomEl.type).toBe(React.Suspense)
  expect(controlRoomEl.props.fallback.type).toBe(ControlRoomLoading)

  const { unmount } = render(controlRoomEl.props.fallback)
  expect(screen.getByText('Control Room')).toBeInTheDocument()
  expect(screen.getByText('Real-time SRE monitoring')).toBeInTheDocument()
  unmount()

  const adminEl = AdminPage() as React.ReactElement<{ children: React.ReactNode }>
  expect(adminEl).not.toBeInstanceOf(Promise)
  const children = React.Children.toArray(adminEl.props.children) as React.ReactElement<{
    'data-testid'?: string
    children?: React.ReactNode
  }>[]
  const reservationChildren = children.slice(1)
  expect(reservationChildren.map((w) => w.props['data-testid'])).toEqual([
    'admin-operations-reservation',
    'admin-services-reservation',
    'admin-health-reservation',
    'admin-quarantine-reservation',
    'admin-global-settings-reservation',
    'admin-pricing-reservation',
  ])
  for (const wrapper of reservationChildren) {
    const inner = wrapper.props.children as React.ReactElement
    expect(inner.type).toBe(React.Suspense)
  }
  const deferredTypes = reservationChildren.slice(2).map((wrapper) => {
    const suspense = wrapper.props.children as React.ReactElement<{ children: React.ReactElement }>
    return suspense.props.children.type
  })
  expect(deferredTypes).toEqual([
    DeferredSystemHealthCard,
    DeferredQuarantineSection,
    DeferredGlobalSettings,
    DeferredPricingSettings,
  ])

  const ssrQueryClient = createTestQueryClient()
  const ssrHtml = renderToString(
    <QueryClientProvider client={ssrQueryClient}>
      <AdminPage />
    </QueryClientProvider>,
  )
  for (const id of [
    'admin-operations-reservation',
    'admin-services-reservation',
    'admin-health-reservation',
    'admin-quarantine-reservation',
    'admin-global-settings-reservation',
    'admin-pricing-reservation',
  ]) {
    expect(ssrHtml).toContain(`data-testid="${id}"`)
  }
  ssrQueryClient.clear()
})

test('OperationsOverview renders live query, ingest gap, slow query, and ingest ledger cards', async () => {
  server.use(
    http.get('/api/admin/queries/summary', () => HttpResponse.json({ active_total: 2, by_db_type: { clickhouse: 2 }, recent_count: 15 })),
    http.get('/api/admin/log-accounting', () => HttpResponse.json({
      configured: true, service_id: 'test-svc', hours: 24, buckets: [],
      totals: { requests: 1000, log_lines: 1000, log_bytes: 50000, ingested_rows: 1000, gap: 0, gap_pct: 0 }, sustained_loss: null,
    })),
    http.get('/api/admin/slow-queries/count', () => HttpResponse.json({ count: 0, since_hours: 24, threshold_ms: 1000 })),
    http.get('/api/admin/ingest/status', () => HttpResponse.json({
      ledger: { discovered: 7, claimed: 2, committed: 140, dead_letter: 0, quarantined: 0 }, inprocess_schedules: [], inprocess_active_runs: [],
    })),
  )
  renderWithQuery(<OperationsOverview />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
  for (const label of ['Live Queries', 'Ingest Gap', 'Notable Slow Queries', 'Ingest Ledger']) expect(screen.getByText(label)).toBeInTheDocument()
  await waitFor(() => {
    for (const txt of ['0%', 'healthy · 24h', '7 discovered', '2 claimed · 140 committed']) expect(screen.getByText(txt)).toBeInTheDocument()
  })
  expect(screen.queryByText(/workers/i)).not.toBeInTheDocument()
})

test('ServicesTable renders services, manual Refresh Status trigger, and Delete Data / Teardown menu order', async () => {
  let fetchCount = 0
  server.use(
    http.get(`${API_BASE}/api/services`, () => {
      fetchCount += 1
      return HttpResponse.json({ services: [{ service_id: 'test-svc', name: 'Production Edge CDN', fos_bucket: 'prod-logs-bucket' }] })
    }),
  )
  const user = userEvent.setup()
  renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
  await waitFor(() => {
    for (const txt of ['Production Edge CDN', 'test-svc', 'prod-logs-bucket']) expect(screen.getByText(txt)).toBeInTheDocument()
  })
  await user.click(screen.getByTestId('admin-overview-refresh-btn'))
  await waitFor(() => expect(fetchCount).toBeGreaterThanOrEqual(2))

  await user.click(screen.getByRole('button', { name: /manage/i }))
  const deleteDataItem = await screen.findByText('Delete Data')
  expect(deleteDataItem.compareDocumentPosition(screen.getByText('Teardown Service')) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  await user.click(deleteDataItem)
  expect(await screen.findByText('Delete Data: Production Edge CDN')).toBeInTheDocument()
})

test('ServicesTable shows Restore/Recover from FOS when 0 services exist in High-Scale and Cloud modes, and hides in Cloud when a service exists', async () => {
  try {
    setCloudModeRuntime(false)
    server.use(http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services: [] })))
    const { unmount } = renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByTestId('restore-from-fos-btn')).toBeInTheDocument())
    expect(screen.getByTestId('restore-from-fos-btn')).toHaveTextContent('Restore from FOS')
    unmount()

    setCloudModeRuntime(true)
    const { unmount: unmountCloudEmpty } = renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByTestId('restore-from-fos-btn')).toBeInTheDocument())
    expect(screen.getByTestId('restore-from-fos-btn')).toHaveTextContent('Recover from FOS')
    unmountCloudEmpty()

    server.use(
      http.get(`${API_BASE}/api/services`, () =>
        HttpResponse.json({ services: [{ service_id: 'cloud-1', name: 'Cloud Site', fos_bucket: 'cloud-bkt' }] }),
      ),
    )
    renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByText('Cloud Site')).toBeInTheDocument())
    expect(screen.queryByTestId('restore-from-fos-btn')).not.toBeInTheDocument()
  } finally {
    setCloudModeRuntime(false)
  }
})

test('ServicesTable Rotate Key uses API-token-only CredentialsDialog in High-Scale and hides Rotate Key in Cloud mode', async () => {
  const user = userEvent.setup()
  let patchBody: Record<string, unknown> | null = null
  server.use(
    http.get(`${API_BASE}/api/services`, () =>
      HttpResponse.json({ services: [{ service_id: 'svc-rot', name: 'Rotate Service', fos_bucket: 'fla-000000000000000000000001' }] }),
    ),
    http.patch(`${API_BASE}/api/services/:service_id/credentials`, async ({ request }) => {
      patchBody = (await request.json()) as Record<string, unknown>
      return HttpResponse.json({ ok: true })
    }),
  )

  try {
    setCloudModeRuntime(false)
    const { unmount } = renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByText('Rotate Service')).toBeInTheDocument())

    await user.click(screen.getByRole('button', { name: /manage/i }))
    await user.click(await screen.findByText('Rotate Key'))

    expect(await screen.findByText('Rotate FOS Credentials')).toBeInTheDocument()
    expect(screen.queryByLabelText(/FOS Access Key/i)).not.toBeInTheDocument()
    expect(screen.queryByLabelText(/FOS Secret Key/i)).not.toBeInTheDocument()

    const rotateSubmit = screen.getByRole('button', { name: /^Rotate Key$/i })
    expect(rotateSubmit).toBeDisabled()

    await user.type(screen.getByLabelText('Fastly API Token'), 'fastly-rotate-tok-1')
    expect(rotateSubmit).toBeEnabled()
    await user.click(rotateSubmit)

    await waitFor(() => expect(patchBody).toEqual({ api_token: 'fastly-rotate-tok-1' }))
    unmount()

    setCloudModeRuntime(true)
    renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByText('Rotate Service')).toBeInTheDocument())
    await user.click(screen.getByRole('button', { name: /manage/i }))
    await screen.findByText('Log Settings')
    expect(screen.queryByText('Rotate Key')).not.toBeInTheDocument()
  } finally {
    setCloudModeRuntime(false)
  }
})

test('ServicesTable View Terraform opens ServiceTerraformDialog, previews files, and exports ZIP', async () => {
  const user = userEvent.setup()
  let previewCalls = 0
  let exportCalls = 0
  const origCreateObjectURL = URL.createObjectURL
  const origRevokeObjectURL = URL.revokeObjectURL
  const createObjectURL = vi.fn(() => 'blob:svc-tf-zip')
  Object.defineProperty(URL, 'createObjectURL', { value: createObjectURL, configurable: true, writable: true })
  Object.defineProperty(URL, 'revokeObjectURL', { value: vi.fn(), configurable: true, writable: true })
  vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})

  server.use(
    http.get(`${API_BASE}/api/services`, () =>
      HttpResponse.json({ services: [{ service_id: 'svc-tf-admin', name: 'Admin TF Site', fos_bucket: 'fla-0123456789abcdef01234567' }] }),
    ),
    http.get(`${API_BASE}/api/services/:service_id/terraform/preview`, () => {
      previewCalls += 1
      return HttpResponse.json({
        instructions: '# Admin README',
        'logging_service.tf.json': '{"resource":{"fastly_service_logging_s3":{}}}',
      })
    }),
    http.get(`${API_BASE}/api/services/:service_id/terraform/export`, () => {
      exportCalls += 1
      return new HttpResponse(new Uint8Array([0x50, 0x4b, 0x05, 0x06]), {
        headers: { 'Content-Type': 'application/zip' },
      })
    }),
  )

  try {
    renderWithQuery(<ServicesTable />, { queryClient: createTestQueryClient({ queries: { staleTime: 0 } }) })
    await waitFor(() => expect(screen.getByText('Admin TF Site')).toBeInTheDocument())

    await user.click(screen.getByRole('button', { name: /manage/i }))
    await user.click(await screen.findByText('View Terraform'))

    expect(await screen.findByText(/Terraform Configuration — Admin TF Site/i)).toBeInTheDocument()
    expect(await screen.findByText(/# Admin README/)).toBeInTheDocument()
    expect(previewCalls).toBe(1)

    await user.click(screen.getByRole('tab', { name: /Logging Service/i }))
    expect(await screen.findByText(/fastly_service_logging_s3/)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Export as ZIP/i }))
    await waitFor(() => expect(exportCalls).toBe(1))
    expect(createObjectURL).toHaveBeenCalledOnce()
  } finally {
    Object.defineProperty(URL, 'createObjectURL', { value: origCreateObjectURL, configurable: true, writable: true })
    Object.defineProperty(URL, 'revokeObjectURL', { value: origRevokeObjectURL, configurable: true, writable: true })
  }
})

const evidence = {
  id: 17, source_type: 'request', original_key: 'raw/request/example.log.gz', line_ordinal: 9, byte_offset: 128,
  byte_length: 4, error_category: 'invalid_json', error_text: 'Unexpected end of JSON input', sha256: 'a'.repeat(64), quarantined_at: '2026-09-29T12:00:00Z',
}
const jsonResponse = (body: unknown) => new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } })

describe('QuarantineSection', () => {
  beforeEach(() => {
    useServiceStore.setState({ activeServiceId: 'test-service', isInitialized: true })
    adminFetchSpy.mockImplementation(async (input: string) => {
      if (input.includes('/summary')) return jsonResponse({ total_items: 1, total_bytes: 4, request_items: 1, rum_items: 0, oldest_at: evidence.quarantined_at, newest_at: evidence.quarantined_at, category_counts: { invalid_json: 1 } })
      if (input.includes('/download/')) return new Response(new Uint8Array([0x00, 0xff, 0x7b, 0x7d]))
      if (input.includes('/purge')) return jsonResponse({ purged: 1 })
      return jsonResponse({ items: [evidence], total: 1 })
    })
  })
  afterEach(() => { if (realApiRef.adminFetch) adminFetchSpy.mockImplementation(realApiRef.adminFetch) })

  test('shows evidence metadata, downloads exact-byte item, purges individual item, and handles query errors', async () => {
    const user = userEvent.setup()
    const createObjectURL = vi.fn(() => 'blob:quarantine-test')
    vi.stubGlobal('URL', { ...URL, createObjectURL, revokeObjectURL: vi.fn() })
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {})
    const { unmount } = renderWithQuery(<QuarantineSection />)

    await user.click(await screen.findByRole('button', { name: 'Details' }))
    expect(await screen.findByText('raw/request/example.log.gz')).toBeInTheDocument()
    expect(screen.getByText('Unexpected end of JSON input')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Download' }))
    await waitFor(() => expect(adminFetchSpy).toHaveBeenCalledWith('/api/admin/quarantine/download/17'))
    expect(createObjectURL).toHaveBeenCalledOnce()

    await user.click(await screen.findByRole('button', { name: 'Remove' }))
    await waitFor(() => expect(adminFetchSpy).toHaveBeenCalledWith('/api/admin/quarantine/purge?item_id=17', { method: 'POST' }))
    vi.unstubAllGlobals()
    unmount()

    adminFetchSpy.mockRejectedValueOnce(new Error('metadata unavailable'))
    renderWithQuery(<QuarantineSection />)
    expect(await screen.findByText('Quarantine unavailable')).toBeInTheDocument()
    expect(screen.getByText('metadata unavailable')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })
})

const SAMPLE_SERIES = {
  cpu_load_1m: [{ ts: '2026-04-19T12:00:00Z', value: 0.45 }, { ts: '2026-04-19T12:01:00Z', value: 0.82 }],
  mem_used_pct: [{ ts: '2026-04-19T12:00:00Z', value: 52.0 }, { ts: '2026-04-19T12:01:00Z', value: 54.3 }],
  disk_used_pct: [{ ts: '2026-04-19T12:01:00Z', value: 31.2 }],
  disk_used_pct_root: [{ ts: '2026-04-19T12:01:00Z', value: 44.8 }],
  active_query_count: [{ ts: '2026-04-19T12:01:00Z', value: 2.0 }],
  'ingest_lag_s|svc-a': [{ ts: '2026-04-19T12:01:00Z', value: 18.0 }],
  'ingest_lag_s|svc-b': [{ ts: '2026-04-19T12:01:00Z', value: 7.0 }],
}

describe('/admin/trends Page & Client', () => {
  beforeEach(() => { clientGetSpy.mockReset() })
  afterEach(() => { if (realApiRef.clientGet) clientGetSpy.mockImplementation(realApiRef.clientGet) })

  it('renders loading.tsx and pending skeleton reservations with zero-CLS geometry', () => {
    const { unmount } = render(<TrendsLoading />)
    expect(screen.getByTestId('admin-trends-loading')).toBeInTheDocument()
    expect(screen.getByTestId('admin-trends-toolbar').className).toContain('[contain-intrinsic-size:auto_36px]')
    expect(screen.getByTestId('admin-trends-grid-reservation').className).toContain('[contain-intrinsic-size:auto_680px]')
    unmount()

    clientGetSpy.mockImplementation(() => new Promise(() => {}))
    renderWithQuery(<AdminTrendsClient />)
    expect(screen.getByTestId('admin-trends-root')).toBeInTheDocument()
    expect(screen.getByTestId('admin-trends-grid-reservation').className).toContain('[contain-intrinsic-size:auto_680px]')
  })

  it('renders all 6 vital series cards, switches lookback windows, and triggers manual Refresh', async () => {
    clientGetSpy.mockResolvedValue({ data: { series: SAMPLE_SERIES }, response: new Response(null, { status: 200 }) })
    renderWithQuery(<AdminTrendsClient />)
    await waitFor(() => expect(screen.getByTestId('admin-trends-latest-cpu_load_1m')).toHaveTextContent('0.82'))
    for (const [k, v] of [['mem_used_pct', '54.3%'], ['disk_used_pct', '31.2%'], ['disk_used_pct_root', '44.8%'], ['active_query_count', '2.00'], ['ingest_lag_s', '18s']] as const) {
      expect(screen.getByTestId(`admin-trends-latest-${k}`)).toHaveTextContent(v)
    }

    for (const win of ['6h', '24h', '7d'] as const) {
      const btn = screen.getByTestId(`admin-trends-window-${win}`)
      fireEvent.click(btn)
      await waitFor(() => expect(clientGetSpy).toHaveBeenCalledWith(
        '/api/admin/metric-history/batch',
        expect.objectContaining({ params: { query: { since: win } } }),
      ))
      expect(btn).toHaveAttribute('aria-pressed', 'true')
    }

    const callsBeforeRefresh = clientGetSpy.mock.calls.length
    fireEvent.click(screen.getByTestId('admin-trends-refresh-btn'))
    await waitFor(() => expect(clientGetSpy.mock.calls.length).toBeGreaterThan(callsBeforeRefresh))
  })

  it('streams AdminTrendsPage synchronously behind a Suspense boundary with TrendsLoading fallback', () => {
    const element = AdminTrendsPage() as React.ReactElement<{ fallback: React.ReactElement; children: React.ReactElement }>
    expect(element).not.toBeInstanceOf(Promise)
    expect(element.type).toBe(React.Suspense)
    expect(element.props.fallback.type).toBe(TrendsLoading)

    const { unmount } = render(element.props.fallback)
    expect(screen.getByTestId('admin-trends-loading')).toBeInTheDocument()
    unmount()
  })
})

const SVC_RUM = 'svc-admin-rum-test'

describe('Admin RUM Configuration Page (/admin/rum)', () => {
  const renderRumAdminPage = () => {
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), { user: { role: 'admin' } })
    return renderWithQuery(<RumAdminPage />, { queryClient: qc })
  }

  beforeEach(() => {
    useServiceStore.setState({ activeServiceId: SVC_RUM, services: [{ id: SVC_RUM, name: 'Test RUM Service' }], isInitialized: true })
  })

  it('renders route-level and in-place skeletons with zero-CLS reservations', () => {
    const { unmount } = render(<RumLoading />)
    expect(screen.getByTestId('admin-rum-loading')).toBeInTheDocument()
    expect(screen.getByTestId('admin-rum-toolbar-skeleton')).toBeInTheDocument()
    expect(screen.getByTestId('admin-rum-status-skeleton-card')).toBeInTheDocument()
    unmount()

    server.use(
      http.get('*/api/services/:service_id/rum/status', async () => {
        await new Promise((r) => setTimeout(r, 200))
        return HttpResponse.json({ enabled: false })
      }),
      http.get('*/api/services', () => HttpResponse.json({ services: [{ service_id: SVC_RUM, name: 'Test RUM Service' }] })),
    )
    renderRumAdminPage()
    expect(screen.getByTestId('admin-rum-root')).toBeInTheDocument()
    expect(screen.getByTestId('admin-rum-status-reservation')).toBeInTheDocument()
    expect(screen.getByTestId('admin-rum-status-skeleton')).toBeInTheDocument()
  })

  it('renders enabled and disabled RUM states, collectors summary, Faro version card, and manual refresh', async () => {
    server.use(
      http.get('*/api/services/:service_id/rum/status', () => HttpResponse.json({
        enabled: true, enabled_at: '2026-10-18T10:00:00Z', deployed_vcl_sha: 'sha-123', current_vcl_sha: 'sha-123',
        vcl_drift: false, capture_vitals: true, capture_performance: true, capture_errors: true, capture_events: false,
        custom_condition: 'req.url !~ "^/internal"',
      })),
      http.get('*/api/services/:service_id/rum/versions', () => HttpResponse.json({
        available: ['2.3.1', '2.2.0'], current: '2.2.0', latest: '2.3.1', update_available: true,
      })),
      http.get('*/api/services', () => HttpResponse.json({ services: [{ service_id: SVC_RUM, name: 'Test RUM Service' }] })),
    )

    const { unmount } = renderRumAdminPage()
    await waitFor(() => expect(screen.getByTestId('admin-rum-status-line')).toHaveTextContent('✅ Enabled'))
    expect(screen.getByTestId('admin-rum-status-badge')).toHaveTextContent('Beacon Pipeline Active')
    expect(screen.getByTestId('admin-rum-vcl-drift')).toHaveTextContent('✅ No')
    expect(screen.getByTestId('admin-rum-capture-summary')).toHaveTextContent('Vitals, Performance, Errors')
    expect(screen.getByTestId('admin-rum-enable-btn')).toBeDisabled()
    expect(screen.getByTestId('admin-rum-disable-btn')).not.toBeDisabled()
    await waitFor(() => expect(screen.getByTestId('admin-rum-faro-version')).toHaveTextContent('2.2.0'))
    unmount()

    let statusCalls = 0
    server.use(
      http.get('*/api/services/:service_id/rum/status', () => {
        statusCalls += 1
        return HttpResponse.json({ enabled: false, vcl_drift: false })
      }),
    )
    renderRumAdminPage()
    await waitFor(() => expect(screen.getByTestId('admin-rum-status-line')).toHaveTextContent('❌ Disabled'))
    expect(screen.getByTestId('admin-rum-status-badge')).toHaveTextContent('Beacon Pipeline Inactive')
    const callsBeforeRefresh = statusCalls
    fireEvent.click(screen.getByTestId('admin-rum-refresh-btn'))
    await waitFor(() => expect(statusCalls).toBeGreaterThan(callsBeforeRefresh))
  })
})

describe('Admin Live Query Monitor (/admin/queries)', () => {
  beforeEach(() => vi.clearAllMocks())

  it('renders Loading skeleton and pending QueryMonitorPage with zero-CLS reservations', () => {
    const { unmount } = render(<QueriesLoading />)
    expect(screen.getByTestId('admin-queries-loading')).toBeDefined()
    expect(screen.getByTestId('admin-queries-summary-skeleton').className).toContain('[contain-intrinsic-size:auto_36px]')
    unmount()

    adminJsonSpy.mockImplementation((_spec: string, route: string) =>
      route === '/api/admin/app-config/query-monitor' ? Promise.resolve({ enabled: true }) : new Promise(() => {}),
    )
    renderWithQuery(<QueryMonitorPage />, { wrapper: withNuqsTestingAdapter() })
    for (const id of [
      'admin-queries-summary-reservation', 'admin-queries-active-reservation',
      'admin-queries-slow-reservation', 'admin-queries-completed-reservation',
    ]) {
      expect(screen.getByTestId(id).className).toContain('[contain-intrinsic-size:auto_')
    }
    expect(screen.getByTestId('admin-queries-active-skeleton')).toBeDefined()
  })

  it('renders populated queries, supports pause/refresh controls, and hydrates shared link filters', async () => {
    const nowSec = Math.floor(Date.now() / 1000)
    adminJsonSpy.mockImplementation(async (spec: string, route: string) => {
      if (spec === '/api/admin/app-config/query-monitor' || route === '/api/admin/app-config/query-monitor') return { enabled: true }
      if (spec === '/api/admin/queries' || route.startsWith('/api/admin/queries')) {
        return {
          last_seq: 12,
          active: [{
            query_id: 11, db_type: 'ClickHouse', sql_preview: 'SELECT count(*) FROM logs WHERE status >= 500',
            sql: 'SELECT count(*) FROM logs WHERE status >= 500', sql_len: 46, service_id: 'svc_alpha',
            started_at_utc: nowSec - 2, duration_ms: 1450.0, cancellable: true, cancelled_at: null,
            attribution: {
              kind: 'admin', label: 'admin @ 127.0.0.1', principal_id: '127.0.0.1',
              caller_qualname: 'dashboard.aggregates', caller_file: 'backend/routers/dashboard.py:42',
              request_path: '/api/dashboard/aggregates', request_id: 'req-11', cron_job: null, cron_run_id: null, pool_slot: 'pool#0',
            },
          }],
          completed: [{
            query_id: 12, db_type: 'Postgres', sql_preview: 'SELECT * FROM slow_queries WHERE service_id = $1',
            sql: 'SELECT * FROM slow_queries WHERE service_id = $1', sql_len: 49, service_id: 'svc_alpha',
            started_at_utc: nowSec - 20, ended_at_utc: nowSec - 19, duration_ms: 820.0, outcome: 'ok',
            error_type: null, error_message: null, peak_memory_mb: 18.2,
            attribution: {
              kind: 'cron', label: 'cron:full_sync', principal_id: null,
              caller_qualname: 'slow_queries.list_slow_queries', caller_file: 'backend/core/metadata/slow_queries.py:187',
              request_path: null, request_id: null, cron_job: 'full_sync', cron_run_id: 42, pool_slot: null,
            },
          }],
        }
      }
      if (spec === '/api/admin/slow-queries' || route.startsWith('/api/admin/slow-queries')) {
        return { rows: [], since_hours: 24, threshold_ms: 500 }
      }
      return {}
    })

    const { unmount } = renderWithQuery(<QueryMonitorPage />, { wrapper: withNuqsTestingAdapter() })
    expect(await screen.findByText('1 active query')).toBeDefined()
    expect(screen.getByText(/longest:\s*1\.45 s/)).toBeDefined()
    fireEvent.click(screen.getByRole('button', { name: /Pause/i }))
    expect(await screen.findByRole('button', { name: /Resume/i })).toBeDefined()
    fireEvent.click(screen.getByTestId('admin-queries-refresh-btn'))
    unmount()

    adminJsonSpy.mockImplementation(async (_spec: string, route: string) =>
      route === '/api/admin/app-config/query-monitor' ? { enabled: true } : new Promise(() => {}),
    )
    renderWithQuery(<QueryMonitorPage />, {
      wrapper: withNuqsTestingAdapter({ searchParams: '?q=COMPACT&kind=cron&view=live&slow=250&db=ClickHouse&nogroup=1' }),
    })
    expect(await screen.findByDisplayValue('COMPACT')).toBeDefined()
    expect(screen.getByRole('tab', { name: /live only/i }).getAttribute('aria-selected')).toBe('true')
  })

  it('fetches /api/admin/queries exactly once on mount without redundant cold_limit=50 invalidation', async () => {
    const queryRoutes: string[] = []
    adminJsonSpy.mockImplementation(async (spec: string, route: string) => {
      if (spec === '/api/admin/app-config/query-monitor' || route === '/api/admin/app-config/query-monitor') {
        return { enabled: true }
      }
      if (spec === '/api/admin/queries' || route.startsWith('/api/admin/queries')) {
        queryRoutes.push(route)
        return { last_seq: 42, active: [], completed: [] }
      }
      return {}
    })

    const { unmount } = renderWithQuery(<QueryMonitorPage />, { wrapper: withNuqsTestingAdapter() })
    expect(await screen.findByText(/No active queries\./i)).toBeDefined()
    // Flush microtasks/effects to confirm no post-mount invalidation triggers a second cold fetch.
    await new Promise((r) => setTimeout(r, 50))
    expect(queryRoutes).toEqual(['/api/admin/queries?include_completed=true&cold_limit=50'])

    // Switching All -> Past only keeps includeCompleted=true and reuses the buffered snapshot.
    fireEvent.click(screen.getByRole('tab', { name: /past only/i }))
    await new Promise((r) => setTimeout(r, 50))
    expect(queryRoutes).toHaveLength(1)

    // Switching Past only -> Live only changes includeCompleted and resets cursor cleanly.
    fireEvent.click(screen.getByRole('tab', { name: /live only/i }))
    await waitFor(() => expect(queryRoutes).toHaveLength(2))
    expect(queryRoutes[1]).toBe('/api/admin/queries')

    // Switching Live only -> All resets cursor and performs a single cold snapshot fetch.
    fireEvent.click(screen.getByRole('tab', { name: /^all$/i }))
    await waitFor(() => expect(queryRoutes).toHaveLength(3))
    expect(queryRoutes[2]).toBe('/api/admin/queries?include_completed=true&cold_limit=50')
    unmount()
  })
})

describe('/admin/clickhouse page & ClickHouseAdminClient', () => {
  it('hydrates before the service store and status cache are safe to consume', async () => {
    mockSearchParamsString = ''
    useServiceStore.setState({ activeServiceId: null, services: [] })
    const queryClient = createTestQueryClient()
    const tree = (
      <QueryClientProvider client={queryClient}>
        <ClickHouseAdminClient initialServiceId="svc-test" />
      </QueryClientProvider>
    )
    const container = document.createElement('div')
    container.innerHTML = renderToString(tree)
    document.body.appendChild(container)
    useServiceStore.setState({ activeServiceId: 'svc-test', services: [{ id: 'svc-test', name: 'Test' }] })
    queryClient.setQueryData(queryKeys.admin.clickhouseStatus('svc-test'), {
      service_id: 'svc-test', enabled: false, health: 'disabled',
    })
    const onRecoverableError = vi.fn()
    let root: ReturnType<typeof hydrateRoot> | undefined
    try {
      await act(async () => {
        root = hydrateRoot(container, tree, { onRecoverableError })
      })
      expect(onRecoverableError).not.toHaveBeenCalled()
      expect(container.querySelector('[data-testid="admin-clickhouse-service-badge"]')).toHaveTextContent('svc-test')
      expect(container.querySelector('[data-testid="admin-clickhouse-health-badge"]')).toHaveTextContent('disabled')
    } finally {
      act(() => root?.unmount())
      container.remove()
      queryClient.clear()
      mockSearchParamsString = 'service=svc-test'
    }
  })

  beforeEach(() => {
    notFoundMock.mockClear()
    vi.unstubAllEnvs()
    useServiceStore.setState({ activeServiceId: 'svc-test', services: [{ id: 'svc-test', name: 'Test Service' }] })
  })

  afterEach(() => {
    vi.unstubAllEnvs()
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('renders loading shell, page, and status notices unconditionally', async () => {
    const { unmount: uLoad } = render(<ClickHouseLoading />)
    for (const id of [
      'admin-clickhouse-loading', 'admin-clickhouse-toolbar', 'admin-clickhouse-vitals-reservation',
      'admin-clickhouse-generation-reservation', 'admin-clickhouse-replay-reservation',
    ]) {
      expect(screen.getByTestId(id)).toBeInTheDocument()
    }
    uLoad()

    const { rerender, unmount: uNotice } = render(<ClickHouseStatusNotice />)
    const disabled = screen.getByTestId('admin-clickhouse-disabled-banner')
    const unavailable = screen.getByTestId('admin-clickhouse-unavailable-banner')
    expect(disabled).toHaveAttribute('aria-hidden', 'true')
    rerender(<ClickHouseStatusNotice enabled={false} health="disabled" />)
    expect(disabled).toHaveAttribute('aria-hidden', 'false')
    rerender(<ClickHouseStatusNotice enabled health="unavailable" />)
    expect(unavailable).toHaveAttribute('aria-hidden', 'false')
    rerender(<ClickHouseStatusNotice enabled health="ok" />)
    expect(disabled).toHaveAttribute('aria-hidden', 'true')
    uNotice()

    renderWithQueryClient(<ClickHouseAdminPage />)
    await waitFor(() => expect(screen.getByTestId('admin-clickhouse-health-badge')).toHaveTextContent('disabled'))
    expect(screen.getByTestId('admin-clickhouse-replay-submit-btn')).toBeDisabled()
  })

  it('renders High-Scale ok state, dry-run replay workflow, and 503 unavailable state gracefully', async () => {
    server.use(
      http.get('*/api/admin/clickhouse/status', () => HttpResponse.json({
        service_id: 'svc-test', enabled: true, health: 'ok', schema_version: 2,
        publication_counts: { pending: 2, claimed: 1, failed: 0, published: 14 },
        oldest_pending_age_seconds: 18.4, last_published_at: '2026-10-20T12:00:00Z',
        active_generation: {
          generation: 'gen-active-01', dataset_id: 'ds-active-01',
          coverage_start: '2026-10-20T10:00:00Z', coverage_end: '2026-10-20T12:00:00Z',
          expires_at: '2026-10-21T12:00:00Z', expired: false, target_matches: true, coverage_age_seconds: 120,
        },
        expired_dataset_count: 3,
      })),
      http.post('*/api/admin/clickhouse/replay', async ({ request }) => {
        const body = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({
          service_id: body.service_id, dry_run: body.dry_run, operation: body.dataset_id ? 'rebuild' : 'resume',
          dataset_id: (body.dataset_id as string) || 'ds-active-01', generation: (body.generation as string) || 'gen-active-01',
          artifact_count: 5, planned_artifacts: 5, attempted: body.dry_run ? 0 : 5, published: body.dry_run ? 0 : 5,
          activated: !body.dry_run, limit: body.limit ?? 100,
        })
      }),
    )

    const { unmount } = renderWithQueryClient(<ClickHouseAdminClient initialServiceId="svc-test" />)
    await waitFor(() => expect(screen.getByTestId('admin-clickhouse-health-badge')).toHaveTextContent('ok'))
    expect(screen.getByTestId('admin-clickhouse-vital-enabled')).toHaveTextContent('High-Scale (Enabled)')
    expect(screen.getByTestId('admin-clickhouse-vital-counts')).toHaveTextContent('14 / 2')
    expect(screen.getByTestId('admin-clickhouse-gen-id')).toHaveTextContent('gen-active-01')

    fireEvent.click(screen.getByTestId('admin-clickhouse-prefill-btn'))
    expect((screen.getByTestId('admin-clickhouse-reference-input') as HTMLInputElement).value).toBe('ds-active-01')
    fireEvent.click(screen.getByTestId('admin-clickhouse-replay-submit-btn'))
    await waitFor(() => expect(screen.getByTestId('admin-clickhouse-replay-outcome')).toHaveTextContent('Dry-Run Replay Preview'))
    unmount()

    server.use(
      http.get('*/api/admin/clickhouse/status', () => HttpResponse.json({
        service_id: 'svc-test', enabled: true, health: 'unavailable', schema_version: 1,
        publication_counts: { pending: 0, claimed: 0, failed: 1, published: 4 },
        oldest_pending_age_seconds: null, last_published_at: null, active_generation: null, expired_dataset_count: 0,
      }, { status: 503 })),
    )
    renderWithQueryClient(<ClickHouseAdminClient initialServiceId="svc-test" />)
    await waitFor(() => expect(screen.getByTestId('admin-clickhouse-health-badge')).toHaveTextContent('unavailable'))
    expect(screen.getByTestId('admin-clickhouse-unavailable-banner')).toHaveAttribute('aria-hidden', 'false')
  })
})

const shareStatusFixture = {
  services: [{ service_id: 'svcA', name: 'Service A' }],
  invites: [
    { id: 'i1', name: 'Alice', email: 'alice@corp.com', service_ids: ['svcA'], expires_at: null, revoked: 0, auth_method: 'passcode', last_login_at: '2026-06-05T09:30:00Z' },
    { id: 'i2', name: 'Bob', email: 'bob@corp.com', service_ids: [], expires_at: null, revoked: 0, auth_method: 'passcode', last_login_at: null },
  ],
  sessions: [
    { session_id: 's1', invite_id: 'i1', email: 'alice@corp.com', ip_address: '1.2.3.4', last_active_time: '2026-06-05T10:00:00Z' },
  ],
} as ShareStatus

const bodyRows = () => screen.getAllByRole('row').slice(1)
const stubClipboard = (writeText: () => Promise<void>) =>
  Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
const hasCheck = (btn: HTMLElement) => btn.querySelector('svg.lucide-check') !== null

describe('InvitationsPanel, CreateInviteDialog & useTableSort', () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  test('InvitationsPanel renders status, sorts columns, and handles clipboard copy success/failure', async () => {
    const user = userEvent.setup()
    render(<InvitationsPanel status={shareStatusFixture} onRefresh={vi.fn()} onError={vi.fn()} />)
    expect(screen.getByText('Never')).toBeInTheDocument()
    expect(screen.getAllByLabelText('Online now')).toHaveLength(1)
    expect(screen.getByTitle('Service A (svcA)')).toBeInTheDocument()
    expect(bodyRows()[0]).toHaveTextContent('Alice')

    await user.click(screen.getByRole('button', { name: 'Name' }))
    expect(bodyRows()[0]).toHaveTextContent('Bob')
    await user.click(screen.getByRole('button', { name: 'Name' }))
    expect(bodyRows()[0]).toHaveTextContent('Alice')

    vi.useFakeTimers()
    const writeText = vi.fn().mockResolvedValue(undefined)
    stubClipboard(writeText)
    const [alice, bob] = screen.getAllByTitle('Copy share card')
    await act(async () => { fireEvent.click(alice) })
    expect(hasCheck(alice)).toBe(true)
    expect(hasCheck(bob)).toBe(false)
    await act(async () => { vi.advanceTimersByTime(1500) })
    expect(hasCheck(alice)).toBe(false)

    stubClipboard(vi.fn().mockRejectedValue(new Error('denied')))
    await act(async () => { fireEvent.click(alice) })
    expect(hasCheck(alice)).toBe(false)
  })

  test('InvitationsPanel hides Edit popover and passcode copy text in passkey mode, and SessionsPanel shows auth_method', async () => {
    const { SessionsPanel } = await import('@/app/admin/share/ShareSessionsAndAuditPanels')
    const { buildShareCard } = await import('@/app/admin/share/InvitationsPanel')
    const passkeyCard = buildShareCard(
      {
        id: 'i-pk',
        name: 'Cloud User',
        email: 'analyst',
        auth_method: 'passkey' as never,
        service_ids: ['svcA'],
        expires_at: null,
        created_at: '2026-06-05T09:00:00Z',
        last_login_at: null,
        pii_policy: { mask_ips: false },
        allow_concurrent_sessions: true,
      },
      'https://cloud.example.com',
      [{ service_id: 'svcA', name: 'Service A' }],
    )
    expect(passkeyCard).not.toContain('Passcode:')
    expect(passkeyCard).toContain('Passkey')

    setCloudModeRuntime(true)
    try {
      const { unmount } = render(<InvitationsPanel status={shareStatusFixture} onRefresh={vi.fn()} onError={vi.fn()} />)
      expect(screen.queryByTitle('Edit invite (services, privacy, shared logins)')).not.toBeInTheDocument()
      unmount()

      render(
        <SessionsPanel
          status={{
            ...shareStatusFixture,
            sessions: [
              {
                session_id: 'u1',
                invite_id: 'u1',
                name: 'Passkey User',
                email: 'analyst',
                auth_method: 'Passkey (2)' as never,
                ip_address: '—',
                last_active_time: '2026-06-05T10:00:00Z',
              } as never,
            ],
          }}
          onRefresh={vi.fn()}
          onError={vi.fn()}
        />,
      )
      expect(screen.getByText('Passkey (2)')).toBeInTheDocument()
      expect(screen.queryByText('Passcode')).not.toBeInTheDocument()
    } finally {
      setCloudModeRuntime(false)
    }
  })

  test('CreateInviteDialog handles allow_concurrent_sessions and OAuth provider modes', async () => {
    useServiceStore.setState({ activeServiceId: 'svcA' })
    const shareServices: ShareStatus['services'] = [{ service_id: 'svcA', name: 'Service A' }]
    let posted: { allow_concurrent_sessions?: boolean } | undefined
    server.use(
      http.get('*/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [] })),
      http.post('*/api/admin/share/invites', async ({ request }) => {
        posted = (await request.json()) as { allow_concurrent_sessions?: boolean }
        return HttpResponse.json({ id: 'i1' })
      }),
    )

    const fillRequired = async (user: ReturnType<typeof userEvent.setup>) => {
      await user.type(screen.getByLabelText('Name'), 'Jane')
      await user.type(screen.getByLabelText('Email'), 'jane@example.com')
      await user.type(screen.getByLabelText('Passcode'), 'ocean-breeze-cabin-42')
      await user.click(screen.getByRole('checkbox', { name: /Service A/i }))
    }

    const user = userEvent.setup()
    const { unmount: u1 } = render(<CreateInviteDialog open onOpenChange={vi.fn()} services={shareServices} onCreated={vi.fn()} />)
    await fillRequired(user)
    await user.click(screen.getByRole('checkbox', { name: /multiple people to use this link/i }))
    await user.click(screen.getByRole('button', { name: /create invite/i }))
    await waitFor(() => expect(posted?.allow_concurrent_sessions).toBe(true))
    u1()

    posted = undefined
    const { unmount: u2 } = render(<CreateInviteDialog open onOpenChange={vi.fn()} services={shareServices} onCreated={vi.fn()} />)
    await fillRequired(user)
    await user.click(screen.getByRole('button', { name: /create invite/i }))
    await waitFor(() => expect(posted?.allow_concurrent_sessions).toBe(false))
    u2()

    server.use(http.get('/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [{ id: 'google', display_name: 'Google Workspace', enabled: true }] })))
    const { unmount: u3 } = render(<CreateInviteDialog open onOpenChange={vi.fn()} services={shareServices} onCreated={vi.fn()} />)
    await user.click(screen.getByRole('radio', { name: /SSO/i }))
    expect(screen.queryByLabelText('Passcode')).toBeNull()
    expect(await screen.findByLabelText('Identity provider')).toBeInTheDocument()
    u3()

    server.use(http.get('/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [] })))
    render(<CreateInviteDialog open onOpenChange={vi.fn()} services={shareServices} onCreated={vi.fn()} />)
    await user.click(screen.getByRole('radio', { name: /SSO/i }))
    expect(await screen.findByText(/add one to the registry first/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /create invite/i })).toBeDisabled()
  })

  test('CreateInviteDialog rejects invalid invite details, preserves zero duration, and surfaces API errors', async () => {
    const user = userEvent.setup()
    const services: ShareStatus['services'] = [{ service_id: 'svcA', name: 'Service A' }]
    let posted: Record<string, unknown> | undefined
    server.use(
      http.get('*/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [] })),
      http.post('*/api/admin/share/invites', async ({ request }) => {
        posted = await request.json() as Record<string, unknown>
        return HttpResponse.json({ detail: 'Invite storage unavailable' }, { status: 503 })
      }),
    )
    render(<CreateInviteDialog open onOpenChange={vi.fn()} services={services} onCreated={vi.fn()} />)

    await user.type(screen.getByLabelText('Name'), 'Jane')
    await user.type(screen.getByLabelText('Email'), 'not-an-email')
    await user.type(screen.getByLabelText('Passcode'), 'ocean-breeze-cabin-42')
    await user.click(screen.getByRole('checkbox', { name: /Service A/i }))
    expect(screen.getByRole('button', { name: /create invite/i })).toBeDisabled()

    await user.clear(screen.getByLabelText('Email'))
    await user.type(screen.getByLabelText('Email'), 'jane@example.com')
    await user.click(screen.getByLabelText('Expiration'))
    await user.click(await screen.findByRole('option', { name: 'Unlimited' }))
    await user.click(screen.getByRole('button', { name: /create invite/i }))

    await waitFor(() => expect(posted?.duration_hours).toBeNull())
    expect(await screen.findByText(/Invite storage unavailable/i)).toBeInTheDocument()
  })

  test('useTableSort sorts ascending/descending, keeps nulls last, and resets direction on key change', () => {
    type SortRow = { name: string; n: number | null }
    const sortRows: SortRow[] = [{ name: 'bravo', n: 2 }, { name: 'alpha', n: null }, { name: 'charlie', n: 1 }]
    const sortAccessors: SortAccessors<SortRow> = { name: (r) => r.name, n: (r) => r.n }
    const names = (rs: SortRow[]) => rs.map((r) => r.name)

    const { result } = renderHook(() => useTableSort(sortRows, sortAccessors, { defaultKey: 'name', defaultDir: 'asc' }))
    expect(names(result.current.sorted)).toEqual(['alpha', 'bravo', 'charlie'])
    act(() => result.current.toggle('name'))
    expect(names(result.current.sorted)).toEqual(['charlie', 'bravo', 'alpha'])
    act(() => result.current.toggle('n'))
    expect(result.current.sortDir).toBe('desc')
    expect(names(result.current.sorted)).toEqual(['bravo', 'charlie', 'alpha'])
    act(() => result.current.toggle('n'))
    expect(names(result.current.sorted)).toEqual(['charlie', 'bravo', 'alpha'])
  })
})

describe('PricingSettings', () => {
  const settings = {
    enabled: true,
    retention_days: 30,
    class_a_rate_per_1k: 0.0025,
    class_b_rate_per_10k: 0.004,
    cdn_egress_rate_per_gb: 0.12,
    storage_rate_per_gb_month: 0.02,
    min_billed_days: 30,
  }

  test('leaves default rates blank, links to fastly.com/pricing, and shows overridden values', async () => {
    const user = userEvent.setup()
    server.use(
      http.get('*/api/admin/usage-logging', () => HttpResponse.json({
        ...settings,
        class_a_rate_per_1k: 0.001,
      })),
    )
    renderWithQuery(<PricingSettings />)
    const rateA = await screen.findByLabelText('Object Storage Class A ($/1,000 ops)')
    const rateB = screen.getByLabelText('Object Storage Class B ($/1,000 ops)')
    expect(rateA).toHaveTextContent('0.001')
    expect(rateB).toHaveTextContent('')

    const pricingLink = screen.getByRole('link', { name: /fastly default pricing/i })
    expect(pricingLink).toHaveAttribute('href', 'https://www.fastly.com/pricing')

    await user.click(screen.getByRole('button', { name: /edit/i }))
    expect(screen.getByLabelText('Object Storage Class A ($/1,000 ops)')).toHaveValue('0.001')
    expect(screen.getByLabelText('Object Storage Class B ($/1,000 ops)')).toHaveValue('')
  })

  test('rejects invalid values, permits zero rates, and preserves the numeric payload', async () => {
    const user = userEvent.setup()
    let body: Record<string, unknown> | undefined
    server.use(
      http.get('*/api/admin/usage-logging', () => HttpResponse.json(settings)),
      http.patch('*/api/admin/usage-logging', async ({ request }) => {
        body = await request.json() as Record<string, unknown>
        return HttpResponse.json(settings)
      }),
    )
    renderWithQuery(<PricingSettings />)
    await screen.findByLabelText('Object Storage Class A ($/1,000 ops)')
    await user.click(screen.getByRole('button', { name: /edit/i }))

    const rateA = screen.getByLabelText('Object Storage Class A ($/1,000 ops)')
    const rateB = screen.getByLabelText('Object Storage Class B ($/1,000 ops)')
    const minDays = screen.getByLabelText('Min. Days Billed/Object')
    await user.clear(rateA)
    await user.type(rateA, 'invalid')
    expect(screen.getByRole('button', { name: /save changes/i })).toBeDisabled()

    await user.clear(rateA)
    await user.type(rateA, '0')
    await user.clear(rateB)
    await user.type(rateB, '0.0005')
    await user.clear(minDays)
    await user.type(minDays, '0')
    expect(screen.getByRole('button', { name: /save changes/i })).toBeDisabled()

    await user.clear(minDays)
    await user.type(minDays, '1')
    await user.click(screen.getByRole('button', { name: /save changes/i }))
    await waitFor(() => expect(body).toMatchObject({
      class_a_rate_per_1k: 0,
      class_b_rate_per_10k: 0.005,
      min_billed_days: 1,
    }))
  })

  test('shows a failed pricing save without leaving edit mode', async () => {
    const user = userEvent.setup()
    server.use(
      http.get('*/api/admin/usage-logging', () => HttpResponse.json(settings)),
      http.patch('*/api/admin/usage-logging', () =>
        HttpResponse.json({ detail: 'Pricing update rejected' }, { status: 400 })),
    )
    renderWithQuery(<PricingSettings />)
    await screen.findByLabelText('Object Storage Class A ($/1,000 ops)')
    await user.click(screen.getByRole('button', { name: /edit/i }))
    await user.click(screen.getByRole('button', { name: /save changes/i }))

    expect(await screen.findByText(/Pricing update rejected/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /cancel/i })).toBeInTheDocument()
  })
})

describe('SessionScoring Admin Panels: StatusPanel, AuditLogTab, MatrixVersionsCard, LabelsTab, L2EnforcementCard', () => {
  const SVC = 'svc-scoring-test'

  beforeEach(() => {
    useServiceStore.setState({ activeServiceId: SVC, isInitialized: true })
  })

  it('waits for scoring configuration before requesting enforcement and reacts to configuration changes', async () => {
    const hits: string[] = []
    let releaseStatus!: (value: { enabled: boolean }) => void
    const status = new Promise<{ enabled: boolean }>((resolve) => { releaseStatus = resolve })
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/status`, async () => HttpResponse.json(await status)),
      http.get(`${API_BASE}/api/services/:service_id/scoring/threshold-preview`, () => HttpResponse.json({
        flagged: { total: 0, good: 0, bad: 0, unlabeled: 0 },
        passed: { good: 0, bad: 0, unlabeled: 0 }, total_scored_sessions: 0,
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/threshold`, () => HttpResponse.json({ threshold: null })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/enforce-status-code`, () => HttpResponse.json({ effective: 429 })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/health`, () => HttpResponse.json({})),
      http.get(`${API_BASE}/api/services/:service_id/scoring/enforce-threshold`, () => {
        hits.push('threshold')
        return HttpResponse.json({ threshold: null })
      }),
      http.get(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, () => {
        hits.push('l2')
        return HttpResponse.json({ detail: { error: 'enforcement read failed' } }, { status: 500 })
      }),
    )
    const { queryClient } = renderWithQuery(
      <><ThresholdSlider serviceId={SVC} /><L2EnforcementCard serviceId={SVC} /></>,
    )
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 30)) })
    expect(hits).toEqual([])
    await act(async () => { releaseStatus({ enabled: false }) })
    expect(await screen.findByText(/Enable session scoring for this service to manage L2 enforcement/)).toBeInTheDocument()
    expect(hits).toEqual([])
    act(() => { queryClient.setQueryData(['scoring-status', SVC], { enabled: true }) })
    await waitFor(() => expect(hits).toEqual(expect.arrayContaining(['threshold', 'l2'])))
    expect(await screen.findByText(/enforcement read failed/)).toBeInTheDocument()
  })

  it('StatusPanel gates on preflight_pragmas_ready without leaking internal pragma names, then opens SSEModal when ready', async () => {
    let statusCalls = 0
    let readyState = false
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/status`, () => {
        statusCalls += 1
        return HttpResponse.json({ enabled: false, preflight_pragmas_ready: readyState })
      }),
    )

    const user = userEvent.setup()
    const { queryClient, unmount } = renderWithQuery(<StatusPanel serviceId={SVC} />)
    expect(await screen.findByTestId('admin-session-scoring-pragma-warning')).toBeInTheDocument()
    await user.click(screen.getByTestId('admin-session-scoring-enable-btn'))

    const modal = await screen.findByTestId('admin-session-scoring-pragma-modal')
    expect(modal.textContent).toContain(SVC)
    expect(modal.textContent).not.toContain('fix_unsent_body_drain')
    expect(modal.textContent).not.toContain('no_body_if_bereq_is_get_or_head')
    expect(modal.textContent).not.toContain('hctl')

    readyState = true
    await user.click(screen.getByTestId('admin-session-scoring-pragma-recheck-btn'))
    await waitFor(() => expect(statusCalls).toBeGreaterThanOrEqual(2))
    await waitFor(() => expect(screen.queryByTestId('admin-session-scoring-pragma-modal')).not.toBeInTheDocument())

    act(() => { queryClient.setQueryData(['scoring-status', SVC], { enabled: false, preflight_pragmas_ready: false }) })
    expect(await screen.findByTestId('admin-session-scoring-pragma-warning')).toBeInTheDocument()
    expect(screen.queryByTestId('admin-session-scoring-pragma-modal')).not.toBeInTheDocument()
    unmount()

    renderWithQuery(<StatusPanel serviceId={SVC} />)
    const enableBtn = await screen.findByTestId('admin-session-scoring-enable-btn')
    await user.click(enableBtn)
    expect(await screen.findByRole('heading', { name: 'Enable Session Scoring' })).toBeInTheDocument()
  })

  it('renders AuditLogTab, MatrixVersionsCard, and LabelsTab with populated and empty states', async () => {
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/audit`, () => HttpResponse.json({
        audit: [
          { id: 1, timestamp: '2026-10-01T00:00:00Z', action: 'retrain', actor: 'admin', details: { a: 1 } },
          { id: 2, timestamp: '2026-10-01T01:00:00Z', action: 'enable', actor: null, details: null },
        ],
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/matrix-versions`, () => HttpResponse.json({
        current_version: 'v2',
        versions: [
          { version: 'v2', key: 'k2', size_bytes: 2048, last_modified: '2026-10-02T00:00:00Z' },
          { version: 'v1', key: 'k1', size_bytes: 1024, last_modified: '2026-10-01T00:00:00Z' },
        ],
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/labels`, () => HttpResponse.json({
        labels: [{ id: 'l1', sid: 'sid-abc', label: 'bad', notes: 'orig', sample_url: '/x', sample_ip: '1.2.3.4', updated_at: '2026-10-01T00:00:00Z' }],
        counts: { good: 0, neutral: 0, bad: 1 },
      })),
      http.patch(`${API_BASE}/api/services/:service_id/scoring/labels/:label_id`, () => HttpResponse.json({ ok: true })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/latency-timeseries`, () => HttpResponse.json({ rows: [], granularity: 'hour' })),
    )

    function ScorerTsProbe() {
      useScorerTimeseries(SVC, 24)
      return null
    }
    const { unmount: uAudit } = renderWithQuery(<><AuditLogTab serviceId={SVC} /><ScorerTsProbe /></>)
    expect(await screen.findByText('retrain')).toBeTruthy()
    expect(screen.getByText('{"a":1}')).toBeTruthy()
    expect(clientGetSpy).toHaveBeenCalledWith(
      '/api/services/{service_id}/scoring/latency-timeseries',
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    )
    uAudit()

    const { unmount: uMatrix } = renderWithQuery(<MatrixVersionsCard serviceId={SVC} />)
    expect(await screen.findByText('current')).toBeTruthy()
    const restoreBtns = screen.getAllByRole('button', { name: /Restore/ })
    expect((restoreBtns[0] as HTMLButtonElement).disabled).toBe(true)
    expect((restoreBtns[1] as HTMLButtonElement).disabled).toBe(false)
    uMatrix()

    const user = userEvent.setup()
    const { queryClient: labelsQc, unmount: uLabels } = renderWithQuery(<LabelsTab serviceId={SVC} />)
    const invalidateSpy = vi.spyOn(labelsQc, 'invalidateQueries')
    expect(await screen.findByText('sid-abc')).toBeTruthy()
    expect(clientGetSpy).toHaveBeenCalledWith(
      '/api/services/{service_id}/scoring/labels',
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    )
    await user.click(screen.getByRole('button', { name: 'Edit label' }))
    const notes = await screen.findByPlaceholderText('Notes (optional)')
    await user.clear(notes)
    await user.type(notes, 'hello')
    await waitFor(() => expect((screen.getByPlaceholderText('Notes (optional)') as HTMLTextAreaElement).value).toBe('hello'))
    await user.click(screen.getByRole('button', { name: 'Save' }))
    await waitFor(() => {
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-labels', SVC] })
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-evaluation', SVC] })
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-curves', SVC] })
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-evaluation-per-reason', SVC] })
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-per-reason-auc', SVC] })
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ['scoring-analytics-composite', SVC] })
    })
    uLabels()

    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/audit`, () => HttpResponse.json({ audit: [] })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/labels`, () => HttpResponse.json({ labels: [], counts: { good: 0, neutral: 0, bad: 0 } })),
    )
    renderWithQuery(<><AuditLogTab serviceId={SVC} /><LabelsTab serviceId={SVC} /></>)
    expect(await screen.findByText(/No audit events yet/)).toBeTruthy()
    expect(await screen.findByText(/No labels yet/)).toBeTruthy()
  })

  it('L2EnforcementCard handles warmup warning, ready state, confirm PUT flow, and mid-ramp progress', async () => {
    const l2State = (overrides: Record<string, unknown> = {}) => ({
      available: true, enabled: false, l2_enabled_at: null, days_since_optin: null,
      ramp_progress: 0, fully_ramped: false, warmup_days_remaining: null, scoring_enabled_at: null,
      deployment_age_days: 0, ready: false, ramp_days: 3, readiness_days: 7, ...overrides,
    })

    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/status`, () => HttpResponse.json({ enabled: true })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/health`, () =>
        HttpResponse.json({ matrix_staleness: { l2_high_pct: 8.5, l2_evaluated: 1000 } }),
      ),
      http.get(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, () =>
        HttpResponse.json(l2State({ deployment_age_days: 2, ready: false, enabled: false })),
      ),
    )

    const { unmount: u1 } = renderWithQuery(<L2EnforcementCard serviceId={SVC} sinceHours={24} />)
    expect(await screen.findByText(/not yet recommended/i)).toBeInTheDocument()
    expect(screen.getByRole('switch')).toBeEnabled()
    u1()

    let captured: { body: unknown; confirm: string | null } | null = null
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, () =>
        HttpResponse.json(l2State({ deployment_age_days: 10, ready: true, enabled: false })),
      ),
      http.put(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, async ({ request }) => {
        captured = { body: await request.json(), confirm: new URL(request.url).searchParams.get('confirm') }
        return HttpResponse.json({ ok: true, enabled: true, l2_enabled_at: 1700000000 })
      }),
    )
    const user = userEvent.setup()
    const { unmount: u2 } = renderWithQuery(<L2EnforcementCard serviceId={SVC} sinceHours={24} />)
    expect(await screen.findByText(/ready to enable/i)).toBeInTheDocument()
    expect(screen.getByText(/8\.5%/)).toBeInTheDocument()
    await user.click(screen.getByRole('switch'))
    expect(await screen.findByText(/enable l2 enforcement \(live\)/i)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /^enable$/i }))
    await waitFor(() => expect(captured).toEqual({ body: { enabled: true }, confirm: 'true' }))
    u2()

    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, () =>
        HttpResponse.json(l2State({
          enabled: true, ready: true, deployment_age_days: 12, days_since_optin: 1,
          ramp_progress: 0.33, fully_ramped: false, warmup_days_remaining: 2, l2_enabled_at: 1700000000,
        })),
      ),
    )
    renderWithQuery(<L2EnforcementCard serviceId={SVC} sinceHours={24} />)
    expect(await screen.findByText(/l2 contributes to enforcement/i)).toBeInTheDocument()
    expect(screen.getByText(/fading in/i)).toBeInTheDocument()
    expect(screen.getByText(/33%/)).toBeInTheDocument()
    expect(screen.getByRole('switch')).toBeChecked()
  })
})


describe('AdminQueuePage (/admin/queue)', () => {
  beforeEach(() => vi.clearAllMocks())

  it('renders route-level loading skeleton and pending in-place skeletons with zero-CLS reservations', () => {
    const { unmount } = render(<QueueLoading />)
    expect(screen.getByTestId('admin-queue-loading')).toBeInTheDocument()
    expect(screen.getByTestId('admin-queue-toolbar-skeleton')).toBeInTheDocument()
    expect(screen.queryByText(/Celery|broker/i)).not.toBeInTheDocument()
    expect(screen.getAllByText(/Loading queue telemetry/i).length).toBeGreaterThan(0)
    unmount()

    clientGetSpy.mockImplementation(() => new Promise(() => {}))
    renderWithQuery(<AdminQueuePage />)
    for (const id of ['admin-queue-root', 'admin-queue-ledger-reservation', 'admin-queue-schedules-reservation']) {
      expect(screen.getByTestId(id)).toBeInTheDocument()
    }
    for (const id of ['admin-queue-trends-reservation', 'admin-queue-depths-reservation', 'admin-queue-workers-reservation']) {
      expect(screen.queryByTestId(id)).not.toBeInTheDocument()
    }
    expect(screen.getByTestId('admin-queue-refresh-btn')).toBeDisabled()
  })

  it('renders ingest ledger cards and in-process schedules without Celery worker or queue panels, and supports manual Refresh', async () => {
    let statusCalls = 0
    const okRes = (data: unknown) => ({ data, response: { ok: true, status: 200 } })

    clientGetSpy.mockImplementation(async (path: string) => {
      if (path === '/api/admin/ingest/status') {
        statusCalls += 1
        return okRes({
          inprocess_schedules: [{ name: 'log_discovery_svc-alpha', trigger: 'interval[0:00:10]', next_run_at: 1700000010 }],
          inprocess_active_runs: [],
          ledger: { discovered: 5, claimed: 2, committed: 140, quarantined: 1, dead_letter: 0 },
        })
      }
      if (path === '/api/admin/ingest/ledger') {
        return okRes({
          items: [{
            service_id: 'svc-alpha', object_key: 'raw/rum/year=2026/month=10/day=20/hour=04/minute=28/2026-10-20T04_28_00.000-test.log.gz',
            source_type: 'rum', status: 'quarantined', attempts: 1, error_kind: 'corrupt_gzip', last_error: 'Not a gzipped file',
            originating_task: 'rum_discovery', originating_run_id: 42, discovered_at: 1700000000,
          }],
          total: 1,
        })
      }
      return okRes({})
    })

    renderWithQuery(<AdminQueuePage />)
    await waitFor(() => expect(screen.getByTestId('admin-queue-ledger-discovered')).toHaveTextContent('5'))
    expect(screen.getByTestId('admin-queue-ledger-cards')).toBeInTheDocument()
    expect(screen.getByTestId('admin-queue-ledger-committed')).toHaveTextContent('140')
    expect(screen.getByTestId('admin-queue-inprocess-schedules-table')).toBeInTheDocument()
    expect(screen.getByText('log_discovery_svc-alpha')).toBeInTheDocument()
    expect(screen.queryByTestId('admin-queue-broker-badge')).not.toBeInTheDocument()
    expect(screen.queryByText(/Celery|Active Workers|Queue Depth/i)).not.toBeInTheDocument()
    expect(clientGetSpy).not.toHaveBeenCalledWith('/api/admin/metric-history/batch', expect.anything())

    const refreshBtn = screen.getByTestId('admin-queue-refresh-btn')
    expect(refreshBtn).not.toBeDisabled()
    fireEvent.click(refreshBtn)
    await waitFor(() => expect(statusCalls).toBeGreaterThanOrEqual(2))
  })

  it('renders empty ledger and empty in-process schedule states', async () => {
    const okRes = (data: unknown) => ({ data, response: { ok: true, status: 200 } })
    clientGetSpy.mockImplementation(async (path: string) => {
      if (path === '/api/admin/ingest/status') return okRes({ inprocess_schedules: [], inprocess_active_runs: [], ledger: {} })
      return okRes({})
    })

    renderWithQuery(<AdminQueuePage />)
    await waitFor(() => expect(screen.getByText(/Ledger is empty/i)).toBeInTheDocument())
    expect(screen.getByText(/No in-process schedules registered/i)).toBeInTheDocument()
  })

  it('displays dead-letter entries in the ledger inspector and handles Retry and Dismiss actions', async () => {
    const okRes = (data: unknown) => ({ data, response: { ok: true, status: 200 } })
    const deadKey = 'raw/rum/year=2026/month=10/day=20/hour=04/minute=28/sample-dead.log.gz'
    clientGetSpy.mockImplementation(async (path: string) => {
      if (path === '/api/admin/ingest/status') {
        return okRes({
          inprocess_schedules: [],
          inprocess_active_runs: [],
          ledger: { discovered: 0, claimed: 0, committed: 120, quarantined: 0, dead_letter: 3 },
        })
      }
      if (path === '/api/admin/ingest/ledger') {
        return okRes({
          items: [{
            service_id: 'svc-alpha', object_key: deadKey, source_type: 'rum', status: 'dead_letter', attempts: 1,
            error_kind: 'object_missing', last_error: 'object missing from FOS (already ingested+deleted, or expired)',
            originating_task: 'rum_discovery', originating_run_id: 24368, claimed_at: 1729400000,
          }],
          total: 1,
        })
      }
      return okRes({})
    })
    clientPostSpy.mockImplementation(async () => okRes({ ok: true, affected: 1 }))

    renderWithQuery(<AdminQueuePage />)
    await waitFor(() => expect(screen.getByTestId('admin-queue-ledger-entries')).toBeInTheDocument())
    expect(screen.getByText(deadKey)).toBeInTheDocument()
    expect(screen.getByText('object_missing')).toBeInTheDocument()
    expect(screen.getByText('object missing from FOS (already ingested+deleted, or expired)')).toBeInTheDocument()

    fireEvent.click(screen.getByTestId('admin-queue-ledger-retry-row'))
    await waitFor(() => expect(clientPostSpy).toHaveBeenCalledWith(
      '/api/admin/ingest/ledger/retry',
      expect.objectContaining({ body: { items: [{ service_id: 'svc-alpha', object_key: deadKey }] } }),
    ))
    await waitFor(() => expect(screen.getByText('Requeued 1 file for ingest retry.')).toBeInTheDocument())

    fireEvent.click(screen.getByTestId('admin-queue-ledger-purge-all'))
    await waitFor(() => expect(clientPostSpy).toHaveBeenCalledWith(
      '/api/admin/ingest/ledger/purge',
      expect.objectContaining({ body: { status: 'problem' } }),
    ))
  })
})

function buildMockShareStatus(overrides: Record<string, unknown> = {}) {
  return {
    sharing_active: false, public_endpoint: null, public_url: null, forward_port: null, started_at: null,
    max_concurrent_sessions: 10, active_session_count: 0,
    rate_limits: { failures: [], lockouts: [] },
    telemetry: { current_uptime_s: null, heartbeat_unauth_count: 0, tunnel_uptime_history: [] },
    invites: [{
      id: 'inv-1', name: 'Security Analyst', email: 'analyst@example.com', created_at: 1710000000,
      expires_at: null, revoked: false, max_sessions: 1, services: ['svc-1'], active_sessions: 0,
    }],
    sessions: [],
    services: [{ service_id: 'svc-1', name: 'Primary Edge Service', remote_frontend_deployed: false, sharing_domain: null }],
    audit_logs: [],
    ...overrides,
  }
}

describe('admin/share page', () => {
  beforeEach(() => { mockSearchParamsString = '' })

  test('filters by native audit actions and retains the selection when no events match', async () => {
    const requestedEvents: Array<string | null> = []
    server.use(http.get(`${API_BASE}/api/admin/share/audit-logs`, ({ request }) => {
      const event = new URL(request.url).searchParams.get('event_type')
      requestedEvents.push(event)
      return HttpResponse.json({ audit_logs: event ? [] : ['login', 'logout', 'login'].map((event_type, id) => ({
        id, timestamp: '2026-06-01T10:00:00Z', event_type,
        email: `fixture-user-${id}@example.test`, ip_address: '127.0.0.1', details: '',
      })) })
    }))
    const status = buildMockShareStatus({ audit_logs: undefined }) as unknown as ShareStatus
    const user = userEvent.setup()
    renderWithQuery(<AuditLogPanel status={status} onError={vi.fn()} />)
    await screen.findByText('fixture-user-0@example.test')
    const eventSelect = screen.getByRole('combobox')
    eventSelect.focus()
    await user.keyboard('{ArrowDown}')
    expect(await screen.findByRole('option', { name: 'LOGIN_SUCCESS' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'logout' })).toBeInTheDocument()
    expect(screen.getAllByRole('option', { name: 'login' })).toHaveLength(1)
    await user.click(screen.getByRole('option', { name: 'login' }))
    await user.click(screen.getByTestId('admin-share-audit-apply-btn'))
    await screen.findByText('No audit events yet.')
    expect(requestedEvents).toEqual([null, 'login'])
    expect(eventSelect).toHaveTextContent('login')
    eventSelect.focus()
    await user.keyboard('{ArrowDown}')
    expect(await screen.findByRole('option', { name: 'login' })).toHaveAttribute('aria-selected', 'true')
  })

  test('loads recent audit events when Cloud status does not embed them', async () => {
    let calls = 0
    server.use(http.get(`${API_BASE}/api/admin/share/audit-logs`, () => {
      calls += 1
      return HttpResponse.json({ audit_logs: [{
        id: 1, timestamp: '2026-06-01T10:00:00Z', event_type: 'login',
        email: 'admin@example.com', ip_address: '127.0.0.1', details: 'fixture-target',
      }] })
    }))
    const status = buildMockShareStatus({ audit_logs: undefined }) as unknown as ShareStatus
    const onError = vi.fn()
    renderWithQuery(<AuditLogPanel status={status} onError={onError} />)
    expect(await screen.findByText('admin@example.com')).toBeInTheDocument()
    expect(screen.getByText('fixture-target')).toBeInTheDocument()
    expect(calls).toBe(1)
    expect(onError).not.toHaveBeenCalledWith(expect.stringMatching(/error|failed/i))
  })

  test.each(['omitted', 'populated'])('audit table remains stable with %s recent audit rows', async (mode) => {
    server.use(http.get(`${API_BASE}/api/admin/share/audit-logs`, () => HttpResponse.json({ audit_logs: [] })))
    let commits = 0
    const onRender = () => {
      commits += 1
      if (commits > 12) throw new Error('Audit render loop exceeded the test safety bound')
    }
    const auditLogs = mode === 'omitted' ? undefined : Array.from({ length: 250 }, (_, index) => ({
      id: index,
      timestamp: '2026-06-01T10:00:00Z',
      event_type: 'login_success',
      email: `admin-${index}@example.com`,
      ip_address: '127.0.0.1',
      details: '',
    }))
    const status = buildMockShareStatus({ audit_logs: auditLogs }) as unknown as ShareStatus
    const tree = () => (
      <React.Profiler id="share-audit" onRender={onRender}>
        <AuditLogPanel status={{ ...status }} onError={vi.fn()} />
      </React.Profiler>
    )
    const { rerender } = renderWithQuery(tree())
    await act(async () => {})
    rerender(tree())
    fireEvent.change(screen.getByLabelText('Email contains'), { target: { value: 'admin' } })
    await act(async () => {})
    if (mode === 'omitted') {
      expect(screen.getByText('No audit events yet.')).toBeInTheDocument()
    } else {
      expect(screen.getAllByText('login_success')).toHaveLength(250)
      expect(screen.getByText('admin-249@example.com')).toBeInTheDocument()
    }
    expect(commits).toBeLessThan(12)
  })

  test('renders zero-CLS reservations, SharingControlPanel, InvitationsPanel, and manual Refresh', async () => {
    let statusCalls = 0
    let liveCalls = 0
    server.use(
      http.get(`${API_BASE}/api/admin/share/status`, () => {
        statusCalls += 1
        return HttpResponse.json(buildMockShareStatus({
          sharing_active: statusCalls > 1,
          public_url: statusCalls > 1 ? 'https://share.example.com' : null,
        }))
      }),
      http.get(`${API_BASE}/api/admin/share/live`, () => {
        liveCalls += 1
        return HttpResponse.json({
          sharing_active: statusCalls > 1, public_url: statusCalls > 1 ? 'https://share.example.com' : null, active_session_count: 0,
          rate_limits: { failures: [], lockouts: [] },
          telemetry: { current_uptime_s: null, heartbeat_unauth_count: 0, tunnel_uptime_history: [] },
        })
      }),
    )

    renderWithQuery(<ShareDashboardPage />, { wrapper: withNuqsTestingAdapter({ searchParams: mockSearchParamsString }) })
    await waitFor(() => { expect(statusCalls).toBe(1); expect(liveCalls).toBe(1) })

    const controlRes = screen.getByTestId('admin-share-control-reservation')
    const panelRes = screen.getByTestId('admin-share-panel-reservation')
    expect(screen.getByTestId('admin-share-root')).toBeTruthy()
    expect(controlRes.className).toContain('[contain-intrinsic-size:auto_220px]')
    expect(panelRes.className).toContain('[contain-intrinsic-size:auto_360px]')

    await waitFor(() => {
      expect(screen.getByTestId('admin-share-control-panel')).toBeTruthy()
      expect(screen.getByTestId('admin-share-status-badge').textContent).toBe('OFF')
      expect(screen.getByTestId('admin-share-invites-panel')).toBeTruthy()
    })
    for (const id of ['admin-share-tab-invites', 'admin-share-tab-sessions', 'admin-share-tab-audit']) {
      expect(screen.getByTestId(id)).toBeTruthy()
    }
    expect(screen.getByText('analyst@example.com')).toBeTruthy()

    fireEvent.click(screen.getByTestId('admin-share-refresh-btn'))
    await waitFor(() => {
      expect(statusCalls).toBe(2)
      expect(screen.getByTestId('admin-share-status-badge').textContent).toBe('ACTIVE')
    })
  })

  test('initializes activeTab from URL ?tab=, falls back on unknown ?tab=, and displays 500 error', async () => {
    mockSearchParamsString = 'tab=sessions'
    server.use(
      http.get(`${API_BASE}/api/admin/share/status`, () => HttpResponse.json(buildMockShareStatus())),
      http.get(`${API_BASE}/api/admin/share/live`, () => HttpResponse.json({})),
    )
    const { unmount: u1 } = renderWithQuery(<ShareDashboardPage />, { wrapper: withNuqsTestingAdapter({ searchParams: mockSearchParamsString }) })
    await waitFor(() => expect(screen.getByTestId('admin-share-control-panel')).toBeTruthy())
    expect(screen.getByTestId('admin-share-tab-sessions').getAttribute('aria-selected')).toBe('true')
    u1()

    mockSearchParamsString = 'tab=bogus'
    const onUrlUpdate = vi.fn<OnUrlUpdateFunction>()
    const { unmount: u2 } = renderWithQuery(<ShareDashboardPage />, {
      wrapper: withNuqsTestingAdapter({ searchParams: mockSearchParamsString, hasMemory: true, onUrlUpdate, resetUrlUpdateQueueOnMount: false }),
    })
    await waitFor(() => expect(screen.getByTestId('admin-share-control-panel')).toBeTruthy())
    expect(screen.getByTestId('admin-share-tab-invites').getAttribute('aria-selected')).toBe('true')
    fireEvent.click(screen.getByTestId('admin-share-tab-sessions'))
    await waitFor(() => expect(onUrlUpdate.mock.calls.at(-1)?.[0].searchParams.get('tab')).toBe('sessions'))
    expect(onUrlUpdate.mock.calls.at(-1)?.[0].options.history).toBe('replace')
    fireEvent.click(screen.getByTestId('admin-share-tab-invites'))
    await waitFor(() => expect(onUrlUpdate.mock.calls.at(-1)?.[0].searchParams.has('tab')).toBe(false))
    u2()

    server.use(
      http.get(`${API_BASE}/api/admin/share/status`, () => HttpResponse.json({ detail: 'Share DB unavailable' }, { status: 500 })),
      http.get(`${API_BASE}/api/admin/share/live`, () => HttpResponse.json({})),
    )
    renderWithQuery(<ShareDashboardPage />, { wrapper: withNuqsTestingAdapter({ searchParams: '' }) })
    await waitFor(() => expect(screen.getByTestId('admin-share-status-error')).toBeTruthy())
  })
})

describe('admin/session-scoring page', () => {
  const analyticsStub = {
    health: { ok: true }, top_flagged: { rows: [] }, score_distribution: { buckets: [] },
    compliance_breakdown: { categories: [] }, evaluation_per_reason: { rows: [] }, evaluation: { mean_score: 0 },
  }

  beforeEach(() => {
    mockScoringSubcomponents = true
    useServiceStore.setState({ activeServiceId: 'svc-default', isInitialized: true })
  })

  test('renders zero-CLS reservations, composites, and manual refresh', async () => {
    const analyticsHits: string[] = []
    const configHits: string[] = []
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/analytics`, ({ params }) => {
        analyticsHits.push(String(params.service_id))
        return HttpResponse.json(analyticsStub)
      }),
      http.get(`${API_BASE}/api/services/:service_id/scoring/config`, ({ params }) => {
        configHits.push(String(params.service_id))
        return HttpResponse.json({
          status: { enabled: false }, threshold: { value: 50 }, exclude_regex: { pattern: '' },
          enforce_status_code: { code: 403 }, matrix_versions: { versions: [] },
        })
      }),
    )

    renderWithQuery(<SessionScoringPage />)
    await waitFor(() => {
      expect(analyticsHits).toEqual(['svc-default'])
      expect(configHits).toEqual(['svc-default'])
    })

    expect(screen.getByTestId('admin-session-scoring-root')).toBeTruthy()
    expect(screen.getByTestId('admin-session-scoring-status-reservation').className).toContain('[contain-intrinsic-size:auto_220px]')
    expect(screen.getByTestId('admin-session-scoring-overview-reservation').className).toContain('[contain-intrinsic-size:auto_900px]')
    for (const id of ['admin-session-scoring-tab-overview', 'admin-session-scoring-tab-labels', 'admin-session-scoring-tab-matrix', 'admin-session-scoring-tab-audit']) {
      expect(screen.getByTestId(id)).toBeTruthy()
    }

    fireEvent.click(screen.getByTestId('admin-session-scoring-refresh-btn'))
    await waitFor(() => {
      expect(configHits.length).toBe(2)
      expect(analyticsHits.length).toBe(2)
    })
  })

  test('overview cards wait for the config composite instead of fetching its pieces themselves', async () => {
    mockScoringSubcomponents = false
    const paths: string[] = []
    const onRequest = ({ request }: { request: Request }) => paths.push(new URL(request.url).pathname)
    server.events.on('request:start', onRequest)
    let releaseConfig!: () => void
    const configGate = new Promise<void>((resolve) => { releaseConfig = resolve })
    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/analytics`, () => HttpResponse.json(analyticsStub)),
      http.get(`${API_BASE}/api/services/:service_id/scoring/config`, async () => {
        await configGate
        return HttpResponse.json({
          status: { enabled: false }, threshold: { threshold: 75 }, exclude_regex: { current: '', is_default: true, default: '', effective: '' },
          enforce_status_code: { current: 429, effective: 429, is_default: true, default: 429 },
        })
      }),
    )
    try {
      // Production gcTime: seeded keys must survive until the cards mount.
      renderWithQuery(<SessionScoringPage />, { queryOptions: { queries: { gcTime: 5 * 60_000 } } })
      await waitFor(() => expect(paths).toContain('/api/services/svc-default/scoring/analytics'))
      await new Promise((r) => setTimeout(r, 50))
      releaseConfig()
      await screen.findByTestId('admin-session-scoring-status-card')
      await new Promise((r) => setTimeout(r, 50))
      const pieces = ['status', 'threshold', 'exclude-regex', 'enforce-status-code'].map((p) => `/api/services/svc-default/scoring/${p}`)
      expect(paths.filter((p) => pieces.includes(p))).toEqual([])
    } finally {
      server.events.removeListener('request:start', onRequest)
    }
  })

  test('falls back to /api/services when activeServiceId is initially empty or "all"', async () => {
    useServiceStore.setState({ activeServiceId: 'all', isInitialized: false })
    const configHits: string[] = []
    server.use(
      http.get(`${API_BASE}/api/services`, () => HttpResponse.json({ services: [{ service_id: 'svc-fallback', name: 'Fallback Service' }] })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/analytics`, () => HttpResponse.json(analyticsStub)),
      http.get(`${API_BASE}/api/services/:service_id/scoring/config`, ({ params }) => {
        configHits.push(String(params.service_id))
        return HttpResponse.json({ status: { enabled: false }, threshold: { threshold: null }, exclude_regex: { pattern: '' }, enforce_status_code: { effective: 429 } })
      }),
    )
    renderWithQuery(<SessionScoringPage />)
    await waitFor(() => expect(configHits).toEqual(['svc-fallback']))
  })

  test('issues zero duplicate API calls on initial cold load when committed threshold differs from default and config resolves first', async () => {
    mockScoringSubcomponents = false
    const requests: string[] = []
    const onRequest = ({ request }: { request: Request }) => {
      requests.push(new URL(request.url).pathname)
    }
    server.events.on('request:start', onRequest)
    let releaseAnalytics!: () => void
    const analyticsGate = new Promise<void>((resolve) => { releaseAnalytics = resolve })

    server.use(
      http.get(`${API_BASE}/api/services/:service_id/scoring/config`, () => HttpResponse.json({
        status: { enabled: true },
        threshold: { threshold: 70 },
        exclude_regex: { current: '', is_default: true, default: '', effective: '' },
        enforce_status_code: { current: 429, effective: 429, is_default: true, default: 429 },
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/analytics`, async () => {
        await analyticsGate
        return HttpResponse.json({
          ...analyticsStub,
          latency_timeseries: { rows: [], granularity: 'hour' },
        })
      }),
      http.get(`${API_BASE}/api/services/:service_id/scoring/threshold-preview`, () => HttpResponse.json({
        threshold: 70,
        since_hours: 24,
        total_scored_sessions: 0,
        flagged: { total: 0, good: 0, bad: 0, unlabeled: 0 },
        passed: { good: 0, bad: 0, unlabeled: 0 },
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/enforce-threshold`, () => HttpResponse.json({ threshold: null })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/l2-enforce`, () => HttpResponse.json({
        available: true, enabled: false, l2_enabled_at: null, days_since_optin: null,
        ramp_progress: 0, fully_ramped: false, warmup_days_remaining: null, scoring_enabled_at: null,
        deployment_age_days: 0, ready: false, ramp_days: 3, readiness_days: 7,
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/curves`, () => HttpResponse.json({
        has_min_samples: false, min_per_class: 5, n_good: 0, n_bad: 0, roc: [], pr: [],
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/labels`, () => HttpResponse.json({
        labels: [], counts: { good: 0, neutral: 0, bad: 0 },
      })),
      http.get(`${API_BASE}/api/services/:service_id/scoring/evaluation`, () => HttpResponse.json({
        n_good: 0, n_bad: 0, min_per_class: 5, has_min_samples: false,
      })),
    )

    try {
      renderWithQuery(<SessionScoringPage />, { queryOptions: { queries: { gcTime: 5 * 60_000 } } })
      await waitFor(() => expect(requests).toContain('/api/services/svc-default/scoring/config'))
      await new Promise((r) => setTimeout(r, 30))
      releaseAnalytics()
      await waitFor(() => expect(requests).toContain('/api/services/svc-default/scoring/threshold-preview'))
      await new Promise((r) => setTimeout(r, 200))

      const counts = new Map<string, number>()
      for (const pathname of requests) {
        counts.set(pathname, (counts.get(pathname) ?? 0) + 1)
      }
      const duplicates = Array.from(counts.entries()).filter(([, count]) => count > 1)
      expect(duplicates).toEqual([])
      expect(counts.get('/api/services/svc-default/scoring/evaluation')).toBeUndefined()
      expect(counts.get('/api/services/svc-default/scoring/threshold-preview')).toBe(1)
    } finally {
      server.events.removeListener('request:start', onRequest)
    }
  })
})
