/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'

import { InsightCard } from '@/components/Insights/InsightCard'
import { BubbleUpPanel } from '@/components/BubbleUpPanel'
import { QueryClient as QueryPageClient } from '@/app/query/_sections/QueryClient'
import { queryKeys } from '@/lib/api'
import type { CasebookRecord } from '@/lib/casebooks'
import { useServiceStore } from '@/stores/filterStore'
import type { InsightCardData } from '@/types/api'
import { server } from '@/__tests__/helpers/msw/handlers'
import {
  createTestQueryClient,
  renderWithQueryClient,
  stubGetAnimations,
  stubPointerCaptureAndScroll,
  stubResizeObserver,
} from '@/__tests__/helpers/page-smoke'

vi.mock('next/navigation', async () => (await import('../helpers/page-smoke')).navigationModuleMock('/insights'))
vi.mock('@/app/query/_sections/RawSqlEditor', () => ({
  RawSqlMode: () => <div data-testid="raw-sql-mode" />,
}))
vi.mock('@/app/query/_sections/QueryResultsTable', () => ({
  ResultsTable: ({ data }: { data: { data?: Array<Record<string, unknown>> } }) => (
    <div data-testid="results-table">Rows: {data.data?.length ?? 0}</div>
  ),
}))

const SAMPLE_INSIGHT: InsightCardData = {
  id: 'error_spikes',
  title: 'Error Spikes',
  description: 'URLs with elevated 5xx rates',
  severity: 'critical',
  summary: '2 URLs spiking',
  items: [],
}

function makeExistingCasebook(overrides: Partial<CasebookRecord> = {}): CasebookRecord {
  return {
    id: 'cb-existing',
    service_id: 'svc-1',
    title: 'Existing Outage',
    summary: 'Initial summary',
    status: 'open',
    pinned_charts: '[]',
    bubbleup_diffs: '[]',
    patterns: '[]',
    sample_req_ids: '[]',
    hypotheses: '[]',
    unknowns: '[]',
    confidence: 'medium',
    coverage: '24h',
    limitation: 'None',
    created_by: 'admin',
    created_at: 1700000000,
    updated_at: 1700000100,
    ...overrides,
  }
}

function seedBootstrap(role: 'admin' | 'analyst' | 'analyst_masked', serviceId = 'svc-1') {
  const qc = createTestQueryClient()
  qc.setQueryData(queryKeys.bootstrap(), {
    role,
    active_service_id: serviceId,
    services: [{ service_id: serviceId, name: 'Test Service' }],
  })
  return qc
}

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
  stubGetAnimations()
})

beforeEach(() => {
  vi.clearAllMocks()
  useServiceStore.setState({
    activeServiceId: 'svc-1',
    services: [{ id: 'svc-1', name: 'Test Service' }],
    isInitialized: true,
  })
})

describe('PinToCasebookButton across investigations', () => {
  it('InsightCard shows Pin for Admin without passive /api/casebooks fetches, and pins via PATCH or POST', async () => {
    const user = userEvent.setup()
    let casebooksGetCount = 0
    let patchBody: Record<string, unknown> | null = null
    let postBody: Record<string, unknown> | null = null

    server.use(
      http.get('*/api/casebooks', () => {
        casebooksGetCount += 1
        return HttpResponse.json([makeExistingCasebook()])
      }),
      http.patch('*/api/casebooks/:id', async ({ request }) => {
        patchBody = (await request.json()) as Record<string, unknown>
        return HttpResponse.json(makeExistingCasebook({ ...patchBody }))
      }),
      http.post('*/api/casebooks', async ({ request }) => {
        postBody = (await request.json()) as Record<string, unknown>
        return HttpResponse.json(makeExistingCasebook({ id: 'cb-new', title: String(postBody.title) }))
      }),
    )

    const qc = seedBootstrap('admin')
    const invalidateSpy = vi.spyOn(qc, 'invalidateQueries')

    renderWithQueryClient(
      <InsightCard
        insight={SAMPLE_INSIGHT}
        windowHours="1"
        baselineHours="24"
        limitationHint="Baseline estimated from log summaries"
      />,
      { queryClient: qc, withNuqs: true },
    )

    const pinBtn = screen.getByTestId('pin-to-casebook-btn')
    expect(pinBtn).toBeInTheDocument()
    // CRITICAL perf rule: zero /api/casebooks requests fire before clicking Pin
    expect(casebooksGetCount).toBe(0)

    await user.click(pinBtn)
    await waitFor(() => expect(casebooksGetCount).toBe(1))

    expect(screen.getByLabelText('Limitation')).toHaveValue('Baseline estimated from log summaries')
    await user.click(screen.getByTestId('pin-confirm-btn'))

    await waitFor(() => expect(patchBody).not.toBeNull())
    expect(String(patchBody!.pinned_charts)).toContain('Error Spikes')
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: queryKeys.casebooks('svc-1') })

    // Re-open and create a new casebook inline via POST
    await user.click(pinBtn)
    await user.click(await screen.findByTestId('pin-mode-new-btn'))
    const newTitle = screen.getByLabelText('New casebook title')
    await user.clear(newTitle)
    await user.type(newTitle, 'Brand New Investigation')
    await user.click(screen.getByTestId('pin-confirm-btn'))

    await waitFor(() => expect(postBody).not.toBeNull())
    expect(postBody!.title).toBe('Brand New Investigation')
    expect(String(postBody!.pinned_charts)).toContain('Error Spikes')
  })

  it('hides Pin button on InsightCard for Analyst sessions', () => {
    const qc = seedBootstrap('analyst')
    renderWithQueryClient(
      <InsightCard insight={SAMPLE_INSIGHT} windowHours="1" baselineHours="24" />,
      { queryClient: qc, withNuqs: true },
    )
    expect(screen.queryByTestId('pin-to-casebook-btn')).not.toBeInTheDocument()
  })

  it('BubbleUpPanel shows Pin for Admin and hides it for Analyst without passive fetches', async () => {
    let casebooksGetCount = 0
    server.use(
      http.get('*/api/casebooks', () => {
        casebooksGetCount += 1
        return HttpResponse.json([])
      }),
      http.post('*/api/dashboard/bubbleup', () =>
        HttpResponse.json({
          dimensions: [
            {
              dimension: 'status',
              divergence: 0.42,
              values: [{ value: '503', sel_share: 0.6, base_share: 0.01, lift: 60, delta: 0.59 }],
            },
          ],
        }),
      ),
    )

    const qcAdmin = seedBootstrap('admin')
    const { unmount } = renderWithQueryClient(
      <BubbleUpPanel startTime={1000} endTime={2000} baselineStartTime={0} baselineEndTime={1000} />,
      { queryClient: qcAdmin, withNuqs: true },
    )
    expect(await screen.findByTestId('bubbleup-panel')).toBeInTheDocument()
    expect(screen.getByTestId('pin-to-casebook-btn')).toBeInTheDocument()
    expect(casebooksGetCount).toBe(0)
    unmount()

    const qcAnalyst = seedBootstrap('analyst_masked')
    renderWithQueryClient(
      <BubbleUpPanel startTime={1000} endTime={2000} baselineStartTime={0} baselineEndTime={1000} />,
      { queryClient: qcAnalyst, withNuqs: true },
    )
    expect(await screen.findByTestId('bubbleup-panel')).toBeInTheDocument()
    expect(screen.queryByTestId('pin-to-casebook-btn')).not.toBeInTheDocument()
  })

  it('QueryClient shows Pin in Query Results header for Admin and hides it for Analyst', async () => {
    const user = userEvent.setup()
    let casebooksGetCount = 0
    server.use(
      http.get('*/api/casebooks', () => {
        casebooksGetCount += 1
        return HttpResponse.json([])
      }),
      http.get('*/api/schema', () => HttpResponse.json({ schema: [{ name: 'status', type: 'UInt16' }], table_name: 'logs' })),
      http.get('*/api/presets', () => HttpResponse.json([])),
      http.get('*/api/log-fields/catalog', () => HttpResponse.json({ fields: [] })),
      http.post('*/api/query', () =>
        HttpResponse.json({ columns: ['status'], data: [{ status: 503 }], row_count: 1 }),
      ),
    )

    const qcAdmin = seedBootstrap('admin')
    const { unmount } = renderWithQueryClient(<QueryPageClient />, { queryClient: qcAdmin, withNuqs: true })
    await user.click(screen.getByTestId('query-run-btn'))
    expect(await screen.findByTestId('query-results-container')).toBeInTheDocument()
    expect(screen.getByTestId('pin-to-casebook-btn')).toBeInTheDocument()
    expect(casebooksGetCount).toBe(0)
    unmount()

    const qcAnalyst = seedBootstrap('analyst')
    renderWithQueryClient(<QueryPageClient />, { queryClient: qcAnalyst, withNuqs: true })
    await user.click(screen.getByTestId('query-run-btn'))
    expect(await screen.findByTestId('query-results-container')).toBeInTheDocument()
    expect(screen.queryByTestId('pin-to-casebook-btn')).not.toBeInTheDocument()
  })

  it('sanitizes unsafe href schemes in parsePinnedEvidence', async () => {
    const { parsePinnedEvidence } = await import('@/lib/casebooks')
    const parsed = parsePinnedEvidence(
      JSON.stringify([
        { id: 'bad-js', kind: 'insight', title: 'XSS', href: 'javascript:alert(1)' },
        { id: 'bad-proto', kind: 'insight', title: 'Ext', href: '//evil.example/x' },
        { id: 'good', kind: 'insight', title: 'OK', href: '/insights?window=1' },
      ]),
      'insight',
    )
    expect(parsed.map((item) => item.href)).toEqual([undefined, undefined, '/insights?window=1'])
  })
})
