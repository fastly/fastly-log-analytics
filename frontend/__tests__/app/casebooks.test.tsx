/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw'
import { useRouter, useSearchParams } from 'next/navigation'

import CasebooksPage from '@/app/casebooks/page'
import { queryKeys } from '@/lib/api'
import type { CasebookRecord } from '@/lib/casebooks'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { useServiceStore } from '@/stores/filterStore'
import { server } from '@/__tests__/helpers/msw/handlers'
import {
  createTestQueryClient,
  renderWithQueryClient,
  stubGetAnimations,
  stubPointerCaptureAndScroll,
  stubResizeObserver,
} from '@/__tests__/helpers/page-smoke'

vi.mock('next/navigation', async () => (await import('../helpers/page-smoke')).navigationModuleMock('/casebooks'))

function makeCasebook(overrides: Partial<CasebookRecord> = {}): CasebookRecord {
  return {
    id: 'cb-1',
    service_id: 'svc-1',
    title: 'Edge 503 Spike',
    summary: 'Origin timeouts in IAD',
    status: 'open',
    pinned_charts: JSON.stringify([
      {
        id: 'ev-1',
        kind: 'insight',
        title: 'Origin 5xx Surge',
        subtitle: 'CRITICAL · 1h vs 24h baseline',
        summary: '5xx increased 4.2x',
        href: '/insights?window=1&baseline=24',
      },
    ]),
    bubbleup_diffs: '[]',
    patterns: '[]',
    sample_req_ids: '[]',
    hypotheses: JSON.stringify([
      { id: 'h-1', claim: 'Origin pool exhausted', status: 'open', evidence: '503 on /checkout' },
    ]),
    unknowns: JSON.stringify([{ id: 'u-1', text: 'Did deploy v42 change keepalive?', resolved: false }]),
    confidence: 'high',
    coverage: '100% of edge logs',
    limitation: 'None',
    created_by: 'admin',
    created_at: 1700000000,
    updated_at: 1700000500,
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
  setCloudModeRuntime(false)
  useServiceStore.setState({
    activeServiceId: 'svc-1',
    services: [{ id: 'svc-1', name: 'Test Service' }],
    isInitialized: true,
  })
  vi.mocked(useSearchParams).mockReturnValue(new URLSearchParams('service=svc-1') as unknown as ReturnType<typeof useSearchParams>)
})

describe('CasebooksPage', () => {
  it('renders list of casebooks and supports status filtering', async () => {
    const user = userEvent.setup()
    const store = [
      makeCasebook({ id: 'cb-1', title: 'Open Incident', status: 'open' }),
      makeCasebook({ id: 'cb-2', title: 'Resolved Incident', status: 'resolved', updated_at: 1700000100 }),
    ]
    server.use(
      http.get('*/api/casebooks', () => HttpResponse.json(store)),
    )

    const qc = seedBootstrap('admin')
    renderWithQueryClient(<CasebooksPage />, { queryClient: qc, withNuqs: true })

    expect(await screen.findByText('Open Incident')).toBeInTheDocument()
    expect(screen.getByText('Resolved Incident')).toBeInTheDocument()

    await user.click(screen.getByTestId('casebooks-filter-resolved'))
    expect(screen.queryByText('Open Incident')).not.toBeInTheDocument()
    expect(screen.getByText('Resolved Incident')).toBeInTheDocument()
  })

  it('supports ?id= detail view, legacy plain-text fallback, and back link preserving ?service=', async () => {
    const legacy = makeCasebook({
      id: 'cb-legacy',
      title: 'Legacy Plain CB',
      hypotheses: 'Legacy plain hypothesis',
      unknowns: 'Legacy unknown line',
      pinned_charts: 'Legacy chart name',
    })
    server.use(http.get('*/api/casebooks', () => HttpResponse.json([legacy])))
    vi.mocked(useSearchParams).mockReturnValue(
      new URLSearchParams('id=cb-legacy&service=svc-1') as unknown as ReturnType<typeof useSearchParams>,
    )

    const qc = seedBootstrap('admin')
    renderWithQueryClient(<CasebooksPage />, { queryClient: qc, withNuqs: true })

    expect(await screen.findByTestId('casebook-detail-panel')).toBeInTheDocument()
    expect(screen.getByText('Legacy Plain CB')).toBeInTheDocument()
    expect(screen.getByText('Legacy plain hypothesis')).toBeInTheDocument()
    expect(screen.getByText('Legacy unknown line')).toBeInTheDocument()
    expect(screen.getByText('Legacy chart name')).toBeInTheDocument()

    const backLink = screen.getByRole('link', { name: /Back to Casebooks/i })
    expect(backLink).toHaveAttribute('href', '/casebooks?service=svc-1')
  })

  it('allows Admin to create, edit metadata, manage hypotheses/unknowns, unpin evidence, and delete via ConfirmDialog', async () => {
    const user = userEvent.setup()
    let store: CasebookRecord[] = [makeCasebook()]
    let deleteCaptured: { url: string; contentType: string | null; body: string } | null = null

    server.use(
      http.get('*/api/casebooks', () => HttpResponse.json(store)),
      http.post('*/api/casebooks', async ({ request }) => {
        const body = (await request.json()) as Record<string, unknown>
        const created = makeCasebook({
          id: 'cb-created',
          title: String(body.title),
          summary: String(body.summary ?? ''),
          status: (body.status as CasebookRecord['status']) ?? 'open',
          confidence: (body.confidence as CasebookRecord['confidence']) ?? 'medium',
          coverage: String(body.coverage ?? ''),
          limitation: String(body.limitation ?? ''),
          pinned_charts: '[]',
          hypotheses: '[]',
          unknowns: '[]',
          updated_at: 1700001000,
        })
        store = [created, ...store]
        return HttpResponse.json(created)
      }),
      http.patch('*/api/casebooks/:id', async ({ params, request }) => {
        const patch = (await request.json()) as Partial<CasebookRecord>
        const idx = store.findIndex((c) => c.id === params.id)
        if (idx === -1) return HttpResponse.json({ detail: 'not_found' }, { status: 404 })
        store[idx] = { ...store[idx], ...patch, updated_at: Date.now() / 1000 }
        return HttpResponse.json(store[idx])
      }),
      http.delete('*/api/casebooks/:id', async ({ params, request }) => {
        deleteCaptured = {
          url: request.url,
          contentType: request.headers.get('content-type'),
          body: await request.text(),
        }
        store = store.filter((c) => c.id !== params.id)
        return HttpResponse.json({ ok: true })
      }),
    )

    // 1. Create from list view
    const qcList = seedBootstrap('admin')
    const { unmount } = renderWithQueryClient(<CasebooksPage />, { queryClient: qcList, withNuqs: true })
    await screen.findByText('Edge 503 Spike')

    await user.click(screen.getByTestId('new-casebook-btn'))
    await user.type(screen.getByLabelText('Title'), 'Created Incident')
    await user.type(screen.getByLabelText('Summary'), 'Investigating cache bypass')
    await user.click(screen.getByTestId('casebook-form-submit'))

    expect(await screen.findByText('Created Incident')).toBeInTheDocument()
    unmount()

    // 2. Detail view mutations: edit metadata, add/update/delete hypothesis, add/toggle/delete unknown, unpin evidence, delete
    const pushSpy = vi.fn()
    vi.mocked(useRouter).mockReturnValue({
      push: pushSpy,
      replace: vi.fn(),
      prefetch: vi.fn(),
      back: vi.fn(),
    } as unknown as ReturnType<typeof useRouter>)
    vi.mocked(useSearchParams).mockReturnValue(
      new URLSearchParams('id=cb-1&service=svc-1') as unknown as ReturnType<typeof useSearchParams>,
    )

    const qcDetail = seedBootstrap('admin')
    renderWithQueryClient(<CasebooksPage />, { queryClient: qcDetail, withNuqs: true })
    await screen.findByText('Edge 503 Spike')

    // Edit metadata
    await user.click(screen.getByTestId('casebook-edit-btn'))
    const titleInput = screen.getByLabelText('Title')
    await user.clear(titleInput)
    await user.type(titleInput, 'Edge 503 Spike Updated')
    await user.click(screen.getByTestId('casebook-form-submit'))
    expect(await screen.findByText('Edge 503 Spike Updated')).toBeInTheDocument()

    // Add hypothesis + mark supported + remove
    await user.type(screen.getByLabelText('Add hypothesis'), 'TLS handshake surge')
    const addButtons = screen.getAllByRole('button', { name: /^Add$/i })
    await user.click(addButtons[0])
    expect(await screen.findByText('TLS handshake surge')).toBeInTheDocument()

    const supportedButtons = screen.getAllByRole('button', { name: /^supported$/i })
    await user.click(supportedButtons[0])
    await waitFor(() => {
      expect(screen.getAllByText('supported').length).toBeGreaterThan(0)
    })

    await user.click(screen.getByRole('button', { name: 'Remove hypothesis TLS handshake surge' }))
    await waitFor(() => {
      expect(screen.queryByText('TLS handshake surge')).not.toBeInTheDocument()
    })

    // Add unknown + resolve + remove
    await user.type(screen.getByLabelText('Add open unknown'), 'Check shield POP')
    const updatedAddButtons = screen.getAllByRole('button', { name: /^Add$/i })
    await user.click(updatedAddButtons[1])
    expect(await screen.findByText('Check shield POP')).toBeInTheDocument()

    const resolveButtons = screen.getAllByRole('button', { name: /^Resolve$/i })
    await user.click(resolveButtons[resolveButtons.length - 1])
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /^Reopen$/i })).toBeInTheDocument()
    })

    await user.click(screen.getByRole('button', { name: 'Remove unknown Check shield POP' }))
    await waitFor(() => {
      expect(screen.queryByText('Check shield POP')).not.toBeInTheDocument()
    })

    // Unpin evidence (after checking Open deep-link)
    const openLink = screen.getByRole('link', { name: /Open/i })
    expect(openLink).toHaveAttribute('href', expect.stringContaining('service=svc-1'))
    await user.click(screen.getByRole('button', { name: 'Unpin Origin 5xx Surge' }))
    await waitFor(() => {
      expect(screen.queryByText('Origin 5xx Surge')).not.toBeInTheDocument()
    })

    // Delete via ConfirmDialog
    await user.click(screen.getByTestId('casebook-delete-btn'))
    const dialog = await screen.findByRole('alertdialog')
    await user.click(within(dialog).getByRole('button', { name: 'Delete Casebook' }))

    await waitFor(() => {
      expect(deleteCaptured).not.toBeNull()
    })
    expect(new URL(deleteCaptured!.url).pathname).toBe('/api/casebooks/cb-1')
    expect(new URL(deleteCaptured!.url).searchParams.get('service_id')).toBe('svc-1')
    expect(deleteCaptured!.contentType).toBe('application/json')
    expect(deleteCaptured!.body).toBe('{}')
    expect(pushSpy).toHaveBeenCalledWith('/casebooks?service=svc-1')
  })

  it('hides all mutation controls for Analyst and Analyst Masked sessions', async () => {
    const cb = makeCasebook()
    server.use(http.get('*/api/casebooks', () => HttpResponse.json([cb])))

    // List view as analyst
    const qcList = seedBootstrap('analyst')
    const { unmount } = renderWithQueryClient(<CasebooksPage />, { queryClient: qcList, withNuqs: true })
    expect(await screen.findByText('Edge 503 Spike')).toBeInTheDocument()
    expect(screen.queryByTestId('new-casebook-btn')).not.toBeInTheDocument()
    unmount()

    // Detail view as analyst_masked
    vi.mocked(useSearchParams).mockReturnValue(
      new URLSearchParams('id=cb-1&service=svc-1') as unknown as ReturnType<typeof useSearchParams>,
    )
    const qcDetail = seedBootstrap('analyst_masked')
    renderWithQueryClient(<CasebooksPage />, { queryClient: qcDetail, withNuqs: true })
    expect(await screen.findByTestId('casebook-detail-panel')).toBeInTheDocument()
    expect(screen.getByText('Origin 5xx Surge')).toBeInTheDocument()
    expect(screen.queryByTestId('casebook-edit-btn')).not.toBeInTheDocument()
    expect(screen.queryByTestId('casebook-delete-btn')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Add hypothesis')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Add open unknown')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Unpin/i })).not.toBeInTheDocument()
  })

  it('routes /api/casebooks through handleCloudAnalyticalRequest in Cloud mode', async () => {
    const cloudAdapter = await import('@/lib/cloud-engine/adapter')
    setCloudModeRuntime(true)
    const spy = vi.spyOn(cloudAdapter, 'handleCloudAnalyticalRequest').mockResolvedValueOnce(
      Response.json([makeCasebook({ id: 'cb-cloud', title: 'Cloud CB', summary: 'Cloud Summary' })]),
    )
    try {
      const qc = seedBootstrap('admin')
      renderWithQueryClient(<CasebooksPage />, { queryClient: qc, withNuqs: true })
      expect(await screen.findByText('Cloud CB')).toBeInTheDocument()
      expect(spy).toHaveBeenCalled()
      expect(new URL(spy.mock.calls[0]![0].url).pathname).toBe('/api/casebooks')
    } finally {
      setCloudModeRuntime(false)
      spy.mockRestore()
    }
  })
})
