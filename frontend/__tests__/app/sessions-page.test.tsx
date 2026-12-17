import React from 'react'
import { act, cleanup, render, screen, waitFor } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'
import { NuqsTestingAdapter } from 'nuqs/adapters/testing'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

let suspenseGate: Promise<void> | null = null
let mockedTimeRange = { startTime: '2026-01-01T00:00:00Z', endTime: '2026-01-01T01:00:00Z' }
let mockedRangeAnchor: { relativeRange: string | null; isAutoRange: boolean; anchor: string } = {
  relativeRange: '1 hour',
  isAutoRange: false,
  anchor: '2026-01-01T01:00:00Z',
}

vi.mock('next/navigation', () => ({
  useRouter: () => ({ push: vi.fn(), replace: vi.fn(), prefetch: vi.fn(), back: vi.fn() }),
  useSearchParams: () => new URLSearchParams(),
  usePathname: () => '/sessions',
}))

vi.mock('@/hooks/useSSE', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useSSE')>()
  return {
    ...actual,
    useTimezone: () => 'UTC',
    useSSE: () => ({ connected: false, lastMessage: null }),
  }
})

vi.mock('@/hooks/useBootstrap', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useBootstrap')>()
  return {
    ...actual,
    useEffectiveServiceId: () => 'svc-1',
    useIsDataReady: () => {
      if (suspenseGate) throw suspenseGate
      return true
    },
    useBootstrapResolved: () => true,
  }
})

vi.mock('@/hooks/useDashboardCards', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useDashboardCards')>()
  return {
    ...actual,
    useTimeRange: () => mockedTimeRange,
    useReportRangeAnchor: () => mockedRangeAnchor,
    useReportConfig: () => ({
      config: { effectiveInterval: '1 hour', validIntervals: ['1 hour'] },
      metric: 'requests',
      setMetric: vi.fn(),
      setChartInterval: vi.fn(),
      trend: 'none',
      setTrend: vi.fn(),
    }),
    useDebouncedFilterPayload: () => ({}),
  }
})

vi.mock('@/components/SessionScoring/scoringHooks', () => ({
  useScoringLabels: () => ({ data: { labels: [] } }),
}))

vi.mock('@/lib/api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/lib/api')>()
  return {
    ...actual,
    client: {
      ...actual.client,
      GET: vi.fn(async () => ({ data: {} })),
      POST: vi.fn(async () => ({
        data: { sessions: [], total: 0, page: 1, limit: 100, window_start: '', window_end: '' },
      })),
    },
  }
})

import SessionsPage from '@/app/sessions/page'
import { SessionsClient } from '@/app/sessions/_sections/SessionsClient'
import { client } from '@/lib/api'
import { useServiceStore } from '@/stores/filterStore'

function wrap(ui: React.ReactNode, searchParams = '') {
  const queryClient = createTestQueryClient()
  return (
    <QueryClientProvider client={queryClient}>
      <NuqsTestingAdapter searchParams={searchParams}>{ui}</NuqsTestingAdapter>
    </QueryClientProvider>
  )
}

describe('SessionsPage header stability across Suspense', () => {
  beforeEach(() => {
    suspenseGate = null
    mockedTimeRange = { startTime: '2026-01-01T00:00:00Z', endTime: '2026-01-01T01:00:00Z' }
    mockedRangeAnchor = { relativeRange: '1 hour', isAutoRange: false, anchor: '2026-01-01T01:00:00Z' }
    useServiceStore.setState({
      services: [{ id: 'svc-1', name: 'Svc 1', active: true, capabilities: {} }] as never,
      activeServiceId: 'svc-1',
      isInitialized: true,
    })
  })

  afterEach(() => {
    suspenseGate = null
    cleanup()
  })

  it('preserves the exact PageHeader DOM node across Suspense resolution', async () => {
    let release!: () => void
    suspenseGate = new Promise<void>((resolve) => {
      release = () => {
        suspenseGate = null
        resolve()
      }
    })

    render(wrap(<SessionsPage />))

    const headingsBefore = screen.getAllByRole('heading', { name: 'User Sessions' })
    expect(headingsBefore).toHaveLength(1)
    const headingNodeBefore = headingsBefore[0]
    expect(
      screen.getByText('Track IP addresses and JA4 fingerprints generating high request volumes or errors.'),
    ).toBeInTheDocument()

    await act(async () => {
      release()
      await Promise.resolve()
    })

    const headingsAfter = screen.getAllByRole('heading', { name: 'User Sessions' })
    expect(headingsAfter).toHaveLength(1)
    expect(headingsAfter[0]).toBe(headingNodeBefore)
  })

  it('renders PageHeader by default on standalone SessionsClient', () => {
    render(wrap(<SessionsClient />))
    expect(screen.getByRole('heading', { name: 'User Sessions' })).toBeInTheDocument()
    expect(
      screen.getByText('Track IP addresses and JA4 fingerprints generating high request volumes or errors.'),
    ).toBeInTheDocument()
  })

  it.each([false, true])('applies the streaming URL filter only when the switch is available (CMCD: %s)', async (cmcdEnabled) => {
    useServiceStore.setState({ services: useServiceStore.getState().services.map(s => ({ ...s, cmcdEnabled })) })
    vi.mocked(client.POST).mockClear()
    render(wrap(<SessionsClient />, '?streaming=true'))
    await waitFor(() => expect(client.POST).toHaveBeenCalledWith('/api/sessions', expect.objectContaining({
      body: expect.objectContaining({ streaming_only: cmcdEnabled }),
    })))
    if (cmcdEnabled) {
      expect(screen.getByTestId('streaming-only-switch')).toBeChecked()
    } else {
      expect(screen.queryByTestId('streaming-only-switch')).toBeNull()
      expect(screen.queryByText('Clear filters')).toBeNull()
    }
  })

  it('dispatches fla:cloud-query provenance events for sessions.list in Cloud mode', async () => {
    const { setCloudModeRuntime } = await import('@/lib/cloud-engine/mode')
    const events: Array<{ section: string; state: string; serviceId: string | null; search: string }> = []
    const listener = (ev: Event) => {
      const detail = (ev as CustomEvent).detail
      events.push({
        section: detail.section,
        state: detail.state,
        serviceId: detail.serviceId,
        search: detail.search,
      })
    }
    window.addEventListener('fla:cloud-query', listener)
    setCloudModeRuntime(true)
    try {
      render(wrap(<SessionsClient />))
      await act(async () => {
        await Promise.resolve()
      })
      const successEvent = events.find((e) => e.section === 'sessions.list' && e.state === 'success')
      expect(successEvent).toBeDefined()
      expect(successEvent?.serviceId).toBe('svc-1')
      expect(successEvent?.search).toMatch(/(range=|start_time=)/)
      expect(events.some((e) => e.section === 'sessions.list' && e.state === 'pending')).toBe(true)
    } finally {
      window.removeEventListener('fla:cloud-query', listener)
      setCloudModeRuntime(false)
    }
  })

  it('keys and posts quantized range_token + anchor and ignores raw endTime drift within the same quantum', async () => {
    vi.mocked(client.POST).mockClear()
    const queryClient = createTestQueryClient()
    const ui = () => (
      <QueryClientProvider client={queryClient}>
        <NuqsTestingAdapter searchParams="">
          <SessionsClient />
        </NuqsTestingAdapter>
      </QueryClientProvider>
    )
    const { rerender } = render(ui())
    await waitFor(() =>
      expect(client.POST).toHaveBeenCalledWith(
        '/api/sessions',
        expect.objectContaining({
          body: expect.objectContaining({
            range_token: '1 hour',
            anchor: '2026-01-01T01:00:00Z',
          }),
        }),
      ),
    )
    expect(client.POST).toHaveBeenCalledTimes(1)

    // Simulate useFilterUrlWriteback bumping endTime by 3s while rangeKey and quantized anchor stay fixed.
    mockedTimeRange = { startTime: '2026-01-01T00:00:03Z', endTime: '2026-01-01T01:00:03Z' }
    rerender(ui())
    await act(async () => {
      await Promise.resolve()
    })
    expect(client.POST).toHaveBeenCalledTimes(1)
  })
})
