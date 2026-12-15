import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'
import { useErrorStream, useRealtimeStream } from '@/app/control-room/_sections/useControlRoomStream'
import { resetRealtimeCursors } from '@/lib/cloud-engine/control-room-cursors'

const mocks = vi.hoisted(() => ({
  cloudMode: false,
  fetch: vi.fn<typeof fetch>(),
  service: { activeServiceId: 'svc-1' as string | null },
}))

vi.mock('@/lib/cloud-engine/mode', () => ({
  get IS_CLOUD_MODE() {
    return mocks.cloudMode
  },
  isCloudMode: () => mocks.cloudMode,
}))

vi.mock('@/stores/filterStore', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/stores/filterStore')>()
  const store = Object.assign(
    (selector: (state: typeof mocks.service) => unknown) => selector(mocks.service),
    { getState: () => mocks.service },
  )
  return {
    ...actual,
    useServiceStore: store,
  }
})

function wrapper({ children }: { children: ReactNode }) {
  return <QueryClientProvider client={createTestQueryClient()}>{children}</QueryClientProvider>
}

describe('Control Room streams', () => {
  beforeEach(() => {
    mocks.cloudMode = false
    mocks.fetch.mockReset()
    localStorage.clear()
    resetRealtimeCursors()
    vi.stubGlobal('fetch', mocks.fetch)
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  it('parses High-Scale SSE error_event frames even when JSON omits event and orders newest-first', async () => {
    mocks.cloudMode = false
    const sseBody =
      ': connected\n\n' +
      `event: error_event\ndata: ${JSON.stringify({
        event_id: 'old-1',
        timestamp: '2026-12-15T20:00:01Z',
        status: 404,
        url: '/old',
        pop: 'SJC',
        client_ip: '198.51.100.1',
      })}\n\n` +
      `event: error_event\ndata: ${JSON.stringify({
        event_id: 'new-2',
        timestamp: '2026-12-15T20:00:05Z',
        status: 503,
        url: '/new',
        pop: 'IAD',
        client_ip: '198.51.100.2',
      })}\n\n`

    mocks.fetch.mockResolvedValue(new Response(sseBody, { status: 200, headers: { 'Content-Type': 'text/event-stream' } }))

    const { result } = renderHook(() => useErrorStream(), { wrapper })
    await waitFor(() => expect(result.current.events).toHaveLength(2))
    expect(result.current.events.map((e) => e.event_id)).toEqual(['new-2', 'old-1'])
  })

  it('ingests per-second Cloud ticks arrays and deduplicates equivalent Z/+00:00 timestamps', async () => {
    mocks.cloudMode = true
    vi.useFakeTimers()

    mocks.fetch.mockImplementation(async (input) => {
      const url = String(input)
      if (url.includes('/realtime-seed')) {
        return Response.json({
          ticks: [
            {
              event: 'metrics_tick',
              event_schema_version: 2,
              timestamp: '2026-12-15T20:00:00+00:00',
              status: 'ok',
              data: { requests_per_second: 1, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.1, total_requests: 1 },
            },
          ],
        })
      }
      return Response.json({
        cursor: 1797364802,
        tick: {
          event: 'metrics_tick',
          event_schema_version: 2,
          timestamp: '2026-12-15T20:00:02Z',
          status: 'ok',
          data: { requests_per_second: 3, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.3, total_requests: 3 },
        },
        ticks: [
          {
            event: 'metrics_tick',
            event_schema_version: 2,
            timestamp: '2026-12-15T20:00:00Z',
            status: 'ok',
            data: { requests_per_second: 1, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.1, total_requests: 1 },
          },
          {
            event: 'metrics_tick',
            event_schema_version: 2,
            timestamp: '2026-12-15T20:00:01Z',
            status: 'ok',
            data: { requests_per_second: 2, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.2, total_requests: 2 },
          },
          {
            event: 'metrics_tick',
            event_schema_version: 2,
            timestamp: '2026-12-15T20:00:02Z',
            status: 'ok',
            data: { requests_per_second: 3, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.3, total_requests: 3 },
          },
        ],
      })
    })

    const { result } = renderHook(() => useRealtimeStream(), { wrapper })
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1100)
    })
    expect(result.current.allTicks.map((t) => t.data.total_requests)).toEqual([1, 2, 3])
  })
})
