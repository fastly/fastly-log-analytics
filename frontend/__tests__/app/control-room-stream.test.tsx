import { act, cleanup, render, renderHook, screen, waitFor } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import { NuqsTestingAdapter } from 'nuqs/adapters/testing'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'
import { useErrorStream, useRealtimeStream } from '@/app/control-room/_sections/useControlRoomStream'
import { CorrelatorLeaderboard } from '@/app/control-room/_sections/ControlRoomWidgets'
import { OverviewTab } from '@/app/control-room/_sections/ControlRoomOverviewTab'
import ControlRoomClient from '@/app/control-room/_sections/ControlRoomClient'
import * as api from '@/lib/api'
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

vi.mock('@/lib/cloud-engine/dashboard/client', () => ({
  subscribeCatalogCommit: () => () => {},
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

  it('opens Summary for analysts following an Admin deep link', () => {
    const client = createTestQueryClient()
    client.setQueryData(api.queryKeys.bootstrap(), { user: { role: 'analyst' } })
    mocks.fetch.mockImplementation(async () => new Response(''))
    render(
      <NuqsTestingAdapter searchParams="?tab=admin">
        <QueryClientProvider client={client}>
          <ControlRoomClient />
        </QueryClientProvider>
      </NuqsTestingAdapter>,
    )
    expect(screen.queryByRole('tab', { name: 'Admin' })).not.toBeInTheDocument()
    expect(screen.getByRole('tab', { name: 'Summary' })).toHaveAttribute('aria-selected', 'true')
  })

  it('reconnects High-Scale live feeds on early EOF with backoff, then cancels on unmount', async () => {
    vi.useFakeTimers()
    const streams: string[] = []
    mocks.fetch.mockImplementation(async (input) => {
      const url = String(input instanceof Request ? input.url : input)
      if (url.includes('realtime-seed')) return Response.json({ ticks: [] })
      streams.push(new URL(url, 'http://localhost').pathname)
      return new Response('')
    })
    const { unmount } = renderHook(() => {
      useErrorStream()
      useRealtimeStream()
    }, { wrapper })
    await act(async () => { await vi.advanceTimersByTimeAsync(999) })
    expect(streams).toHaveLength(2)
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    expect(streams.slice(2)).toEqual(streams.slice(0, 2))
    await act(async () => { await vi.advanceTimersByTimeAsync(1999) })
    expect(streams).toHaveLength(4)
    unmount()
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000) })
    expect(streams).toHaveLength(4)
  })

  it('replaces fabricated traffic and seeded values with recovered live zeroes', async () => {
    mocks.cloudMode = true
    vi.useFakeTimers()
    const tick = (second: number, status: string, total_requests: number) => ({
      event: 'metrics_tick', timestamp: `2026-12-15T20:00:0${second}Z`, status, data: { total_requests },
    })
    vi.spyOn(api, 'adminJsonResult').mockResolvedValue({ ok: true, status: 200, data: { ticks: [tick(0, 'ok', 500)] } })
    mocks.fetch
      .mockResolvedValueOnce(Response.json({ ticks: [tick(1, 'rt_down', 200)] }))
      .mockResolvedValueOnce(Response.json({ ticks: [tick(0, 'ok', 0), tick(1, 'ok', 0), tick(1, 'rt_down', 300)] }))
    const { result } = renderHook(() => useRealtimeStream(), { wrapper })
    await act(async () => { await vi.advanceTimersByTimeAsync(1100) })
    expect(result.current.rtDown).toBe(true)
    await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
    expect(result.current.allTicks.map((t) => t.data.total_requests)).toEqual([0, 0])
    expect(result.current.rtDown).toBe(false)
  })

  it('does not present a disconnected Cloud error scan as a successful empty result', () => {
    mocks.cloudMode = true
    render(<OverviewTab tick={null} rtDown={false} series={() => []} rollingAvg={() => null}
      historicalHref="/dashboard" errorEvents={[]} errorsConnected={false}
      errorLatestLogAt="2026-12-15T20:00:00Z" timezone="UTC" />, { wrapper })
    expect(screen.queryByText(/No recent 4xx/)).not.toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent(/scan.*unavailable/i)
  })

  it('shows an explicit alert for an aborted WAF scan', async () => {
    mocks.cloudMode = true
    vi.spyOn(api, 'adminJson').mockRejectedValue(new DOMException('cancelled', 'AbortError'))
    render(<CorrelatorLeaderboard serviceId="svc-1" dimension="waf_sig" />, { wrapper })
    expect(await screen.findByRole('alert')).toHaveTextContent(/scan.*unavailable/i)
    expect(screen.queryByText('No data in window')).not.toBeInTheDocument()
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

    vi.spyOn(api, 'adminJsonResult').mockResolvedValue({
      ok: true,
      status: 200,
      data: {
        ticks: [
          {
            event: 'metrics_tick',
            event_schema_version: 2,
            timestamp: '2026-12-15T20:00:00+00:00',
            status: 'ok',
            data: { requests_per_second: 1, error_rate: 0, cache_hit_ratio: 1, bandwidth_mbps: 0.1, total_requests: 1 },
          },
        ],
      },
    })
    mocks.fetch.mockImplementation(async () => {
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
      await vi.advanceTimersByTimeAsync(0)
    })
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1100)
    })
    expect(result.current.allTicks.map((t) => t.data.total_requests)).toEqual([1, 2, 3])
  })
})
