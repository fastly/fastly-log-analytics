/**
 * @vitest-environment jsdom
 */
import * as React from 'react'
import { screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { renderWithQuery, createTestQueryClient, stubMatchMedia, stubResizeObserver } from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'
import { queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import {
  DEFAULT_CLOCK_INTERVAL_S,
  SystemHealthCard,
  TICK_BACKEND_CALL_CEILING,
  TICK_VCPU_BUDGET_MS,
  summarizeTickHealth,
} from '@/components/SystemHealthCard'

stubMatchMedia()
stubResizeObserver()

afterEach(() => {
  setCloudModeRuntime(false)
  server.resetHandlers()
  vi.restoreAllMocks()
})

describe('summarizeTickHealth', () => {
  it('returns waiting when there are no cron runs yet', () => {
    const summary = summarizeTickHealth([], Date.UTC(2026, 10, 18, 12, 0, 0))
    expect(summary.tick_health).toBe('waiting')
    expect(summary.last_tick_at).toBeNull()
  })

  it('returns healthy when latest run is fresh and within resource ceilings', () => {
    const now = Date.UTC(2026, 10, 18, 12, 0, 0)
    const summary = summarizeTickHealth(
      [{ started_at: new Date(now - 30_000).toISOString(), backend_calls: 4, vcpu_ms: 120 }],
      now,
    )
    expect(summary.tick_health).toBe('healthy')
  })

  it('returns degraded when latest run is stale or exceeds resource ceilings', () => {
    const now = Date.UTC(2026, 10, 18, 12, 0, 0)
    expect(
      summarizeTickHealth(
        [{ started_at: new Date(now - (DEFAULT_CLOCK_INTERVAL_S * 3 + 10) * 1000).toISOString(), backend_calls: 1, vcpu_ms: 10 }],
        now,
      ).tick_health,
    ).toBe('degraded')
    expect(
      summarizeTickHealth(
        [{ started_at: new Date(now - 10_000).toISOString(), backend_calls: TICK_BACKEND_CALL_CEILING + 1, vcpu_ms: 10 }],
        now,
      ).tick_health,
    ).toBe('degraded')
    expect(
      summarizeTickHealth(
        [{ started_at: new Date(now - 10_000).toISOString(), backend_calls: 1, vcpu_ms: TICK_VCPU_BUDGET_MS + 1 }],
        now,
      ).tick_health,
    ).toBe('degraded')
  })
})

describe('SystemHealthCard in Cloud mode', () => {
  const renderCloudHealthCard = () => {
    const qc = createTestQueryClient()
    qc.setQueryData(queryKeys.bootstrap(), { user: { role: 'admin' }, runtime_mode: 'cloud' })
    return renderWithQuery(<SystemHealthCard />, { queryClient: qc })
  }

  it('shows WAITING (never DEGRADED) when cron_runs is empty even if last_tick_at is stale from an earlier probe', async () => {
    setCloudModeRuntime(true)
    const staleProbeAt = new Date(Date.now() - 2 * 60 * 60 * 1000).toISOString()
    server.use(
      http.get('*/api/sync-status', () =>
        HttpResponse.json({
          configured: false,
          last_tick_at: staleProbeAt,
          clock_interval_s: 120,
          cron_runs: [],
        }),
      ),
    )

    renderCloudHealthCard()
    await waitFor(() => {
      expect(screen.getByText('WAITING')).toBeInTheDocument()
    })
    expect(screen.queryByText('DEGRADED')).not.toBeInTheDocument()
  })

  it('shows HEALTHY when cron_runs is empty and last_tick_at is fresh within 3x clock interval', async () => {
    setCloudModeRuntime(true)
    const freshProbeAt = new Date(Date.now() - 30 * 1000).toISOString()
    server.use(
      http.get('*/api/sync-status', () =>
        HttpResponse.json({
          configured: false,
          last_tick_at: freshProbeAt,
          clock_interval_s: 120,
          cron_runs: [],
        }),
      ),
    )

    renderCloudHealthCard()
    await waitFor(() => {
      expect(screen.getByText('HEALTHY')).toBeInTheDocument()
    })
    expect(screen.queryByText('DEGRADED')).not.toBeInTheDocument()
  })

  it('shows DEGRADED when cron_runs has a failing/stale run', async () => {
    setCloudModeRuntime(true)
    const staleRunAt = new Date(Date.now() - 60 * 60 * 1000).toISOString()
    server.use(
      http.get('*/api/sync-status', () =>
        HttpResponse.json({
          configured: true,
          last_tick_at: staleRunAt,
          clock_interval_s: 120,
          cron_runs: [{ started_at: staleRunAt, backend_calls: 4, vcpu_ms: 50, status: 'ok' }],
        }),
      ),
    )

    renderCloudHealthCard()
    await waitFor(() => {
      expect(screen.getByText('DEGRADED')).toBeInTheDocument()
    })
  })

  it('shows HEALTHY and real backend_requests_used when Compute returns 1s shield probe cadence with recent CronRun', async () => {
    setCloudModeRuntime(true)
    const now = Date.now()
    const runAt = new Date(now - 15 * 1000).toISOString()
    const lastTickAt = new Date(now - 90 * 1000).toISOString()
    const nextTickAt = new Date(now + 10 * 1000).toISOString()
    server.use(
      http.get('*/api/sync-status', () =>
        HttpResponse.json({
          configured: true,
          last_tick_at: lastTickAt,
          next_tick_at: nextTickAt,
          clock_interval_s: 1,
          cron_runs: [
            {
              started_at: runAt,
              duration_ms: 4000,
              backend_requests_used: 20,
              outcome: 'done',
            },
          ],
        }),
      ),
    )

    renderCloudHealthCard()
    await waitFor(() => {
      expect(screen.getByText('HEALTHY')).toBeInTheDocument()
    })
    expect(screen.queryByText('DEGRADED')).not.toBeInTheDocument()
    expect(screen.getByText(`20 / ${TICK_BACKEND_CALL_CEILING}`)).toBeInTheDocument()
  })

  it('surfaces Summary Bundles lag, stuck partials, and safe error code', async () => {
    setCloudModeRuntime(true)
    const now = Date.now()
    server.use(
      http.get('*/api/sync-status', () =>
        HttpResponse.json({
          configured: true,
          last_tick_at: new Date(now - 10_000).toISOString(),
          clock_interval_s: 60,
          cron_runs: [{ started_at: new Date(now - 10_000).toISOString(), backend_calls: 4, outcome: 'done' }],
          bundle_health: {
            status: 'error',
            behind_hours: 4,
            stuck_partials: 1,
            last_error_code: 'partial_unreadable_loop:shield_edges_max',
            failing_stages: ['summary_bundle', 'rum_compact'],
          },
        }),
      ),
    )

    renderCloudHealthCard()
    await waitFor(() => {
      expect(screen.getByTestId('summary-bundle-health')).toBeInTheDocument()
    })
    expect(screen.getByText('ERROR')).toBeInTheDocument()
    expect(screen.getByText(/4h behind/)).toBeInTheDocument()
    expect(screen.getByText(/1 stuck partial/)).toBeInTheDocument()
    expect(screen.getByText(/partial_unreadable_loop:shield_edges_max/)).toBeInTheDocument()
    expect(screen.getByText(/summary_bundle, rum_compact/)).toBeInTheDocument()
  })
})
