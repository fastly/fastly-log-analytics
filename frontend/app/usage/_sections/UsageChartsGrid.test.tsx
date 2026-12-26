import React from 'react'
import { render, screen, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { UsageChartsGrid } from './UsageChartsGrid'

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: () => <div data-testid="plotly-chart" />,
}))

const baseProps = {
  ops: undefined,
  loadingOps: false,
  fetchingOps: false,
  errorOps: null,
  bw: undefined,
  loadingBw: false,
  fetchingBw: false,
  errorBw: null,
  logActivity: undefined,
  loadingActivity: false,
  fetchingActivity: false,
  errorActivity: null,
  rumBreakdown: undefined,
  loadingRumBreakdown: false,
  fetchingRumBreakdown: false,
  errorRumBreakdown: null,
  isRumEnabled: false,
  isFetchingAny: false,
  isLoadingInitial: false,
  isDark: false,
  rateA: 0.0025,
  rateB: 0.0004,
  rateEgress: 0.12,
  coveredDays: 1,
  effectiveInterval: '1 hour' as const,
  setChartInterval: () => {},
}

function cardByTitle(title: string) {
  const el = screen.getByText(title).closest('[data-slot="card"]')
  if (!el) throw new Error(`Card not found for title: ${title}`)
  return within(el as HTMLElement)
}

describe('UsageChartsGrid status and reason banners', () => {
  it('renders inline status reasons when bandwidth and compute billing are unavailable', () => {
    render(
      <UsageChartsGrid
        {...baseProps}
        bw={{
          _is_cached: false,
          data: [],
          total_bytes: 0,
          total_requests: 0,
          total_log_bytes: 0,
          granularity: 'hour',
          complete: false,
          covered_from: null,
          covered_to: null,
          reason: 'platform_metrics_empty',
        } as never}
        showCompute
        compute={{
          source: 'unavailable',
          reason: 'platform_metrics_empty',
        }}
      />,
    )

    const bwCard = cardByTitle('CDN Bandwidth')
    expect(bwCard.getByRole('status')).toHaveTextContent(/platform_metrics_empty/)
    expect(bwCard.queryByText('No data for this filter')).not.toBeInTheDocument()

    const costCard = cardByTitle('Estimated Cost')
    expect(costCard.getByRole('status')).toHaveTextContent(/platform_metrics_empty/)

    const computeReqCard = cardByTitle('Compute Requests')
    expect(computeReqCard.getByRole('status')).toHaveTextContent(/platform_metrics_empty/)
    expect(computeReqCard.queryByText('No data for this filter')).not.toBeInTheDocument()

    const computeVcpuCard = cardByTitle('Compute vCPU')
    expect(computeVcpuCard.getByRole('status')).toHaveTextContent(/platform_metrics_empty/)
    expect(computeVcpuCard.queryByText('No data for this filter')).not.toBeInTheDocument()
  })

  it('renders inline status banner when log-activity overlay fields or reason are partial', () => {
    render(
      <UsageChartsGrid
        {...baseProps}
        logActivity={{
          _is_cached: false,
          data: [{ time: '2026-12-25T00:00:00.000Z', row_count: 100, bytes: 1024, api_requests: null, fastly_log_records: null }],
          total_rows: 100,
          total_bytes: 1024,
          total_api_requests: null,
          total_fastly_log_records: null,
          granularity: 'hour',
          reason: 'platform_metrics_empty',
        } as never}
      />,
    )

    const activityCard = cardByTitle('Log Activity (Processed)')
    expect(activityCard.getByRole('status')).toHaveTextContent(/platform_metrics_empty/)
  })

  it('names missing log-activity overlay series when no explicit reason is provided', () => {
    render(
      <UsageChartsGrid
        {...baseProps}
        logActivity={{
          _is_cached: false,
          data: [{ time: '2026-12-25T00:00:00.000Z', row_count: 100, bytes: 1024, api_requests: null, fastly_log_records: null }],
          total_rows: 100,
          total_bytes: 1024,
          total_api_requests: null,
          total_fastly_log_records: null,
          granularity: 'hour',
        }}
      />,
    )

    const activityCard = cardByTitle('Log Activity (Processed)')
    expect(activityCard.getByRole('status')).toHaveTextContent(/API requests/)
    expect(activityCard.getByRole('status')).toHaveTextContent(/Fastly log records/)
  })

  it('shows scorer_unavailable notice when compute is partial', () => {
    render(
      <UsageChartsGrid
        {...baseProps}
        showCompute
        compute={{
          source: 'fastly',
          requests: 10,
          vcpu_ms: 50,
          billed_ms: 200,
          app_requests: 10,
          worker_requests: 0,
          app_vcpu_ms: 50,
          worker_vcpu_ms: 0,
          covered_from: '2026-12-25T00:00:00.000Z',
          covered_to: '2026-12-25T01:00:00.000Z',
          scorer_unavailable: 'attached_scorer_discovery_unavailable',
          data: [
            {
              time: '2026-12-25T00:00:00.000Z',
              app_requests: 10,
              worker_requests: 0,
              app_vcpu_ms: 50,
              worker_vcpu_ms: 0,
              billed_ms: 200,
            },
          ],
        } as never}
      />,
    )

    const computeReqCard = cardByTitle('Compute Requests')
    expect(computeReqCard.getByRole('status')).toHaveTextContent(/attached_scorer_discovery_unavailable/)
  })
})
