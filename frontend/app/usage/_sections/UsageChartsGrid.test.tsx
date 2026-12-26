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

  it('prefers availability envelope over legacy fields across cards and surfaces RUM notices', () => {
    render(
      <UsageChartsGrid
        {...baseProps}
        ops={{
          _is_cached: false,
          source: 'local',
          data: [],
          total_class_a: 0,
          total_class_b: 0,
          granularity: 'hour',
          note: '',
          fos_fields_found: [],
          complete: true,
          availability: {
            status: 'unavailable',
            complete: false,
            reason: 'fos_ledger_down',
            provenance: [],
          },
        }}
        bw={{
          _is_cached: false,
          data: [{ time: '2026-12-25T00:00:00.000Z', bandwidth_bytes: 100, requests: 1 }],
          total_bytes: 100,
          total_requests: 1,
          total_log_bytes: 0,
          granularity: 'hour',
          complete: false,
          reason: 'legacy_bw_reason',
          availability: {
            status: 'ok',
            complete: true,
            reason: null,
            provenance: ['fastly:platform-metrics'],
          },
        }}
        logActivity={{
          _is_cached: false,
          data: [],
          total_rows: 0,
          total_bytes: 0,
          total_api_requests: null,
          total_fastly_log_records: null,
          granularity: 'hour',
          complete: true,
          availability: {
            status: 'unavailable',
            complete: false,
            reason: 'activity_unavailable',
            provenance: [],
          },
        }}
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
          availability: {
            status: 'partial',
            complete: false,
            reason: 'platform_metrics_partial',
            provenance: ['fastly:platform-metrics'],
          },
        } as never}
        isRumEnabled
        rumBreakdown={{
          _is_cached: false,
          data: [],
          total_beacons: 0,
          total_estimated_class_a: 0,
          total_estimated_cost_usd: 0,
          class_a_rate_per_1k: 0.0025,
          average_beacons_per_day: 0,
          note: '',
          availability: {
            status: 'unavailable',
            complete: false,
            reason: 'rum_metadata_unavailable',
            provenance: [],
          },
        }}
      />,
    )

    expect(cardByTitle('FOS Operations').getByRole('status')).toHaveTextContent(/fos_ledger_down/)
    expect(cardByTitle('CDN Bandwidth').queryByRole('status')).not.toBeInTheDocument()
    expect(cardByTitle('Log Activity (Processed)').getByRole('status')).toHaveTextContent(/activity_unavailable/)
    expect(cardByTitle('Compute Requests').getByRole('status')).toHaveTextContent(/platform_metrics_partial/)
    expect(cardByTitle('Real User Monitoring (RUM) Operations').getByRole('status')).toHaveTextContent(
      /rum_metadata_unavailable/,
    )
  })
})
