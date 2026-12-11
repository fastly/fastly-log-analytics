/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Aggregates } from '@/app/origin/_sections/Aggregates'
import { LatencyHeatmap } from '@/app/origin/_sections/LatencyHeatmap'
import { AssetsOverviewGrid } from '@/app/assets-shield/_sections/AssetsSummaryAndHelp'
import { LargeUncompressedTable } from '@/app/assets-shield/_sections/AssetsTables'
import { SessionsTable } from '@/app/sessions/_sections/SessionsTable'
import { ProxyWatchdogStatCards } from '@/app/security/_sections/ProxyWatchdogParts'
import { RumVitalsTopSection } from '@/app/rum/_sections/RumVitalsSection'
import { asnColumns, metroColumns, type MetroRow } from '@/app/network/_sections/NetworkLeaderboardsSection'
import { RttBarList } from '@/app/network/_sections/NetworkLeaderboardsAndQuality'
import { SHIELDING_COLUMNS } from '@/app/network/_sections/shieldingColumns'
import { DataTableReadonly } from '@/components/DataTable'
import { createTestQueryClient, renderWithQuery } from '@/__tests__/helpers/page-smoke'

vi.mock('@/hooks/useBootstrap', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useBootstrap')>()
  return {
    ...actual,
    useActiveLogFields: () => ({ isFieldActive: () => true }),
  }
})

vi.mock('@/hooks/useSSE', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useSSE')>()
  return {
    ...actual,
    useDateFormat: () => ({
      full: (ts: string) => ts,
      relative: (ts: string) => ts,
      abbr: () => 'UTC',
    }),
  }
})

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: () => <div data-testid="plotly-mock" />,
}))

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

afterEach(cleanup)

describe('null/undefined vs 0 metric rendering', () => {
  it('1a. Origin Aggregates renders — for null/undefined and preserves 0', () => {
    const { rerender } = render(
      <Aggregates
        summary={{
          data: {
            has_data: true,
            origin_error_rate: null,
            total_misses: null,
            total_passes: null,
          },
          isLoading: false,
          isFetching: false,
          error: null,
        }}
      />,
    )
    expect(screen.queryByText('0.00%')).toBeNull()
    expect(screen.queryByText('0 misses · 0 passes')).toBeNull()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(2)

    rerender(
      <Aggregates
        summary={{
          data: {
            has_data: true,
            origin_error_rate: 0,
            total_misses: 0,
            total_passes: 0,
          },
          isLoading: false,
          isFetching: false,
          error: null,
        }}
      />,
    )
    expect(screen.getByText('0.00%')).toBeTruthy()
    expect(screen.getByText('0 misses · 0 passes')).toBeTruthy()
  })

  it('1b. Origin LatencyHeatmap ipHealth error_pct renders — for null and preserves 0%', () => {
    const qc = createTestQueryClient()
    const baseProps = {
      slowUrls: { data: { has_data: false, rows: [] }, isLoading: false, isFetching: false, error: null },
      popLatency: { data: { has_data: false, requires_group_c: false, rows: [] }, isLoading: false, isFetching: false, error: null },
      summary: { data: { has_data: false }, isLoading: false, isFetching: false, error: null },
      urlVisibility: {},
      setUrlVisibility: vi.fn(),
      onUrlVisChange: vi.fn(),
      popVisibility: {},
      setPopVisibility: vi.fn(),
      onPopVisChange: vi.fn(),
      ipVisibility: {},
      setIpVisibility: vi.fn(),
      onIpVisChange: vi.fn(),
    }

    const { rerender } = renderWithQuery(
      <LatencyHeatmap
        {...baseProps}
        ipHealth={{
          data: { has_data: true, rows: [{ oip: '1.2.3.4', requests: 10, p50_ms: 5, p95_ms: 10, error_pct: null }] },
          isLoading: false,
          isFetching: false,
          error: null,
        }}
      />,
      { queryClient: qc },
    )
    expect(screen.queryByText(/null%/)).toBeNull()
    expect(screen.queryByText('0%')).toBeNull()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(1)

    rerender(
      <LatencyHeatmap
        {...baseProps}
        ipHealth={{
          data: { has_data: true, rows: [{ oip: '1.2.3.4', requests: 10, p50_ms: 5, p95_ms: 10, error_pct: 0 }] },
          isLoading: false,
          isFetching: false,
          error: null,
        }}
      />,
    )
    expect(screen.getByText('0%')).toBeTruthy()
  })

  it('2a. AssetsOverviewGrid renders — for null/undefined and preserves 0 B / 0.0%', () => {
    const nullRow = {
      asset_type: 'Images',
      requests: 10,
      egress_bytes: null as unknown as number,
      cache_hit_ratio: null as unknown as number,
      compression_rate: null as unknown as number,
    }
    const { rerender } = render(
      <AssetsOverviewGrid
        breakdown={[nullRow]}
        isLoading={false}
        activeServiceId="svc-1"
        getTimeQueryString={() => ''}
        getFilterQueryString={() => ''}
        onSelectHelp={vi.fn()}
      />,
    )
    expect(screen.queryByText('0 B')).toBeNull()
    expect(screen.queryByText('0.0%')).toBeNull()
    expect(screen.getAllByText('—')).toHaveLength(3)

    rerender(
      <AssetsOverviewGrid
        breakdown={[{ asset_type: 'Images', requests: 10, egress_bytes: 0, cache_hit_ratio: 0, compression_rate: 0 }]}
        isLoading={false}
        activeServiceId="svc-1"
        getTimeQueryString={() => ''}
        getFilterQueryString={() => ''}
        onSelectHelp={vi.fn()}
      />,
    )
    expect(screen.getByText('0 B')).toBeTruthy()
    expect(screen.getAllByText('0.0%')).toHaveLength(2)
  })

  it('2b. LargeUncompressedTable renders — for null/undefined avg_bytes/total_bytes and preserves 0 B', async () => {
    const nullRow = {
      url: '/a.js',
      requests: 5,
      avg_bytes: null as unknown as number,
      total_bytes: null as unknown as number,
      status: 200,
    }
    const { rerender } = render(<LargeUncompressedTable rows={[nullRow]} isLoading={false} urlHrefPrefix="/dashboard?filter_url=" />)
    expect(await screen.findAllByText('—')).toHaveLength(2)
    expect(screen.queryByText('0 B')).toBeNull()

    rerender(
      <LargeUncompressedTable
        rows={[{ url: '/a.js', requests: 5, avg_bytes: 0, total_bytes: 0, status: 200 }]}
        isLoading={false}
        urlHrefPrefix="/dashboard?filter_url="
      />,
    )
    expect(await screen.findAllByText('0 B')).toHaveLength(2)
  })

  it('3. SessionsTable renders — for null edge_count/shield_count and preserves 0 / 0', () => {
    const baseData = {
      total: 1,
      has_edge: true,
      sessions: [
        {
          ip: '10.0.0.1',
          country: 'US',
          session_start: '2026-01-01T00:00:00Z',
          req_count: 10,
          flagged: false,
          edge_count: null,
          shield_count: null,
        },
      ],
    }
    const { rerender } = render(
      <SessionsTable
        data={baseData as never}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={false}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={vi.fn()}
        onRowClick={vi.fn()}
      />,
    )
    expect(screen.queryByText('0 / 0')).toBeNull()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(1)

    rerender(
      <SessionsTable
        data={{
          ...baseData,
          sessions: [{ ...baseData.sessions[0], edge_count: 0, shield_count: 0 }],
        } as never}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={false}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={vi.fn()}
        onRowClick={vi.fn()}
      />,
    )
    expect(screen.getByText('0 / 0')).toBeTruthy()
  })

  it('3b. SessionsTable renders — for null/undefined median_rtt_ms and preserves 0.0ms', () => {
    const baseData = {
      total: 1,
      has_rtt: true,
      sessions: [
        {
          ip: '10.0.0.1',
          country: 'US',
          session_start: '2026-01-01T00:00:00Z',
          req_count: 10,
          flagged: false,
          median_rtt_ms: null,
        },
      ],
    }
    const { rerender } = render(
      <SessionsTable
        data={baseData as never}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={false}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={vi.fn()}
        onRowClick={vi.fn()}
      />,
    )
    expect(screen.queryByText('0.0ms')).toBeNull()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(1)

    rerender(
      <SessionsTable
        data={{
          ...baseData,
          sessions: [{ ...baseData.sessions[0], median_rtt_ms: 0 }],
        } as never}
        activeServiceId="svc-1"
        isLoadingInitial={false}
        isFetching={false}
        labelBySid={new Map()}
        idBySid={new Map()}
        onFlagged={vi.fn()}
        onRowClick={vi.fn()}
      />,
    )
    expect(screen.getByText('0.0ms')).toBeTruthy()
  })

  it('4. ProxyWatchdogStatCards renders — for null/undefined and preserves 0', () => {
    const { rerender } = render(
      <ProxyWatchdogStatCards
        isLoading={false}
        activeProxiesCount={null}
        tunnelRequestsCount={undefined}
        distanceMismatchesCount={null}
        tunnelDashboardUrl="/dashboard"
      />,
    )
    expect(screen.queryByText('0')).toBeNull()
    expect(screen.getAllByText('—')).toHaveLength(3)

    rerender(
      <ProxyWatchdogStatCards
        isLoading={false}
        activeProxiesCount={0}
        tunnelRequestsCount={0}
        distanceMismatchesCount={0}
        tunnelDashboardUrl="/dashboard"
      />,
    )
    expect(screen.getAllByText('0')).toHaveLength(3)
  })

  it('5. RumVitalsTopSection renders — for null/undefined KPI counts and preserves 0', () => {
    const baseAnalytics = {
      beacon_count: null,
      pageview_count: null,
      interaction_count: null,
      error_count: null,
      vitals: {
        lcp: { p75: null, distribution: null },
        cls: { p75: null, distribution: null },
        inp: { p75: null, distribution: null },
        fcp: { p75: null, distribution: null },
        ttfb: { p75: null, distribution: null },
      },
      trends: { timestamps: [], lcp: [], cls: [], error_rate: [] },
    }
    const { rerender } = render(
      <RumVitalsTopSection analytics={baseAnalytics as never} startTime={null} endTime={null} timezone="UTC" />,
    )
    expect(screen.queryByText('0')).toBeNull()

    rerender(
      <RumVitalsTopSection
        analytics={{
          ...baseAnalytics,
          beacon_count: 0,
          pageview_count: 0,
          interaction_count: 0,
          error_count: 0,
        } as never}
        startTime={null}
        endTime={null}
        timezone="UTC"
      />,
    )
    expect(screen.getAllByText('0')).toHaveLength(4)
  })

  it('6. Network tables render — for null/undefined requests and preserve 0', () => {
    const qc = createTestQueryClient()
    const asnNull = { asn: 64500, label: 'AS64500', total_reqs: null as unknown as number, trend: 'stable' as const, c_speed_mix: {} }
    const metroNull: MetroRow = { city: 'Denver', region: 'CO', raw_city: 'Denver', total_reqs: null as unknown as number }
    const shieldNull = { edge_pop: 'DEN', shield_pop: 'IAD', requests: null as unknown as number }

    const { rerender } = renderWithQuery(
      <div>
        <DataTableReadonly columns={asnColumns()} data={[asnNull]} hideToolbar showPagination={false} tableCaption="asn" />
        <DataTableReadonly columns={metroColumns()} data={[metroNull]} hideToolbar showPagination={false} tableCaption="metro" />
        <RttBarList rows={[{ value: 'US', label: 'US', rtt_ms: 12.3, reqs: null as unknown as number }]} />
        <DataTableReadonly columns={SHIELDING_COLUMNS} data={[shieldNull]} hideToolbar showPagination={false} tableCaption="shield" />
      </div>,
      { queryClient: qc },
    )
    expect(screen.queryByText('0')).toBeNull()

    rerender(
      <div>
        <DataTableReadonly columns={asnColumns()} data={[{ ...asnNull, total_reqs: 0 }]} hideToolbar showPagination={false} tableCaption="asn" />
        <DataTableReadonly columns={metroColumns()} data={[{ ...metroNull, total_reqs: 0 } as MetroRow]} hideToolbar showPagination={false} tableCaption="metro" />
        <RttBarList rows={[{ value: 'US', label: 'US', rtt_ms: 12.3, reqs: 0 }]} />
        <DataTableReadonly columns={SHIELDING_COLUMNS} data={[{ ...shieldNull, requests: 0 }]} hideToolbar showPagination={false} tableCaption="shield" />
      </div>,
    )
    expect(screen.getAllByText('0')).toHaveLength(4)
  })
})
