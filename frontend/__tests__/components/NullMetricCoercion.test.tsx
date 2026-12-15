/**
 * @vitest-environment jsdom
 */
import React from 'react'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Aggregates } from '@/app/origin/_sections/Aggregates'
import { LatencyHeatmap } from '@/app/origin/_sections/LatencyHeatmap'
import { AssetsOverviewGrid } from '@/app/assets-shield/_sections/AssetsSummaryAndHelp'
import { LargeUncompressedTable, LowTtlTable } from '@/app/assets-shield/_sections/AssetsTables'
import { SessionsTable } from '@/app/sessions/_sections/SessionsTable'
import {
  ProxyWatchdogStatCards,
  TrafficQualityAndIspCards,
  useWatchdogColumns,
} from '@/app/security/_sections/ProxyWatchdogParts'
import { RumVitalsTopSection } from '@/app/rum/_sections/RumVitalsSection'
import { UsageStatCards } from '@/app/usage/_sections/UsageStatCards'
import { UsageChartsGrid } from '@/app/usage/_sections/UsageChartsGrid'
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

const plotlyMock = vi.fn<(props: { data: unknown[]; layout?: unknown }) => void>()

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: (props: { data: unknown[]; layout?: unknown }) => {
    plotlyMock(props)
    return <div data-testid="plotly-mock" />
  },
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

  it('7. LowTtlTable renders — for null/undefined avg_ttl and preserves 0.0s', async () => {
    const nullRow = {
      url: '/b.css',
      asset_type: 'CSS',
      requests: 3,
      avg_ttl: null as unknown as number,
      cache_status: 'MISS',
      hit_ratio_pct: 0,
    }
    const { rerender } = render(
      <LowTtlTable rows={[nullRow]} isLoading={false} urlHrefPrefix="/dashboard?filter_url=" />,
    )
    expect(await screen.findByText('—')).toBeTruthy()
    expect(screen.queryByText('0s')).toBeNull()
    expect(screen.queryByText('0.0s')).toBeNull()

    rerender(
      <LowTtlTable
        rows={[{ ...nullRow, avg_ttl: 0 }]}
        isLoading={false}
        urlHrefPrefix="/dashboard?filter_url="
      />,
    )
    expect(await screen.findByText('0.0s')).toBeTruthy()
  })

  it('8. LatencyHeatmap Origin Payload Size omits ratio bar when ottfb/ottlb is null and preserves 0%', () => {
    const qc = createTestQueryClient()
    const baseProps = {
      slowUrls: { data: { has_data: false, rows: [] }, isLoading: false, isFetching: false, error: null },
      popLatency: { data: { has_data: false, requires_group_c: false, rows: [] }, isLoading: false, isFetching: false, error: null },
      ipHealth: { data: { has_data: false, rows: [] }, isLoading: false, isFetching: false, error: null },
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

    const { container, rerender } = renderWithQuery(
      <LatencyHeatmap
        {...baseProps}
        summary={{ data: { has_data: true, obytes_p50: 1024, ottfb_p50_ms: 50, ottlb_p50_ms: null }, isLoading: false, isFetching: false, error: null }}
      />,
      { queryClient: qc },
    )
    expect(container.querySelector('.bg-primary.h-full')).toBeNull()

    rerender(
      <LatencyHeatmap
        {...baseProps}
        summary={{ data: { has_data: true, obytes_p50: 1024, ottfb_p50_ms: 0, ottlb_p50_ms: 100 }, isLoading: false, isFetching: false, error: null }}
      />,
    )
    const bar = container.querySelector('.bg-primary.h-full') as HTMLElement | null
    expect(bar).not.toBeNull()
    expect(bar?.style.width).toBe('0%')
  })

  it('9a. ProxyWatchdogParts TrafficQualityAndIspCards renders — for null/undefined and preserves 0', () => {
    const { rerender } = render(
      <TrafficQualityAndIspCards
        isLoading={false}
        trafficQuality={[{ label: 'Direct Connection', value: null as unknown as number }]}
        suspiciousIsps={[{ isp: 'ExampleISP', asn: 64500, count: null as unknown as number }]}
        getIspDashboardUrl={(asn) => `/dashboard?asn=${asn}`}
        onOpenHelp={vi.fn()}
      />,
    )
    expect(screen.queryByText('0%')).toBeNull()
    expect(screen.queryByText('0 reqs')).toBeNull()
    expect(screen.getAllByText('—')).toHaveLength(2)

    rerender(
      <TrafficQualityAndIspCards
        isLoading={false}
        trafficQuality={[{ label: 'Direct Connection', value: 0 }]}
        suspiciousIsps={[{ isp: 'ExampleISP', asn: 64500, count: 0 }]}
        getIspDashboardUrl={(asn) => `/dashboard?asn=${asn}`}
        onOpenHelp={vi.fn()}
      />,
    )
    expect(screen.getByText('0%')).toBeTruthy()
    expect(screen.getByText('0 reqs')).toBeTruthy()
  })

  it('9b. ProxyWatchdogParts useWatchdogColumns passes null for missing geo/RTT fields and preserves 0', () => {
    const onSelectMapItem = vi.fn()
    function Harness({ row }: { row: Record<string, unknown> }) {
      const cols = useWatchdogColumns({
        onSelectMapItem,
      })
      return <DataTableReadonly columns={cols} data={[row as never]} hideToolbar showPagination={false} tableCaption="wd" />
    }

    const { rerender } = render(
      <Harness
        row={{
          ip: '1.2.3.4',
          requests: 10,
          proxy_confidence: 'High',
          impossible_distance: true,
          client_lat: null,
          client_lon: null,
          pop_lat: null,
          pop_lon: null,
          tcp_rtt_ms: null,
          distance_km: null,
          rtt_min_ms: null,
        }}
      />,
    )
    fireEvent.click(screen.getByText('Impossible'))
    expect(onSelectMapItem).toHaveBeenLastCalledWith(
      expect.objectContaining({
        client_lat: null,
        client_lon: null,
        pop_lat: null,
        pop_lon: null,
        tcp_rtt: null,
        distance_km: null,
        max_km: null,
      }),
    )

    rerender(
      <Harness
        row={{
          ip: '1.2.3.4',
          requests: 10,
          proxy_confidence: 'High',
          impossible_distance: true,
          client_lat: 0,
          client_lon: 0,
          pop_lat: 0,
          pop_lon: 0,
          tcp_rtt_ms: 0,
          distance_km: 0,
          rtt_min_ms: 0,
        }}
      />,
    )
    fireEvent.click(screen.getByText('Impossible'))
    expect(onSelectMapItem).toHaveBeenLastCalledWith(
      expect.objectContaining({
        client_lat: 0,
        client_lon: 0,
        pop_lat: 0,
        pop_lon: 0,
        tcp_rtt: 0,
        distance_km: 0,
        max_km: 150,
      }),
    )
  })

  it('10a. UsageStatCards renders — for null/undefined metrics and preserves 0', () => {
    const baseProps = {
      storage: undefined,
      loadingStorage: false,
      errorStorage: null,
      loadingOps: false,
      errorOps: null,
      loadingBw: false,
      errorBw: null,
      isFetchingAny: false,
      isLoadingInitial: false,
      totalClassA: null,
      totalClassB: null,
      totalBwGB: null,
      rateA: 0.0025,
      rateB: 0.0004,
      rateBPer10k: 0.004,
      rateEgress: 0.12,
      rateStorage: 0.02,
      activeServiceId: null,
      onNavigateToAdmin: vi.fn(),
    }

    const { rerender } = render(<UsageStatCards {...baseProps} />)
    expect(screen.queryByText('$0.00')).toBeNull()
    expect(screen.queryByText('0')).toBeNull()
    expect(screen.getAllByText('—').length).toBeGreaterThanOrEqual(4)

    rerender(
      <UsageStatCards
        {...baseProps}
        localStorageGbHours={0}
        totalClassA={0}
        totalClassB={0}
        totalBwGB={0}
      />,
    )
    expect(screen.getByText('0.00 GB-hrs')).toBeTruthy()
    expect(screen.getAllByText('0')).toHaveLength(2)
    expect(screen.getAllByText('$0.00').length).toBeGreaterThanOrEqual(1)
  })

  it('10b. UsageChartsGrid preserves null series points instead of coercing to 0', () => {
    plotlyMock.mockClear()
    render(
      <UsageChartsGrid
        ops={{
          data: [
            { date: '2026-01-01', class_a: 10, class_b: 20, kv_class_a: 5, kv_class_b: null },
            { date: '2026-01-02', class_a: 12, class_b: 22, kv_class_a: null, kv_class_b: 3 },
          ],
        } as never}
        loadingOps={false}
        fetchingOps={false}
        errorOps={null}
        bw={{
          data: [
            { time: '2026-01-01', bandwidth_bytes: null },
            { time: '2026-01-02', bandwidth_bytes: 2000 },
          ],
        } as never}
        loadingBw={false}
        fetchingBw={false}
        errorBw={null}
        logActivity={{ data: [] } as never}
        loadingActivity={false}
        fetchingActivity={false}
        errorActivity={null}
        rumBreakdown={undefined}
        loadingRumBreakdown={false}
        fetchingRumBreakdown={false}
        errorRumBreakdown={null}
        isRumEnabled={false}
        isFetchingAny={false}
        isLoadingInitial={false}
        isDark={false}
        rateA={0.0025}
        rateB={0.0004}
        rateEgress={0.12}
        effectiveInterval="1 day"
        setChartInterval={vi.fn()}
        showCompute
        compute={{
          source: 'fastly',
          scope: 'all',
          requests: 10,
          vcpu_ms: 100,
          billed_ms: 100,
          data: [
            { time: '2026-01-01', app_requests: 1, worker_requests: 2, app_vcpu_ms: 10, worker_vcpu_ms: 20, scorer_requests: 5, scorer_vcpu_ms: 50 },
            { time: '2026-01-02', app_requests: 1, worker_requests: 2, app_vcpu_ms: 10, worker_vcpu_ms: 20, scorer_requests: null, scorer_vcpu_ms: null },
          ],
        } as never}
      />,
    )

    const allTraces = plotlyMock.mock.calls.flatMap((c) => c[0].data as Array<{ name?: string; y?: unknown[] }>)
    const kvA = allTraces.find((t) => t.name === 'KV Class A')
    expect(kvA?.y).toEqual([5, null])
    const bwTrace = allTraces.find((t) => t.name?.startsWith('Bandwidth'))
    expect(bwTrace?.y).toEqual([null, 2])
    const scorerReqs = allTraces.filter((t) => t.name === 'Session scorer')
    expect(scorerReqs[0]?.y).toEqual([5, null])
    expect(scorerReqs[1]?.y).toEqual([0.05, null])
  })
})
