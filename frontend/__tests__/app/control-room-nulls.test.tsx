import React from 'react'
import { render, screen, within } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'
import { describe, expect, it, vi } from 'vitest'
import { OverviewTab, MobileOverview } from '@/app/control-room/_sections/ControlRoomOverviewTab'
import { PerformanceTab, OriginTab } from '@/app/control-room/_sections/ControlRoomPerformanceOriginTabs'
import { SecurityTab, NetworkTab } from '@/app/control-room/_sections/ControlRoomSecurityNetworkTabs'
import { AdminHealthTab } from '@/app/control-room/_sections/ControlRoomAdminHealthTab'
import {
  useTickHistory,
  type MetricsData,
  type MetricsTick,
} from '@/app/control-room/_sections/useControlRoomStream'

const capturedTraces: Array<{ title?: string; y: unknown[] }> = []

let wafSignalsActive = false
vi.mock('@/hooks/useBootstrap', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useBootstrap')>()),
  useActiveLogFields: () => ({ ready: true, isFieldActive: (field: string) => field !== 'waf_sig' || wafSignalsActive }),
  useNgwafCapability: () => true,
}))

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: ({
    data,
    a11yTitle,
  }: {
    data: Array<{ y?: unknown[] }>
    a11yTitle?: string
  }) => {
    for (const trace of data) {
      if (Array.isArray(trace.y)) {
        capturedTraces.push({ title: a11yTitle, y: trace.y })
      }
    }
    return <div data-testid={`plotly-${a11yTitle ?? 'chart'}`} />
  },
}))

vi.mock('@/components/Map/NetworkMap', () => ({
  PopTrafficMap: () => <div data-testid="pop-traffic-map" />,
}))

function makeQueryClient() {
  return createTestQueryClient()
}

function makeTick(data: Partial<MetricsData>): MetricsTick {
  return {
    event: 'metrics_tick',
    event_schema_version: 1,
    timestamp: '2026-12-13T20:00:00Z',
    status: 'ok',
    data: data as MetricsData,
  }
}

function cardsByTitle(title: string): HTMLElement[] {
  return screen.getAllByText(title).map((heading) => {
    const card = heading.closest('[data-slot="card"]') ?? heading.parentElement?.parentElement?.parentElement
    if (!card) throw new Error(`Card not found for ${title}`)
    return card as HTMLElement
  })
}

function Harness({
  ticks,
  renderTabs,
}: {
  ticks: MetricsTick[]
  renderTabs: (props: {
    tick: MetricsTick | null
    rtDown: boolean
    historicalHref: string
    series: ReturnType<typeof useTickHistory>['series']
    rollingAvg: ReturnType<typeof useTickHistory>['rollingAvg']
  }) => React.ReactNode
}) {
  const { series, rollingAvg } = useTickHistory(ticks)
  const latest = ticks.length > 0 ? ticks[ticks.length - 1] : null
  return (
    <QueryClientProvider client={makeQueryClient()}>
      {renderTabs({
        tick: latest,
        rtDown: false,
        historicalHref: '/dashboard',
        series,
        rollingAvg,
      })}
    </QueryClientProvider>
  )
}

describe('Control room null/undefined metric handling', () => {
  it('omits only the logged WAF leaderboard when signal capture is off', () => {
    const security = () => <Harness ticks={[]} renderTabs={(common) => <SecurityTab {...common} />} />
    const view = render(security())
    expect(screen.queryByText('Top WAF Signals')).toBeNull()
    expect(screen.getByText('WAF Blocked')).toBeInTheDocument()
    wafSignalsActive = true
    view.rerender(security())
    expect(screen.getByText('Top WAF Signals')).toBeInTheDocument()
    wafSignalsActive = false
  })

  it('renders em-dashes and chart gaps for null/undefined metrics across all tabs', () => {
    capturedTraces.length = 0
    const partialTick = makeTick({
      requests_per_second: null as unknown as number,
      error_rate: null as unknown as number,
      cache_hit_ratio: null as unknown as number,
      bandwidth_mbps: null as unknown as number,
    })

    render(
      <Harness
        ticks={[partialTick]}
        renderTabs={(common) => (
          <>
            <OverviewTab
              {...common}
              errorEvents={[]}
              errorsConnected
              timezone="UTC"
            />
            <MobileOverview
              connected
              lastTickTime={new Date('2026-12-13T20:00:00Z')}
              timezone="UTC"
              tick={partialTick}
              rtDown={false}
            />
            <PerformanceTab {...common} />
            <OriginTab {...common} />
            <SecurityTab {...common} />
            <NetworkTab {...common} />
            <AdminHealthTab {...common} connected />
          </>
        )}
      />,
    )

    for (const title of [
      'Error Rate',
      'Cache Hit',
      'Bandwidth',
      'Bandwidth Offload',
      'Pass-through',
      'Collapse Usable',
      'Shield Hit Ratio',
      'Shield Fetch Bytes',
      'WAF Blocked',
      '4xx Responses',
      'Challenges Issued',
      'Pass Rate',
      'Bots Detected',
      'DDoS Detected',
      'Healthy PoPs',
      'HTTP/2',
      'TLS 1.3',
      'Execution Time',
      'RAM Used',
      'Backend Errors',
      'Restarts',
      'vcl_recv',
    ]) {
      for (const card of cardsByTitle(title)) {
        expect(within(card).getByText('—')).toBeInTheDocument()
        expect(card).not.toHaveClass('bg-red-50')
      }
    }

    expect(capturedTraces.length).toBeGreaterThan(0)
    for (const trace of capturedTraces) {
      expect(trace.y).toEqual(Array(60).fill(null))
    }
  })

  it('preserves measured zero ratios while skipping missing samples, padding and replayed outages', () => {
    capturedTraces.length = 0
    const down = { ...makeTick({ cache_hit_ratio: 1 }), status: 'rt_down' as const }
    render(
      <Harness
        ticks={[makeTick({ cache_hit_ratio: 0.5 }), down, makeTick({ cache_hit_ratio: 0 }), makeTick({})]}
        renderTabs={(common) => <PerformanceTab {...common} />}
      />,
    )
    const hits = capturedTraces.find((trace) => trace.title === 'Cache Hit Ratio')
    expect(hits?.y.slice(-5)).toEqual([null, 50, null, 0, null])
    expect(cardsByTitle('Cache Hit Ratio')[0]).toHaveTextContent('5s: 25.0%')
  })

  it('does not infer healthy PoPs, protocol mix or pass rate without inputs', () => {
    capturedTraces.length = 0
    render(
      <Harness
        ticks={[makeTick({ total_requests: 20, pop_count: 2, bot_challenges_issued: 0, bot_challenges_succeeded: 0 })]}
        renderTabs={(common) => <><SecurityTab {...common} /><NetworkTab {...common} /></>}
      />,
    )
    for (const title of ['Healthy PoPs', 'Pass Rate']) {
      expect(within(cardsByTitle(title)[0]).getByText('—')).toBeInTheDocument()
    }
    const protocols = capturedTraces.filter((trace) => trace.title === 'Protocol Distribution')
    expect(protocols.map(({ y }) => y.at(-1))).toEqual([null, null, null])
  })

  it('preserves genuine 0 values across all 4 tabs', () => {
    const zeroTick = makeTick({
      requests_per_second: 0,
      error_rate: 0,
      cache_hit_ratio: 0,
      bandwidth_mbps: 0,
      origin_requests_per_second: 0,
      origin_offload: 0,
      pass_requests: 0,
      origin_bandwidth_mbps: 0,
      shield_requests: 0,
      shield_hit_ratio: 0,
      shield_fetch_body_bytes: 0,
      waf_blocked: 0,
      status_breakdown: { status_4xx: 0, status_5xx: 0 },
      bot_challenges_issued: 1,
      bot_challenges_succeeded: 0,
      bot_challenges_failed: 0,
      bot_detected: 0,
      ddos_detect: 0,
      pop_count: 0,
      degraded_pops: [],
      h2_pct: 0,
      tls13_pct: 0,
      compute_exec_time_ms: 0,
      compute_ram_used: 0,
      compute_bereq_errors: 0,
      restarts: 0,
      vcl_recv_time_ms: 0,
    })

    render(
      <Harness
        ticks={[zeroTick]}
        renderTabs={(common) => (
          <>
            <OverviewTab
              {...common}
              errorEvents={[]}
              errorsConnected
              timezone="UTC"
            />
            <MobileOverview
              connected
              lastTickTime={new Date('2026-12-13T20:00:00Z')}
              timezone="UTC"
              tick={zeroTick}
              rtDown={false}
            />
            <PerformanceTab {...common} />
            <OriginTab {...common} />
            <SecurityTab {...common} />
            <NetworkTab {...common} />
            <AdminHealthTab {...common} connected />
          </>
        )}
      />,
    )

    for (const title of [
      'Error Rate',
      'Bandwidth Offload',
      'Pass-through',
      'Shield Hit Ratio',
      'Shield Fetch Bytes',
      'WAF Blocked',
      'Pass Rate',
      'Bots Detected',
      'DDoS Detected',
      'Healthy PoPs',
      'HTTP/2',
      'TLS 1.3',
      'Execution Time',
      'RAM Used',
      'Backend Errors',
      'Restarts',
      'vcl_recv',
    ]) {
      for (const card of cardsByTitle(title)) {
        expect(within(card).queryByText('—')).not.toBeInTheDocument()
        expect(card).toHaveTextContent('0')
      }
    }
  })

  it('renders em-dash when tick is null before first realtime update', () => {
    render(
      <Harness
        ticks={[]}
        renderTabs={(common) => (
          <>
            <OverviewTab
              {...common}
              errorEvents={[]}
              errorsConnected={false}
              timezone="UTC"
            />
            <SecurityTab {...common} />
            <AdminHealthTab {...common} connected={false} />
          </>
        )}
      />,
    )

    for (const title of ['Requests/s', 'Challenges Issued', 'Pass Rate', 'Execution Time', 'vcl_recv']) {
      for (const card of cardsByTitle(title)) {
        expect(within(card).getByText('—')).toBeInTheDocument()
      }
    }
  })

  it('renders 0 req and accurate rolling averages for Security 4xx/5xx Responses when status_breakdown omits zero keys', () => {
    const t0 = makeTick({
      requests_per_second: 5,
      total_requests: 5,
      status_breakdown: { status_4xx: 5 },
    })
    const t1 = makeTick({
      requests_per_second: 5,
      total_requests: 5,
      status_breakdown: { status_2xx: 5 },
    })
    render(
      <Harness
        ticks={[t0, t1, t1, t1, t1]}
        renderTabs={(common) => <SecurityTab {...common} />}
      />,
    )

    const [fourXxCard] = cardsByTitle('4xx Responses')
    expect(within(fourXxCard).queryByText('—')).not.toBeInTheDocument()
    expect(fourXxCard).toHaveTextContent('0')
    expect(fourXxCard).toHaveTextContent('5s: 1.0')

    const [fiveXxCard] = cardsByTitle('5xx Responses')
    expect(within(fiveXxCard).queryByText('—')).not.toBeInTheDocument()
    expect(fiveXxCard).toHaveTextContent('0')
    expect(fiveXxCard).toHaveTextContent('5s: 0.0')
  })
})
