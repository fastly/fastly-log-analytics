/**
 * @vitest-environment jsdom
 */
import { createTestQueryClient, renderWithQuery, stubIntersectionObserver } from '@/__tests__/helpers/page-smoke'
import { act, cleanup, fireEvent, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { server } from '@/__tests__/helpers/msw/handlers'
import { getApiBase, queryKeys } from '@/lib/api'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { NetworkClient } from '@/app/network/_sections/NetworkClient'
import { ShieldingSection } from '@/app/network/_sections/TransportAndShielding'
import { PopHealthHeatmap } from '@/components/network/PopHealthHeatmap'
import { useServiceStore, useTimezoneStore } from '@/stores/filterStore'

import { expect as _exp } from 'vitest'
const layout = vi.hoisted(() => ({
  filterPayload: {} as Record<string, unknown>,
  startTime: '2027-01-15T08:00:00Z',
  endTime: '2027-01-15T10:00:00Z',
}))

vi.mock('@/components/ReportLayout', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/components/ReportLayout')>()
  const ReportLayout = (props: { children: (ctx: Record<string, unknown>) => React.ReactNode }) => (
    <div>{props.children({
      activeServiceId: 'svc-1', startTime: layout.startTime, endTime: layout.endTime,
      filterPayload: layout.filterPayload,
    })}</div>
  )
  return { ...actual, default: ReportLayout, ReportLayout }
})

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('@/lib/cloud-engine/adapter', () => ({ handleCloudAnalyticalRequest: async () => null }))

vi.mock('@/components/Map/NetworkMap', () => ({
  NetworkMap: ({ data, error, isLoading, onAsnChange }: {
    data?: { cities?: unknown[] }; error?: unknown; isLoading: boolean; onAsnChange: (asn: string) => void
  }) => (
    <>
      <div data-testid="map">{data ? `${data.cities?.length ?? 0} cities` : isLoading ? 'Loading' : error ? 'Failed' : 'Empty'}</div>
      <button onClick={() => onAsnChange('64500')}>Select AS64500</button>
      <button onClick={() => onAsnChange('64501')}>Select AS64501</button>
    </>
  ),
}))

vi.mock('@/components/Map/ShieldingMap', () => ({
  ShieldingMap: () => <div data-testid="shielding-map" />,
}))

vi.mock('@/components/PlotlyChart', () => ({
  PlotlyChart: ({ data }: { data: Array<{ hovertemplate?: string }> }) => (
    <div data-testid="plot">{data.map((trace) => trace.hovertemplate).join('|')}</div>
  ),
}))

const ROLLUP_SECTIONS = ['summary', 'leaderboard', 'metro_leaderboard', 'heatmap', 'buckets']
const MAP_SECTIONS = ['cities', 'map_buckets']
const BUCKET = '2027-01-15T08:00:00.000Z'

const rollup = (lowerBound: string[]) => ({
  data_from: '2027-01-15T08:00:00.000Z',
  data_through: '2027-01-15T09:45:00.000Z',
  approximate: ['health_score', 'global_health_score', 'health_score_now', 'worst_asn', 'worst_country'],
  lower_bound: lowerBound,
})

function coreResponse(meta?: ReturnType<typeof rollup>) {
  return {
    available: true, has_data: true, has_metro: true,
    summary: {
      total_requests: 1234, global_health_score: 87, avg_rtt_ms: 21.5,
      worst_asn: { label: 'AS64500', score: 40 }, worst_country: { label: 'BR', score: 55 },
    },
    leaderboard: [{ asn: 64500, label: 'AS64500', total_reqs: 1234, health_score_now: 40 }],
    metro_leaderboard: [{ city: 'Lisbon', country: 'PT', raw_city: 'Lisbon', total_reqs: 77, health_score: 60 }],
    heatmap: [{ asn: 64500, label: 'AS64500', total_reqs: 1234, buckets: [{ bucket: BUCKET, health_score: 40 }] }],
    buckets: [BUCKET], cities: [], map_buckets: [], by_country: [], by_asn: [], timeseries: [],
    ...meta ? { rollup: meta } : {},
  }
}

function recordNetworkBundle(core: Omit<ReturnType<typeof coreResponse>, 'summary'> & {
  summary: Record<string, unknown>
}, extra: Record<string, unknown> = {}) {
  const healthSections: string[][] = []
  const qualityCalls: unknown[] = []
  const bundleSections: string[][] = []
  const withCities = extra.includeCities !== false
    ? { ...core, cities: core.cities?.length ? core.cities : [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }] }
    : { ...core, cities: undefined, map_buckets: undefined }
  server.use(
    http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
      const body = await request.json() as { sections: string[] }
      bundleSections.push(body.sections)
      return HttpResponse.json({
        available: true,
        health: withCities,
        pop_health: extra.pop_health ?? [],
        quality: extra.quality === undefined ? { available: true, has_data: true } : extra.quality,
        transport: extra.transport ?? { has_transport_data: false, protocol_distribution: [] },
      })
    }),
    http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
      const body = await request.json() as { sections: string[] }
      healthSections.push(body.sections)
      return HttpResponse.json(body.sections.includes('cities')
        ? { ...coreResponse(), cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }] }
        : core)
    }),
    http.post(`${getApiBase()}/api/network-quality`, async ({ request }) => {
      qualityCalls.push(await request.json())
      return HttpResponse.json({ available: true, has_data: true })
    }),
  )
  return { healthSections, qualityCalls, bundleSections }
}

beforeEach(() => {
  useServiceStore.setState({ activeServiceId: 'svc-1' })
  useTimezoneStore.setState({ timezone: 'UTC' })
  layout.filterPayload = {}
  layout.startTime = '2027-01-15T08:00:00Z'
  layout.endTime = '2027-01-15T10:00:00Z'
})

afterEach(() => {
  useServiceStore.setState({ activeServiceId: null })
  setCloudModeRuntime(false)
  vi.unstubAllGlobals()
  cleanup()
})

describe('NetworkClient on Cloud', () => {
  it('does not show global cities or the last ASN while a selected ASN is loading or fails', async () => {
    setCloudModeRuntime(false)
    recordNetworkBundle(coreResponse())
    server.use(http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
      const body = await request.json() as { map_asn: string }
      return body.map_asn === '64500'
        ? HttpResponse.json({ ...coreResponse(), cities: [{ name: 'Lisbon' }, { name: 'Porto' }] })
        : HttpResponse.json({ detail: 'Map unavailable' }, { status: 503 })
    }))
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    await screen.findByText('1 cities')
    fireEvent.click(screen.getByText('Select AS64500'))
    expect(screen.getByTestId('map')).toHaveTextContent('Loading')
    await screen.findByText('2 cities')
    fireEvent.click(screen.getByText('Select AS64501'))
    expect(screen.getByTestId('map')).toHaveTextContent('Loading')
    await waitFor(() => expect(screen.getByTestId('map')).toHaveTextContent('Failed'))
  })

  it.each([true, false])('does not present an empty response as zero network health (Cloud: %s)', async (cloud) => {
    setCloudModeRuntime(cloud)
    recordNetworkBundle({
      ...coreResponse(), has_data: false,
      summary: { ...coreResponse().summary, global_health_score: 0, avg_rtt_ms: 0 },
    })
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    await screen.findAllByText('AS64500')
    expect(await screen.findByText('--/100')).toBeInTheDocument()
    expect(screen.queryByText('0/100')).not.toBeInTheDocument()
    expect(screen.queryByText('0ms')).not.toBeInTheDocument()
  })

  it.each([true, false])('leaves unmeasured ASN health blank without hiding regional data (Cloud: %s)', async (cloud) => {
    setCloudModeRuntime(cloud)
    const response = {
      ...coreResponse(),
      leaderboard: [], heatmap: [],
      summary: { ...coreResponse().summary, global_health_score: null, avg_rtt_ms: 0, worst_asn: null },
      missing_tcp_fields: ['client_rtt_us', 'client_tcpi_rtt'],
    }
    recordNetworkBundle(response)
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    expect(await screen.findByText('Score: 55')).toBeInTheDocument()
    expect(await screen.findByText('--/100')).toBeInTheDocument()
    expect(screen.queryByText('0/100')).not.toBeInTheDocument()
    expect(screen.getByText('0ms')).toBeInTheDocument()
  })

  it.each([true, false])('preserves actual zero network measurements when RTT data is available (Cloud: %s)', async (cloud) => {
    setCloudModeRuntime(cloud)
    const response = {
      ...coreResponse(),
      summary: { ...coreResponse().summary, global_health_score: 0, avg_rtt_ms: 0 },
      missing_tcp_fields: ['client_rtt_us', 'client_tcpi_rtt'],
    }
    recordNetworkBundle(response)
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    expect(await screen.findByText('0/100')).toBeInTheDocument()
    expect(screen.getByText('0ms')).toBeInTheDocument()
  })

  it('preserves historical RTT measurements when current Cloud settings disable capture', async () => {
    setCloudModeRuntime(true)
    const response = { ...coreResponse(), missing_tcp_fields: ['client_rtt_us', 'client_tcpi_rtt'] }
    recordNetworkBundle(response)
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    expect(await screen.findByText('87/100')).toBeInTheDocument()
    expect(screen.getByText('21.5ms')).toBeInTheDocument()
  })

  it('asks summaries for unified unfiltered core + map + quality + pop_health + transport in one /api/network/bundle and labels what summaries answer', async () => {
    setCloudModeRuntime(true)
    const { healthSections, qualityCalls, bundleSections } = recordNetworkBundle(
      coreResponse(rollup(['leaderboard', 'metro_leaderboard'])),
    )
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText(/Data through 09:45/)).toBeInTheDocument()
    // Summaries reach the newest raw window, so the note claims no unsummarized backlog.
    expect(screen.queryByText(/not summarized yet/)).not.toBeInTheDocument()
    expect(bundleSections).toEqual([[...ROLLUP_SECTIONS, 'cities', 'map_buckets', 'pop_health', 'quality', 'transport']])
    expect(healthSections).not.toContainEqual(MAP_SECTIONS)
    expect(healthSections).not.toContainEqual(ROLLUP_SECTIONS)
    expect(qualityCalls).toEqual([])
    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(screen.getByText('≈87/100')).toBeInTheDocument()
    expect(screen.getByText('Score: ≈40')).toBeInTheDocument()
    expect(await screen.findByText('≥1,234')).toBeInTheDocument()
    expect(screen.getByText('≥77')).toBeInTheDocument()
    expect(screen.getByText('Avg RTT').closest('div')?.parentElement?.textContent).not.toContain('≈')
    await waitFor(() => expect(screen.getAllByTestId('plot').some((plot) => plot.textContent?.includes('Score: ≈%{z}'))).toBe(true))
  })

  it('falls back to standalone map and quality queries when an unfiltered /api/network/bundle omits cities or quality', async () => {
    setCloudModeRuntime(true)
    const { healthSections, qualityCalls, bundleSections } = recordNetworkBundle(
      coreResponse(rollup([])),
      { includeCities: false, quality: null },
    )
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(bundleSections).toEqual([[...ROLLUP_SECTIONS, 'cities', 'map_buckets', 'pop_health', 'quality', 'transport']])
    await waitFor(() => expect(healthSections).toContainEqual(MAP_SECTIONS))
    await waitFor(() => expect(qualityCalls).toHaveLength(1))
  })

  it('reads raw-only shielding only once its panel nears the viewport', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    const { healthSections, bundleSections } = recordNetworkBundle(coreResponse(rollup([])))
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(bundleSections).toEqual([[...ROLLUP_SECTIONS, 'cities', 'map_buckets', 'pop_health', 'quality', 'transport']])
    expect(healthSections).toEqual([])
    act(() => observer.fire(true))
    await waitFor(() => expect(healthSections).toContainEqual(['shielding_analysis']))
  })

  it('consolidates filtered Cloud reads into one /api/network/bundle request including pop_health and defers shielding until visible', async () => {
    setCloudModeRuntime(true)
    const observer = stubIntersectionObserver()
    layout.filterPayload = { pop: { mode: 'include', values: ['LIS'] } }
    const healthCalls: string[][] = []
    const qualityCalls: unknown[] = []
    const bundleCalls: string[][] = []
    server.use(
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        healthCalls.push(body.sections)
        return HttpResponse.json({
          ...coreResponse(),
          shielding_analysis: { has_data: false, rows: [] },
        })
      }),
      http.post(`${getApiBase()}/api/network-quality`, async ({ request }) => {
        qualityCalls.push(await request.json())
        return HttpResponse.json({ available: true, has_data: true })
      }),
      http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        bundleCalls.push(body.sections)
        return HttpResponse.json({
          available: true,
          health: {
            ...coreResponse(),
            cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }],
          },
          pop_health: [{
            pop: 'LIS', requests: 1234, errors: 0, error_rate: 0, bandwidth_bytes: 1024,
            cache_hit_rate: 50, p50_rtt_us: 10_000, p95_ttfb_ms: 80,
          }],
          quality: { available: true, has_data: true, summary: { total_requests: 1234 } },
          transport: { has_transport_data: true, tcp_rtt_p50_ms: 18.4, tcp_rtt_p95_ms: 42.1, protocol_distribution: [] },
        })
      }),
    )
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('87/100')).toBeInTheDocument()
    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(await screen.findByText('18.4')).toBeInTheDocument()
    expect(await screen.findByText('50.0% Hit')).toBeInTheDocument()
    expect(bundleCalls).toEqual([[...ROLLUP_SECTIONS, 'cities', 'map_buckets', 'pop_health', 'quality', 'transport']])
    expect(healthCalls).toEqual([])
    expect(qualityCalls).toEqual([])
    expect(screen.queryByText(/Data through/)).not.toBeInTheDocument()
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
    expect(screen.getByText('1,234')).toBeInTheDocument()

    act(() => observer.fire(true))
    await waitFor(() => expect(healthCalls).toContainEqual(['shielding_analysis']))
  })

  it('reserves the data-through slot before the response and fills it in place', async () => {
    setCloudModeRuntime(true)
    let release!: () => void
    const gate = new Promise<void>((resolve) => { release = resolve })
    server.use(
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        if (body.sections.includes('cities')) return HttpResponse.json(coreResponse())
        return HttpResponse.json(coreResponse(rollup([])))
      }),
      http.post(`${getApiBase()}/api/network/bundle`, async () => {
        await gate
        return HttpResponse.json({
          available: true,
          health: { ...coreResponse(rollup([])), cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }] },
          pop_health: [],
          quality: { available: true, has_data: true },
          transport: { has_transport_data: false, protocol_distribution: [] },
        })
      }),
    )
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    const slot = screen.getByTestId('rollup-data-through-slot')
    const reserved = slot.className
    expect(reserved).toMatch(/min-h-/)
    expect(slot).toBeEmptyDOMElement()

    release()
    await waitFor(() => expect(slot).toHaveTextContent(/Data through 09:45/))
    expect(screen.getByTestId('rollup-data-through-slot')).toBe(slot)
    expect(slot.className).toBe(reserved)
  })

  it('keeps the reserved slot empty when the summary-eligible read comes back raw', async () => {
    setCloudModeRuntime(true)
    recordNetworkBundle(coreResponse())
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('87/100')).toBeInTheDocument()
    expect(screen.getByTestId('rollup-data-through-slot')).toBeEmptyDOMElement()
    expect(screen.queryByText(/Data through/)).not.toBeInTheDocument()
  })

  it('reserves no slot outside Cloud and consolidates High-Scale requests into one /api/network/bundle call', async () => {
    const healthCalls: string[][] = []
    const qualityCalls: unknown[] = []
    const bundleCalls: string[][] = []
    server.use(
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        healthCalls.push(body.sections)
        return HttpResponse.json(coreResponse())
      }),
      http.post(`${getApiBase()}/api/network-quality`, async ({ request }) => {
        qualityCalls.push(await request.json())
        return HttpResponse.json({ available: true })
      }),
      http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        bundleCalls.push(body.sections)
        return HttpResponse.json({
          available: true,
          health: coreResponse(),
          pop_health: [],
          quality: { available: true, has_data: true },
          transport: { has_transport_data: true, protocol_distribution: [] },
        })
      }),
    )
    renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('87/100')).toBeInTheDocument()
    expect(screen.queryByTestId('rollup-data-through-slot')).not.toBeInTheDocument()
    expect(bundleCalls).toEqual([[
      ...ROLLUP_SECTIONS, 'cities', 'map_buckets', 'pop_health', 'quality', 'transport', 'shielding_analysis',
    ]])
    expect(healthCalls).toEqual([])
    expect(qualityCalls).toEqual([])
  })

  it('renders em-dash for 1h Change when health_score_1h_ago is null and displays P95/P99 RTT without content-visibility CLS traps', async () => {
    setCloudModeRuntime(true)
    const core = {
      ...coreResponse(rollup([])),
      leaderboard: [{
        asn: 64500, label: 'AS64500', total_reqs: 1234,
        health_score_now: 51.4, health_score_1h_ago: null,
        p95_rtt_us: 45_000, p99_rtt_us: 78_000, trend: 'stable',
      }],
    }
    recordNetworkBundle(core)
    const { container } = renderWithQuery(<NetworkClient />, { withNuqs: true })

    expect(await screen.findByText('45.0ms')).toBeInTheDocument()
    expect(screen.getByText('78.0ms')).toBeInTheDocument()
    expect(screen.queryByText('+51.4')).not.toBeInTheDocument()
    expect(container.querySelector('[class*="content-visibility:auto"]')).toBeNull()
  })

  it('hides Edge → Shield Transit Map and Shielding Analysis and skips shielding_analysis when service config has edge_only=true', async () => {
    const bundleCalls: string[][] = []
    const healthCalls: string[][] = []
    server.use(
      http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        bundleCalls.push(body.sections)
        return HttpResponse.json({
          available: true,
          health: coreResponse(),
          pop_health: [],
          quality: { available: true, has_data: true },
          transport: { has_transport_data: true, protocol_distribution: [] },
        })
      }),
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        healthCalls.push(body.sections)
        return HttpResponse.json(coreResponse())
      }),
    )

    const queryClient = createTestQueryClient({ queries: { retry: false } })
    queryClient.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'high_scale',
      active_service_id: 'svc-1',
      services: [{ service_id: 'svc-1', name: 'Demo', edge_only: true, active_log_field_ids: ['rid', 'prid', 'edge', 'pop', 'ottfb'] }],
      settings: {},
    })
    renderWithQuery(<NetworkClient />, { queryClient, withNuqs: true })

    expect(await screen.findByText('87/100')).toBeInTheDocument()
    expect(screen.queryByText('Edge → Shield Transit Map')).not.toBeInTheDocument()
    expect(screen.queryByText('Shielding Analysis')).not.toBeInTheDocument()
    expect(bundleCalls[0]).not.toContain('shielding_analysis')
    expect(healthCalls).toEqual([])
  })

  it('shows Edge-only logging detected in ShieldingSection even when prid is active', () => {
    renderWithQuery(
      <ShieldingSection
        shieldingData={{ has_data: false, edge_only: true, rows: [] }}
        adjustedShieldingRows={[]}
        isShieldingLoadingInitial={false}
        isFetching={false}
        error={null}
        minRequests={10}
        setMinRequests={vi.fn()}
        shieldingVisibility={{}}
        setShieldingVisibility={vi.fn()}
        onShieldingVisChange={vi.fn()}
      />,
    )
    expect(screen.getByText('Edge-only logging detected')).toBeInTheDocument()
  })

  it('waits for bundleQuery success before triggering shielding_analysis and avoids duplicate Cloud bundle fetches when edge_only settles', async () => {
    setCloudModeRuntime(true)
    layout.startTime = '2027-01-15T04:00:00Z'
    layout.endTime = '2027-01-15T10:00:00Z'
    const observer = stubIntersectionObserver()
    let releaseBundle!: () => void
    const bundleGate = new Promise<void>((resolve) => { releaseBundle = resolve })
    const bundleBodies: Array<{ bucket_seconds?: number; sections?: string[] }> = []
    const healthSections: string[][] = []
    server.use(
      http.post(`${getApiBase()}/api/network/bundle`, async ({ request }) => {
        const body = await request.json() as { bucket_seconds?: number; sections?: string[] }
        bundleBodies.push(body)
        await bundleGate
        return HttpResponse.json({
          available: true,
          health: { ...coreResponse(rollup([])), cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }] },
          pop_health: [],
          quality: { available: true, has_data: true },
          transport: { has_transport_data: false, protocol_distribution: [] },
        })
      }),
      http.post(`${getApiBase()}/api/network-health`, async ({ request }) => {
        const body = await request.json() as { sections: string[] }
        healthSections.push(body.sections)
        return HttpResponse.json(body.sections.includes('cities')
          ? { ...coreResponse(), cities: [{ name: 'Lisbon', lat: 38.7, lon: -9.1 }] }
          : coreResponse(rollup([])))
      }),
      http.post(`${getApiBase()}/api/network-quality`, async () => HttpResponse.json({ available: true })),
    )

    const queryClient = createTestQueryClient({ queries: { retry: false } })
    queryClient.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'cloud',
      active_service_id: 'svc-1',
      services: [{ service_id: 'svc-1', name: 'Demo', edge_only: false }],
      settings: {},
    })
    renderWithQuery(<NetworkClient />, { queryClient, withNuqs: true })

    await waitFor(() => expect(bundleBodies).toHaveLength(1))
    act(() => observer.fire(true))
    await Promise.resolve()
    expect(healthSections).not.toContainEqual(['shielding_analysis'])

    act(() => {
      queryClient.setQueryData(queryKeys.bootstrap(), {
        runtime_mode: 'cloud',
        active_service_id: 'svc-1',
        services: [{ service_id: 'svc-1', name: 'Demo', edge_only: true }],
        settings: {},
      })
    })
    releaseBundle()
    expect(await screen.findByText('≈87/100')).toBeInTheDocument()
    expect(await screen.findByText('1 cities')).toBeInTheDocument()
    expect(bundleBodies).toHaveLength(1)
    expect(healthSections).toEqual([])
    expect(bundleBodies[0]?.bucket_seconds).toBe(3600)
  })
  it('shows approxMark on p95/p99 RTT leaderboard cells and boundMark/ApproxBadge in NetworkQualitySection', async () => {
    setCloudModeRuntime(true)
    const qualityMeta = {
      data_from: '2027-01-15T08:00:00.000Z',
      data_through: '2027-01-15T09:45:00.000Z',
      approximate: ['scatter'],
      lower_bound: ['by_country', 'by_asn', 'by_region', 'by_pop'],
    }
    const core = {
      ...coreResponse({
        ...rollup(['leaderboard', 'metro_leaderboard']),
        approximate: ['health_score', 'global_health_score', 'health_score_now', 'worst_asn', 'worst_country', 'p95_rtt_us', 'p99_rtt_us'],
      }),
      leaderboard: [{
        asn: 64500,
        label: 'AS64500',
        total_reqs: 1234,
        health_score_now: 40,
        p95_rtt_us: 12_000,
        p99_rtt_us: 25_000,
      }],
    }
    recordNetworkBundle(core, {
      quality: {
        available: true,
        by_country: [{ value: 'US', label: 'US', rtt_ms: 15.2, reqs: 500 }],
        by_asn: [{ value: '64500', label: 'AS64500', rtt_ms: 22.1, reqs: 300 }],
        by_region: [{ value: 'CA', label: 'CA', rtt_ms: 18.4, reqs: 200 }],
        by_pop: [{ value: 'SJC', label: 'SJC', rtt_ms: 10.5, reqs: 100 }],
        countries: ['US'],
        scatter: [{ rtt_ms: 12, ttfb_ms: 40 }],
        rollup: qualityMeta,
      },
    })
    renderWithQuery(<NetworkClient />, { withNuqs: true })
    expect(await screen.findByText('≈12.0ms')).toBeInTheDocument()
    expect(screen.getByText('≈25.0ms')).toBeInTheDocument()
    expect(await screen.findByText('≥500')).toBeInTheDocument()
    expect(screen.getByText('≥300')).toBeInTheDocument()
    expect(screen.getByText('≥200')).toBeInTheDocument()
    expect(screen.getByText('≥100')).toBeInTheDocument()
    expect(screen.getAllByText('Approximate').length).toBeGreaterThanOrEqual(5)
  })
})

describe('PopHealthHeatmap', () => {
  const pop = {
    pop: 'LIS', requests: 500, errors: 0, error_rate: 0, bandwidth_bytes: 1024,
    cache_hit_rate: 40, p50_rtt_us: 12_000, p95_ttfb_ms: 150,
  }

  const renderPopHeatmap = (rollupMeta?: ReturnType<typeof rollup>, item: Record<string, unknown> = pop) => {
    const queryClient = createTestQueryClient({ queries: { retry: false } })
    queryClient.setQueryData(queryKeys.bootstrap(), {
      runtime_mode: 'cloud',
      active_service_id: 'svc-1',
      services: [{ service_id: 'svc-1', name: 'Demo' }],
      settings: {},
    })
    return renderWithQuery(
      <PopHealthHeatmap
        serviceId="svc-1"
        startTime="2027-01-15T08:00:00Z"
        endTime="2027-01-15T10:00:00Z"
        externalData={[item as typeof pop]}
        rollup={rollupMeta}
      />,
      { queryClient },
    )
  }

  it('marks a summary-served hit ratio and latency approximate', async () => {
    renderPopHeatmap({ ...rollup([]), approximate: ['p50_rtt_us', 'p95_ttfb_ms', 'cache_hit_rate'], lower_bound: [] })
    fireEvent.click(await screen.findByText('≈40.0% Hit'))
    expect(await screen.findByText('≈12.0 ms')).toBeInTheDocument()
    expect(screen.getByText('≈150.0 ms')).toBeInTheDocument()
    expect(screen.getByText('≈40.00%')).toBeInTheDocument()
  })

  it('shows raw-scan values unmarked and defines the hit ratio without inventing hit or miss counts', async () => {
    renderPopHeatmap()
    fireEvent.click(await screen.findByText('40.0% Hit'))
    expect(await screen.findByText('12.0 ms')).toBeInTheDocument()
    expect(screen.getByText('Hits ÷ (hits + misses)')).toBeInTheDocument()
    expect(screen.queryByText(/^Hits: /)).not.toBeInTheDocument()
    expect(screen.queryByText(/^Misses: /)).not.toBeInTheDocument()
  })

  it('shows the logged hit and miss counts behind the ratio when the reader knows them', async () => {
    renderPopHeatmap(undefined, { ...pop, cache_hits: 120, cache_cacheable: 300 })
    fireEvent.click(await screen.findByText('40.0% Hit'))
    expect(await screen.findByText('Hits: 120')).toBeInTheDocument()
    expect(screen.getByText('Misses: 180')).toBeInTheDocument()
  })

  it('shows only the ratio when the counts are null', async () => {
    renderPopHeatmap(undefined, { ...pop, cache_hits: null, cache_cacheable: null })
    fireEvent.click(await screen.findByText('40.0% Hit'))
    expect(await screen.findByText('Hits ÷ (hits + misses)')).toBeInTheDocument()
    expect(screen.queryByText(/^Hits: /)).not.toBeInTheDocument()
    expect(screen.queryByText(/^Misses: /)).not.toBeInTheDocument()
  })
})
