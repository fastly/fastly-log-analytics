import React from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { DehydratedState } from '@tanstack/react-query'

const { ssrUpstreamGetMock } = vi.hoisted(() => ({ ssrUpstreamGetMock: vi.fn() }))

vi.mock('next/headers', () => ({
  cookies: vi.fn(async () => ({ get: () => undefined })),
  headers: vi.fn(async () => new Headers()),
}))
vi.mock('@/lib/apiSsrProxy', () => ({
  classifySsrRequest: vi.fn(),
  parseSsrJson: (value: unknown) => value,
  registerSsrHeaders: vi.fn(),
  ssrUpstreamGet: ssrUpstreamGetMock,
}))
vi.mock('@/app/performance/_sections/PerformanceClient', () => ({ default: () => null }))
vi.mock('@/app/origin/_sections/OriginClient', () => ({ default: () => null }))
vi.mock('@/app/streaming/_sections/StreamingClient', () => ({ default: () => null }))
vi.mock('@/app/security/_sections/SecurityClient', () => ({ default: () => null }))
vi.mock('@/app/assets-shield/_sections/AssetsClient', () => ({ default: () => null }))

import PerformancePage from '@/app/performance/page'
import OriginPage from '@/app/origin/page'
import StreamingPage from '@/app/streaming/page'
import SecurityPage from '@/app/security/page'
import AssetsShieldPage from '@/app/assets-shield/page'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import type { ReportSearchParams } from '@/lib/ssr/upstream'

type Page = (props: { searchParams: Promise<ReportSearchParams> }) => React.ReactElement
type Element = React.ReactElement<Record<string, unknown>>

const NOW = new Date('2026-12-14T10:15:42.123Z')
const ANCHOR = '2026-12-14T10:15:00Z'
const ORIGIN_SECTIONS = ['summary', 'timeseries', 'slow_urls', 'status_codes', 'path_breakdown', 'pop_latency', 'ip_health']

const PAGES: ReadonlyArray<{ name: string; page: Page; path: string; key: unknown[] }> = [
  { name: 'performance', page: PerformancePage, path: '/api/performance/aggregates', key: ['performance', 'aggregates', 'svc1', '24h', ANCHOR, {}, 'p50'] },
  { name: 'origin', page: OriginPage, path: '/api/origin/aggregates', key: ['origin', 'aggregates', 'svc1', '24h', ANCHOR, {}, 1, 'ttfb', 'p95', ORIGIN_SECTIONS] },
  { name: 'streaming', page: StreamingPage, path: '/api/cmcd/aggregates', key: ['cmcd', 'aggregates', 'svc1', '24h', ANCHOR, {}] },
  { name: 'security', page: SecurityPage, path: '/api/security/aggregates', key: ['security', 'aggregates', 'svc1', '24h', ANCHOR, {}, 3600, false] },
  { name: 'assets-shield', page: AssetsShieldPage, path: '/api/assets/aggregates', key: ['assets', 'aggregates', 'svc1', '24h', ANCHOR, {}] },
]

async function renderSeed(page: Page, params: ReportSearchParams) {
  const suspense = page({ searchParams: Promise.resolve(params) }) as Element
  const section = suspense.props.children as Element
  const boundary = (await (section.type as (props: unknown) => Promise<Element>)(section.props)) as Element
  const client = boundary.props.children as Element
  return {
    state: boundary.props.state as DehydratedState | null,
    nowServerStr: client.props.nowServerStr,
  }
}

describe('report page SSR seed', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(NOW)
    ssrUpstreamGetMock.mockReset()
    delete process.env.STATIC_EXPORT
    setCloudModeRuntime(false)
  })
  afterEach(() => {
    vi.useRealTimers()
    setCloudModeRuntime(false)
  })

  for (const { name, page, path, key } of PAGES) {
    const body = { has_data: true, marker: name }

    it(`${name}: dehydrates the default-view seed under the client query key`, async () => {
      ssrUpstreamGetMock.mockResolvedValue(body)
      const { state, nowServerStr } = await renderSeed(page, { service: 'svc1' })
      expect(nowServerStr).toBe(NOW.toISOString())
      expect(ssrUpstreamGetMock).toHaveBeenCalledTimes(1)
      expect(ssrUpstreamGetMock.mock.calls[0][0]).toMatchObject({
        path,
        method: 'POST',
        extraHeaders: { 'x-service-id': 'svc1' },
        body: { range_token: '24h', anchor: ANCHOR },
      })
      expect(state?.queries).toHaveLength(1)
      expect(state?.queries[0].queryKey).toEqual(key)
      expect(state?.queries[0].state.data).toEqual(body)
    })

    it(`${name}: no state when the upstream seed is empty`, async () => {
      ssrUpstreamGetMock.mockResolvedValue(null)
      const { state } = await renderSeed(page, { service: 'svc1' })
      expect(ssrUpstreamGetMock).toHaveBeenCalledTimes(1)
      expect(state).toBeNull()
    })

    it(`${name}: no fetch and no state off the default view`, async () => {
      const { state } = await renderSeed(page, { service: 'svc1', range: '1h' })
      expect(ssrUpstreamGetMock).not.toHaveBeenCalled()
      expect(state).toBeNull()
    })

    it(`${name}: no fetch and no state in Cloud mode`, async () => {
      setCloudModeRuntime(true)
      const { state } = await renderSeed(page, { service: 'svc1' })
      expect(ssrUpstreamGetMock).not.toHaveBeenCalled()
      expect(state).toBeNull()
    })

    it(`${name}: ${name === 'streaming' ? 'skips' : 'keeps'} a seed whose has_data is false`, async () => {
      ssrUpstreamGetMock.mockResolvedValue({ has_data: false })
      const { state } = await renderSeed(page, { service: 'svc1' })
      if (name === 'streaming') {
        expect(state).toBeNull()
      } else {
        expect(state?.queries[0].queryKey).toEqual(key)
      }
    })
  }

  it('streaming: skips a seed without has_data', async () => {
    ssrUpstreamGetMock.mockResolvedValue({ available: true })
    const { state } = await renderSeed(StreamingPage, { service: 'svc1' })
    expect(state).toBeNull()
  })
})
