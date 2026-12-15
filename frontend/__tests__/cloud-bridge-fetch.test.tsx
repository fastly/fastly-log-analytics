import React from 'react'
import { fireEvent, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { BubbleUpPanel } from '@/components/BubbleUpPanel'
import { PatternsTab } from '@/components/Insights/PatternsTab'
import { QueryClient } from '@/app/query/_sections/QueryClient'
import { RequestWaterfallDrawer } from '@/components/RequestWaterfallDrawer'
import * as cloudAdapter from '@/lib/cloud-engine/adapter'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'
import { useFilterStore, useServiceStore } from '@/stores/filterStore'
import { renderWithQuery } from './helpers/page-smoke'

describe('Cloud adminFetch bridge for analytical UI panels', () => {
  beforeEach(() => {
    setCloudModeRuntime(true)
    useServiceStore.setState({
      activeServiceId: 'svc-cloud-1',
      services: [{ id: 'svc-cloud-1', name: 'Cloud Service' }],
      isInitialized: true,
    })
    useFilterStore.getState().resetAll()
  })

  afterEach(() => {
    setCloudModeRuntime(false)
    vi.restoreAllMocks()
  })

  it('routes BubbleUpPanel POST /api/dashboard/bubbleup through handleCloudAnalyticalRequest and surfaces HTTP errors', async () => {
    const spy = vi
      .spyOn(cloudAdapter, 'handleCloudAnalyticalRequest')
      .mockResolvedValueOnce(
        Response.json({
          dimensions: [
            {
              dimension: 'status',
              divergence: 0.4,
              values: [{ value: '503', sel_share: 0.5, base_share: 0.1, lift: 5, delta: 0.4 }],
            },
          ],
        }),
      )

    const { unmount } = renderWithQuery(
      <BubbleUpPanel
        startTime={1_700_000_000_000}
        endTime={1_700_003_600_000}
        baselineStartTime={1_699_913_600_000}
        baselineEndTime={1_699_917_200_000}
      />,
    )

    expect(await screen.findByText('503')).toBeInTheDocument()
    expect(spy).toHaveBeenCalled()
    expect(new URL(spy.mock.calls[0]![0].url).pathname).toBe('/api/dashboard/bubbleup')
    unmount()

    useFilterStore.getState().addFilter('client_ip', '203.0.113.9', 'include')
    useFilterStore.getState().addFilter('status', '500', 'include')
    useFilterStore.getState().addFilter('status', '200', 'exclude')
    spy.mockResolvedValueOnce(
      Response.json({
        dimensions: [
          {
            dimension: 'status',
            divergence: 0.4,
            values: [{ value: '500', sel_share: 0.5, base_share: 0.1, lift: 5, delta: 0.4 }],
          },
        ],
      }),
    )
    const filtered = renderWithQuery(
      <BubbleUpPanel
        startTime={1_700_000_000_000}
        endTime={1_700_003_600_000}
        baselineStartTime={1_699_913_600_000}
        baselineEndTime={1_699_917_200_000}
      />,
    )
    expect(await screen.findByText('500')).toBeInTheDocument()
    const filteredReq = spy.mock.calls.at(-1)?.[0]
    expect(filteredReq).toBeDefined()
    const sentBody = await filteredReq!.clone().json()
    expect(sentBody.filters).toEqual({
      client_ip: { mode: 'include', values: ['203.0.113.9'] },
      status: [
        { mode: 'include', values: ['500'] },
        { mode: 'exclude', values: ['200'] },
      ],
    })
    filtered.unmount()
    useFilterStore.getState().resetAll()

    spy.mockResolvedValueOnce(Response.json({ detail: 'boom' }, { status: 500 }))
    renderWithQuery(
      <BubbleUpPanel
        startTime={1_700_000_000_000}
        endTime={1_700_003_600_000}
        baselineStartTime={1_699_913_600_000}
        baselineEndTime={1_699_917_200_000}
      />,
    )
    expect(await screen.findByText(/Failed to load BubbleUp|HTTP 500/i)).toBeInTheDocument()
  })

  it('routes PatternsTab POST /api/insights/patterns through handleCloudAnalyticalRequest', async () => {
    const spy = vi.spyOn(cloudAdapter, 'handleCloudAnalyticalRequest').mockResolvedValueOnce(
      Response.json({
        clusters: [
          {
            template: '/api/items/<NUM>',
            count: 42,
            wildcard_count: 1,
            new_in_window: true,
            share: 0.25,
            sparkline: [1, 2, 3],
            sample_urls: ['/api/items/1'],
            sample_req_ids: ['rid-1'],
          },
        ],
      }),
    )

    renderWithQuery(<PatternsTab windowHours="1" baselineHours="24" />)

    expect(await screen.findByText('/api/items/')).toBeInTheDocument()
    expect(spy).toHaveBeenCalled()
    expect(new URL(spy.mock.calls[0]![0].url).pathname).toBe('/api/insights/patterns')
  })

  it('routes QueryClient Run Pipe POST /api/query/pipe through handleCloudAnalyticalRequest', async () => {
    const spy = vi.spyOn(cloudAdapter, 'handleCloudAnalyticalRequest').mockImplementation(async (req) => {
      const pathname = new URL(req.url).pathname
      if (pathname === '/api/query/pipe') {
        return Response.json({
          columns: ['pop', 'cnt'],
          data: [{ pop: 'IAD', cnt: 7 }],
          row_count: 1,
        })
      }
      if (pathname === '/api/schema') {
        return Response.json({ source: 'svc-cloud-1', table_name: 'logs', schema: [], columns: [] })
      }
      if (pathname === '/api/presets') {
        return Response.json([])
      }
      if (pathname === '/api/log-fields/catalog') {
        return Response.json({ groups: [], fields: [] })
      }
      return null
    })

    renderWithQuery(<QueryClient />, { withNuqs: true })

    const pipeInput = await screen.findByPlaceholderText(/Optional pipe transform/i)
    fireEvent.change(pipeInput, { target: { value: 'stats count() by pop' } })
    const runPipeBtn = await screen.findByRole('button', { name: /Run Pipe/i })
    fireEvent.click(runPipeBtn)

    await waitFor(() => {
      const pipeCall = spy.mock.calls.find(([req]) => new URL(req.url).pathname === '/api/query/pipe')
      expect(pipeCall).toBeDefined()
    })
  })

  it('routes RequestWaterfallDrawer GET /api/services/.../rum/waterfall through handleCloudAnalyticalRequest', async () => {
    const spy = vi.spyOn(cloudAdapter, 'handleCloudAnalyticalRequest').mockResolvedValueOnce(
      Response.json({
        found: true,
        waterfall: {
          rid: 'rid-cloud-1',
          trace_id: 'trace-cloud-1',
          spans: [{ name: 'Edge GET (IAD) [MISS]', category: 'edge', start_ms: 0, duration_ms: 19.5 }],
          vitals: { lcp: { value: 1100, rating: 'good' } },
          errors: [],
          cmcd: {},
        },
      }),
    )

    renderWithQuery(
      <RequestWaterfallDrawer isOpen={true} onClose={() => {}} params={{ rid: 'rid-cloud-1' }} />,
    )

    expect(await screen.findByText('Edge GET (IAD) [MISS]')).toBeInTheDocument()
    expect(spy).toHaveBeenCalled()
    expect(new URL(spy.mock.calls[0]![0].url).pathname).toBe('/api/services/svc-cloud-1/rum/waterfall')
  })
})
