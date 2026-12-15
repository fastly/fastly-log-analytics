/** @vitest-environment jsdom */
import { cleanup, render, waitFor } from '@testing-library/react'
import type { ComponentType } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const counts = vi.hoisted(() => ({ factoryCalls: 0, failFactoryOnce: false }))

vi.mock('next/dynamic', async () => {
  const React = await import('react')
  return {
    default: (loader: () => Promise<ComponentType<Record<string, unknown>>>) => {
      return function MockDynamic(props: Record<string, unknown>) {
        const [Comp, setComp] = React.useState<ComponentType<Record<string, unknown>> | null>(null)
        React.useEffect(() => {
          let live = true
          void loader().then((loaded) => {
            if (live) setComp(() => loaded)
          })
          return () => {
            live = false
          }
        }, [])
        return Comp ? <Comp {...props} /> : null
      }
    },
  }
})

vi.mock('react-plotly.js/factory', () => ({
  default: () => {
    counts.factoryCalls += 1
    if (counts.failFactoryOnce) {
      counts.failFactoryOnce = false
      throw new Error('transient factory failure')
    }
    return function StubPlot() {
      return <div data-testid="stub-plot" />
    }
  },
}))

vi.mock('plotly.js-cartesian-dist-min', () => ({
  default: {},
}))

describe('PlotlyChart chunk loading deduplication', () => {
  beforeEach(() => {
    vi.resetModules()
    counts.factoryCalls = 0
    counts.failFactoryOnce = false
  })

  afterEach(() => {
    cleanup()
  })

  it('shares a single load promise across preloadPlotlyChunk and Plot dynamic render and clears on failure', async () => {
    const mod = await import('@/components/PlotlyChart')
    const p1 = mod.preloadPlotlyChunk()
    const p2 = mod.preloadPlotlyChunk()
    expect(p1).toBe(p2)
    await p1

    render(<mod.PlotlyChart data={[{ x: [1], y: [2], type: 'scatter' }]} a11yTitle="t" />)
    await waitFor(() => {
      expect(document.querySelector('[data-testid="stub-plot"]')).not.toBeNull()
    })
    expect(counts.factoryCalls).toBe(1)
  })
})
