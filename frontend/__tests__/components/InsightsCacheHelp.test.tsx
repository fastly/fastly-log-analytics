import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { getCacheContent } from '@/components/Insights/InsightHelpModal/sections/errorsAndCache'

const text = (id: string) => render(<>{getCacheContent(id)!.description}</>).container.textContent ?? ''

describe('Insights cache hit-ratio help', () => {
  it.each(['cache_collapse', 'cache_hit_cliff'])('%s defines the hit ratio as hits over hits plus misses, with PASS, synthetic and errors excluded', (id) => {
    const body = text(id)
    expect(body).toContain('hits ÷ (hits + misses)')
    expect(body).toContain('PASS, synthetic and error responses are excluded')
  })
})
