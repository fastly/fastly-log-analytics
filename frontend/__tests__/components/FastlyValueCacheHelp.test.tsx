import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { OriginOffloadHelp, ShieldEffectivenessHelp } from '@/app/fastly-value/_sections/FastlyValueHelp'

describe('Fastly Value cache help', () => {
  it('describes origin offload as the share of all requests served from cache, not of cacheable ones', () => {
    render(<OriginOffloadHelp />)
    expect(screen.getByText(/Percentage of all requests served as cache hits/)).toBeInTheDocument()
    expect(screen.queryByText(/cacheable/)).not.toBeInTheDocument()
  })

  it('defines the shield hit ratio as shield hits over shield hits plus misses', () => {
    render(<ShieldEffectivenessHelp />)
    expect(screen.getByText(/hits ÷ \(hits \+ misses\) at the shield POP/)).toBeInTheDocument()
    expect(screen.getByText(/PASS, synthetic and error responses are excluded/)).toBeInTheDocument()
  })
})
