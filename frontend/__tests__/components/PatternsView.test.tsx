import { render, screen, fireEvent } from '@testing-library/react'
import { describe, it, expect } from 'vitest'
import { PatternsView } from '@/components/PatternsView'
import type { PatternCluster } from '@/lib/cloud-engine/drain'

describe('PatternsView', () => {
  it('renders clusters correctly', () => {
    const clusters: PatternCluster[] = [
      {
        template: '/api/v1/items/<NUM>',
        count: 1500,
        wildcardCount: 1,
        newInWindow: true,
        share: 0.15,
        sparkline: new Array(24).fill(0),
        sampleUrls: ['/api/v1/items/123'],
        sampleReqIds: ['req-123']
      }
    ]

    render(<PatternsView clusters={clusters} />)
    expect(screen.getByText('/api/v1/items/')).toBeInTheDocument()
    expect(screen.getByText('<NUM>')).toBeInTheDocument()
    expect(screen.getByText('1,500')).toBeInTheDocument()
    expect(screen.getByText('15.0%')).toBeInTheDocument()
    expect(screen.getByText('New Values')).toBeInTheDocument()
  })

  it('filters based on denoise toggle', () => {
    const clusters: PatternCluster[] = [
      {
        template: '/noisy',
        count: 10000,
        wildcardCount: 0,
        newInWindow: false,
        share: 0.80,
        sparkline: new Array(24).fill(0),
        sampleUrls: [],
        sampleReqIds: []
      },
      {
        template: '/rare',
        count: 10,
        wildcardCount: 0,
        newInWindow: false,
        share: 0.01,
        sparkline: new Array(24).fill(0),
        sampleUrls: [],
        sampleReqIds: []
      }
    ]

    render(<PatternsView clusters={clusters} />)
    expect(screen.getByText('/noisy')).toBeInTheDocument()
    expect(screen.getByText('/rare')).toBeInTheDocument()

    // Toggle Denoise
    const checkbox = screen.getByLabelText(/Denoise/)
    fireEvent.click(checkbox)

    expect(screen.queryByText('/noisy')).not.toBeInTheDocument()
    expect(screen.getByText('/rare')).toBeInTheDocument()
  })
})
