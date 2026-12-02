import React from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { QueryAccelerationBadge } from '../../components/QueryAccelerationBadge'

describe('QueryAccelerationBadge', () => {
  it('renders unaccelerated state', () => {
    render(<QueryAccelerationBadge accelerated={false} />)
    const badge = screen.getByTestId('acceleration-badge')
    expect(badge).toHaveTextContent('Unaccelerated')
    expect(badge).toHaveAttribute('data-accelerated', 'false')
  })

  it('renders accelerated state without source', () => {
    render(<QueryAccelerationBadge accelerated={true} />)
    const badge = screen.getByTestId('acceleration-badge')
    expect(badge).toHaveTextContent('Accelerated')
    expect(badge).toHaveAttribute('data-accelerated', 'true')
  })

  it('renders accelerated state with source', () => {
    render(<QueryAccelerationBadge accelerated={true} source="slo_burn_5m" />)
    const badge = screen.getByTestId('acceleration-badge')
    expect(badge).toHaveTextContent('Accelerated (slo_burn_5m)')
    expect(badge).toHaveAttribute('data-accelerated', 'true')
  })
})
