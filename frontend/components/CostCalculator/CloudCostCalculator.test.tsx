import React from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { CloudCostCalculator } from './CloudCostCalculator'

describe('CloudCostCalculator static app assets', () => {
  it('shows the default measured per-build static assets line item when static_fos_usage is absent', () => {
    render(<CloudCostCalculator />)
    expect(screen.getAllByText('App static assets (FOS)')).toHaveLength(2)
    expect(screen.getByText(/0\.081 GB-mo \(654 objs, 30d min\)/)).toBeTruthy()
    expect(screen.getByText(/0\.081 GB \(654 objs\)/)).toBeTruthy()
    expect(screen.getByText(/default per-build footprint/)).toBeTruthy()
  })

  it('prefills static assets from live static_fos_usage and applies configured rates', () => {
    render(
      <CloudCostCalculator
        prefillData={{
          staticFosUsage: {
            schema_version: 1,
            updated_at: '2027-01-01T12:00:00Z',
            active_bytes: 100_000_000,
            immutable_bytes: 90_000_000,
            hashed_bytes: 10_000_000,
            object_count: 720,
            retired_30d_bytes: 50_000_000,
            billed_floor_bytes: 150_000_000,
            last_deploy_class_a_ops: 725,
            cumulative_class_a_ops: 1_450,
            last_deploy_put_ops: 720,
            last_deploy_head_ops: 40,
            last_deploy_list_ops: 2,
            last_deploy_delete_ops: 3,
            min_billed_days: 30,
          },
        }}
        rates={{
          storage_rate_per_gb_month: 0.04,
          class_a_rate_per_1k: 0.005,
          class_b_rate_per_10k: 0.008,
        }}
      />,
    )
    expect(screen.getAllByText('App static assets (FOS)')).toHaveLength(2)
    expect(screen.getByText(/0\.150 GB-mo \(720 objs, 30d min, incl\. 0\.050 GB retired\)/)).toBeTruthy()
    expect(screen.getByText(/0\.150 GB \(720 objs\)/)).toBeTruthy()
    expect(screen.getByText(/\$0\.0097/)).toBeTruthy()
    expect(screen.getByText(/prefilled from live static_fos_usage/)).toBeTruthy()
  })
})
