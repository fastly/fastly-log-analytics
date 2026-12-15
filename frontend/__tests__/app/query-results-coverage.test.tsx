import React from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { ResultsTable } from '@/app/query/_sections/QueryResultsTable'

vi.mock('@/components/DataTable', () => ({ DataTable: () => <div>Results</div> }))

describe('SLO time range coverage', () => {
  const data = {
    columns: [],
    data: [],
    row_count: 0,
    total_rows: 0,
    truncated: false,
    elapsed_ms: 0,
    accelerated: false,
  }
  const props = {
    isPending: false,
    isStructured: false,
    columns: [],
    structuredSorting: [],
    onStructuredSortingChange: vi.fn(),
  }

  it('warns when boundary events may be missing even if no rows were returned', () => {
    render(<ResultsTable {...props} data={{ ...data, slo_window_may_be_incomplete: true }} />)
    expect(screen.getByRole('status')).toHaveTextContent(
      'SLO rollup results may omit events at the requested time boundaries',
    )
  })

  it('does not warn for results without an SLO boundary warning', () => {
    render(<ResultsTable {...props} data={data} />)
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })
})
