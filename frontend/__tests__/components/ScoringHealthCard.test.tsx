import { renderWithQuery } from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'
import { ScorerFailOpenBreakdownCard, ScoringHealthCard } from '@/components/SessionScoring/ExcludeRegexCard'
import { getApiBase } from '@/lib/api'
import { cloudScoringPreflight } from '@/lib/cloud-engine/scoring-reads'
import { useServiceStore } from '@/stores/filterStore'
import { screen, within } from '@testing-library/react'
import { http, HttpResponse } from 'msw/http'
import { describe, expect, it, vi } from 'vitest'

vi.mock('@/lib/cloud-engine/active-log-fields', () => ({
  cloudActiveLogFieldIds: vi.fn(async () => new Set<string>()),
}))

const endpoint = `${getApiBase()}/api/services/svc-1/scoring/health`

function cards() {
  useServiceStore.setState({ activeServiceId: 'svc-1' })
  renderWithQuery(
    <>
      <ScoringHealthCard serviceId="svc-1" />
      <ScorerFailOpenBreakdownCard serviceId="svc-1" />
    </>,
  )
}

describe('scoring health availability', () => {
  it('does not present Cloud unavailable placeholder values as measurements', async () => {
    server.use(http.get(endpoint, async ({ request }) => {
      const response = await cloudScoringPreflight(request)
      if (!response) throw new Error('Expected scoring preflight response')
      return response
    }))
    cards()

    expect(await screen.findByText('Scoring health unavailable')).toBeInTheDocument()
    expect(screen.getByText('Fail-open breakdown unavailable')).toBeInTheDocument()
    expect(screen.queryByText('0.0%')).not.toBeInTheDocument()
    expect(screen.queryByText(/every routed request was scored/i)).not.toBeInTheDocument()
  })

  it('preserves unknown score statistics and missing reason data', async () => {
    server.use(http.get(endpoint, () => HttpResponse.json({
      total_edge_rows: 0, scored_rows: 0, fire_rate_pct: null, distinct_sids: 0,
      avg_score: null, p50_score: null, p95_score: null, max_score: null,
      scorer_errors: null, fail_open_rate_pct: null, top_reasons: null,
      fail_open_breakdown: null, latency: { available: false },
    })))
    cards()

    const avg = (await screen.findByText('Avg Score')).parentElement!
    expect(within(avg).getByText('—')).toBeInTheDocument()
    expect(within(avg).getByText('p50 — · p95 — · max —')).toBeInTheDocument()
    const fire = screen.getByText('Fire Rate').parentElement!
    expect(within(fire).getByText('—')).toBeInTheDocument()
    const errors = screen.getByText('Scorer Errors').parentElement!
    expect(within(errors).getByText('—')).not.toHaveClass('text-green-600')
    expect(screen.getByText('reason data unavailable')).toBeInTheDocument()
    expect(screen.getByText('Fail-open breakdown unavailable')).toBeInTheDocument()
    expect(screen.queryByText(/every routed request was scored/i)).not.toBeInTheDocument()
  })

  it('renders measured zero statistics as zero', async () => {
    server.use(http.get(endpoint, () => HttpResponse.json({
      total_edge_rows: 1, scored_rows: 1, fire_rate_pct: 100, distinct_sids: 1,
      avg_score: 0, p50_score: 0, p95_score: 0, max_score: 0,
      scorer_errors: 0, fail_open_rate_pct: 0, top_reasons: [],
      fail_open_breakdown: [], latency: { available: false },
    })))
    cards()

    const avg = (await screen.findByText('Avg Score')).parentElement!
    expect(within(avg).getByText('0.0')).toBeInTheDocument()
    expect(within(avg).getByText('p50 0 · p95 0 · max 0')).toBeInTheDocument()
    expect(screen.getByText(/No fail-opens recorded in the last 24h/)).toBeInTheDocument()
  })
})
