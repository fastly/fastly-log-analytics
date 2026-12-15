import { fireEvent, render, screen, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { AssetsEfficiencySection, type AssetHelpContent } from '@/app/assets-shield/_sections/AssetsSummaryAndHelp'

const row = (cache_status: string, requests: number) => ({
  asset_type: 'CSS', cache_status, requests, total_bytes: 0, bytes: 0, pct_requests: 0, avg_ttfb_ms: 0,
})

function renderSection(onSelectHelp: (help: AssetHelpContent) => void = () => {}) {
  return render(
    <AssetsEfficiencySection
      breakdown={[{ asset_type: 'CSS', requests: 100, egress_bytes: 0, cache_hit_ratio: 0.5, compression_rate: 0 }]}
      cachePerf={[row('HIT-SYNTH', 25), row('MISS-WAIT', 25), row('HIT-CLUSTER', 25), row('UNKNOWN', 25)]}
      compPerf={[]}
      isLoading={false}
      activeServiceId="svc"
      getTimeQueryString={() => ''}
      getFilterQueryString={() => ''}
      onSelectHelp={onSelectHelp}
    />,
  )
}

describe('AssetsEfficiencySection cache outcomes', () => {
  it('colours each logged cache state by its classified outcome', () => {
    renderSection()
    const card = screen.getByTestId('assets-cache-efficiency-card')
    expect(within(card).getByText('MISS-WAIT').className).toContain('bg-amber-500')
    expect(within(card).getByText('HIT-CLUSTER').className).toContain('bg-emerald-600')
    expect(within(card).getByText('HIT-SYNTH').className).toContain('bg-sky-500')
    expect(within(card).getByText('UNKNOWN').className).toContain('bg-slate-400')
  })

  it('lists outcomes, not invented state names, in the legend', () => {
    renderSection()
    const legend = screen.getByTestId('assets-cache-outcome-legend')
    expect(Array.from(legend.querySelectorAll('span')).map((el) => el.textContent))
      .toEqual(['Hit', 'Miss', 'Pass', 'Synthetic', 'Error', 'Other'])
    expect(screen.queryByText('HIT-SYNTHETIC')).not.toBeInTheDocument()
    expect(screen.queryByText('BYPASS')).not.toBeInTheDocument()
  })

  it('defines the cache hit ratio as hits over hits plus misses', () => {
    const onSelectHelp = vi.fn()
    renderSection(onSelectHelp)
    fireEvent.click(within(screen.getByTestId('assets-cache-efficiency-card')).getByTitle('Click for calculation details'))
    const help = onSelectHelp.mock.calls[0][0] as AssetHelpContent
    expect(help.calculated).toContain('hits ÷ (hits + misses)')
    expect(help.calculated).toContain('PASS, synthetic and error responses are excluded')
    expect(`${help.calculated} ${help.means}`).not.toMatch(/HIT-SYNTHETIC|BYPASS/)
  })
})
