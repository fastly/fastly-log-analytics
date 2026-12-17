import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { CloudCostCalculator } from '@/components/CostCalculator/CloudCostCalculator'
import { DEFAULT_COMPACTION, DEFAULT_INPUTS, DEFAULT_UNITS, LIST_PRICE_RATES, type UnitCosts } from '@/lib/cloud-engine/usage/estimate'

import { CostCalculator } from '@/components/CostCalculator/CostCalculator'

vi.mock('next/navigation', () => ({
  useRouter: () => ({ push: vi.fn() }),
}))

describe('Cloud cost calculator', () => {
  it.each([
    ['Cloud', () => <CloudCostCalculator />],
    ['High-Scale', () => <CostCalculator />],
  ])('links to Admin instead of duplicating pricing and minimum billing settings in %s', (_edition, makeCalculator) => {
    render(makeCalculator())
    expect(screen.getByRole('link', { name: /update pricing in admin/i })).toHaveAttribute('href', expect.stringContaining('/admin'))
    expect(screen.queryByText('Pricing')).not.toBeInTheDocument()
    expect(screen.queryByText('Delivery Billing Zone')).not.toBeInTheDocument()
    expect(screen.queryByText('Minimum Charge per Object')).not.toBeInTheDocument()
    expect(screen.getByText('What generates operations')).toBeInTheDocument()
  })

  it('uses the configured minimum billed days from the measured prefill', () => {
    const { rerender } = render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, minBilledDays: 60 },
    }} />)
    const storage = screen.getByText('Object Storage').closest('[data-estimate-line]')!
    const before = storage.textContent
    rerender(<CloudCostCalculator prefillData={{ inputs: { ...DEFAULT_INPUTS, minBilledDays: 30 } }} />)
    expect(storage.textContent).not.toBe(before)
  })

  it('uses the configured minimum in the High-Scale footprint label', async () => {
    render(<CostCalculator prefillData={{ min_billed_days: 60 } as never} />)
    expect(await screen.findByText('Billed footprint')).toBeInTheDocument()
    expect(screen.getByText(/minimum of 60 days/)).toBeInTheDocument()
  })

  it('renders the unified layout matching High-Scale plus Cloud platform rows', () => {
    render(<CloudCostCalculator />)
    expect(screen.getByText('Your Traffic & Config')).toBeInTheDocument()
    expect(screen.queryByText('Minimum Charge per Object')).not.toBeInTheDocument()
    expect(screen.queryByText('Pricing')).not.toBeInTheDocument()
    expect(screen.queryByText('Pricing (per 1,000 ops)')).not.toBeInTheDocument()
    expect(screen.queryByText('Delivery Billing Zone')).not.toBeInTheDocument()
    expect(screen.getByText('What generates operations')).toBeInTheDocument()
    expect(screen.getByText('Monthly Estimate Breakdown')).toBeInTheDocument()
    expect(screen.getByText('Volume Estimates')).toBeInTheDocument()

    expect(screen.getByText('Object Storage')).toBeInTheDocument()
    const storage = screen.getByText('Object Storage').closest('[data-estimate-line]') as HTMLElement
    expect(storage).toHaveTextContent(/Storage\s*\$/)
    expect(storage).toHaveTextContent(/Class A\s*\$/)
    expect(storage).toHaveTextContent(/Class B\s*\$/)
    const delivery = screen.getByText('CDN delivery').closest('[data-estimate-line]') as HTMLElement
    expect(delivery).toHaveTextContent(/Egress\s*\$/)
    expect(delivery).toHaveTextContent(/Requests\s*\$/)
    expect(screen.getByText('Compute (app + worker)')).toBeInTheDocument()
    expect(screen.getByText('KV Store')).toBeInTheDocument()
    expect(screen.getByText('Secret Store')).toBeInTheDocument()
  })

  it('breaks down object storage by data type and configured operation rates', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, rumPageviewsPerDay: 20_000 },
      rates: { ...LIST_PRICE_RATES, class_a_rate_per_1k: 0.003, class_b_rate_per_10k: 0.005 },
      rumEnabled: true,
    }} />)
    const storage = screen.getByText('Object Storage').closest('[data-estimate-line]') as HTMLElement
    expect(storage).toHaveTextContent(/Raw logs: .* GB-mo/)
    expect(storage).toHaveTextContent(/Parquet: .* GB-mo/)
    expect(storage).toHaveTextContent(/RUM: (?!0\.00)[\d.]+ GB-mo/)
    expect(storage).toHaveTextContent(/A .* @ \$0\.003\/1k/)
    expect(storage).toHaveTextContent(/B .* @ \$0\.0005\/1k/)
  })

  it('lets users edit the share of edge requests the session scorer sees', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, edgeOnly: false, edgeRequestsPerDay: 1_000_000, scorerSharePct: 50 },
      units: { ...DEFAULT_UNITS, scorerKvBPerRequest: 0.2, scorerKvAPerDay: 1, scorerVcpuMsPerRequest: 0.5 },
    }} />)
    // The scorer's measured per-request KV and vCPU reach the estimate; other units stay canonical.
    expect(screen.getByText(/A 30 · B 3,000,000 matrix reads/)).toBeInTheDocument()
    expect(screen.getByText(/7,500,000 vCPU ms/)).toBeInTheDocument()
    expect(screen.getByText('CDN delivery').closest('[data-estimate-line]')).toHaveTextContent('Scorer bandwidth unavailable')
    expect(screen.getByText('Partial Estimated Monthly Cost')).toBeInTheDocument()
    const share = screen.getByRole('spinbutton', { name: 'Edge requests scored (%)' })
    expect(share).toHaveValue(50)
    expect(screen.getByRole('spinbutton', { name: 'Edge requests per day' })).toHaveValue(1_000_000)
    expect(screen.getByText(/15,000,000 reqs \(50% of edge requests\)/)).toBeInTheDocument()

    fireEvent.change(share, { target: { value: '20' } })
    expect(screen.getByText(/6,000,000 reqs \(20% of edge requests\)/)).toBeInTheDocument()
  })

  it('includes measured scorer bandwidth in delivery', () => {
    const inputs = { ...DEFAULT_INPUTS, edgeRequestsPerDay: 1_000_000, scorerSharePct: 50 }
    const { rerender } = render(<CloudCostCalculator prefillData={{ inputs }} />)
    const delivery = screen.getByText('CDN delivery').closest('[data-estimate-line]')!
    const before = delivery.textContent
    rerender(<CloudCostCalculator prefillData={{
      inputs,
      units: { ...DEFAULT_UNITS, scorerBandwidthBytesPerRequest: 1000 },
    }} />)
    expect(delivery.textContent).not.toBe(before)
  })

  it('keeps what-if edits without displaying a complete estimate while prefill is pending', () => {
    const { rerender } = render(<CloudCostCalculator pending />)
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Total requests per day' }), { target: { value: '456' } })
    expect(screen.queryByText('Total Estimated Monthly Cost')).not.toBeInTheDocument()
    rerender(<CloudCostCalculator prefillData={{ inputs: DEFAULT_INPUTS }} />)
    expect(screen.getByRole('spinbutton', { name: 'Total requests per day' })).toHaveValue(456)
    expect(screen.getByText('Total Estimated Monthly Cost')).toBeInTheDocument()
  })

  it('hides the scored-share input when session scoring is off', () => {
    render(<CloudCostCalculator prefillData={{ inputs: { ...DEFAULT_INPUTS } }} />)
    expect(screen.queryByRole('spinbutton', { name: 'Edge requests scored (%)' })).not.toBeInTheDocument()
    expect(screen.queryByText('Compute (session scorer)')).not.toBeInTheDocument()
  })

  it('marks the total partial when scorer billing is unavailable', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS },
      scorerUnavailable: 'attached_scorer_discovery_unavailable',
    }} />)
    expect(screen.getByText(/Scorer costs are unavailable and not included/)).toBeInTheDocument()
    expect(screen.getByText('Partial Estimated Monthly Cost')).toBeInTheDocument()
  })

  it('drops stale what-if scorer costs when measurements become unavailable', () => {
    const { rerender } = render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, scorerSharePct: 50 },
      units: { ...DEFAULT_UNITS, scorerKvBPerRequest: 0.2, scorerKvAPerDay: 1, scorerVcpuMsPerRequest: 0.5 },
    }} />)
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Edge requests scored (%)' }), { target: { value: '80' } })
    rerender(<CloudCostCalculator prefillData={{ inputs: DEFAULT_INPUTS, scorerUnavailable: 'request_failed' }} />)
    expect(screen.queryByText('Compute (session scorer)')).not.toBeInTheDocument()
    expect(screen.getByText('Partial Estimated Monthly Cost')).toBeInTheDocument()
  })

  it('explains that monthly free allowances are not verified', () => {
    render(<CloudCostCalculator />)
    expect(screen.getByText(/Free allowances are account-wide assumptions/)).toBeInTheDocument()
  })

  it('falls back for a null rate without replacing an explicit zero rate', () => {
    const prefillData = {
      inputs: {
        ...DEFAULT_INPUTS,
        logPeriodS: 1,
        filesPerPeriod: 109,
        requestsPerDay: 500_000_000,
        edgeRequestsPerDay: 500_000_000,
      },
      measuredInputs: { filesPerPeriod: true as const },
    }
    const { rerender } = render(<CloudCostCalculator prefillData={prefillData} />)
    const total = screen.getByText('Total Estimated Monthly Cost').parentElement?.nextElementSibling
    const reference = total?.textContent
    rerender(<CloudCostCalculator prefillData={prefillData} rates={{ compute_request_rate_per_million: null }} />)
    expect(total?.textContent).toBe(reference)
    rerender(<CloudCostCalculator prefillData={prefillData} rates={{ compute_request_rate_per_million: 0 }} />)
    expect(total?.textContent).not.toBe(reference)
  })

  it('uses live request volume and configured rates while keeping expected canonical unit costs', () => {
    const noisyUnits = Object.fromEntries(Object.keys(DEFAULT_UNITS).map((key) => [key, 999_999])) as unknown as UnitCosts
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, requestsPerDay: 250_000, edgeRequestsPerDay: 200_000 },
      units: { ...noisyUnits, deliveryGbPerDay: 500 },
      compaction: { ...DEFAULT_COMPACTION, enabled: false },
      measuredInputs: { requestsPerDay: true, edgeRequestsPerDay: true },
      measuredUnits: { deliveryGbPerDay: true },
      rates: { ...LIST_PRICE_RATES, secret_rate_per_month: 7 },
    }} />)
    expect(screen.getByRole('spinbutton', { name: 'Total requests per day' })).toHaveValue(250_000)
    expect(screen.getByText(/Pre-filled with this service's live request volume/)).toBeInTheDocument()
    const delivery = screen.getByText('CDN delivery').closest('[data-estimate-line]') as HTMLElement
    expect(delivery).not.toHaveTextContent(/15,0\d\d GB/)
    const secretsRow = screen.getByText('Secret Store').closest('[data-estimate-line]') as HTMLElement
    expect(secretsRow).toHaveTextContent('1 secrets')
    expect(secretsRow).not.toHaveTextContent('$7.00')
    expect(screen.queryByText(/ClickHouse/)).not.toBeInTheDocument()
  })

  it('uses the configured delivery rate in the estimate', () => {
    const data = {
      inputs: { ...DEFAULT_INPUTS, edgeOnly: true, requestsPerDay: 50_000_000, edgeRequestsPerDay: 50_000_000 },
    }
    const { rerender } = render(<CloudCostCalculator prefillData={data} rates={{ cdn_egress_rate_per_gb: 0.08 }} />)
    const delivery = screen.getByText('CDN delivery').closest('[data-estimate-line]') as HTMLElement
    const before = delivery.textContent
    rerender(<CloudCostCalculator prefillData={data} rates={{ cdn_egress_rate_per_gb: 0.18 }} />)
    expect(delivery.textContent).not.toBe(before)
  })

  it('uses measured compressed and uncompressed bytes per line', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, gzBytesPerLine: 100, rawBytesPerGzByte: 12 },
      measuredInputs: { gzBytesPerLine: true, rawBytesPerGzByte: true },
    }} />)
    const field = screen.getByRole('spinbutton', { name: 'Average bytes per log line' })
    expect(field).toHaveValue(1200)
    expect(screen.getByText('Est. log line size (.zst compressed)').parentElement).toHaveTextContent('100 B')
  })

  it('keeps the estimated uncompressed size when only compressed bytes were measured', () => {
    render(<CloudCostCalculator estimatedBytesPerLine={900} prefillData={{
      inputs: { ...DEFAULT_INPUTS, gzBytesPerLine: 300 },
      measuredInputs: { gzBytesPerLine: true },
    }} />)
    expect(screen.getByRole('spinbutton', { name: 'Average bytes per log line' })).toHaveValue(900)
    expect(screen.getByText('Est. log line size (.zst compressed)').parentElement).toHaveTextContent('300 B')
  })

  it('preserves a user-edited line size when measurements refresh', () => {
    const prefillData = {
      inputs: { ...DEFAULT_INPUTS, gzBytesPerLine: 100, rawBytesPerGzByte: 12 },
      measuredInputs: { gzBytesPerLine: true as const, rawBytesPerGzByte: true as const },
    }
    const { rerender } = render(<CloudCostCalculator prefillData={prefillData} />)
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Average bytes per log line' }), { target: { value: '800' } })
    rerender(<CloudCostCalculator prefillData={{
      ...prefillData,
      inputs: { ...prefillData.inputs, gzBytesPerLine: 200 },
    }} />)
    expect(screen.getByRole('spinbutton', { name: 'Average bytes per log line' })).toHaveValue(800)
  })

  it('scales stored bytes with the uncompressed line size', () => {
    render(<CloudCostCalculator />)
    const storage = () => screen.getByText('Object Storage').closest('[data-estimate-line]')!.querySelector('li')!.textContent
    const field = screen.getByRole('spinbutton', { name: 'Average bytes per log line' }) as HTMLInputElement
    const before = storage()
    fireEvent.change(field, { target: { value: String(Number(field.value) * 4) } })
    expect(storage()).not.toBe(before)
  })

  it('uses configured-fields estimatedBytesPerLine and scales storage accordingly', () => {
    const { rerender } = render(<CloudCostCalculator />)
    const defaultField = screen.getByRole('spinbutton', { name: 'Average bytes per log line' })
    expect(defaultField).toHaveValue(1320)
    const defaultStorage = screen.getByText('Object Storage').closest('[data-estimate-line]')!.textContent

    rerender(<CloudCostCalculator estimatedBytesPerLine={2640} />)
    expect(screen.getByRole('spinbutton', { name: 'Average bytes per log line' })).toHaveValue(2640)
    expect(screen.getByText('Object Storage').closest('[data-estimate-line]')!.textContent).not.toBe(defaultStorage)
  })

  it('scales edge requests with total requests for edge-only logging', () => {
    render(<CloudCostCalculator prefillData={{ inputs: { ...DEFAULT_INPUTS, edgeOnly: true } }} />)
    const total = screen.getByText('Total Estimated Monthly Cost').parentElement?.nextElementSibling
    const before = total?.textContent
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Total requests per day' }), {
      target: { value: String(DEFAULT_INPUTS.requestsPerDay * 10) },
    })
    expect(total?.textContent).not.toBe(before)
  })

  it('hides log nodes / fan-out from the UI while still auto-deriving expected node fan-out from traffic', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, edgeOnly: true, requestsPerDay: 200_000, edgeRequestsPerDay: 200_000 },
    }} />)
    expect(screen.queryByText('Log nodes / fan-out')).not.toBeInTheDocument()
    const total = screen.getByText('Total Estimated Monthly Cost').parentElement?.nextElementSibling
    const before = total?.textContent
    fireEvent.change(screen.getByRole('spinbutton', { name: 'Total requests per day' }), { target: { value: '800000' } })
    expect(total?.textContent).not.toBe(before)
  })

  it('exposes Auto-delete raw .zst logs after ingest matching High-Scale and updates storage when toggled', () => {
    render(<CloudCostCalculator prefillData={{
      inputs: { ...DEFAULT_INPUTS, retentionDays: 90, deleteAfter: true },
    }} />)
    const toggle = screen.getByRole('switch', { name: 'Auto-delete raw .zst logs after ingest' })
    expect(toggle).toHaveAttribute('aria-checked', 'true')
    const storage = () => screen.getByText('Object Storage').closest('[data-estimate-line]')!.textContent
    const before = storage()
    fireEvent.click(toggle)
    expect(toggle).toHaveAttribute('aria-checked', 'false')
    expect(storage()).not.toBe(before)
  })

})
