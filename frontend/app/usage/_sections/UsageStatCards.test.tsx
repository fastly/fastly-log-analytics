import React from 'react'
import { render, screen, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { UsageStatCards } from './UsageStatCards'

vi.mock('@/hooks/useBootstrap', () => ({
  useCapabilities: () => ({ edition: 'cloud' }),
}))

const baseProps = {
  storage: undefined,
  loadingStorage: false,
  errorStorage: null,
  loadingOps: false,
  errorOps: null,
  loadingBw: false,
  errorBw: null,
  isFetchingAny: false,
  isLoadingInitial: false,
  totalClassA: 12_300,
  totalClassB: 45_600,
  totalKvClassA: 2_100,
  totalKvClassB: 89_400,
  totalBwGB: 1,
  rateA: 0.0025,
  rateB: 0.0004,
  rateBPer10k: 0.004,
  rateKvA: 6.5,
  rateKvB: 0.55,
  rateEgress: 0.12,
  rateStorage: 0.02,
  activeServiceId: 'svc-1',
  onNavigateToAdmin: vi.fn(),
  operationsSource: 'local',
  operationsComplete: true,
}

function cardByTitle(title: string) {
  const el = screen.getByText(title).closest('[data-slot="card"]')
  if (!el) throw new Error(`Card not found for title: ${title}`)
  return within(el as HTMLElement)
}

describe('UsageStatCards operations cards', () => {
  it('shows FOS and KV counts separately with their own rates', () => {
    render(<UsageStatCards {...baseProps} />)

    const classA = cardByTitle('Class A Ops (period)')
    expect(classA.getByText('FOS')).toBeTruthy()
    expect(classA.getByText('KV')).toBeTruthy()
    expect(classA.getByText('12.3K')).toBeTruthy()
    expect(classA.getByText('2.1K')).toBeTruthy()
    expect(classA.getByText('$0.0025/1k')).toBeTruthy()
    expect(classA.getByText('$6.5/1M')).toBeTruthy()

    const classB = cardByTitle('Class B Ops (period)')
    expect(classB.getByText('FOS')).toBeTruthy()
    expect(classB.getByText('KV')).toBeTruthy()
    expect(classB.getByText('45.6K')).toBeTruthy()
    expect(classB.getByText('89.4K')).toBeTruthy()
    expect(classB.getByText('$0.004/10k')).toBeTruthy()
    expect(classB.getByText('$0.55/1M')).toBeTruthy()
  })

  it('keeps KV counts visible when FOS operations are incomplete', () => {
    const note = 'Local Object Storage operation ledger is incomplete or disabled for this range.'
    render(
      <UsageStatCards
        {...baseProps}
        operationsComplete={false}
        operationsNote={note}
      />,
    )

    const classA = cardByTitle('Class A Ops (period)')
    expect(classA.getByText('Unavailable')).toBeTruthy()
    expect(classA.getByText('2.1K')).toBeTruthy()
    expect(classA.getByText(note)).toBeTruthy()

    const classB = cardByTitle('Class B Ops (period)')
    expect(classB.getByText('Unavailable')).toBeTruthy()
    expect(classB.getByText('89.4K')).toBeTruthy()
    expect(classB.getByText(note)).toBeTruthy()
  })

  it('labels cron-derived FOS totals as estimated while keeping KV exact', () => {
    render(
      <UsageStatCards
        {...baseProps}
        operationsComplete={false}
        operationsProvenance={['cron_runs']}
        operationsNote="Estimated from cron runs because the Object Storage operation ledger is empty."
      />,
    )

    const classA = cardByTitle('Class A Ops (period)')
    expect(classA.getByText('Est. 12.3K')).toBeTruthy()
    expect(classA.getByText('2.1K')).toBeTruthy()

    const classB = cardByTitle('Class B Ops (period)')
    expect(classB.getByText('Est. 45.6K')).toBeTruthy()
    expect(classB.getByText('89.4K')).toBeTruthy()
  })

  it('marks KV unavailable independently when KV billing is absent', () => {
    render(
      <UsageStatCards
        {...baseProps}
        totalKvClassA={null}
        totalKvClassB={null}
      />,
    )

    const classA = cardByTitle('Class A Ops (period)')
    expect(classA.getByText('12.3K')).toBeTruthy()
    expect(classA.getByText('Unavailable')).toBeTruthy()

    const classB = cardByTitle('Class B Ops (period)')
    expect(classB.getByText('45.6K')).toBeTruthy()
    expect(classB.getByText('Unavailable')).toBeTruthy()
  })

  it('labels partial storage in amber instead of green and surfaces incomplete object counts and bytes', () => {
    const { rerender } = render(
      <UsageStatCards
        {...baseProps}
        storage={{
          _is_cached: false,
          live_bytes: 1000,
          live_files: 1,
          deleted_bytes: 0,
          deleted_bytes_complete: false,
          deleted_bytes_provenance: 'fos_usage_incomplete',
          quarantine_bytes: 0,
          total_billed_bytes: 1000,
          total_billed_gb_hours: 0,
          live_billed_gb_hours: 0,
          deleted_billed_gb_hours: 0,
          minimum_billed_gb_hours: 0,
          storage_billing_complete: false,
          storage_billing_provenance: ['high-scale:incomplete_lifecycle'],
          incomplete_rows: 138,
          incomplete_bytes: 69_700,
          archive_bytes: 0,
          archive_objects: 0,
          archive_expired_bytes: 0,
          compaction_deleted_bytes: 0,
          total_files: 1,
          total_bytes: 1000,
          rum_bytes: 0,
          regular_log_bytes: 0,
          processed_request_bytes: 0,
          processed_rum_bytes: 0,
          processed_objects: 0,
          raw_logs_deleted: true,
          start: '2026-12-01T00:00:00Z',
          end: '2026-12-02T00:00:00Z',
        }}
      />,
    )

    const storageCard = cardByTitle('Storage Impact (Period)')
    const headline = storageCard.getByText('0.00 GB-hrs')
    expect(headline.className).not.toContain('text-green-600')
    expect(headline.className).toContain('text-amber')
    expect(storageCard.getByText('Partial (138 missing objects, 69.7 KB)')).toBeTruthy()
    expect(cardByTitle('Estimated Incurred Cost').getByText(/Partial storage cost — 138 missing objects, 69\.7 KB/)).toBeTruthy()

    rerender(
      <UsageStatCards
        {...baseProps}
        storage={{
          _is_cached: false,
          live_bytes: 1000,
          live_files: 1,
          deleted_bytes: 0,
          deleted_bytes_complete: false,
          deleted_bytes_provenance: 'cloud:fos_usage',
          quarantine_bytes: 0,
          total_billed_bytes: 1000,
          total_billed_gb_hours: 4.25,
          live_billed_gb_hours: 4.25,
          deleted_billed_gb_hours: 0,
          minimum_billed_gb_hours: 0,
          storage_billing_complete: false,
          storage_billing_provenance: ['cloud:fos_usage'],
          archive_bytes: 0,
          archive_objects: 0,
          archive_expired_bytes: 0,
          compaction_deleted_bytes: 0,
          total_files: 1,
          total_bytes: 1000,
          rum_bytes: 0,
          regular_log_bytes: 0,
          processed_request_bytes: 0,
          processed_rum_bytes: 0,
          processed_objects: 0,
          raw_logs_deleted: true,
          start: '2026-12-01T00:00:00Z',
          end: '2026-12-02T00:00:00Z',
        }}
      />,
    )

    const fallbackStorageCard = cardByTitle('Storage Impact (Period)')
    expect(fallbackStorageCard.getByText('4.25 GB-hrs').className).not.toContain('text-green-600')
    expect(fallbackStorageCard.getByText('Partial — incomplete lifecycle data')).toBeTruthy()
  })

  it('explains $0.00 CDN delivery when usage is within the prorated free tier', () => {
    render(
      <UsageStatCards
        {...baseProps}
        highScale
        localStorageGbHours={10}
        bandwidthComplete
        totalBwGB={1.25}
        totalCdnRequests={500}
        coveredDays={7}
      />,
    )

    const costCard = cardByTitle('Estimated Incurred Cost')
    expect(costCard.getByText('$0.00 (within prorated free tier: 1.25 / 23.3 GB)')).toBeTruthy()
  })
})
