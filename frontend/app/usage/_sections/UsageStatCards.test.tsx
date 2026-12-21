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
})
