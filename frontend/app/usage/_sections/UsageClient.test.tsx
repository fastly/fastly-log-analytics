import React from 'react'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { UsagePageContent } from './UsageClient'
import type { ReportConfiguration } from '@/hooks/useDashboardCards'

const queryState = vi.hoisted(() => ({
  prefillRates: { data: undefined as unknown, isError: false, error: null as Error | null },
}))

vi.mock('next/navigation', () => ({ useRouter: () => ({ push: vi.fn() }) }))
vi.mock('next-themes', () => ({ useTheme: () => ({ theme: 'light' }) }))
vi.mock('@/hooks/useBootstrap', () => ({
  useIsDataReady: () => true,
  useCapabilities: () => ({ edition: 'cloud' }),
}))
vi.mock('@/stores/filterStore', () => ({
  useServiceStore: (sel: (s: { services: [] }) => unknown) => sel({ services: [] }),
  useFilterStore: (sel: (s: { relativeRange: null; isAutoRange: false }) => unknown) =>
    sel({ relativeRange: null, isAutoRange: false }),
}))
vi.mock('@/components/AnalyticsCard', () => ({
  useInViewOnce: () => false,
  AnalyticsCard: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}))
vi.mock('./UsageStatCards', () => ({
  UsageStatCards: () => null,
  BreakdownTable: () => null,
}))
vi.mock('./UsageChartsGrid', () => ({
  UsageChartsGrid: () => null,
}))
vi.mock('./UsageHelp', () => ({ CostEstimatorHelp: () => null }))
vi.mock('next/dynamic', () => ({
  default: () => () => null,
}))
vi.mock('@tanstack/react-query', () => ({
  useQuery: ({ queryKey }: { queryKey: unknown[] }) => {
    if (queryKey[1] === 'prefill-rates') return queryState.prefillRates
    return { data: undefined, isLoading: false, isFetching: false, error: null, isError: false }
  },
}))

const props = {
  startTime: '2026-12-25T00:00:00Z',
  endTime: '2026-12-25T01:00:00Z',
  activeServiceId: 'svc-1',
  config: { effectiveInterval: '1 hour' } as ReportConfiguration,
  setChartInterval: vi.fn(),
}

describe('UsagePageContent prefillRates banners', () => {
  it('renders an alert banner when prefill/rates fails', () => {
    queryState.prefillRates = {
      data: undefined,
      isError: true,
      error: new Error('rates endpoint failed'),
    }
    render(<UsagePageContent {...props} />)
    expect(screen.getByRole('alert')).toHaveTextContent(/default list rates/i)
    expect(screen.getByRole('alert')).toHaveTextContent(/rates endpoint failed/)
  })

  it('renders a status banner when prefill/rates includes an unavailable reason', () => {
    queryState.prefillRates = {
      data: { reason: 'settings_unavailable' },
      isError: false,
      error: null,
    }
    render(<UsagePageContent {...props} />)
    expect(screen.getByText(/Billing rates incomplete \(settings_unavailable\)/)).toHaveAttribute('role', 'status')
  })
})
