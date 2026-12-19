import React from 'react'
import { fireEvent, render, screen, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { UsagePageContent } from '@/app/usage/_sections/UsageClient'
import type { ReportConfiguration } from '@/hooks/useDashboardCards'

const state = vi.hoisted(() => ({ visible: false, loading: false }))

vi.mock('next/navigation', () => ({ useRouter: () => ({ push: vi.fn() }) }))
vi.mock('next-themes', () => ({ useTheme: () => ({ theme: 'light' }) }))
vi.mock('@/hooks/useBootstrap', async () => {
  const { CLOUD_CAPABILITIES } = await import('@/lib/generated/capabilities.generated')
  return {
    useIsDataReady: () => true,
    useCapabilities: () => CLOUD_CAPABILITIES,
  }
})
vi.mock('@/lib/cloud-engine/mode', () => ({ IS_CLOUD_MODE: true, isCloudMode: () => true }))
vi.mock('@/components/AnalyticsCard', () => ({
  useInViewOnce: () => state.visible,
  AnalyticsCard: ({ children }: { children: React.ReactNode }) => <div data-testid="estimator">{children}</div>,
}))
vi.mock('@/app/usage/_sections/UsageStatCards', () => ({
  UsageStatCards: () => null,
  BreakdownTable: () => null,
}))
vi.mock('@/app/usage/_sections/UsageHelp', () => ({ CostEstimatorHelp: () => null }))
vi.mock('next/dynamic', () => ({
  default: () => function DynamicComponent() {
    const [value, setValue] = React.useState('')
    return <input aria-label="test edit" value={value} onChange={(event) => setValue(event.target.value)} />
  },
}))
vi.mock('@tanstack/react-query', () => ({
  useQuery: ({ queryKey }: { queryKey: unknown[] }) => {
    if (queryKey[1] === 'prefill-full') return { isLoading: state.loading, isError: false }
    if (queryKey[1] === 'prefill-rates') return { data: {} }
    return {}
  },
}))

describe('usage estimator prefill', () => {
  it('keeps edits when the deferred prefill starts and finishes', () => {
    state.visible = false
    state.loading = false
    const props = {
      startTime: null,
      endTime: null,
      activeServiceId: 'service',
      config: { effectiveInterval: '1 hour' } as ReportConfiguration,
      setChartInterval: vi.fn(),
    }
    const { rerender } = render(<UsagePageContent {...props} />)
    const input = within(screen.getByTestId('estimator')).getByRole('textbox', { name: 'test edit' })
    fireEvent.change(input, { target: { value: '1000000' } })
    state.visible = true
    state.loading = true
    rerender(<UsagePageContent {...props} />)
    expect(within(screen.getByTestId('estimator')).getByRole('textbox')).toHaveValue('1000000')
    state.loading = false
    rerender(<UsagePageContent {...props} />)
    expect(within(screen.getByTestId('estimator')).getByRole('textbox')).toHaveValue('1000000')
  })
})
