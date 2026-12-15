import { render, screen, waitFor } from '@testing-library/react'
import { describe, it, expect, vi, beforeEach } from 'vitest'
import { RequestWaterfallDrawer } from '@/components/RequestWaterfallDrawer'

vi.mock('@/hooks/useBootstrap', () => ({
  useEffectiveServiceId: () => 'test-service-123'
}))

describe('RequestWaterfallDrawer', () => {
  beforeEach(() => {
    global.fetch = vi.fn().mockImplementation(() =>
      Promise.resolve({
        ok: true,
        json: () =>
          Promise.resolve({
            found: true,
            waterfall: {
              rid: 'test-rid',
              trace_id: 't123',
              spans: [{ name: 'Edge GET (IAD) [MISS]', category: 'edge', start_ms: 0, duration_ms: 42.5 }],
              vitals: { lcp: { value: 1400, rating: 'good' } },
              errors: [],
              cmcd: {},
            },
          }),
      })
    )
  })

  it('renders loading state then spans and vitals without example.com links', async () => {
    render(<RequestWaterfallDrawer isOpen={true} onClose={() => {}} params={{ rid: 'test-rid' }} />)
    expect(screen.getByText('Loading waterfall...')).toBeInTheDocument()
    await waitFor(() => {
      expect(screen.getByText('Edge GET (IAD) [MISS]')).toBeInTheDocument()
    })
    expect(screen.getByText('42.5 ms')).toBeInTheDocument()
    expect(document.body.innerHTML).not.toContain('example.com')
  })
})
