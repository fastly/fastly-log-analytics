// @vitest-environment jsdom
import type { ComponentProps } from 'react'
import type Link from 'next/link'
import { render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'
import { InsightItemRow } from '@/components/Insights/InsightCard'
import type { InsightCardData } from '@/types/api'

const { prefetch } = vi.hoisted(() => ({ prefetch: vi.fn() }))
vi.mock('next/link', () => ({
  default: ({ href, prefetch: enabled, children, target, rel }: ComponentProps<typeof Link>) => {
    if (enabled !== false) prefetch(href)
    return <a href={String(href)} target={target} rel={rel}>{children}</a>
  },
}))

it('keeps filtered investigation links usable without prefetching dashboard routes per row', () => {
  const insight: InsightCardData = {
    id: 'error_spikes',
    title: 'Error spikes',
    description: 'Elevated error rates',
    severity: 'critical',
    summary: 'Two URLs',
    items: ['/orders', '/users'].map(label => ({
      label, current_val: 40, severity: 'critical', baseline_label: 'baseline',
      investigate_url: `/dashboard?service=test&url=${encodeURIComponent(label)}`,
      meta: { requests: 100, errors: 40, filters: { url: label } },
    })),
  }
  render(<>{insight.items.map((item, index) => <InsightItemRow key={item.label} insight={insight} index={index} />)}</>)
  const links = screen.getAllByRole('link', { name: /Investigate/ })
  expect(links.map(link => link.getAttribute('href'))).toEqual(insight.items.map(item => item.investigate_url))
  expect(links.every(link => link.getAttribute('target') === '_blank')).toBe(true)
  expect(prefetch).not.toHaveBeenCalled()
})
