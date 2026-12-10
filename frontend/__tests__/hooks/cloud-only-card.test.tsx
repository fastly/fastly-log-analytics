// @vitest-environment jsdom
import { render, renderHook, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

const state = vi.hoisted(() => ({
  bootstrap: { runtime_mode: 'cloud', active_log_field_ids: ['status', 'extension_cloud_card'] } as Record<string, unknown>,
  fields: [
    { id: 'status', label: 'Status', group: 'A' },
    { id: 'extension_cloud_card', label: 'Cloud Card', group: 'A' },
  ],
  cloudMode: false,
}))

vi.mock('@/lib/generated/catalogMeta.generated', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/lib/generated/catalogMeta.generated')>()
  return {
    ...actual,
    GENERATED_UI_CARD_CATEGORIES: actual.GENERATED_UI_CARD_CATEGORIES.map(category =>
      category.id === 'request'
        ? { ...category, cardIds: [...category.cardIds, 'extension_cloud_card'] }
        : category,
    ),
    GENERATED_TOP_N_CARD_IDS: [...actual.GENERATED_TOP_N_CARD_IDS, 'extension_cloud_card'],
    GENERATED_CLOUD_ONLY_CARD_IDS: ['extension_cloud_card'],
  }
})

vi.mock('@/hooks/useBootstrap', () => ({
  useBootstrap: () => ({ data: state.bootstrap }),
  useLogFieldsCatalog: () => ({ data: { fields: state.fields } }),
  useMounted: () => true,
}))

vi.mock('@/lib/cloud-engine/mode', () => ({
  isCloudMode: () => state.cloudMode,
}))

import { useDashboardCards } from '@/hooks/useDashboardCardDefinitions'
import { CardGrid } from '@/app/dashboard/_sections/DashboardWidgets'

describe('edition-specific dashboard cards', () => {
  it('only registers the Cloud-only field in Cloud, including stale custom card references', () => {
    state.bootstrap = { runtime_mode: 'cloud', active_log_field_ids: ['status', 'extension_cloud_card'] }
    const { result, rerender } = renderHook(() => useDashboardCards())
    expect(result.current.map(card => card.id)).toEqual(['status', 'extension_cloud_card'])

    state.bootstrap = {
      runtime_mode: 'high_scale',
      active_log_field_ids: ['status', 'extension_cloud_card'],
      custom_dashboard_cards: [{ id: 'extension_cloud_card', label: 'Stale card' }],
    }
    rerender()
    expect(result.current.map(card => card.id)).toEqual(['status'])
  })

  it('prefers the declared edition over conflicting runtime flags', () => {
    state.cloudMode = true
    state.bootstrap = {
      capabilities: { edition: 'high_scale' },
      runtime_mode: 'cloud',
      active_log_field_ids: ['status', 'extension_cloud_card'],
    }
    const { result, rerender } = renderHook(() => useDashboardCards())
    expect(result.current.map(card => card.id)).toEqual(['status'])

    state.cloudMode = false
    state.bootstrap = {
      capabilities: { edition: 'cloud' },
      runtime_mode: 'high_scale',
      active_log_field_ids: ['status'],
    }
    rerender()
    expect(result.current).toContainEqual({ id: 'extension_cloud_card', label: 'Cloud Card', inActiveFormat: false })
  })

  it('does not expose a Cloud-only placeholder before bootstrap', () => {
    render(
      <CardGrid
        visibleCardList={[]} isReady={false} isFetchingAggs={false}
        aggregates={null} compareAggregates={null} compareMode={false} topBotsData={null}
        collapsedSections={new Set()} toggleSectionCollapsed={() => {}} onRowClick={() => {}}
      />,
    )
    const section = screen.getByText('Request').closest('section')
    expect(section?.querySelectorAll('[data-empty-placeholder]')).toHaveLength(11)
    expect(section?.textContent).toContain('11')
  })
})
