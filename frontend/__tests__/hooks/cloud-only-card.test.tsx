// @vitest-environment jsdom
import { act, render, renderHook, screen } from '@testing-library/react'
import { useSyncExternalStore } from 'react'
import { hydrateRoot } from 'react-dom/client'
import { renderToString } from 'react-dom/server'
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
  useEffectiveServiceId: () => (state.bootstrap as { active_service_id?: string | null } | undefined)?.active_service_id ?? null,
  useNgwafCapability: (bootstrap?: { ngwaf_configured?: boolean }) => bootstrap?.ngwaf_configured ?? null,
  useLogFieldsCatalog: () => ({ data: { fields: state.fields } }),
  useMounted: () => useSyncExternalStore(() => () => {}, () => true, () => false),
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

  it('renders a Cloud-only card on the server when bootstrap declares Cloud', () => {
    state.bootstrap = {
      capabilities: { edition: 'cloud' },
      active_log_field_ids: ['status', 'extension_cloud_card'],
    }
    state.cloudMode = false
    function Cards() {
      return <div>{useDashboardCards().map(card => card.id).join(',')}</div>
    }
    expect(renderToString(<Cards />)).toContain('status,extension_cloud_card')
  })

  it('hydrates when the legacy runtime-mode fallback differs on server and client', async () => {
    state.bootstrap = { active_log_field_ids: ['status', 'extension_cloud_card'] }
    state.cloudMode = false
    function Cards() {
      return <div>{useDashboardCards().map(card => card.id).join(',')}</div>
    }

    const markup = renderToString(<Cards />)
    expect(markup).toContain('status')
    expect(markup).not.toContain('extension_cloud_card')
    const container = document.createElement('div')
    container.innerHTML = markup
    state.cloudMode = true
    const errors: unknown[] = []
    let root: ReturnType<typeof hydrateRoot> | undefined
    try {
      await act(async () => {
        root = hydrateRoot(container, <Cards />, { onRecoverableError: error => errors.push(error) })
      })
      expect(errors).toEqual([])
      expect(container.textContent).toBe('status,extension_cloud_card')
    } finally {
      await act(async () => root?.unmount())
      state.cloudMode = false
    }
  })
})
