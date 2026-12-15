/**
 * @vitest-environment jsdom
 */
import { partial, renderWithQueryClient, stubPointerCaptureAndScroll, stubResizeObserver } from '@/__tests__/helpers/page-smoke'
import { cleanup, waitFor } from '@testing-library/react'
import { afterEach, beforeAll, expect, test, vi } from 'vitest'
import { AppLayout } from '@/components/AppLayout'
import { useBootstrap } from '@/hooks/useBootstrap'
import { usePathname } from 'next/navigation'
import type { BootstrapResponse } from '@/types/api'

const { engineCalls } = vi.hoisted(() => ({ engineCalls: [] as string[] }))

vi.mock('@/lib/cloud-engine/mode', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/cloud-engine/mode')>()),
  IS_CLOUD_MODE: true,
}))
vi.mock('@/lib/cloud-engine/dashboard/client', () => ({
  prewarmDashboardEngine: () => engineCalls.push('prewarm-duckdb'),
  prewarmDuckDB: () => engineCalls.push('prewarm-duckdb'),
  prewarmRollupWorker: () => engineCalls.push('prewarm-rollup'),
  setDashboardCacheIdentity: async (identity: string) => {
    if (!engineCalls.includes(`identity:${identity}`)) engineCalls.push(`identity:${identity}`)
  },
}))
vi.mock('@/lib/cloud-engine/telemetry/sources', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/cloud-engine/telemetry/sources')>()),
  syncOpsCacheForSession: vi.fn(async () => undefined),
}))
vi.mock('next/navigation', async () => (await import('../helpers/page-smoke')).navigationModuleMock('/insights'))
vi.mock('@/hooks/useBootstrap', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useBootstrap')>()),
  useBootstrap: vi.fn(),
  useUrlServiceSync: vi.fn(),
  useIsAnalyst: () => false,
  useEnforceMaskedFilters: vi.fn(),
}))
vi.mock('@/components/FilterBar/FilterBar', () => ({ FilterBar: () => <div>FilterBar</div> }))
vi.mock('@/components/SyncStatusBadge/SyncStatusBadge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/components/SyncStatusBadge/SyncStatusBadge')>()),
  ServiceSwitcher: () => <div>ServiceSwitcher</div>,
  SyncStatusBadge: () => <div>SyncStatusBadge</div>,
}))
vi.mock('@/components/DebugPanel', () => ({ DebugPanel: () => <div>DebugPanel</div> }))

beforeAll(() => {
  stubResizeObserver()
  stubPointerCaptureAndScroll()
  if (!Element.prototype.getAnimations) Element.prototype.getAnimations = () => []
})
afterEach(cleanup)

async function renderSignedIn(pathname: string) {
  engineCalls.length = 0
  vi.mocked(usePathname).mockReturnValue(pathname)
  vi.mocked(useBootstrap).mockReturnValue(partial<ReturnType<typeof useBootstrap>>({ isLoading: true }))
  const view = renderWithQueryClient(<AppLayout><div>Content</div></AppLayout>)

  vi.mocked(useBootstrap).mockReturnValue(partial<ReturnType<typeof useBootstrap>>({
    data: {
      runtime_mode: 'cloud',
      user: { id: 'u1', role: 'admin' },
      services: [{ service_id: 'svc-1', name: 'Service' }],
    } as unknown as BootstrapResponse,
    dataUpdatedAt: 1,
    isSuccess: true,
    isLoading: false,
  }))
  view.rerender(<AppLayout><div>Content</div></AppLayout>)
}

test('prewarms only the rollup worker (not DuckDB WASM) on /dashboard after session cache identity is set', async () => {
  await renderSignedIn('/dashboard')
  await waitFor(() => expect(engineCalls).toEqual(['identity:u1:admin', 'prewarm-rollup']))
})

test('leaves DuckDB cold on rollup-worker routes and prewarms it only on raw-scan routes', async () => {
  for (const pathname of ['/origin', '/insights', '/network', '/fastly-value']) {
    await renderSignedIn(pathname)
    await waitFor(() => expect(engineCalls).toEqual(['identity:u1:admin', 'prewarm-rollup']))
    cleanup()
  }
  await renderSignedIn('/query')
  await waitFor(() => expect(engineCalls).toEqual(['identity:u1:admin', 'prewarm-duckdb']))
})
