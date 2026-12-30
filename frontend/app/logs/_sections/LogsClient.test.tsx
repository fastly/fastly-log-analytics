import '@testing-library/jest-dom/vitest'
import React from 'react'
import { render, screen, waitFor } from '@testing-library/react'
import { QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { createTestQueryClient } from '@/__tests__/helpers/page-smoke'

const state = vi.hoisted(() => ({
  activeServiceId: null as string | null,
  bootstrapSettled: false,
  cloudMode: true,
}))

vi.mock('@tanstack/react-virtual', async () => (await import('@/__tests__/helpers/page-smoke')).reactVirtualModuleMock())

vi.mock('nuqs', () => ({
  parseAsString: {
    withDefault: (def: string) => ({ defaultValue: def }),
  },
  useQueryState: (_key: string, opts: { defaultValue: string }) =>
    React.useState<string>(opts.defaultValue),
}))

const mockGet = vi.fn()

vi.mock('@/lib/api', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/lib/api')>()
  return {
    ...actual,
    client: {
      GET: (...args: unknown[]) => mockGet(...args),
      POST: vi.fn(),
      DELETE: vi.fn(),
    },
    unwrapClient: async (p: Promise<{ data?: unknown; error?: unknown }>) => {
      const res = await p
      if (res.error) throw res.error
      return res.data
    },
  }
})

vi.mock('@/hooks/useBootstrap', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useBootstrap')>()),
  useEffectiveServiceId: () => state.activeServiceId,
  useBootstrap: () => ({ data: undefined }),
  useBootstrapResolved: () => state.bootstrapSettled,
  useBootstrapSettled: () => state.bootstrapSettled,
  useCapabilities: () => ({ edition: state.cloudMode ? 'cloud' : 'high_scale' }),
  useLogFieldsCatalog: () => ({ data: undefined }),
  useMounted: () => true,
}))

vi.mock('@/lib/cloud-engine/mode', () => ({
  IS_CLOUD_MODE: false,
  isCloudMode: () => state.cloudMode,
}))

vi.mock('@/hooks/useSSE', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useSSE')>()),
  useSSE: () => ({
    lines: [],
    status: 'idle',
    error: null,
    start: vi.fn(),
    stop: vi.fn(),
    reset: vi.fn(),
  }),
  useSyncStatus: () => ({ data: undefined }),
  cronCacheBust: vi.fn(),
  useDateFormat: () => ({ full: (d: string) => d, abbr: () => 'UTC' }),
}))

vi.mock('@/components/SSEModal', () => ({
  ControlledSSEModal: () => null,
}))

vi.mock('@/components/ui/scroll-area', () => ({
  ScrollArea: ({ children }: { children: React.ReactNode }) => <div>{children}</div>,
}))

vi.mock('../loading', () => ({
  default: () => <div data-testid="logs-loading">Loading</div>,
}))

vi.mock('@/components/ReportLayout', () => ({
  NoServiceSelected: ({ message }: { message: string }) => <div data-testid="no-service">{message}</div>,
}))

import LogsClient from './LogsClient'

function renderLogs(initialTab?: string) {
  const qc = createTestQueryClient()
  return render(
    <QueryClientProvider client={qc}>
      <LogsClient initialTab={initialTab} />
    </QueryClientProvider>,
  )
}

describe('LogsClient cold-load rendering', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    state.activeServiceId = null
    state.bootstrapSettled = false
    state.cloudMode = true
    mockGet.mockImplementation(async (path: string) => {
      if (path === '/api/cron-runs') {
        return {
          data: {
            service_id: 'svc-1',
            entries: [
              {
                id: 10,
                task: 'request_ingest',
                status: 'success',
                started_at: '2026-11-24T00:00:00Z',
                summary: 'request_ingest: done',
              },
            ],
            total: 1,
            page: 1,
            per_page: 50,
          },
        }
      }
      if (path === '/api/cron-schedule') {
        return {
          data: {
            schedules: [{ task: 'request_ingest', next_run_time: null }],
            clock: null,
          },
        }
      }
      return { data: {} }
    })
  })

  it('renders the cron tab immediately in Cloud mode before bootstrap settles', async () => {
    renderLogs('cron')

    expect(screen.queryByTestId('logs-loading')).not.toBeInTheDocument()
    expect(screen.getByText('Data Management')).toBeInTheDocument()
    await waitFor(() => expect(screen.getByText('request_ingest: done')).toBeInTheDocument())
    expect(mockGet).toHaveBeenCalledWith('/api/cron-runs', expect.anything())
    expect(mockGet).toHaveBeenCalledWith('/api/cron-schedule', expect.anything())
  })

  it('keeps Loading in High-Scale mode before activeServiceId resolves', () => {
    state.cloudMode = false
    renderLogs('cron')

    expect(screen.getByTestId('logs-loading')).toBeInTheDocument()
    expect(mockGet).not.toHaveBeenCalled()
  })

  it('keeps Loading on non-cron tabs in Cloud mode before activeServiceId resolves', () => {
    renderLogs('storage')

    expect(screen.getByTestId('logs-loading')).toBeInTheDocument()
    expect(mockGet).not.toHaveBeenCalled()
  })

  it('renders NoServiceSelected after Cloud bootstrap settles without a service', () => {
    state.bootstrapSettled = true
    renderLogs('cron')

    expect(screen.getByTestId('no-service')).toBeInTheDocument()
    expect(screen.queryByTestId('logs-loading')).not.toBeInTheDocument()
  })
})
