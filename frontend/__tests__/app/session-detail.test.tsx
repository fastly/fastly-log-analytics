import { fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { NuqsTestingAdapter } from 'nuqs/adapters/testing'
import { afterEach, expect, it, vi } from 'vitest'
import SessionDetailPage from '@/app/sessions/detail/page'
import { analyzeTrace } from '@/app/sessions/detail/trace'
import SessionDetailModal from '@/components/SessionDetailModal'
import { setCloudModeRuntime } from '@/lib/cloud-engine/mode'

const { post, routerPush } = vi.hoisted(() => ({ post: vi.fn(), routerPush: vi.fn() }))
let search = 'token=session-key&service=selected-service'

vi.mock('next/navigation', () => ({
  useSearchParams: () => new URLSearchParams(search),
  usePathname: () => '/sessions/detail',
  useRouter: () => ({ push: routerPush }),
}))
vi.mock('@/hooks/useBootstrap', async (original) => ({
  ...await original<typeof import('@/hooks/useBootstrap')>(),
  useEffectiveServiceId: () => 'fallback-service',
  useBootstrapResolved: () => true,
}))
vi.mock('@/lib/api', async (original) => ({
  ...await original<typeof import('@/lib/api')>(),
  client: { POST: post },
}))
vi.mock('@/components/DataTable', () => ({
  DataTable: ({ data }: { data: { timestamp: string; status?: number }[] }) => (
    <ol aria-label="Request records">
      {data.filter((row) => row.status !== undefined).map((row) => <li key={`${row.timestamp}:${row.status}`}>{row.status}</li>)}
    </ol>
  ),
  PopLabel: ({ code }: { code?: string | null }) => <span>{code || '—'}</span>,
}))
vi.mock('@/app/streaming/_sections/StreamingClient', () => ({}))

afterEach(() => {
  search = 'token=session-key&service=selected-service'
  post.mockReset()
  setCloudModeRuntime(false)
  sessionStorage.clear()
})

function openPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><SessionDetailPage /></QueryClientProvider>)
}

function request(at: number, status: number, overrides = {}) {
  return {
    timestamp: new Date(Date.UTC(2026, 10, 18, 19, 0, at)).toISOString(),
    status, url: '/checkout', host: 'store.example', method: 'GET', edge: '1',
    ...overrides,
  }
}

it('orders equivalent timestamp formats stably and puts invalid times last in the trace', () => {
  const trace = analyzeTrace([
    request(2, 202),
    request(0, 200, { timestamp: '2026-11-18T20:00:00+01:00' }),
    request(0, 201),
    request(0, 203, { timestamp: 'invalid' }),
  ])
  expect(trace.requests.map(({ row }) => row.status)).toEqual([200, 201, 202, 203])
})

it('uses the link service and filters evidence without confusing shield success with recovery', async () => {
  post.mockResolvedValue({
    data: {
      columns: ['timestamp', 'status', 'url', 'host', 'method', 'edge'],
      data: [
        request(29, 200, { elapsed: 100_000 }),
        request(13, 200, { edge: '0' }),
        request(12, 503, { elapsed: 18_000_000 }),
        request(15, 200, { host: 'other.example' }),
        request(18, 502),
      ],
    },
  })
  openPage()
  const recovery = await screen.findByRole('button', { name: /later 2xx started at \+17s/i })
  expect(post).toHaveBeenCalledWith('/api/sessions/detail', expect.objectContaining({
    body: { session_token: 'session-key' },
    headers: { 'x-service-id': 'selected-service' },
  }))
  fireEvent.click(recovery)
  expect(within(screen.getByRole('list', { name: 'Request records' })).getAllByRole('listitem')
    .map((item) => item.textContent)).toEqual(['503', '502', '200'])
})

it('does not request data without a token', () => {
  search = ''
  openPage()
  expect(screen.getByRole('status')).toHaveTextContent('No session token')
  expect(post).not.toHaveBeenCalled()
})

it('cannot report a clean session from capped rows with no logged status', async () => {
  post.mockResolvedValue({
    data: { columns: ['timestamp'], data: Array.from({ length: 500 }, (_, i) => ({ timestamp: request(i, 0).timestamp })) },
  })
  openPage()
  expect(await screen.findByText('Partial data')).toBeInTheDocument()
  expect(screen.getByText('No HTTP statuses were logged.')).toBeInTheDocument()
  expect(screen.queryByText(/no HTTP errors observed/i)).not.toBeInTheDocument()
})

it.each([
  [false, 'Session Details', '/sessions/detail?token=key%2B%2F&service=selected-service'],
  [true, 'Stream Details', '/sessions/stream?token=key%2B%2F&service=selected-service'],
])('uses the right modal link for is_streaming=%s', (isStreaming, label, href) => {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  post.mockResolvedValue({ data: { columns: [], data: [] } })
  render(
    <QueryClientProvider client={client}>
      <NuqsTestingAdapter>
        <SessionDetailModal
          selectedSession={{
            ip: '192.0.2.1', session_token: 'key+/', session_start: request(12, 200).timestamp,
            session_end: request(29, 200).timestamp, is_streaming: isStreaming, req_count: 2, flagged: false,
          }}
          activeServiceId="selected-service" setSelectedSession={vi.fn()} data={undefined}
          labels={[]} labelBySid={new Map()} onFlagged={vi.fn()}
        />
      </NuqsTestingAdapter>
    </QueryClientProvider>,
  )
  expect(screen.getByRole('link', { name: label })).toHaveAttribute('href', href)
  expect(screen.queryByRole('link', { name: isStreaming ? 'Session Details' : 'Stream Details' })).not.toBeInTheDocument()
})

it('keeps edge requests from both editions when the modal is filtered to edge only', async () => {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  post.mockResolvedValue({
    data: {
      columns: ['timestamp', 'status', 'edge'],
      data: [
        request(1, 200, { edge: true }),
        request(2, 201, { edge: 'True' }),
        request(3, 202, { edge: '1' }),
        request(4, 403, { edge: 'False' }),
        request(5, 404, { edge: '0' }),
        request(6, 405, { edge: null }),
      ],
    },
  })
  render(
    <QueryClientProvider client={client}>
      <NuqsTestingAdapter searchParams="?edge_only=true">
        <SessionDetailModal
          selectedSession={{
            ip: '192.0.2.1', session_token: 'key', session_start: request(1, 200).timestamp,
            session_end: request(6, 405).timestamp, is_streaming: false, req_count: 6, flagged: false,
          }}
          activeServiceId="selected-service" setSelectedSession={vi.fn()} data={undefined}
          labels={[]} labelBySid={new Map()} onFlagged={vi.fn()}
        />
      </NuqsTestingAdapter>
    </QueryClientProvider>,
  )
  expect(await screen.findByText('200')).toBeInTheDocument()
  expect(within(screen.getByRole('list', { name: 'Request records' })).getAllByRole('listitem')
    .map((item) => item.textContent)).toEqual(['200', '201', '202'])
})

it('uses the durable token link directly across tabs in Cloud mode without sessionStorage ref indirection', async () => {
  setCloudModeRuntime(true)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const token = 'fls_durable_cloud_token'
  post.mockResolvedValue({ data: { columns: ['status'], data: [request(12, 200)] } })
  const modal = render(
    <QueryClientProvider client={client}>
      <NuqsTestingAdapter>
        <SessionDetailModal
          selectedSession={{
            ip: '192.0.2.xxx', session_token: token, session_start: request(12, 200).timestamp,
            session_end: request(12, 200).timestamp, is_streaming: false, req_count: 1, flagged: false,
          }}
          activeServiceId="selected-service" setSelectedSession={vi.fn()} data={undefined}
          labels={[]} labelBySid={new Map()} onFlagged={vi.fn()}
        />
      </NuqsTestingAdapter>
    </QueryClientProvider>,
  )
  const link = screen.getByRole('link', { name: 'Session Details' })
  const href = link.getAttribute('href') ?? ''
  expect(href).toBe(`/sessions/detail?token=${encodeURIComponent(token)}&service=selected-service`)
  expect(href).not.toContain('192.0.2')
  modal.unmount()
  post.mockClear()
  search = href.split('?')[1]
  openPage()
  expect(await screen.findByRole('heading', { name: 'Request trace' })).toBeInTheDocument()
  expect(post).toHaveBeenCalledWith('/api/sessions/detail', expect.objectContaining({ body: { session_token: token } }))
})

it('does not request data when a stale ?ref parameter is passed without ?token', () => {
  search = 'ref=00000000-0000-4000-8000-000000000000&service=selected-service'
  const client = new QueryClient()
  render(<QueryClientProvider client={client}><SessionDetailPage /></QueryClientProvider>)
  expect(screen.getByRole('status')).toHaveTextContent('No session token')
  expect(post).not.toHaveBeenCalled()
})
