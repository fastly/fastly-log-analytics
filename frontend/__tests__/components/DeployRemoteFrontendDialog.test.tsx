/**
 * @vitest-environment jsdom
 */
import * as React from 'react'
import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { http, HttpResponse } from 'msw/http'
import { DeployRemoteFrontendDialog } from '@/components/DeployRemoteFrontendDialog/DeployRemoteFrontendDialog'
import { getApiBase } from '@/lib/api'
import { useServiceStore } from '@/stores/filterStore'
import { renderWithQuery, stubMatchMedia, stubPointerCaptureAndScroll } from '@/__tests__/helpers/page-smoke'
import { server } from '@/__tests__/helpers/msw/handlers'

vi.mock('next/navigation', () => ({
  useSearchParams: () => new URLSearchParams('service=svc-secret-999'),
}))

stubMatchMedia()
stubPointerCaptureAndScroll()

const API_BASE = getApiBase()
const OPAQUE_RE = /^fla-[0-9a-f]{24}$/

afterEach(() => {
  server.resetHandlers()
  vi.restoreAllMocks()
})

describe('DeployRemoteFrontendDialog opaque naming', () => {
  it('initializes with a CSPRNG opaque subdomain prefix uncorrelated with service_id and distinct across opens', async () => {
    const user = userEvent.setup()
    const first = renderWithQuery(<DeployRemoteFrontendDialog />)
    await user.click(screen.getByRole('button', { name: /deploy remote frontend/i }))

    const input1 = await screen.findByLabelText(/subdomain prefix/i) as HTMLInputElement
    const prefix1 = input1.value
    expect(prefix1).toMatch(OPAQUE_RE)
    expect(prefix1.length).toBeLessThanOrEqual(63)
    expect(prefix1).not.toContain('svc-secret-999')
    expect(prefix1).not.toContain('secret')
    expect(prefix1).not.toContain('svc')
    expect(prefix1.startsWith('fos-')).toBe(false)
    first.unmount()

    const second = renderWithQuery(<DeployRemoteFrontendDialog />)
    await user.click(screen.getByRole('button', { name: /deploy remote frontend/i }))
    const input2 = await screen.findByLabelText(/subdomain prefix/i) as HTMLInputElement
    const prefix2 = input2.value
    expect(prefix2).toMatch(OPAQUE_RE)
    expect(prefix2).not.toBe(prefix1)
    second.unmount()
  })

  it('preserves explicit user-supplied custom/share domain untouched through check and deploy', async () => {
    const prevActive = useServiceStore.getState().activeServiceId
    useServiceStore.setState({ activeServiceId: 'svc-secret-999' })
    const user = userEvent.setup()
    const captured: {
      checkQuery: URLSearchParams | null
      deployBody: Record<string, unknown> | null
    } = { checkQuery: null, deployBody: null }

    server.use(
      http.get(`${API_BASE}/api/provision/check-domain`, ({ request }) => {
        captured.checkQuery = new URL(request.url).searchParams
        return HttpResponse.json({ available: true })
      }),
      http.post(`${API_BASE}/api/sharing/deploy-frontend`, async ({ request }) => {
        captured.deployBody = (await request.json()) as Record<string, unknown>
        return HttpResponse.json({
          service_id: 'rf-1', version: 1, domain_name: 'share.acme.example', origin_host: '203.0.113.10',
          origin_tls: false, origin_port: 80, origin_tls_detail: 'no verified TLS on 203.0.113.10:443',
        })
      }),
    )

    try {
      renderWithQuery(<DeployRemoteFrontendDialog />)
      await user.click(screen.getByRole('button', { name: /deploy remote frontend/i }))

      await user.click(screen.getByRole('radio', { name: /custom domain/i }))
      const customInput = await screen.findByLabelText(/custom domain name/i) as HTMLInputElement
      expect(customInput.value).toBe('')

      await user.type(customInput, 'share.acme.example')
      expect(customInput.value).toBe('share.acme.example')

      // Re-clicking already-selected Custom Domain must not clobber the user-supplied domain
      await user.click(screen.getByRole('radio', { name: /custom domain/i }))
      expect(customInput.value).toBe('share.acme.example')

      await user.click(screen.getByRole('button', { name: /check domain availability/i }))
      await waitFor(() => expect(screen.getByText(/domain is available/i)).toBeInTheDocument())
      expect(captured.checkQuery?.get('prefix')).toBe('share.acme.example')
      expect(captured.checkQuery?.get('is_custom')).toBe('true')

      await user.click(screen.getByRole('button', { name: /next/i }))
      await user.click(screen.getByRole('button', { name: /next/i }))
      await user.click(screen.getByRole('button', { name: /deploy service/i }))

      await waitFor(() => expect(captured.deployBody).not.toBeNull())
      expect(captured.deployBody?.domain_name).toBe('share.acme.example')
      expect(await screen.findByTestId('origin-tls-mode')).toHaveTextContent(
        'plain HTTP on port 80: no verified TLS on 203.0.113.10:443',
      )
    } finally {
      useServiceStore.setState({ activeServiceId: prevActive })
    }
  })

  it('registers global.ssl.fastly.net while displaying freetls.fastly.net for default subdomains', async () => {
    const prevActive = useServiceStore.getState().activeServiceId
    useServiceStore.setState({ activeServiceId: 'svc-secret-999' })
    const user = userEvent.setup()
    const captured: { deployBody: Record<string, unknown> | null } = { deployBody: null }
    server.use(
      http.get(`${API_BASE}/api/provision/check-domain`, () => HttpResponse.json({ available: true })),
      http.post(`${API_BASE}/api/sharing/deploy-frontend`, async ({ request }) => {
        captured.deployBody = (await request.json()) as Record<string, unknown>
        const registered = String(captured.deployBody.domain_name)
        return HttpResponse.json({
          service_id: 'rf-2',
          version: 1,
          domain_name: registered.replace(/\.global\.ssl\.fastly\.net$/, '.freetls.fastly.net'),
          origin_host: '203.0.113.10',
          origin_tls: true,
          origin_port: 443,
          origin_tls_detail: 'ok',
        })
      }),
    )

    try {
      renderWithQuery(<DeployRemoteFrontendDialog />)
      await user.click(screen.getByRole('button', { name: /deploy remote frontend/i }))
      const input = await screen.findByLabelText(/subdomain prefix/i) as HTMLInputElement
      const prefix = input.value
      expect(screen.getByText('.freetls.fastly.net')).toBeInTheDocument()
      expect(screen.getByText(/Fastly registers/i)).toHaveTextContent(
        `Fastly registers ${prefix}.global.ssl.fastly.net underneath.`,
      )

      await user.click(screen.getByRole('button', { name: /check domain availability/i }))
      await waitFor(() => expect(screen.getByText(/domain is available/i)).toBeInTheDocument())
      await user.click(screen.getByRole('button', { name: /next/i }))
      await user.click(screen.getByRole('button', { name: /next/i }))
      expect(screen.getByText(`${prefix}.freetls.fastly.net`)).toBeInTheDocument()
      await user.click(screen.getByRole('button', { name: /deploy service/i }))
      await waitFor(() => expect(captured.deployBody).not.toBeNull())
      expect(captured.deployBody?.domain_name).toBe(`${prefix}.global.ssl.fastly.net`)
      expect(await screen.findByRole('link', { name: new RegExp(`https://${prefix}\\.freetls\\.fastly\\.net`) })).toBeInTheDocument()
    } finally {
      useServiceStore.setState({ activeServiceId: prevActive })
    }
  })
})
