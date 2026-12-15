import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw/http'
import { describe, expect, it, vi } from 'vitest'

import { CreateInviteDialog } from '@/app/admin/share/CreateInviteDialog'
import { server } from '@/__tests__/helpers/msw/handlers'

const API_BASE = 'http://127.0.0.1:8000'

describe('CreateInviteDialog High-Scale roles', () => {
  it('shows Admin as non-invitable and submits canonical analyst_masked', async () => {
    let body: Record<string, unknown> | undefined
    server.use(
      http.get(`${API_BASE}/api/admin/share/oauth-providers`, () => HttpResponse.json({ providers: [] })),
      http.post(`${API_BASE}/api/admin/share/invites`, async ({ request }) => {
        body = await request.json() as Record<string, unknown>
        return HttpResponse.json({ id: 'invite-1' })
      }),
    )
    const user = userEvent.setup()
    render(
      <CreateInviteDialog
        open
        onOpenChange={vi.fn()}
        services={[{ service_id: 'svc-1', name: 'Service One' }]}
        onCreated={vi.fn()}
      />,
    )

    await user.click(screen.getByLabelText('Role'))
    expect(screen.getByRole('option', { name: 'Admin' })).toHaveAttribute('aria-disabled', 'true')
    await user.click(screen.getByRole('option', { name: 'Analyst (masked)' }))
    await user.type(screen.getByLabelText('Name'), 'Masked Analyst')
    await user.type(screen.getByLabelText('Email'), 'masked@example.com')
    await user.type(screen.getByLabelText('Passcode'), 'safe-passphrase')
    await user.click(screen.getByRole('checkbox', { name: 'Service One' }))
    await user.click(screen.getByRole('button', { name: 'Create invite' }))

    await waitFor(() => expect(body).toMatchObject({
      role: 'analyst_masked',
      pii_policy: { mask_ips: true },
    }))
  })
})
