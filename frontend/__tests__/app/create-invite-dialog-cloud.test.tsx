import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { http, HttpResponse } from 'msw/http'
import { describe, expect, it, vi } from 'vitest'
import { server } from '@/__tests__/helpers/msw/handlers'
import { CreateInviteDialog } from '@/app/admin/share/CreateInviteDialog'

vi.mock('@/lib/cloud-engine/mode', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/cloud-engine/mode')>()),
  IS_CLOUD_MODE: true,
  isCloudMode: () => true,
}))

async function createInvite(writeText: (text: string) => Promise<void>) {
  const user = userEvent.setup()
  Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
  server.use(
    http.get('/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [] })),
    http.post('/api/admin/invites', () => HttpResponse.json({ token: 'tok-1' })),
  )
  render(<CreateInviteDialog open onOpenChange={vi.fn()} services={[]} onCreated={vi.fn()} />)
  await user.type(screen.getByLabelText('Display Name'), 'Jane Doe')
  await user.click(screen.getByRole('button', { name: 'Create invite' }))
  await screen.findByTestId('cloud-invite-link-result')
  return user
}

describe('CreateInviteDialog Cloud invite link', () => {
  it('uses shared role vocabulary and posts canonical analyst_masked', async () => {
    let body: unknown
    server.use(
      http.get('/api/admin/share/oauth-providers', () => HttpResponse.json({ providers: [] })),
      http.post('/api/admin/invites', async ({ request }) => {
        body = await request.json()
        return HttpResponse.json({ token: 'tok-1' })
      }),
    )
    const user = userEvent.setup()
    render(<CreateInviteDialog open onOpenChange={vi.fn()} services={[]} onCreated={vi.fn()} />)

    await user.type(screen.getByLabelText('Display Name'), 'Masked Analyst')
    await user.click(screen.getByLabelText('Role'))
    expect(screen.getByText('Admin')).toBeInTheDocument()
    expect(screen.getAllByText('Analyst')).toHaveLength(2)
    await user.click(screen.getByText('Analyst (masked)'))
    await user.click(screen.getByRole('button', { name: 'Create invite' }))

    await waitFor(() => expect(body).toEqual({
      display_name: 'Masked Analyst',
      role: 'analyst_masked',
    }))
  })

  it('shows Copied only after the clipboard write succeeds', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    const user = await createInvite(writeText)
    await user.click(screen.getByRole('button', { name: 'Copy Link' }))
    expect(await screen.findByRole('button', { name: 'Copied' })).toBeInTheDocument()
    expect(writeText).toHaveBeenCalledWith(expect.stringContaining('/share-login?token=tok-1'))
  })

  it('does not show Copied when the clipboard write fails', async () => {
    const writeText = vi.fn().mockRejectedValue(new Error('denied'))
    const user = await createInvite(writeText)
    await user.click(screen.getByRole('button', { name: 'Copy Link' }))
    await waitFor(() => expect(writeText).toHaveBeenCalled())
    expect(screen.getByRole('button', { name: 'Copy Link' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Copied' })).not.toBeInTheDocument()
  })
})
