import * as React from 'react'
import { describe, it, expect, vi } from 'vitest'
import { render, screen, fireEvent } from '@testing-library/react'
import { CommandPalette } from '../../components/CommandPalette'
import { useRouter } from 'next/navigation'

vi.mock('next/navigation', () => ({
  useRouter: vi.fn(),
}))

describe('CommandPalette', () => {
  it('opens on cmd+k', () => {
    const push = vi.fn()
    vi.mocked(useRouter).mockReturnValue({ push } as unknown as ReturnType<typeof useRouter>)

    render(<CommandPalette />)
    expect(screen.queryByPlaceholderText('Type a command or search...')).not.toBeInTheDocument()

    fireEvent.keyDown(document, { key: 'k', metaKey: true })
    expect(screen.getByPlaceholderText('Type a command or search...')).toBeInTheDocument()
  })

  it('does not open when typing in input', () => {
    render(
      <div>
        <input data-testid="input" />
        <CommandPalette />
      </div>
    )
    const input = screen.getByTestId('input')
    input.focus()
    fireEvent.keyDown(document, { key: 'k', metaKey: true })
    expect(screen.queryByPlaceholderText('Type a command or search...')).not.toBeInTheDocument()
  })
})
