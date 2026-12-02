'use client'

import * as React from 'react'
import { useRouter } from 'next/navigation'
import { Dialog, DialogContent } from '@/components/ui/dialog'
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from '@/components/ui/command'

export function CommandPalette() {
  const [open, setOpen] = React.useState(false)
  const router = useRouter()

  React.useEffect(() => {
    const down = (e: KeyboardEvent) => {
      if (e.key === 'k' && (e.metaKey || e.ctrlKey)) {
        if (
          document.activeElement?.tagName === 'INPUT' ||
          document.activeElement?.tagName === 'TEXTAREA' ||
          (document.activeElement as HTMLElement)?.isContentEditable
        ) {
          return
        }
        e.preventDefault()
        setOpen((open) => !open)
      }
    }
    document.addEventListener('keydown', down)
    return () => document.removeEventListener('keydown', down)
  }, [])

  const runCommand = React.useCallback((command: () => void) => {
    setOpen(false)
    command()
  }, [])

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent className="overflow-hidden p-0 shadow-lg">
        <Command className="[&_[cmdk-group-heading]]:px-2 [&_[cmdk-group-heading]]:font-medium [&_[cmdk-group-heading]]:text-muted-foreground [&_[cmdk-group]:not([hidden])_~[cmdk-group]]:pt-0 [&_[cmdk-group]]:px-2 [&_[cmdk-input-wrapper]_svg]:h-5 [&_[cmdk-input-wrapper]_svg]:w-5 [&_[cmdk-input]]:h-12 [&_[cmdk-item]]:px-2 [&_[cmdk-item]]:py-3 [&_[cmdk-item]_svg]:h-5 [&_[cmdk-item]_svg]:w-5">
          <CommandInput placeholder="Type a command or search..." />
          <CommandList>
            <CommandEmpty>No results found.</CommandEmpty>
            <CommandGroup heading="Navigation">
              <CommandItem onSelect={() => runCommand(() => router.push('/dashboard'))}>
                Dashboard
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/insights'))}>
                Insights
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/query'))}>
                Query
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/sessions'))}>
                Sessions
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/rum'))}>
                RUM
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/logs'))}>
                Logs
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/security'))}>
                Security
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/performance'))}>
                Performance
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/casebooks'))}>
                Casebooks
              </CommandItem>
              <CommandItem onSelect={() => runCommand(() => router.push('/admin'))}>
                Admin
              </CommandItem>
            </CommandGroup>
            <CommandSeparator />
          </CommandList>
        </Command>
      </DialogContent>
    </Dialog>
  )
}
