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
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { useBootstrapCacheSelector, useIsAnalyst } from '@/hooks/useBootstrap'
import { useServiceStore } from '@/stores/filterStore'
import { isServiceNavItemVisible } from '@/components/AppLayoutChrome'
import {
  SERVICE_NAV_SPECS,
  SYSTEM_NAV_SPECS,
} from '@/lib/generated/routes.generated'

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

  const cloudMode = isCloudMode()
  const isAnalyst = useIsAnalyst()
  const storeActiveServiceId = useServiceStore((s) => s.activeServiceId)
  const activeFeatureMask = useBootstrapCacheSelector(
    (data) => {
      const svcs =
        (data?.services as Array<{ service_id?: string; cmcd_enabled?: boolean; rum_enabled?: boolean }> | undefined) ??
        []
      const currentId = storeActiveServiceId || (data?.active_service_id as string | undefined)
      const svc = svcs.find((s) => s.service_id === currentId)
      return (svc?.cmcd_enabled === true ? 1 : 0) | (svc?.rum_enabled === true ? 2 : 0)
    },
    0,
  )
  const navItems = React.useMemo(() => {
    const navCtx = {
      cloudMode,
      isAnalyst,
      hasCmcd: (activeFeatureMask & 1) !== 0,
      hasRum: (activeFeatureMask & 2) !== 0,
    }
    return [
      ...SERVICE_NAV_SPECS.filter((item) => isServiceNavItemVisible(item, navCtx)),
      ...SYSTEM_NAV_SPECS.filter(
        (item) =>
          (cloudMode || !item.cloudOnly) &&
          (!isAnalyst || (cloudMode ? item.analystCloudVisible : item.analystVisible)),
      ),
    ]
  }, [cloudMode, isAnalyst, activeFeatureMask])

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogContent className="overflow-hidden p-0 shadow-lg">
        <Command className="[&_[cmdk-group-heading]]:px-2 [&_[cmdk-group-heading]]:font-medium [&_[cmdk-group-heading]]:text-muted-foreground [&_[cmdk-group]:not([hidden])_~[cmdk-group]]:pt-0 [&_[cmdk-group]]:px-2 [&_[cmdk-input-wrapper]_svg]:h-5 [&_[cmdk-input-wrapper]_svg]:w-5 [&_[cmdk-input]]:h-12 [&_[cmdk-item]]:px-2 [&_[cmdk-item]]:py-3 [&_[cmdk-item]_svg]:h-5 [&_[cmdk-item]_svg]:w-5">
          <CommandInput placeholder="Type a command or search..." />
          <CommandList>
            <CommandEmpty>No results found.</CommandEmpty>
            <CommandGroup heading="Navigation">
              {navItems.map((item) => (
                <CommandItem key={item.href} onSelect={() => runCommand(() => router.push(item.href))}>
                  {item.name}
                </CommandItem>
              ))}
            </CommandGroup>
            <CommandSeparator />
          </CommandList>
        </Command>
      </DialogContent>
    </Dialog>
  )
}
