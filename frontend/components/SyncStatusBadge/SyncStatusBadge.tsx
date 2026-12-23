'use client'

import React, { useMemo, useState, type ReactNode } from 'react'
import { AlertTriangle, Check, ChevronsUpDown, CloudDownload, Loader2, Pin, PinOff } from 'lucide-react'
import Link from 'next/link'
import { usePathname } from 'next/navigation'
import { Button, buttonVariants } from '@/components/ui/button'
import { Label } from '@/components/ui/label'
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from '@/components/ui/command'
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover'
import { useServiceStore, useTimezoneStore } from '@/stores/filterStore'
import { useIsAnalyst, useBootstrap, useCapabilities, useMounted } from '@/hooks/useBootstrap'
import { ADMIN_PAGE_PREFIXES } from '@/lib/generated/routes.generated'
import {
  useAdminEventStream,
  useElapsedTime,
  useHeaderBadgeStream,
  useLastSync,
  useLocalStorageString,
  useNowMs,
  useOpenGeneration,
  useSeededReady,
  useSyncStatus,
  type AdminEventChannel,
} from '@/hooks/useSSE'
import { formatCompactDuration, formatCount, formatForInput, formatTimeAgo, parseFromInput, toUTCDate, cn, panelDialogContent, panelDialogHeaderMuted } from "@/lib/utils";
import { queryKeys } from "@/lib/api";

const PREFS_KEY = 'fla-service-switcher-prefs'
const MAX_MRU = 5

interface ServicePrefs {
  pinned: string[]
  mru: string[]
}

function parsePrefs(raw: string | null): ServicePrefs {
  if (!raw) return { pinned: [], mru: [] }
  try {
    const parsed = JSON.parse(raw)
    return {
      pinned: Array.isArray(parsed.pinned) ? parsed.pinned : [],
      mru: Array.isArray(parsed.mru) ? parsed.mru : [],
    }
  } catch {
    return { pinned: [], mru: [] }
  }
}

export function ServiceSwitcher() {
  const [open, setOpen] = React.useState(false)
  const services = useServiceStore((s) => s.services)
  const activeServiceId = useServiceStore((s) => s.activeServiceId)
  const setActiveServiceId = useServiceStore((s) => s.setActiveServiceId)
  const pathname = usePathname()

  const [prefsRaw, writePrefsRaw] = useLocalStorageString(PREFS_KEY)
  const prefs = React.useMemo(() => parsePrefs(prefsRaw), [prefsRaw])
  const savePrefs = React.useCallback((next: ServicePrefs) => writePrefsRaw(JSON.stringify(next)), [writePrefsRaw])

  React.useEffect(() => {
    if (!activeServiceId || prefs.mru[0] === activeServiceId) return
    savePrefs({
      ...prefs,
      mru: [activeServiceId, ...prefs.mru.filter((x) => x !== activeServiceId)].slice(0, MAX_MRU),
    })
  }, [activeServiceId, prefs, savePrefs])

  const activeService = services.find((s) => s.id === activeServiceId)
  const byId = React.useMemo(() => {
    const m = new Map<string, (typeof services)[number]>()
    for (const s of services) m.set(s.id, s)
    return m
  }, [services])

  const pinnedServices = React.useMemo(
    () => prefs.pinned.map((id) => byId.get(id)).filter(Boolean) as typeof services,
    [prefs.pinned, byId],
  )
  const pinnedSet = React.useMemo(() => new Set(prefs.pinned), [prefs.pinned])
  const recentServices = React.useMemo(
    () =>
      prefs.mru
        .filter((id) => !pinnedSet.has(id))
        .map((id) => byId.get(id))
        .filter(Boolean) as typeof services,
    [prefs.mru, pinnedSet, byId],
  )
  const recentSet = React.useMemo(() => new Set(recentServices.map((s) => s.id)), [recentServices])
  const otherServices = React.useMemo(
    () =>
      services
        .filter((s) => !pinnedSet.has(s.id) && !recentSet.has(s.id))
        .slice()
        .sort((a, b) => a.name.localeCompare(b.name)),
    [services, pinnedSet, recentSet],
  )

  const handleSelect = (id: string) => {
    setActiveServiceId(id)
    setOpen(false)
    window.location.assign(`${pathname}?service=${id}`)
  }

  const handleTogglePin = (id: string) => {
    savePrefs({
      ...prefs,
      pinned: prefs.pinned.includes(id)
        ? prefs.pinned.filter((x) => x !== id)
        : [...prefs.pinned, id],
    })
  }

  const renderRow = (
    service: (typeof services)[number],
    opts: { pinned: boolean },
  ) => (
    <CommandItem
      key={service.id}
      value={service.name}
      onSelect={() => handleSelect(service.id)}
      className="group/row flex items-center gap-1 pr-1"
    >
      <Check
        className={cn(
          'mr-2 h-4 w-4 shrink-0',
          activeServiceId === service.id ? 'opacity-100' : 'opacity-0',
        )}
      />
      <span className="truncate flex-1">{service.name}</span>
      <Button
        variant="ghost"
        size="icon"
        aria-label={opts.pinned ? `Unpin ${service.name}` : `Pin ${service.name} to top`}
        title={opts.pinned ? 'Unpin' : 'Pin to top'}
        onClick={(e) => {
          e.stopPropagation()
          handleTogglePin(service.id)
        }}
        className={cn(
          'h-6 w-6 shrink-0 text-muted-foreground hover:text-foreground',
          opts.pinned
            ? 'opacity-90'
            : 'opacity-0 group-hover/row:opacity-60 focus-visible:opacity-100',
        )}
      >
        {opts.pinned ? <Pin className="h-3 w-3" /> : <PinOff className="h-3 w-3" />}
      </Button>
    </CommandItem>
  )

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger
        role="combobox"
        aria-expanded={open}
        aria-label="Active service"
        className={cn(
          buttonVariants({ variant: 'outline' }),
          'w-auto max-w-[60vw] sm:w-[250px] sm:max-w-none justify-between',
        )}
      >
        <span className="flex min-w-0 flex-1 items-center justify-between">
          <span className="truncate">
            {activeService ? activeService.name : 'Select service...'}
          </span>
          <ChevronsUpDown className="ml-2 h-4 w-4 shrink-0 opacity-50" />
        </span>
      </PopoverTrigger>
      <PopoverContent className="w-[260px] p-0">
        <Command>
          <CommandInput placeholder="Search service..." />
          <CommandList>
            <CommandEmpty>No service found.</CommandEmpty>
            {pinnedServices.length > 0 && (
              <CommandGroup heading="Pinned">
                {pinnedServices.map((s) => renderRow(s, { pinned: true }))}
              </CommandGroup>
            )}
            {recentServices.length > 0 && (
              <>
                {pinnedServices.length > 0 && <CommandSeparator />}
                <CommandGroup heading="Recent">
                  {recentServices.map((s) => renderRow(s, { pinned: false }))}
                </CommandGroup>
              </>
            )}
            {otherServices.length > 0 && (
              <>
                {(pinnedServices.length > 0 || recentServices.length > 0) && (
                  <CommandSeparator />
                )}
                <CommandGroup
                  heading={
                    pinnedServices.length > 0 || recentServices.length > 0
                      ? 'All services'
                      : undefined
                  }
                >
                  {otherServices.map((s) => renderRow(s, { pinned: false }))}
                </CommandGroup>
              </>
            )}
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  )
}

interface BackfillRangeModalProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  onStartSync: (range: { start: string; end: string }) => void
}

export function BackfillRangeModal(props: BackfillRangeModalProps) {
  const generation = useOpenGeneration(props.open)
  return <BackfillRangeModalBody key={generation} {...props} />
}

const DATETIME_INPUT_CLASS =
  'flex h-8 w-full rounded-md border border-input bg-background px-3 py-1 text-xs shadow-sm transition-colors placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50 font-mono'

function BackfillRangeModalBody({ open, onOpenChange, onStartSync }: BackfillRangeModalProps) {
  const { timezone } = useTimezoneStore()
  const [range, setRange] = useState<{ start: string; end: string }>({ start: '', end: '' })
  const invalid = !range.start || !range.end || range.start >= range.end

  const handleStartSync = () => {
    if (invalid) return
    onStartSync(range)
    onOpenChange(false)
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className={cn("sm:max-w-xl", panelDialogContent)}>
        <DialogHeader className={panelDialogHeaderMuted}>
          <DialogTitle className="flex items-center gap-2">
            <CloudDownload className="h-5 w-5 text-primary" />
            Backfill Logs
          </DialogTitle>
          <div className="text-sm text-muted-foreground mt-1">
            Re-import raw logs for a specific window, for example to close an ingest gap.
          </div>
        </DialogHeader>

        <div className="flex-1 overflow-y-auto p-6 space-y-4">
          <div className="p-4 border rounded-lg bg-muted/5 grid grid-cols-2 gap-4">
            <div className="space-y-1.5">
              <Label htmlFor="backfill-start" className="text-[10px] font-bold uppercase tracking-wider text-muted-foreground">Start Time</Label>
              <input
                id="backfill-start"
                type="datetime-local"
                step="1"
                value={formatForInput(range.start, timezone)}
                max={formatForInput(range.end, timezone)}
                onChange={(e) => setRange(prev => ({ ...prev, start: parseFromInput(e.target.value, timezone) ?? '' }))}
                className={DATETIME_INPUT_CLASS}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="backfill-end" className="text-[10px] font-bold uppercase tracking-wider text-muted-foreground">End Time</Label>
              <input
                id="backfill-end"
                type="datetime-local"
                step="1"
                value={formatForInput(range.end, timezone)}
                min={formatForInput(range.start, timezone)}
                onChange={(e) => setRange(prev => ({ ...prev, end: parseFromInput(e.target.value, timezone) ?? '' }))}
                className={DATETIME_INPUT_CLASS}
              />
            </div>
          </div>
          <Button onClick={handleStartSync} disabled={invalid} className="w-full h-8 text-xs" variant="default">
            Start Backfill
          </Button>
        </div>
      </DialogContent>
    </Dialog>
  )
}

export function TimeAgo({
  timestamp,
  fallback = null,
}: {
  timestamp: string | null | undefined
  fallback?: ReactNode
}) {
  useNowMs()
  const mounted = useMounted()
  if (!timestamp) return <>{fallback}</>
  if (!mounted) return <>{fallback}</>
  return <>{formatTimeAgo(timestamp)}</>
}

/** Ticking "Ns" / "Nm Ns" elapsed label for a running job. Callers supply the
 *  typography via ``className`` (the tick itself is the shared useNowMs ticker). */
export function LiveElapsed({ startedAt, className }: { startedAt: string; className?: string }) {
  const elapsed = useElapsedTime(startedAt)
  const fmt = elapsed < 60 ? `${elapsed.toFixed(0)}s` : `${Math.floor(elapsed / 60)}m ${Math.floor(elapsed % 60)}s`
  return <span className={className}>{fmt}</span>
}

/** Ticking countdown until ``when`` (or "Disabled" when nullish). */
export function NextRunCountdown({ when }: { when: string | null | undefined }) {
  const nowMs = useNowMs()
  if (!when) return <>Disabled</>
  return <>{formatCompactDuration(Math.floor((toUTCDate(when).getTime() - nowMs) / 1000))}</>
}

const SEED_KEYS = [queryKeys.syncStatus, queryKeys.lastSync] as const

export function SyncStatusBadge() {
  const activeServiceId = useServiceStore(s => s.activeServiceId)

  // Sibling Warning and Cache Mount Race Fix: returning null on the first client
  // render lets us safely and synchronously seed the query cache with empty/placeholder
  // records inside a post-mount useEffect BEFORE we call useSyncStatus / useLastSync.
  // This guarantees that when the inner component mounts and calls those hooks, the cache
  // keys already exist and we never trigger a mid-render QueryCache.build -> add notify
  // update that causes React 19 setState-in-render violations.
  const ready = useSeededReady(activeServiceId, SEED_KEYS, true)

  if (!ready) {
    return <div className="hidden md:block w-[409px] h-7 mr-2 shrink-0" aria-hidden="true" />
  }

  return <SyncStatusBadgeInner />
}

function SyncStatusBadgeInner() {
  const activeServiceId = useServiceStore(s => s.activeServiceId)
  const pathname = usePathname()

  // Bootstrap runs before header queries/streams so `['bootstrap']` is always registered in
  // QueryClient before `useSyncStatus` inspects its pending/settled state, and provides the
  // analyst-safe `header_badge` fallback (/api/sync-status is admin-only -> 403 for analysts).
  const { data: bootstrap } = useBootstrap()
  const headerBadge = bootstrap?.header_badge

  const { data: status } = useSyncStatus()
  const { data: lastSync } = useLastSync()

  const isAnalyst = useIsAnalyst()
  const capabilities = useCapabilities()
  const cloudMode = capabilities.edition === 'cloud'

  // /share-login is the anonymous landing for unauthenticated remote
  // visitors. The header still mounts during the redirect window, but
  // every backend SSE endpoint here will 403 → reconnect-loop without
  // ever delivering an event. Gate the streams off so the activeServiceId
  // (which can linger in zustand across the redirect) doesn't open a
  // burst of failing connections.
  const streamsEnabled = !pathname.startsWith('/share-login')

  // ADR-023: Persistent header mounts one multiplexed admin SSE stream (plus analyst/Cloud log-extents) to avoid HTTP/1.1 tunnel exhaustion.
  useHeaderBadgeStream(streamsEnabled && (isAnalyst || cloudMode))

  // system-metrics only feeds the admin-overview cards (SystemHealthCard,
  // OperationsOverview teasers, MetadataStorageCard, SystemStatus) — add it
  // to the channel set only on the pages that mount those components so we
  // don't run a server-side sampler loop just because the header is on screen.
  // share likewise only feeds the /admin/share dashboard's live tile; gating
  // it here (instead of a second useShareStream connection on that page) keeps
  // /admin/share at ONE SSE connection over the H1 admin tunnel.
  const adminPageMounted = ADMIN_PAGE_PREFIXES.some(
    (prefix) => pathname === prefix || pathname.startsWith(`${prefix}/`),
  )
  const sharePageMounted = pathname.startsWith('/admin/share')
  const adminChannels = useMemo<AdminEventChannel[]>(() => {
    const ch: AdminEventChannel[] = ['sync-status', 'cron-runs']
    if (adminPageMounted) ch.push('system-metrics')
    if (sharePageMounted) ch.push('share')
    return ch
  }, [adminPageMounted, sharePageMounted])
  useAdminEventStream(streamsEnabled && !isAnalyst, adminChannels)

  // a11y (WCAG 4.1.2): announce sync state transitions to screen readers
  // via an sr-only role="status" live region. We only fire on actual
  // state changes (tracked against the previously rendered status) — not on every
  // poll/render — so assistive tech doesn't spam "running" each time the badge re-renders.
  const currentSyncStatus = lastSync?.status ?? null
  const [prevSyncStatus, setPrevSyncStatus] = useState<string | null>(currentSyncStatus)
  const [a11yAnnouncement, setA11yAnnouncement] = useState<string>('')
  if (prevSyncStatus !== currentSyncStatus) {
    setPrevSyncStatus(currentSyncStatus)
    if (currentSyncStatus === 'running') setA11yAnnouncement('Sync started')
    else if (currentSyncStatus === 'error') setA11yAnnouncement('Sync errored')
    else if (prevSyncStatus === 'running' && currentSyncStatus) setA11yAnnouncement('Sync finished')
  }

  if (!activeServiceId) {
    return <div className="hidden md:block w-[409px] h-7 mr-2 shrink-0" aria-hidden="true" />
  }
  if (!status && !headerBadge) {
    return <div className="hidden md:block w-[409px] h-7 mr-2 shrink-0" aria-hidden="true" />
  }

  const activeSvc = bootstrap?.services?.find(s => s.service_id === activeServiceId)
  const isRumEnabled = activeSvc?.rum_enabled ?? false

  // A current snapshot can explicitly clear metrics after a reset; do not
  // fill those clears with older bootstrap values.
  const snapshot = status ?? headerBadge
  const rumMetrics = snapshot?.rum
  const requestMetrics = snapshot?.request

  const rumTotal = rumMetrics?.total_rows ?? 0
  const liveLocalRows = snapshot?.local_rows ?? null
  const requestTotal =
    requestMetrics?.total_rows ??
    (liveLocalRows !== null
      ? (liveLocalRows > rumTotal && rumTotal > 0 ? liveLocalRows - rumTotal : liveLocalRows)
      : null)

  const requestLatestLogAt = snapshot?.request !== undefined
    ? requestMetrics?.latest_log_at ?? null
    : snapshot?.latest_log_at ?? null
  const requestLastSyncAt =
    lastSync?.started_at && requestMetrics?.last_sync_at
      ? (toUTCDate(requestMetrics.last_sync_at).getTime() >= toUTCDate(lastSync.started_at).getTime()
          ? requestMetrics.last_sync_at
          : lastSync.started_at)
      : (requestMetrics?.last_sync_at ?? lastSync?.started_at ?? null)

  const renderStreamRow = (
    label: string,
    latestTs: string | null | undefined,
    totalRows: number | null | undefined,
    lastSyncTs: string | null | undefined,
    isRunning: boolean = false,
    startedAt: string | null | undefined = null,
  ) => {
    return (
      <div key={label} className="flex items-center gap-1 min-w-0 text-[10px]">
        <span className="w-[58px] flex-shrink-0 font-semibold text-muted-foreground whitespace-nowrap">{label}</span>

        {latestTs ? (
          <span className="w-[124px] flex-shrink-0 text-muted-foreground whitespace-nowrap tabular-nums inline-flex items-center gap-1">
            <span className="text-muted-foreground/80 font-normal">latest:</span>
            <TimeAgo timestamp={latestTs} />
          </span>
        ) : (
          <span className="w-[124px] flex-shrink-0 text-muted-foreground whitespace-nowrap inline-flex items-center gap-1">
            <span className="text-muted-foreground/80 font-normal">latest:</span>
            <span>Never</span>
          </span>
        )}

        {totalRows != null && totalRows > 0 ? (
          <span className="w-[110px] flex-shrink-0 text-muted-foreground whitespace-nowrap text-left pr-2 tabular-nums">total: {formatCount(totalRows)}</span>
        ) : (
          <span className="w-[110px] flex-shrink-0 text-muted-foreground whitespace-nowrap text-left pr-2">—</span>
        )}

        {lastSyncTs ? (
          <span className="w-[105px] flex-shrink-0 text-muted-foreground whitespace-nowrap text-[9px] inline-flex items-center justify-start gap-1 tabular-nums">
            <span className="text-muted-foreground/80">sync:</span>
            {isRunning && startedAt ? (
              <span className="inline-flex items-center gap-1 font-semibold text-blue-500 animate-pulse" aria-label="Sync in progress">
                <Loader2 className="h-2.5 w-2.5 animate-spin shrink-0 text-blue-500" aria-hidden="true" />
                <LiveElapsed startedAt={startedAt} className="font-mono text-blue-500 tabular-nums font-medium animate-pulse" />
              </span>
            ) : (
              <TimeAgo timestamp={lastSyncTs} />
            )}
          </span>
        ) : (
          <span className="w-[105px] flex-shrink-0 text-muted-foreground whitespace-nowrap text-[9px] text-left">—</span>
        )}
      </div>
    )
  }

  const lastTickAt = (snapshot as { last_tick_at?: string | null } | undefined)?.last_tick_at ?? null
  const clockIntervalS = (snapshot as { clock_interval_s?: number | null } | undefined)?.clock_interval_s ?? null
  const bundleHealth = (snapshot as {
    bundle_health?: {
      status?: 'ok' | 'delayed' | 'error'
      behind_hours?: number
      stuck_partials?: number
      last_error_code?: string | null
      failing_stages?: string[]
    } | null
  } | undefined)?.bundle_health ?? null
  const bundleStatus = bundleHealth?.status === 'error' || bundleHealth?.status === 'delayed'
    ? bundleHealth.status
    : null
  const bundleTone = bundleStatus === 'error'
    ? 'text-red-600 dark:text-red-500'
    : 'text-amber-700 dark:text-amber-500'
  const bundleTitle = bundleStatus && !isAnalyst
    ? [
        bundleHealth?.behind_hours ? `${bundleHealth.behind_hours}h behind` : null,
        bundleHealth?.stuck_partials ? `${bundleHealth.stuck_partials} stuck partial${bundleHealth.stuck_partials === 1 ? '' : 's'}` : null,
        bundleHealth?.last_error_code ? `error: ${bundleHealth.last_error_code}` : null,
        bundleHealth?.failing_stages?.length ? `failing: ${bundleHealth.failing_stages.join(', ')}` : null,
      ].filter(Boolean).join(' · ') || 'Summary rollups need attention'
    : undefined

  return (
    <div className="hidden md:flex flex-col gap-0.5 min-w-[409px] mr-2 animate-in fade-in zoom-in-95">
      <div className="flex flex-col gap-0.5">
        {renderStreamRow(
          'REQUEST',
          requestLatestLogAt,
          requestTotal,
          requestLastSyncAt ?? lastTickAt,
          lastSync?.status === 'running',
          lastSync?.started_at,
        )}

        {isRumEnabled && renderStreamRow(
          'RUM',
          rumMetrics?.latest_log_at,
          rumMetrics?.total_rows,
          rumMetrics?.last_sync_at ?? lastTickAt,
        )}
        {bundleStatus && (
          isAnalyst ? (
            <span
              className={cn('inline-flex items-center gap-1 text-[10px] font-medium whitespace-nowrap', bundleTone)}
              data-testid="bundle-health-badge"
            >
              <AlertTriangle className="h-2.5 w-2.5 shrink-0" aria-hidden="true" />
              Rollups delayed
            </span>
          ) : (
            <Link
              href="/logs?tab=cron"
              title={bundleTitle}
              className={cn('inline-flex items-center gap-1 text-[10px] font-medium whitespace-nowrap hover:underline w-fit', bundleTone)}
              data-testid="bundle-health-badge"
            >
              <AlertTriangle className="h-2.5 w-2.5 shrink-0" aria-hidden="true" />
              {bundleStatus === 'error' ? 'Rollups error' : 'Rollups delayed'}
            </Link>
          )
        )}
      </div>
      {clockIntervalS != null && (
        <span className="sr-only" data-clock-interval={clockIntervalS}>
          Autonomous clock interval: {clockIntervalS}s
        </span>
      )}

      <span role="status" aria-live="polite" className="sr-only">
        {a11yAnnouncement}
      </span>
    </div>
  )
}
