'use client'

import * as React from 'react'
import { useEffect, useState } from 'react'
import { HydrationBoundary, QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { DehydratedState } from '@tanstack/react-query'
import dynamic from 'next/dynamic'
import { usePathname } from 'next/navigation'
import { useReportWebVitals } from 'next/web-vitals'
import { NuqsAdapter } from 'nuqs/adapters/next/app'
import { getInitialDocumentSearch, hydrateFilterStoreFromUrl } from '@/lib/utils'
import { getApiBase } from '@/lib/api'
import { useBootstrap } from '@/hooks/useBootstrap'
import { useServiceStore } from '@/stores/filterStore'
import { useTimezoneStore } from '@/stores/filterStore'
import { useDebugStore } from '@/stores/filterStore'
import { setActiveServiceCookie } from '@/lib/utils'
import { publishCloudService } from '@/lib/cloud-engine/readiness'
import { clearLegacyBrowserStorage } from '@/lib/cloud-engine/legacy-storage'

// ADR-023: SSR-safe useSyncExternalStore reload-loop breaker halts deployment-skew reload storms by unmounting the app subtree.

const STORAGE_KEY = '__reload_loop_history'
const WINDOW_MS = 60_000
// Same-path hard loads within WINDOW_MS before we treat it as a loop. A 6–11s
// reload cadence reaches this in ~40–65s; a human almost never hard-reloads one
// page 6× in a minute, and the fallback is dismissible if they do.
const THRESHOLD = 6

type Entry = { t: number; path: string }

function readHistory(): Entry[] {
  try {
    const parsed = JSON.parse(sessionStorage.getItem(STORAGE_KEY) ?? '[]')
    return Array.isArray(parsed) ? parsed : []
  } catch {
    return []
  }
}

function clearHistory() {
  try {
    sessionStorage.removeItem(STORAGE_KEY)
  } catch {
    /* sessionStorage unavailable (private mode / disabled) — nothing to clear */
  }
}

function currentLoadKey(): string {
  const pathname = window.location.pathname
  return pathname + (getInitialDocumentSearch(pathname) ?? window.location.search)
}

// Record one document load. Called from subscribe() (once per mount); the
// snapshot below re-reads sessionStorage after subscription, so the freshly
// recorded load is reflected without a manual notification.
function recordLoad() {
  try {
    const now = Date.now()
    const path = currentLoadKey()
    const recent = readHistory().filter((e) => now - e.t < WINDOW_MS)
    recent.push({ t: now, path })
    sessionStorage.setItem(STORAGE_KEY, JSON.stringify(recent))
  } catch {
  }
}

function subscribe() {
  recordLoad()
  return () => {}
}

function getClientSnapshot(): boolean {
  try {
    const now = Date.now()
    const path = currentLoadKey()
    const recent = readHistory().filter((e) => now - e.t < WINDOW_MS)
    return recent.filter((e) => e.path === path).length >= THRESHOLD
  } catch {
    return false
  }
}

function getServerSnapshot(): boolean {
  return false
}

export function ReloadLoopGuard({ children }: { children: React.ReactNode }) {
  const tripped = React.useSyncExternalStore(subscribe, getClientSnapshot, getServerSnapshot)
  const [dismissed, setDismissed] = React.useState(false)

  if (tripped && !dismissed) {
    return (
      <ReloadLoopFallback
        onRefresh={() => {
          clearHistory()
          window.location.reload()
        }}
        onContinue={() => {
          clearHistory()
          setDismissed(true)
        }}
      />
    )
  }

  return <>{children}</>
}

function ReloadLoopFallback({
  onRefresh,
  onContinue,
}: {
  onRefresh: () => void
  onContinue: () => void
}) {
  return (
    <div role="alert" aria-live="assertive" className="flex min-h-screen items-center justify-center p-6">
      <div className="flex w-full max-w-md flex-col items-start gap-3 rounded-lg border border-amber-500/30 bg-amber-500/10 p-6">
        <h1 className="text-base font-semibold text-foreground">This page kept reloading</h1>
        <p className="text-sm text-muted-foreground">
          It reloaded several times in a row — usually because a new version was
          deployed while this tab was open. Refresh to load the latest version.
        </p>
        <div className="flex gap-2">
          <button
            type="button"
            onClick={onRefresh}
            className="rounded-md bg-primary px-3 py-1.5 text-sm font-medium text-primary-foreground hover:opacity-90"
          >
            Refresh now
          </button>
          <button
            type="button"
            onClick={onContinue}
            className="rounded-md border border-input bg-background px-3 py-1.5 text-sm font-medium hover:bg-accent hover:text-accent-foreground"
          >
            Continue anyway
          </button>
        </div>
      </div>
    </div>
  )
}

// ADR-023: Persisted Zustand stores use skipHydration and rehydrate in a post-mount effect to prevent React #418 SSR mismatches.
export function StoreHydrator() {
  useEffect(() => {
    useServiceStore.persist.rehydrate()
    useDebugStore.persist.rehydrate()

    // Sync cookie with the rehydrated activeServiceId (Zustand persist bypasses setters)
    const activeServiceId = useServiceStore.getState().activeServiceId
    if (activeServiceId) {
      setActiveServiceCookie(activeServiceId)
    }

    // URL parameter overrides localStorage activeServiceId if present.
    // This fixes the bug where reloading or deep-linking to a page with
    // a service in the query parameter (such as on stream detail or dashboard)
    // would be incorrectly overwritten by the previously active service in localStorage.
    if (typeof window !== 'undefined') {
      const params = new URLSearchParams(window.location.search)
      const urlService = params.get('service')
      if (urlService) {
        useServiceStore.getState().setActiveServiceId(urlService)
      }
    }

    publishCloudService(useServiceStore.getState().activeServiceId)
    const unsubscribeService = useServiceStore.subscribe((state, previous) => {
      if (state.activeServiceId !== previous.activeServiceId) publishCloudService(state.activeServiceId)
    })

    // Timezone: rehydrate the persisted mode/zone, then re-resolve the
    // live system zone on every mount while mode is 'system'. Doing this
    // post-mount means it never contradicts the server's deterministic
    // 'UTC' default. A user who picked an explicit zone (mode: 'manual')
    // keeps exactly that zone — this never overwrites it.
    useTimezoneStore.persist.rehydrate()
    if (useTimezoneStore.getState().mode === 'system') {
      try {
        useTimezoneStore
          .getState()
          .setSystemTimezone(Intl.DateTimeFormat().resolvedOptions().timeZone)
      } catch {
      }
    }
    clearLegacyBrowserStorage().catch((error) => console.warn('Legacy flp browser storage cleanup failed', error))
    return unsubscribeService
  }, [])

  return null
}

/**
 * Wires Next.js's web-vitals callback to POST /api/web-vitals.
 *
 * Sends LCP / INP / CLS / FCP / TTFB deltas via `navigator.sendBeacon` when
 * available so unload events survive, falling back to `fetch(..., { keepalive: true })`.
 * Backend logs via structlog and appends to the bounded JSONL web-vitals sink
 * (`backend/routers/web_vitals.py`) with no PostgreSQL write.
 */
export function WebVitalsReporter() {
  const pathname = usePathname()
  const { data: bootstrap } = useBootstrap()

  // Collection is opt-in on the backend (WEB_VITALS_COLLECT), mirrored into
  // bootstrap.settings.web_vitals_enabled. When off we skip the POST entirely
  // so a disabled deployment sees zero web-vitals traffic — no beacons, no
  // access-log lines. Read through a ref so the captured useReportWebVitals
  // callback always sees the latest value: bootstrap resolves a tick after
  // first paint, and the callback is registered once on mount.
  const enabledRef = React.useRef(false)
  const webVitalsEnabled = Boolean(bootstrap?.settings?.web_vitals_enabled)
  React.useEffect(() => {
    enabledRef.current = webVitalsEnabled
  }, [webVitalsEnabled])

  const pathnameRef = React.useRef(pathname)
  React.useEffect(() => {
    pathnameRef.current = pathname
  }, [pathname])

  const disabledRef = React.useRef(false)
  const sentKeysRef = React.useRef<Set<string>>(new Set())

  const handleReportWebVitals = React.useCallback((metric: Parameters<Parameters<typeof useReportWebVitals>[0]>[0]) => {
    if (disabledRef.current) return
    if (!enabledRef.current) return
    const dedupeKey = `${metric.name}:${metric.id}:${metric.value}`
    if (sentKeysRef.current.has(dedupeKey)) return
    sentKeysRef.current.add(dedupeKey)
    const body = {
      id: metric.id,
      name: metric.name,
      value: metric.value,
      rating: metric.rating,
      pathname: pathnameRef.current,
      navigation_type: metric.navigationType,
      delta: metric.delta,
    }
    const json = JSON.stringify(body)
    const url = `${getApiBase()}/api/web-vitals`

    try {
      // sendBeacon is fire-and-forget and survives the unload that
      // hides the page right after the final metric fires.
      if (typeof navigator !== 'undefined' && 'sendBeacon' in navigator) {
        const blob = new Blob([json], { type: 'application/json' })
        const ok = navigator.sendBeacon(url, blob)
        if (ok) return
      }
      // Fallback for browsers that returned false from sendBeacon
      // (quota / unsupported content-type / strict-mode bfcache).
      void fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: json,
        // Keep alive across unload — chrome / firefox honor this; safari
        // best-effort.
        keepalive: true,
      }).then((res) => {
        if (res.status === 401 || res.status === 403) {
          disabledRef.current = true
        }
      }).catch(() => {})
    } catch {
      // Telemetry is fire-and-forget; never let a failed report break
      // the page that triggered it.
    }
  }, [])

  useReportWebVitals(handleReportWebVitals)

  return null
}

// ADR-023: Hydrate filterStore from the URL at client module load before React renders so initial query keys never double-fetch.
if (typeof window !== 'undefined') {
  hydrateFilterStoreFromUrl()
}

const ReactQueryDevtools = dynamic(
  () => import('@tanstack/react-query-devtools').then(m => ({ default: m.ReactQueryDevtools })),
  { ssr: false }
)

interface QueryProviderProps {
  children: React.ReactNode
  // Optional React Query dehydrated state from a server component
  // (typically app/layout.tsx). When present, the client cache is
  // seeded on first mount so hooks like useBootstrap find data
  // already cached and skip their first network fetch entirely.
  dehydratedState?: DehydratedState | null
}

export default function QueryProvider({ children, dehydratedState }: QueryProviderProps) {

  const [queryClient] = useState(() => new QueryClient({
    defaultOptions: {
      queries: {
        // staleTime: queries stay fresh for 5 min after fetch so repeat route
        // navigations render immediately from cache without a refetch.
        staleTime: 5 * 60 * 1000,
        // gcTime: keep cached data in memory for 5 min after the last
        // subscriber unmounts. Without this React Query drops the
        // cache the moment a page unmounts, so navigating away and
        // back pays a cold fetch even within seconds. 5 min covers
        // typical click-back behaviour without bloating memory.
        gcTime: 5 * 60 * 1000,
        refetchOnWindowFocus: false,
        // ADR-023: Never retry 4xx; cap 5xx/network retries at 2 (3 for transient 503 pool-busy) with capped exponential backoff.
        retry: (failureCount: number, error: unknown) => {
          // NO_SERVICE sentinel from lib/api.ts: retrying re-throws the
          // same sentinel until the activeService store transitions and
          // the queryKey changes (which is what refires the query). Retry
          // is pure waste and visibly extends the "loading" interval on
          // service-switch.
          if ((error as { code?: string } | null)?.code === 'NO_SERVICE') return false
          const status = (error as { response?: { status?: number } } | null)?.response?.status
          if (status !== undefined && status >= 400 && status < 500) return false
          const busy = (error as { busy?: boolean } | null)?.busy === true
          if (busy) return failureCount < 3
          return failureCount < 2
        },
        retryDelay: (attemptIndex: number) =>
          Math.min(1000 * 2 ** attemptIndex, 8000),
      },
      mutations: {
        // Same retry-on-4xx-is-amplification rule for mutations (the
        // /api/sessions POST that powers session list refresh is a
        // mutation, not a query).
        retry: (failureCount: number, error: unknown) => {
          const status = (error as { response?: { status?: number } } | null)?.response?.status
          if (status !== undefined && status >= 400 && status < 500) return false
          return failureCount < 1
        },
      },
    },
  }))

  return (
    <QueryClientProvider client={queryClient}>
      <NuqsAdapter>
        <HydrationBoundary state={dehydratedState}>
          {children}
        </HydrationBoundary>
      </NuqsAdapter>
      <ReactQueryDevtools initialIsOpen={false} />
    </QueryClientProvider>
  )
}
