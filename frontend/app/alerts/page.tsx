import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import { queryKeys } from '@/lib/apiQueryKeys'
import { fetchAlertsServerSide } from '@/lib/ssr/upstream'
import { resolvePageServiceId, seedDehydratedState } from '@/lib/ssr/upstream'
import AlertsClient from './_sections/AlertsClient'
import Loading from './loading'

// Per-request RSC shell. We fetch the alerts list server-side and
// dehydrate it into a HydrationBoundary so AlertsClient's useQuery
// reads the cache on first render instead of paying a client round-trip
// to `/api/alerts/{service_id}` and rendering the loading skeleton.
// SSR failure (timeout, 5xx) returns null from the fetcher — the
// client falls back to the existing useQuery path, so the page never
// breaks on an upstream blip.
//
// force-dynamic is required because the fetcher reads the inbound
// cookie jar + Caddy marker via next/headers; static prerender would
// cache the dehydrated state for the wrong audience.
export const dynamic = 'force-dynamic'

export default function AlertsPage({
  searchParams,
}: {
  searchParams: Promise<{ service?: string | string[] }>
}) {
  return (
    <Suspense fallback={<Loading />}>
      <AlertsHydratedSection searchParams={searchParams} />
    </Suspense>
  )
}

// Service id flows through the ?service= query param (FilterBar /
// useUrlServiceSync writes it). When absent, fall back to the active
// service from bootstrap so the SSR seed key matches AlertsClient's
// useEffectiveServiceId() resolution on cold loads.
async function AlertsHydratedSection({
  searchParams,
}: {
  searchParams: Promise<{ service?: string | string[] }>
}) {
  const params = process.env.STATIC_EXPORT === '1' ? {} : await searchParams
  const serviceId = await resolvePageServiceId(params, {
    fallbackFirstService: true,
  })

  const alertsRes = await fetchAlertsServerSide(serviceId)

  // Mirror the queryKey AlertsClient uses (['alerts', activeServiceId]) so
  // its useQuery finds the pre-seeded payload — same shape as the
  // client-side fetch. The store's activeServiceId is URL-synced (see
  // useUrlServiceSync), so reading the same `?service=` param here keeps
  // server + client cache keys aligned.
  const dehydratedState = seedDehydratedState(queryKeys.alerts(serviceId), alertsRes)

  return (
    <HydrationBoundary state={dehydratedState}>
      <AlertsClient />
    </HydrationBoundary>
  )
}
