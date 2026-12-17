import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import { queryKeys } from '@/lib/apiQueryKeys'
import { fetchAlertsServerSide } from '@/lib/ssr/upstream'
import { resolvePageServiceId, seedDehydratedState } from '@/lib/ssr/upstream'
import AlertsClient from './_sections/AlertsClient'
import Loading from './loading'

// ADR-023: Per-request force-dynamic RSC shell pre-seeds /api/alerts into HydrationBoundary and falls back to client useQuery on upstream failure.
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

  const dehydratedState = seedDehydratedState(queryKeys.alerts(serviceId), alertsRes)

  return (
    <HydrationBoundary state={dehydratedState}>
      <AlertsClient />
    </HydrationBoundary>
  )
}
