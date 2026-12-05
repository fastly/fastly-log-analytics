import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchSecurityServerSide,
  SECURITY_SSR_DEFAULTS,
  resolveReportPageParams,
  seedDehydratedState,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import SecurityLoading from './loading'
import SecurityClient from './_sections/SecurityClient'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { analyticsReportQueryKey } from '@/lib/report-query-key'

// ADR-023: Per-request RSC shell seeds SecurityBody's exact cold-load query key (preferring ?service= over bootstrap default to prevent wrong-service flash).
export const dynamic = 'force-dynamic'

export default function SecurityPage({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  return (
    <Suspense fallback={<SecurityLoading />}>
      <SecurityPageContent searchParams={searchParams} />
    </Suspense>
  )
}

async function SecurityPageContent({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  const { serviceId, isDefaultView } = await resolveReportPageParams(searchParams)

  // Pin a single render instant so the seed body anchor and the seed KEY anchor
  // agree (resolveSecurityDefaultKey + fetchSecurityServerSide both floor it).
  const now = new Date()
  const seed =
    isDefaultView && !isCloudMode()
      ? await fetchSecurityServerSide(serviceId, now)
      : null

  const dehydratedState = seed
    ? seedDehydratedState(
        analyticsReportQueryKey({
          namespace: ['security', 'aggregates'],
          serviceId,
          rangeToken: seed.rangeToken,
          anchor: seed.anchor,
          filterPayload: {},
          keyParts: [SECURITY_SSR_DEFAULTS.bucketSeconds, false],
        }),
        seed.data,
      )
    : null

  return (
    <HydrationBoundary state={dehydratedState}>
      <SecurityClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
