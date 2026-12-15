import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchSecurityServerSide,
  SECURITY_SSR_DEFAULTS,
  seedReportPage,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import SecurityLoading from './loading'
import SecurityClient from './_sections/SecurityClient'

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
  const { now, dehydratedState } = await seedReportPage({
    searchParams,
    fetchSeed: fetchSecurityServerSide,
    namespace: ['security', 'aggregates'],
    keyParts: [SECURITY_SSR_DEFAULTS.bucketSeconds, false],
  })

  return (
    <HydrationBoundary state={dehydratedState}>
      <SecurityClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
