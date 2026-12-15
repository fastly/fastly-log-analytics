import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchPerformanceServerSide,
  PERFORMANCE_SSR_DEFAULTS,
  seedReportPage,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import PerformanceClient from './_sections/PerformanceClient'
import Loading from './loading'

export const dynamic = 'force-dynamic'

export default function PerformancePage({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  return (
    <Suspense fallback={<Loading />}>
      <PerformanceHydratedSection searchParams={searchParams} />
    </Suspense>
  )
}

async function PerformanceHydratedSection({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  const { now, dehydratedState } = await seedReportPage({
    searchParams,
    fetchSeed: fetchPerformanceServerSide,
    namespace: ['performance', 'aggregates'],
    keyParts: [PERFORMANCE_SSR_DEFAULTS.sortBy],
  })

  return (
    <HydrationBoundary state={dehydratedState}>
      <PerformanceClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
