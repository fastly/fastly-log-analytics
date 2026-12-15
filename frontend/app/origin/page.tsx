import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchOriginServerSide,
  ORIGIN_SSR_DEFAULTS,
  ORIGIN_SSR_SECTIONS,
  seedReportPage,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import OriginClient from './_sections/OriginClient'
import Loading from './loading'

export const dynamic = 'force-dynamic'

export default function OriginPage({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  return (
    <Suspense fallback={<Loading />}>
      <OriginHydratedSection searchParams={searchParams} />
    </Suspense>
  )
}

async function OriginHydratedSection({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  const { now, dehydratedState } = await seedReportPage({
    searchParams,
    fetchSeed: fetchOriginServerSide,
    namespace: ['origin', 'aggregates'],
    keyParts: [
      ORIGIN_SSR_DEFAULTS.bucketMinutes,
      ORIGIN_SSR_DEFAULTS.metric,
      ORIGIN_SSR_DEFAULTS.percentile,
      ORIGIN_SSR_SECTIONS,
    ],
  })

  return (
    <HydrationBoundary state={dehydratedState}>
      <OriginClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
