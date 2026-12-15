import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchAssetsServerSide,
  seedReportPage,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import AssetsClient from './_sections/AssetsClient'
import AssetsLoading from './loading'

export const dynamic = 'force-dynamic'

export default function AssetsShieldPage({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  return (
    <Suspense fallback={<AssetsLoading />}>
      <AssetsHydratedSection searchParams={searchParams} />
    </Suspense>
  )
}

async function AssetsHydratedSection({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  const { now, dehydratedState } = await seedReportPage({
    searchParams,
    fetchSeed: fetchAssetsServerSide,
    namespace: ['assets', 'aggregates'],
  })

  return (
    <HydrationBoundary state={dehydratedState}>
      <AssetsClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
