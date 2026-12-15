import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import {
  fetchStreamingServerSide,
  seedReportPage,
  type ReportSearchParams,
} from '@/lib/ssr/upstream'
import StreamingLoading from './loading'
import StreamingClient from './_sections/StreamingClient'

export const dynamic = 'force-dynamic'

export default function StreamingPage({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  return (
    <Suspense fallback={<StreamingLoading />}>
      <StreamingPageContent searchParams={searchParams} />
    </Suspense>
  )
}

async function StreamingPageContent({
  searchParams,
}: {
  searchParams: Promise<ReportSearchParams>
}) {
  const { now, dehydratedState } = await seedReportPage({
    searchParams,
    fetchSeed: fetchStreamingServerSide,
    namespace: ['cmcd', 'aggregates'],
    accept: (data) => Boolean((data as { has_data?: boolean } | null | undefined)?.has_data),
  })

  return (
    <HydrationBoundary state={dehydratedState}>
      <StreamingClient nowServerStr={now.toISOString()} />
    </HydrationBoundary>
  )
}
