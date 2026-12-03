import { Suspense } from 'react'
import { HydrationBoundary } from '@tanstack/react-query'

import { fetchCronRunsServerSide, fetchCronScheduleServerSide } from '@/lib/ssr/upstream'
import { firstParam, resolvePageServiceId, seedDehydratedState } from '@/lib/ssr/upstream'
import LogsLoading from './loading'
import LogsClient from './_sections/LogsClient'
import { queryKeys } from "@/lib/api"

// ADR-023: Per-request force-dynamic RSC shell pre-seeds /logs cron-runs and cron-schedule queries with audience-scoped cookies.

export const dynamic = 'force-dynamic'

export default function LogsPage({
  searchParams,
}: {
  searchParams: Promise<{ service?: string | string[]; tab?: string | string[] }>
}) {
  return (
    <Suspense fallback={<LogsLoading />}>
      <LogsPageContent searchParams={searchParams} />
    </Suspense>
  )
}

async function LogsPageContent({
  searchParams,
}: {
  searchParams: Promise<{ service?: string | string[]; tab?: string | string[] }>
}) {
  const params = process.env.STATIC_EXPORT === '1' ? {} : await searchParams
  const serviceId = await resolvePageServiceId(params)
  const tab = firstParam(params.tab)

  const [cronRunsData, cronScheduleData] = await Promise.all([
    fetchCronRunsServerSide(serviceId),
    fetchCronScheduleServerSide(serviceId),
  ])

  // Match LogsClient's useQuery keys exactly:
  // - ['admin', 'cron-logs', activeServiceId, taskFilter, statusFilter]
  // - ['admin', 'cron-schedule', activeServiceId]
  const dehydratedRuns = seedDehydratedState(
    queryKeys.admin.cronLogs(serviceId ?? null, 'all', 'all'),
    cronRunsData,
  )
  const dehydratedSchedule = seedDehydratedState(
    queryKeys.admin.cronSchedule(serviceId ?? null),
    cronScheduleData,
  )

  return (
    <HydrationBoundary state={dehydratedRuns}>
      <HydrationBoundary state={dehydratedSchedule}>
        <LogsClient initialTab={tab} />
      </HydrationBoundary>
    </HydrationBoundary>
  )
}
