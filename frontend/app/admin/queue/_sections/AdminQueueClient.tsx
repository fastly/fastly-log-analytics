'use client'

import React from 'react'
import dynamic from 'next/dynamic'
import { RefreshCw } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { client, unwrapClient, queryKeys } from '@/lib/api'
import { useCapabilities } from '@/hooks/useBootstrap'
import { Button } from '@/components/ui/button'
import { Skeleton } from '@/components/ui/skeleton'
import { PageHeader } from '@/components/ui/confirm-dialog'
import { BackToAdminLink } from '@/components/ReportLayout'
import { useAdminEventStream, type AdminEventChannel } from '@/hooks/useSSE'
import { type LedgerStatusFilter, InProcessSchedulesSection } from './QueueOverviewPanels'

const IngestLedgerSection = dynamic(
  () => import('./QueueLedgerInspector').then((m) => m.IngestLedgerSection),
  {
    ssr: false,
    loading: () => (
      <div
        data-testid="admin-queue-ledger-reservation"
        className="min-h-[240px] min-w-0 overflow-hidden [contain-intrinsic-size:auto_240px] [content-visibility:visible]"
      >
        <Skeleton className="h-[240px] w-full rounded-lg" />
      </div>
    ),
  },
)

export * from './QueueOverviewPanels'

const INGEST_STATUS_CHANNELS: AdminEventChannel[] = ['ingest-status']

export function QueueClient() {
  const { inprocess_ingest_scheduler: hasInprocessScheduler } = useCapabilities()
  const { state: sseConnected } = useAdminEventStream(hasInprocessScheduler, INGEST_STATUS_CHANNELS)
  const [ledgerFilter, setLedgerFilter] = React.useState<LedgerStatusFilter>('problem')

  const { data, isLoading, isFetching, isFetched, error, refetch } = useQuery({
    queryKey: queryKeys.admin.ingestStatus(),
    queryFn: async ({ signal }) =>
      unwrapClient(client.GET('/api/admin/ingest/status', { signal })),
    enabled: hasInprocessScheduler,
    refetchInterval: sseConnected === 'open' ? false : 5000,
  })

  const problemCount = data?.ledger?.problem ?? 0
  const missingCount = data?.ledger?.source_missing ?? 0
  const shouldInspectLedger = hasInprocessScheduler && (problemCount > 0 || ledgerFilter !== 'problem')

  const {
    data: ledgerData,
    isLoading: ledgerLoading,
    isFetching: ledgerFetching,
    error: ledgerError,
    refetch: refetchLedger,
  } = useQuery({
    queryKey: queryKeys.admin.ingestLedger(ledgerFilter, null, 0),
    queryFn: async ({ signal }) =>
      unwrapClient(
        client.GET('/api/admin/ingest/ledger', {
          params: { query: { status: ledgerFilter, limit: 50, offset: 0 } },
          signal,
        }),
      ),
    enabled: shouldInspectLedger,
  })

  const isStatusRefetching = isFetching && isFetched && !isLoading
  const isRefreshing = isStatusRefetching || (ledgerFetching && !ledgerLoading)

  const handleRefresh = React.useCallback(() => {
    void refetch()
    if (shouldInspectLedger) void refetchLedger()
  }, [refetch, refetchLedger, shouldInspectLedger])

  const inprocessSchedules = data?.inprocess_schedules || []

  return (
    <div className="grid gap-6 min-w-0 overflow-hidden" data-testid="admin-queue-client">
      <div
        data-testid="admin-queue-toolbar"
        className="flex items-center justify-between gap-3 min-h-[36px] [contain-intrinsic-size:auto_36px]"
      >
        <div className="flex items-center gap-3 min-w-0 flex-1 min-h-5">
          {isLoading ? (
            <>
              <Skeleton className="h-5 w-28 rounded-full shrink-0" />
              <span className="text-xs text-muted-foreground truncate">
                Inspecting scheduler &amp; ingest status...
              </span>
            </>
          ) : error ? (
            <span
              role="alert"
              className="text-xs text-red-500 truncate"
              title={(error as Error).message}
            >
              Error: {(error as Error).message}
            </span>
          ) : null}
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={handleRefresh}
          disabled={isLoading || isRefreshing}
          data-testid="admin-queue-refresh-btn"
          className="gap-1.5 shrink-0"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`} />
          Refresh
        </Button>
      </div>

      <IngestLedgerSection
        isLoading={isLoading}
        isStatusRefetching={isStatusRefetching}
        error={error}
        ledger={data?.ledger}
        ledgerFilter={ledgerFilter}
        setLedgerFilter={setLedgerFilter}
        shouldInspectLedger={shouldInspectLedger}
        problemCount={problemCount}
        missingCount={missingCount}
        ledgerError={ledgerError}
        ledgerLoading={ledgerLoading}
        ledgerItems={ledgerData?.items}
      />

      <InProcessSchedulesSection
        isLoading={isLoading}
        isStatusRefetching={isStatusRefetching}
        error={error}
        inprocessSchedules={inprocessSchedules}
      />
    </div>
  )
}

export function AdminQueueClient() {
  return (
    <div className="space-y-6" data-testid="admin-queue-root">
      <PageHeader
        title="Queue & Workers"
        description="Monitor in-process job schedules and source files that failed, stalled, or went missing during ingest."
      >
        <BackToAdminLink />
      </PageHeader>
      <QueueClient />
    </div>
  )
}

export default AdminQueueClient
