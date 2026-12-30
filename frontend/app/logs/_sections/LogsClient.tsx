'use client'

import React from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { client, extractApiError, unwrapClient } from '@/lib/api'
import { showToast } from '@/lib/utils'
import { cronCacheBust } from '@/hooks/useSSE'
import { CardHelpButton, PageHeader } from '@/components/ui/confirm-dialog'
import { ArchiveParquetLayoutHelp, AvailableLogsHelp } from './LogsHelp'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Database, HardDrive, History, FileCode, Archive, ClipboardList } from 'lucide-react'
import { NoServiceSelected } from '@/components/ReportLayout'
import { useBootstrap, useBootstrapResolved, useCapabilities } from '@/hooks/useBootstrap'
import { ScrollArea } from '@/components/ui/scroll-area'
import { BackfillRangeModal } from '@/components/SyncStatusBadge/SyncStatusBadge'
import { ingestedFilesColumns } from '@/components/DataTable'
import Loading from '../loading'
import { ControlledSSEModal as SSEModal } from '@/components/SSEModal'
import { MetadataStorageCard } from '@/components/SessionScoring/StoragePanels'
import { useLogsPageState, type CronRun, type CatalogMaps } from './useLogsPageState'
import {
  CRON_EXPLANATIONS,
  CRON_DISPLAY_NAMES,
  CRON_GROUPS,
  CronScheduleBox,
  CronTab,
  useCronColumns,
  CronLiveLog,
  FloatingOperationsDock,
} from './LogsCronTab'
import { useAuditColumns, ServiceHistoryTab } from './LogsAuditTab'
import { SchemaTab, IngestionTab, QuickActionsBar, FileBrowser } from './LogsFileBrowser'

export {
  useLogsPageState,
  CRON_EXPLANATIONS,
  CRON_DISPLAY_NAMES,
  CRON_GROUPS,
  CronScheduleBox,
  CronTab,
  useCronColumns,
  CronLiveLog,
  FloatingOperationsDock,
  useAuditColumns,
  ServiceHistoryTab,
  SchemaTab,
  IngestionTab,
  QuickActionsBar,
  FileBrowser,
}
export type { CronRun, CatalogMaps }

function buildLogTabs(cloudMode: boolean) {
  return [
    { value: 'cron', label: 'Cron Runs', icon: History },
    { value: 'service_history', label: 'Service History', icon: ClipboardList },
    { value: 'ingestion', label: 'Ingestion History', icon: Database },
    { value: 'storage', label: 'Archive Storage', icon: Archive },
    { value: 'metadata_storage', label: 'Metadata Storage', icon: HardDrive },
    { value: 'raw', label: 'Available Logs', icon: FileCode },
    { value: 'schema', label: cloudMode ? 'Parquet Schema' : 'ClickHouse Schema', icon: FileCode },
  ] as const
}

export default function LogsClient({ initialTab }: { initialTab?: string } = {}) {
  const s = useLogsPageState(initialTab)
  const queryClient = useQueryClient()
  const { data: bootstrap } = useBootstrap()
  const capabilities = useCapabilities(bootstrap)
  const cloudMode = capabilities.edition === 'cloud'
  const logTabs = React.useMemo(() => buildLogTabs(cloudMode), [cloudMode])
  const bootstrapResolved = useBootstrapResolved()
  const auditColumns = useAuditColumns(s.catalogMaps)
  const cronColumns = useCronColumns()

  if (!s.activeServiceId && bootstrapResolved) {
    return (
      <NoServiceSelected
        icon={Database}
        message="Please select a service from the header to access admin controls."
      />
    )
  }
  if (!s.activeServiceId && !s.provisionalCloudCron) return <Loading />

  const archiveService = bootstrap?.services?.find(
    service => service.service_id === s.activeServiceId
  )
  const archiveBucket = typeof archiveService?.fos_bucket === 'string'
    ? archiveService.fos_bucket
    : null
  const archiveRegion = typeof archiveService?.fos_region === 'string'
    ? archiveService.fos_region
    : null

  return (
    <div className="space-y-6 min-h-[820px]">
      <PageHeader
        title="Data Management"
        description="Monitor and manage log ingestion history and active data syncs."
      />
      <QuickActionsBar
        status={s.status}
        activeServiceId={s.activeServiceId}
        recentCrons={s.recentCrons}
        cronLogs={s.cronLogs}
        setSseTitle={s.setSseTitle}
        setSseDescription={s.setSseDescription}
        setIsSSEModalOpen={s.setIsSSEModalOpen}
        setIsSyncModalOpen={s.setIsSyncModalOpen}
        reset={s.reset}
        start={s.start}
        setDisplayedJobs={s.setDisplayedJobs}
        setSelectedConsoleJobId={s.setSelectedConsoleJobId}
        setConsoleOpen={s.setConsoleOpen}
      />
      <Tabs value={s.activeTab} onValueChange={s.handleTabChange} className="w-full">
        <ScrollArea className="w-full max-w-full overflow-hidden">
          <TabsList className="w-full flex">
            {logTabs.map(({ value, label, icon: Icon }) => (
              <TabsTrigger key={value} value={value} className="flex-1 flex items-center justify-center gap-2 text-xs">
                <Icon className="h-4 w-4" /> {label}
              </TabsTrigger>
            ))}
          </TabsList>
        </ScrollArea>
        <TabsContent value="cron" className="mt-4 border rounded-lg overflow-hidden bg-card">
          <CronTab
            cronColumns={cronColumns}
            cronLogs={s.cronLogs}
            isLoadingCron={s.isLoadingCron}
            isFetchingCron={s.isFetchingCron}
            canLoadOlder={!s.cronExpanded}
            onLoadOlder={s.loadOlderCronRuns}
            orderedSchedules={s.orderedSchedules}
            isLoadingSchedule={s.isLoadingSchedule}
            clock={s.cronClock}
            taskFilter={s.taskFilter}
            setTaskFilter={s.setTaskFilter}
            statusFilter={s.statusFilter}
            setStatusFilter={s.setStatusFilter}
            status={s.status}
            activeServiceId={s.activeServiceId}
            setDisplayedJobs={s.setDisplayedJobs}
            setSelectedConsoleJobId={s.setSelectedConsoleJobId}
            setConsoleOpen={s.setConsoleOpen}
            isPurgeOpen={s.isPurgeOpen}
            setIsPurgeOpen={s.setIsPurgeOpen}
            purgeMutation={s.purgeMutation}
          />
        </TabsContent>
        <TabsContent value="service_history" className="mt-4 border rounded-lg overflow-hidden bg-card">
          <ServiceHistoryTab
            auditColumns={auditColumns}
            auditLogs={s.auditLogs}
            isLoadingAudit={s.isLoadingAudit}
            isFetchingAudit={s.isFetchingAudit}
            eventFilter={s.eventFilter}
            setEventFilter={s.setEventFilter}
            activeServiceId={s.activeServiceId}
          />
        </TabsContent>
        <TabsContent value="ingestion" className="mt-4 border rounded-lg overflow-hidden bg-card">
          <IngestionTab
            ingestedColumns={ingestedFilesColumns}
            ingestedFiles={s.ingestedFiles}
            isLoadingIngested={s.isLoadingIngested}
            isErrorIngested={s.isErrorIngested}
            ingestedError={s.ingestedError}
            onRetryIngested={() => { void s.refetchIngested() }}
          />
        </TabsContent>
        <TabsContent value="storage" className="mt-4 space-y-4">
          {s.activeTab === 'storage' && (
            <div className="border rounded-lg overflow-hidden bg-card">
              <div className="p-4 border-b">
                <div className="flex items-center justify-between gap-2">
                  <h3 className="text-sm font-medium">Archive Parquet Layout</h3>
                  <CardHelpButton title="About Archive Parquet Layout" ariaLabel="About Archive Parquet Layout">
                    <ArchiveParquetLayoutHelp />
                  </CardHelpButton>
                </div>
                <p className="text-xs text-muted-foreground mt-1">
                  Canonical Archive Parquet batches stored in Fastly Object Storage.
                </p>
                {(archiveBucket || archiveRegion) && (
                  <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
                    {archiveBucket && <span>FOS bucket: <code className="font-mono text-foreground">{archiveBucket}</code></span>}
                    {archiveRegion && <span>Region: <code className="font-mono text-foreground">{archiveRegion}</code></span>}
                  </div>
                )}
              </div>
              <FileBrowser type="storage" />
            </div>
          )}
        </TabsContent>
        <TabsContent value="metadata_storage" className="mt-4 space-y-4">
          {s.activeTab === 'metadata_storage' && <MetadataStorageCard />}
        </TabsContent>
        <TabsContent value="raw" className="mt-4 border rounded-lg overflow-hidden bg-card">
          {s.activeTab === 'raw' && (
            <>
              <div className="p-4 border-b">
                <div className="flex items-center justify-between gap-2">
                  <h3 className="text-sm font-medium">Available Logs</h3>
                  <CardHelpButton title="About Available Logs" ariaLabel="About Available Logs">
                    <AvailableLogsHelp />
                  </CardHelpButton>
                </div>
                <p className="text-xs text-muted-foreground mt-1">
                  Raw .zst / .gz files delivered by Fastly waiting to be processed.
                </p>
              </div>
              <FileBrowser type="raw" />
            </>
          )}
        </TabsContent>
        <TabsContent value="schema" className="mt-4 border rounded-lg overflow-hidden bg-card">
          {s.activeTab === 'schema' && <SchemaTab schemaData={s.schemaData} isLoadingSchema={s.isLoadingSchema} />}
        </TabsContent>
      </Tabs>
      <BackfillRangeModal
        open={s.isSyncModalOpen}
        onOpenChange={s.setIsSyncModalOpen}
        onStartSync={async (range) => {
          try {
            const data = await unwrapClient(
              client.POST('/api/admin/ingest-logs', {
                params: { query: { start_time: range.start, end_time: range.end } },
              }),
            )
            if (!data?.run_id) throw new Error('No backfill run ID returned.')
            s.setSseTitle(cloudMode ? 'Cloud backfill scan' : 'Backfilling Logs')
            s.setSseDescription(cloudMode
              ? 'Cloud scans the selected window and queues raw logs for ingestion.'
              : 'Re-importing raw logs for the selected window...')
            s.setIsSSEModalOpen(true)
            s.reset()
            s.start(`/api/cron-runs/${data.run_id}/stream`)
            cronCacheBust(queryClient, s.activeServiceId)
          } catch (e) {
            showToast(extractApiError(e), 'error')
          }
        }}
      />
      <SSEModal
        isSSEModalOpen={s.isSSEModalOpen}
        setIsSSEModalOpen={s.setIsSSEModalOpen}
        sseStatus={s.sseStatus}
        sseTitle={s.sseTitle}
        sseError={s.sseError}
        sseDescription={s.sseDescription}
        lines={s.lines}
        stop={s.stop}
      />
      <FloatingOperationsDock
        displayedJobs={s.displayedJobs}
        setDisplayedJobs={s.setDisplayedJobs}
        isOpen={s.consoleOpen}
        setIsOpen={s.setConsoleOpen}
        selectedJobId={s.selectedConsoleJobId}
        setSelectedJobId={s.setSelectedConsoleJobId}
        onDismiss={s.removeDisplayedJob}
      />
    </div>
  )
}
