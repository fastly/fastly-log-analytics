'use client'

import React, { useState } from 'react'
import botSourceCatalog from '../../../../catalog_data/bot_sources.json'
import {
  Download,
  Bot,
  RefreshCw,
  Wifi,
  ExternalLink,
} from 'lucide-react'
import type { ColumnDef } from '@/lib/table'
import { useQuery } from '@tanstack/react-query'
import type { components } from '@/types/api'
import { Button } from '@/components/ui/button'
import { CardHelpButton } from '@/components/ui/confirm-dialog'
import { Label } from '@/components/ui/label'
import { BotSourcesHelp } from '@/app/admin/_sections/AdminHelp'
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip'
import { NextRunCountdown } from '@/components/SyncStatusBadge/SyncStatusBadge'
import { DataTableReadonly } from '@/components/DataTable'
import { useDateFormat } from '@/hooks/useSSE'
import { adminFetch, client, extractApiError, unwrapClient, queryKeys } from '@/lib/api'
import { useCapabilities, useMounted } from '@/hooks/useBootstrap'
import {
  ELAPSED_RELATIVE_AGO_JUST_NOW,
  formatCount,
  formatElapsed,
  downloadBlob,
} from '@/lib/utils'

type BotSourceList = components['schemas']['BotSourcesResponse'] & {
  refresh_supported?: boolean
  refresh_status?: string
  generation?: string | null
}
type BotSource = components['schemas']['BotSourceMeta'] & {
  status?: string
  status_message?: string
}

const CLOUD_BOT_SOURCE_CATALOG = botSourceCatalog.sources

function JobTip({
  className,
  tip,
  side,
  tipClass = 'text-xs',
  children,
}: {
  className: string
  tip: React.ReactNode
  side?: 'top'
  tipClass?: string
  children: React.ReactNode
}) {
  return (
    <TooltipProvider delay={200}>
      <Tooltip>
        <TooltipTrigger render={<span className={className} />}>{children}</TooltipTrigger>
        <TooltipContent side={side} className={tipClass}>
          {tip}
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  )
}

function SystemJobBox({ job }: { job: components['schemas']['SystemJobStatus'] }) {
  const { timeAgo, full, abbr } = useDateFormat()
  const isError = job.status === 'error'
  return (
    <div
      className={`relative flex flex-col justify-center border rounded-md px-2.5 h-8 shrink-0 ${isError ? 'bg-destructive/10 border-destructive/50' : 'bg-muted/20 border-muted'} min-w-[250px] max-w-[320px] flex-1`}
    >
      <div className="flex items-center gap-2 w-full">
        <JobTip
          className={`text-[9px] font-bold uppercase tracking-wider shrink-0 truncate max-w-[120px] ${isError ? 'text-destructive' : 'text-muted-foreground'}`}
          side="top"
          tipClass="max-w-[250px] text-xs"
          tip={job.detail || job.name}
        >
          {job.name}
        </JobTip>
        <div className="w-px h-4 bg-border shrink-0" />
        <div
          className={`flex-1 min-w-0 flex items-center justify-between text-[9px] whitespace-nowrap ${isError ? 'text-destructive/80' : 'text-muted-foreground'}`}
        >
          <JobTip className="truncate pr-2 " tip={job.last_run_at ? `${full(job.last_run_at)} ${abbr()}` : 'Never'}>
            Last: {job.last_run_at ? timeAgo(job.last_run_at) : 'Never'}
          </JobTip>
          <JobTip className="truncate " tip={job.next_run_at ? `${full(job.next_run_at)} ${abbr()}` : 'Disabled'}>
            Next: <NextRunCountdown when={job.next_run_at} />
          </JobTip>
        </div>
      </div>
    </div>
  )
}

export function SystemJobsStrip() {
  const mounted = useMounted()
  const { data: systemJobsData } = useQuery({
    queryKey: queryKeys.systemJobs(),
    queryFn: ({ signal }) => unwrapClient(client.GET('/api/admin/system-jobs', { signal })),
    staleTime: 30_000,
    refetchInterval: 5 * 60_000,
    refetchIntervalInBackground: false,
  })
  return (
    <div className="space-y-3 pt-2">
      <Label className="text-xs font-medium text-muted-foreground uppercase tracking-wider">Background Jobs</Label>
      <div className="flex flex-wrap gap-2">
        {mounted && systemJobsData ? (
          systemJobsData.jobs.map((job) => <SystemJobBox key={job.id} job={job} />)
        ) : (
          <div className="text-xs text-muted-foreground italic px-1 py-1">Loading background jobs...</div>
        )}
      </div>
    </div>
  )
}

function fmtRelative(iso: string | null | undefined): string {
  return iso
    ? formatElapsed(Math.floor((Date.now() - new Date(iso).getTime()) / 1000), ELAPSED_RELATIVE_AGO_JUST_NOW)
    : '—'
}

export function BotSourcesPanel() {
  const { inprocess_ingest_scheduler: hasInprocessScheduler } = useCapabilities()
  const mounted = useMounted()
  const [refreshingSource, setRefreshingSource] = useState<string | null>(null)
  const [enriching, setEnriching] = useState(false)
  const [enrichError, setEnrichError] = useState<string | null>(null)
  const [selectedSourceId, setSelectedSourceId] = useState('tor-exit-nodes')
  const [sourceMutationError, setSourceMutationError] = useState<string | null>(null)
  const { data: queryBotSourcesData, refetch: refetchBotSources } = useQuery({
    queryKey: queryKeys.botSources(),
    queryFn: async ({ signal }) => (await unwrapClient(client.GET('/api/admin/bot-sources', { signal }))) as BotSourceList,
    staleTime: 60_000,
  })
  const botSourcesData = mounted ? queryBotSourcesData : undefined
  const cloudSourceMode = !hasInprocessScheduler || botSourcesData?.refresh_supported === false

  async function handleRefreshBotSource(sourceId: string) {
    setRefreshingSource(sourceId)
    try {
      await unwrapClient(client.POST('/api/admin/bot-sources/{source_id}/refresh', { params: { path: { source_id: sourceId } } }))
      await refetchBotSources()
    } finally {
      setRefreshingSource(null)
    }
  }

  async function handleEnrichRdns() {
    setEnriching(true)
    setEnrichError(null)
    try {
      const { error: apiError } = await client.POST('/api/admin/rdns/enrich', {})
      if (apiError) throw new Error(extractApiError(apiError))
      await refetchBotSources()
    } catch (e) {
      setEnrichError(e instanceof Error ? e.message : 'rDNS enrichment failed')
    } finally {
      setEnriching(false)
    }
  }

  async function mutateCloudSource(method: 'POST' | 'PATCH' | 'DELETE', path: string, body?: unknown) {
    setSourceMutationError(null)
    const response = await adminFetch(path, {
      method,
      headers: {
        'Content-Type': 'application/json',
        ...(botSourcesData?.generation ? { 'If-Match': botSourcesData.generation } : {}),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    })
    if (!response.ok) {
      setSourceMutationError(`Bot source update failed (${response.status}).`)
      return
    }
    await refetchBotSources()
  }

  const configuredIds = new Set<string>((botSourcesData?.sources ?? []).map((source) => source.id))
  const availableSources = CLOUD_BOT_SOURCE_CATALOG.filter((source) => !configuredIds.has(source.id))
  const selectedSource = availableSources.find((source) => source.id === selectedSourceId) ?? availableSources[0]

  const sourceColumns: ColumnDef<BotSource>[] = [
    {
      id: 'source',
      header: 'Source',
      accessorFn: (src) => src.name,
      size: 260,
      enableSorting: false,
      cell: ({ row: { original: src } }) => (
        <div className="text-sm">
          <div className="flex items-center gap-1.5">
            <span className="font-medium">{src.name}</span>
            {src.url && (
              <a
                href={src.url}
                target="_blank"
                rel="noreferrer"
                className="text-muted-foreground hover:text-foreground opacity-50 hover:opacity-100 transition-opacity"
                title={`View source: ${src.url}`}
              >
                <ExternalLink className="h-3 w-3" />
              </a>
            )}
          </div>
          {!src.last_updated && <span className="text-xs text-amber-500 block mt-0.5">not cached</span>}
          {src.status === 'unavailable' && (
            <span className="text-xs text-amber-500 block mt-0.5">{src.status_message ?? 'refresh unavailable'}</span>
          )}
        </div>
      ),
    },
    {
      id: 'entries',
      header: 'Entries',
      accessorFn: (src) => src.entry_count ?? -1,
      size: 110,
      enableSorting: false,
      cell: ({ row }) => (
        <span className="block text-right text-sm tabular-nums text-muted-foreground">
          {row.original.entry_count != null ? formatCount(row.original.entry_count) : '—'}
        </span>
      ),
    },
    {
      id: 'last_updated',
      header: 'Last Updated',
      accessorFn: (src) => src.last_updated ?? '',
      size: 140,
      enableSorting: false,
      cell: ({ row }) => (
        <span className="block text-right text-sm text-muted-foreground">{fmtRelative(row.original.last_updated)}</span>
      ),
    },
    {
      id: 'actions',
      header: () => <span className="sr-only">Actions</span>,
      size: 130,
      enableSorting: false,
      cell: ({ row }) => (
        <div className="flex justify-end gap-1">
          {cloudSourceMode ? (
            <>
              <Button
                variant="outline"
                size="sm"
                aria-label={`${row.original.enabled === false ? 'Enable' : 'Disable'} ${row.original.name}`}
                onClick={() => void mutateCloudSource(
                  'PATCH',
                  `/api/admin/bot-sources/${encodeURIComponent(row.original.id)}`,
                  { enabled: row.original.enabled === false },
                )}
              >
                {row.original.enabled === false ? 'Enable' : 'Disable'}
              </Button>
              <Button
                variant="outline"
                size="sm"
                aria-label={`Delete ${row.original.name}`}
                onClick={() => void mutateCloudSource(
                  'DELETE',
                  `/api/admin/bot-sources/${encodeURIComponent(row.original.id)}`,
                )}
              >
                Delete
              </Button>
            </>
          ) : (
            <Button
              variant="outline"
              size="sm"
              disabled={refreshingSource === row.original.id || botSourcesData?.refresh_supported === false}
              title={botSourcesData?.refresh_supported === false ? 'External source fetching is unavailable in this Compute deployment.' : undefined}
              onClick={() => handleRefreshBotSource(row.original.id)}
            >
              <RefreshCw className={`h-3 w-3 mr-1.5 ${refreshingSource === row.original.id ? 'animate-spin' : ''}`} />
              Refresh
            </Button>
          )}
        </div>
      ),
    },
  ]

  return (
    <div className="p-4 border rounded-lg space-y-4">
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Bot className="h-4 w-4 text-muted-foreground" />
          <Label className="text-sm font-medium">Bot Intelligence Sources</Label>
        </div>
        <CardHelpButton title="Bot Intelligence Sources" label="Bot Intelligence Sources help">
          <BotSourcesHelp />
        </CardHelpButton>
      </div>
      <p className="text-xs text-muted-foreground -mt-2">
        Known bot registries used to identify and verify bots in log traffic via UA matching and FCrDNS validation.
      </p>
      {cloudSourceMode && botSourcesData?.refresh_supported === false && (
        <div className="text-xs text-amber-500" role="status">
          Source configuration is durable and used by Cloud classification. External feed fetching is unavailable in this Compute deployment.
        </div>
      )}
      {cloudSourceMode && availableSources.length > 0 && (
        <div className="flex items-end gap-2">
          <div className="space-y-1">
            <Label htmlFor="available-bot-source" className="text-xs">Available bot source</Label>
            <select
              id="available-bot-source"
              className="h-8 rounded-md border bg-background px-2 text-sm"
              value={selectedSource?.id ?? ''}
              onChange={(event) => setSelectedSourceId(event.target.value)}
            >
              {availableSources.map((source) => (
                <option key={source.id} value={source.id}>{source.name}</option>
              ))}
            </select>
          </div>
          <Button
            variant="outline"
            size="sm"
            disabled={!selectedSource}
            onClick={() => selectedSource && void mutateCloudSource('POST', '/api/admin/bot-sources', selectedSource)}
          >
            Add source
          </Button>
        </div>
      )}
      <DataTableReadonly
        columns={sourceColumns}
        data={botSourcesData?.sources ?? []}
        isLoading={!botSourcesData}
        hideToolbar
        showPagination={false}
        tableCaption="Bot intelligence sources"
      />
      {enrichError && (
        <div className="text-xs text-red-500" role="alert">
          {enrichError}
        </div>
      )}
      {sourceMutationError && <div className="text-xs text-red-500" role="alert">{sourceMutationError}</div>}
      {hasInprocessScheduler && <div className="flex items-center justify-between text-sm">
        <div className="flex items-center gap-4 text-muted-foreground text-xs">
          <span className="flex items-center gap-1.5">
            <Wifi className="h-3.5 w-3.5" />
            rDNS cache:{' '}
            <strong className="text-foreground">
              {botSourcesData?.rdns.total != null ? formatCount(botSourcesData.rdns.total) : '—'}
            </strong>{' '}
            IPs
          </span>
          <span>
            Pending:{' '}
            <strong className="text-foreground">
              {botSourcesData?.rdns.pending != null ? formatCount(botSourcesData.rdns.pending) : '—'}
            </strong>
          </span>
          <span>Last enrichment: {fmtRelative(botSourcesData?.rdns.last_enrichment_at ?? null)}</span>
        </div>
        <div className="flex gap-2">
          <Button
            variant="outline"
            size="sm"
            onClick={() =>
              void adminFetch('/api/admin/rdns/export').then(async (res) => {
                if (res.ok) downloadBlob(await res.blob(), 'rdns_cache.csv')
              }).catch(() => {})
            }
            title="Download rDNS Cache as CSV"
          >
            <Download className="h-3 w-3 mr-1.5" />
            Export CSV
          </Button>
          <Button
            variant="outline"
            size="sm"
            onClick={handleEnrichRdns}
            disabled={enriching}
            title="Resolve pending IPs now (runs one enrichment batch)"
          >
            <RefreshCw className={`h-3 w-3 mr-1.5 ${enriching ? 'animate-spin' : ''}`} />
            {enriching ? 'Enriching…' : 'Enrich Now'}
          </Button>
        </div>
      </div>}
      {hasInprocessScheduler && <SystemJobsStrip />}
    </div>
  )
}
