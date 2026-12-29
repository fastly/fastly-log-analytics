'use client'

import React from 'react'
import type { ColumnDef } from '@/lib/table'
import { AlertTriangle, Clock, ExternalLink, Film } from 'lucide-react'

import { type LabelValue } from '@/components/SessionScoring/scoringHooks'
import { FlagSessionPopover } from '@/components/SessionScoring/SessionFlagAndEvents'
import { RelativeTimeTooltip } from '@/components/SessionDetailModal'
import { useDateFormat } from '@/hooks/useSSE'
import { UpdatingBadge } from '@/components/AnalyticsCard'
import { DataTable } from '@/components/DataTable'
import { Button } from '@/components/ui/button'
import { CardHelpButton } from '@/components/ui/confirm-dialog'
import { Switch } from '@/components/ui/switch'
import { SessionsScoringControlsHelp, SessionsTableHelp } from './SessionsHelp'
import { Label } from '@/components/ui/label'
import { Input } from '@/components/ui/input'
import { cn, formatCount, formatCountMaybe } from '@/lib/utils'
import type { components } from '@/types/api.generated'
import type { Session, SessionsResponse } from '@/types/api'

type SessionsResponseWithScope = SessionsResponse & { total_scope?: 'full' | 'loaded_slice' }

export interface SessionsExpectedColumns {
  hasRtt: boolean
  hasJa4: boolean
  hasEdge: boolean
  hasEdgeSid: boolean
}

export interface SessionsTableProps {
  data: SessionsResponseWithScope | undefined
  activeServiceId: string | null
  isLoadingInitial: boolean
  isFetching: boolean
  expectedColumns?: SessionsExpectedColumns
  error?: string | null
  onRetry?: () => void
  labelBySid: Map<string, LabelValue>
  idBySid: Map<string, string>
  onFlagged: () => void
  onRowClick: (row: Session) => void
}

export function SessionsTable({
  data, activeServiceId, isLoadingInitial, isFetching, expectedColumns, error = null, onRetry, labelBySid, idBySid, onFlagged, onRowClick,
}: SessionsTableProps) {
  const { full, relative, abbr } = useDateFormat()
  const [resolvedFlags, setResolvedFlags] = React.useState<{
    serviceId: string | null
    flags: SessionsExpectedColumns
  } | null>(null)
  const dataFlags: SessionsExpectedColumns | null = data
    ? {
        hasRtt: Boolean(data.has_rtt),
        hasJa4: Boolean(data.has_ja4),
        hasEdge: Boolean(data.has_edge),
        hasEdgeSid: Boolean(data.has_edge_sid),
      }
    : null
  if (
    dataFlags &&
    (resolvedFlags?.serviceId !== activeServiceId ||
      resolvedFlags.flags.hasRtt !== dataFlags.hasRtt ||
      resolvedFlags.flags.hasJa4 !== dataFlags.hasJa4 ||
      resolvedFlags.flags.hasEdge !== dataFlags.hasEdge ||
      resolvedFlags.flags.hasEdgeSid !== dataFlags.hasEdgeSid)
  ) {
    setResolvedFlags({ serviceId: activeServiceId, flags: dataFlags })
  }
  const fallbackFlags = expectedColumns ?? (resolvedFlags?.serviceId === activeServiceId ? resolvedFlags.flags : undefined)
  const showRtt = data ? Boolean(data.has_rtt) : Boolean(fallbackFlags?.hasRtt)
  const showJa4 = data ? Boolean(data.has_ja4) : Boolean(fallbackFlags?.hasJa4)
  const showEdge = data ? Boolean(data.has_edge) : Boolean(fallbackFlags?.hasEdge)
  const showEdgeSid = data ? Boolean(data.has_edge_sid) : Boolean(fallbackFlags?.hasEdgeSid)

  const columns: ColumnDef<Session>[] = React.useMemo(() => {
    const cols: ColumnDef<Session>[] = [
      {
        accessorKey: 'ip',
        header: 'IP Address',
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            <span className="font-medium">{row.getValue('ip') as string}</span>
            {row.original.is_streaming && <span title="Streaming Session"><Film className="h-3.5 w-3.5 text-blue-500 shrink-0" /></span>}
            {row.original.flagged && <span title="Flagged Session"><AlertTriangle className="h-3.5 w-3.5 text-yellow-500 shrink-0" /></span>}
            {row.original.flagged == null && <span title="Flag status unavailable" className="text-muted-foreground">?</span>}
          </div>
        ),
      },
      { accessorKey: 'country', header: 'Country' },
      {
        accessorKey: 'session_start',
        header: 'Started',
        cell: ({ row }) => (
          <RelativeTimeTooltip
            timestamp={row.getValue('session_start') as string} relative={relative} full={full} abbr={abbr}
            className="whitespace-nowrap text-xs border-b border-dotted border-muted-foreground/30"
          />
        ),
      },
      { accessorKey: 'req_count', header: 'Requests' },
      {
        accessorKey: 'unique_urls',
        header: 'Unique URLs',
        cell: ({ row }) => formatCountMaybe(row.getValue('unique_urls') as number) ?? '—',
      },
      {
        accessorKey: 'asn',
        header: 'ASN',
        cell: ({ row }) => {
          const r = row.original as { asn?: number | null; asn_label?: string | null }
          const asnMap = (data?.asn_names ?? {}) as Record<string, string>
          const mapped = r.asn != null ? asnMap[String(r.asn)] : undefined
          return mapped || r.asn_label || (r.asn ? `AS${r.asn}` : '—')
        },
      },
      {
        accessorKey: 'reqs_4xx',
        header: '4xx%',
        cell: ({ row }) => {
          const n4xx = row.getValue('reqs_4xx') as number | null | undefined
          const total = (row.original.req_count as number) ?? 0
          if (!total || n4xx == null) return '—'
          const pct = (n4xx / total) * 100
          return <span className={pct >= 20 ? 'text-yellow-800 dark:text-yellow-400 font-semibold' : ''}>{pct.toFixed(1)}%</span>
        },
      },
    ]

    if (showRtt) {
      cols.push({
        accessorKey: 'median_rtt_ms', header: 'Med. RTT',
        cell: ({ row }) => {
          const val = row.getValue('median_rtt_ms') as number | null | undefined
          return val != null ? `${val.toFixed(1)}ms` : '—'
        },
      })
    }
    if (showJa4) {
      cols.push({
        accessorKey: 'ja4', header: 'JA4',
        cell: ({ row }) => {
          const val = row.getValue('ja4') as string | undefined
          return val ? <span className="text-xs font-mono">{val.slice(0, 16)}…</span> : '—'
        },
      })
    }
    if (showEdge) {
      cols.push({
        id: 'edge', header: 'Edge / Shield',
        cell: ({ row }) => {
          const edge = row.original.edge_count
          const shield = row.original.shield_count
          if (edge == null && shield == null) return '—'
          return `${edge ?? '—'} / ${shield ?? '—'}`
        },
      })
    }

    cols.push({
      accessorKey: 'ua', header: 'User-Agent',
      cell: ({ row }) => {
        const ua = row.getValue('ua') as string | undefined
        return ua ? <span className="text-xs truncate max-w-[200px] inline-block" title={ua}>{ua}</span> : '—'
      },
    })

    if (showEdgeSid) {
      cols.push({
        id: '__flag', header: 'Flag',
        cell: ({ row }) => {
          const sid = row.original.edge_sid ?? undefined
          if (!sid) return null
          return (
            <FlagSessionPopover
              serviceId={activeServiceId || ''}
              sid={sid}
              sampleIp={row.original.ip}
              sampleUa={row.original.ua ?? undefined}
              currentLabel={labelBySid.get(sid) ?? null}
              currentLabelId={idBySid.get(sid) ?? null}
              onFlagged={onFlagged}
            />
          )
        },
      })
    }

    cols.push({
      id: 'actions', header: '',
      cell: ({ row }) => (
        <Button variant="ghost" size="sm" className="h-7" onClick={() => onRowClick(row.original)}>
          Details <ExternalLink className="ml-1.5 h-3 w-3" />
        </Button>
      ),
    })

    return cols
  }, [data, showRtt, showJa4, showEdge, showEdgeSid, relative, full, abbr, labelBySid, idBySid, activeServiceId, onFlagged, onRowClick])

  const totalScope = data?.total_scope

  return (
    <div
      data-testid="sessions-table-container"
      className={cn(
        'flex flex-col border rounded-lg transition-opacity duration-100 min-h-[min(774px,calc(100dvh-26px))] [contain-intrinsic-size:774px]',
        isFetching && !isLoadingInitial && 'opacity-40 pointer-events-none',
      )}
    >
      <div className="flex items-center justify-between h-[45px] min-h-[45px] px-4 py-2 border-b bg-muted/20">
        <div className="flex items-center gap-2 min-w-0">
          <span className="text-sm font-medium whitespace-nowrap">Sessions</span>
          {totalScope === 'loaded_slice' && data && (
            <span
              data-testid="sessions-loaded-slice-badge"
              className="rounded-md border border-amber-500/30 bg-amber-500/10 px-2 py-0.5 text-[11px] font-medium whitespace-nowrap text-amber-700 dark:text-amber-300"
            >
              {formatCount(data.total)} in loaded slice
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          {isFetching && !isLoadingInitial ? <UpdatingBadge /> : null}
          <CardHelpButton title="Sessions" label="Sessions table help">
            <SessionsTableHelp />
          </CardHelpButton>
        </div>
      </div>
      <div className="relative flex-1 flex flex-col">
        {error != null && (
          <div className={data ? 'absolute inset-x-4 top-4 z-10' : 'absolute inset-0 z-10 flex items-center justify-center bg-background p-6'}>
            <div
              role="alert"
              className={cn(
                'flex flex-col items-start gap-2 rounded-md border border-red-300 bg-red-50 p-4 text-sm text-red-900 dark:border-red-700 dark:bg-red-950 dark:text-red-100',
                data ? 'shadow-sm' : 'w-full max-w-md',
              )}
            >
              <div className="font-semibold">Failed to load sessions.</div>
              <div className="font-mono text-xs opacity-80 break-all">{error}</div>
              {onRetry && (
                <button
                  type="button" onClick={onRetry}
                  className="mt-1 rounded border border-red-400 px-2 py-1 text-xs hover:bg-red-100 dark:hover:bg-red-900"
                >
                  Retry
                </button>
              )}
            </div>
          </div>
        )}
        <div
          aria-hidden={error != null && !data ? true : undefined}
          inert={error != null && !data ? true : undefined}
          className={error != null && !data ? 'invisible' : undefined}
        >
          <DataTable
            columns={columns}
            data={data?.sessions || []}
            isLoading={isLoadingInitial}
            searchKey="ip"
            onRowClick={onRowClick}
            tableClassName="[&_tbody_tr[tabindex]]:h-[48px]"
            tableContainerClassName="min-h-[min(596px,calc(100dvh-204px))] max-h-[min(596px,calc(100dvh-204px))]"
            headerRowClassName={isLoadingInitial ? 'invisible' : undefined}
          />
        </div>
      </div>
    </div>
  )
}

export interface ScoringControlsProps {
  cmcdEnabled: boolean
  flaggedOnly: boolean
  setFlaggedOnly: (v: boolean) => void
  streamingOnly: boolean
  setStreamingOnly: (v: boolean) => void
  minReqs: number | ''
  setMinReqs: (v: number | '') => void
  min4xxPct: number | ''
  setMin4xxPct: (v: number | '') => void
  data: Pick<components['schemas']['SessionsResponse'], 'min_reqs_flag' | 'min_4xx_pct_flag'> | undefined
  isFetching: boolean
  isLoadingInitial: boolean
  refetch: () => void
}

export function ScoringControls({
  cmcdEnabled, flaggedOnly, setFlaggedOnly, streamingOnly, setStreamingOnly,
  minReqs, setMinReqs, min4xxPct, setMin4xxPct, data, isFetching, isLoadingInitial, refetch,
}: ScoringControlsProps) {
  return (
    <div
      data-testid="sessions-scoring-controls"
      className={cn(
        'flex flex-nowrap overflow-x-auto items-center gap-x-3 gap-y-2 p-3 border rounded-lg bg-muted/30 min-h-[58px] h-[58px] transition-opacity duration-100',
        isFetching && !isLoadingInitial && 'opacity-40 pointer-events-none',
      )}
    >
      <div className="flex items-center gap-2 shrink-0">
        <Switch id="flagged-only" data-testid="flagged-only-switch" checked={flaggedOnly} onCheckedChange={setFlaggedOnly} />
        <Label htmlFor="flagged-only" className="text-sm cursor-pointer flex items-center gap-1 whitespace-nowrap">
          <AlertTriangle className="h-3.5 w-3.5 text-yellow-500" /> Flagged only
        </Label>
      </div>

      <div className="flex items-center gap-2 shrink-0">
        <Label className="text-xs text-muted-foreground whitespace-nowrap">Min. requests</Label>
        <Input
          type="number" min={0} value={minReqs}
          onChange={(e) => setMinReqs(e.target.value === '' ? '' : Number(e.target.value))}
          placeholder={`≥ ${data?.min_reqs_flag ?? 1000}`} data-testid="min-reqs-input" className="h-8 w-24 text-sm text-right"
        />
      </div>

      <div className="flex items-center gap-2 shrink-0">
        <Label className="text-xs text-muted-foreground whitespace-nowrap">Min. 4xx%</Label>
        <Input
          type="number" min={0} max={100} value={min4xxPct}
          onChange={(e) => setMin4xxPct(e.target.value === '' ? '' : Number(e.target.value))}
          placeholder={`≥ ${data?.min_4xx_pct_flag ?? 20}`} data-testid="min-4xx-input" className="h-8 w-24 text-sm text-right"
        />
      </div>

      {cmcdEnabled && (
        <div className="flex items-center gap-2 shrink-0">
          <Switch id="streaming-only" data-testid="streaming-only-switch" checked={streamingOnly} onCheckedChange={setStreamingOnly} />
          <Label htmlFor="streaming-only" className="text-sm cursor-pointer flex items-center gap-1 whitespace-nowrap">
            <Film className="h-3.5 w-3.5 text-blue-500" /> Streaming sessions
          </Label>
        </div>
      )}

      <div className="flex items-center gap-1.5 ml-auto shrink-0">
        {(flaggedOnly || streamingOnly || minReqs !== '' || min4xxPct !== '') && (
          <Button
            variant="ghost" size="sm" className="h-8 text-xs whitespace-nowrap"
            onClick={() => { setFlaggedOnly(false); setStreamingOnly(false); setMinReqs(''); setMin4xxPct('') }}
          >
            Clear filters
          </Button>
        )}
        <Button variant="outline" size="sm" className="h-8" onClick={() => refetch()} disabled={isFetching}>
          <Clock className={cn('h-3.5 w-3.5 mr-2', isFetching && 'animate-spin')} />Refresh
        </Button>
        <CardHelpButton title="Session Scoring & Threshold Filters" label="Session scoring controls help">
          <SessionsScoringControlsHelp />
        </CardHelpButton>
      </div>
    </div>
  )
}
