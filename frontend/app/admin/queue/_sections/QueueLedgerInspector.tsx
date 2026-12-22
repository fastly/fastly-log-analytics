'use client'

import React from 'react'
import { AlertTriangle, CheckCircle2 } from 'lucide-react'
import { formatBytes, formatLocalDateTime } from '@/lib/utils'
import { flexRender, useTable } from '@tanstack/react-table'
import { basicTableFeatures, type BasicColumnDef } from '@/lib/table'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Skeleton } from '@/components/ui/skeleton'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import {
  type LedgerEntry,
  type LedgerStatusFilter,
  VALID_LEDGER_STATUSES,
} from './QueueOverviewPanels'

const leaseExpired = (item: LedgerEntry) =>
  item.status === 'claimed' && item.lease_until != null && item.lease_until * 1000 < Date.now()

export function LedgerEntriesTable({ items }: { items: LedgerEntry[] }) {
  const columns = React.useMemo<BasicColumnDef<LedgerEntry>[]>(
    () => [
      {
        id: 'status',
        header: 'Status',
        cell: ({ row }) => {
          const item = row.original
          return (
            <Badge
              variant={item.status === 'source_missing' ? 'destructive' : 'outline'}
              className={
                item.last_error || leaseExpired(item)
                  ? 'border-amber-500/40 text-amber-600 dark:text-amber-400'
                  : item.status === 'archived' || item.status === 'acknowledged'
                    ? 'border-emerald-500/40 text-emerald-600 dark:text-emerald-400'
                    : undefined
              }
            >
              {leaseExpired(item) ? 'lease expired' : item.status}
            </Badge>
          )
        },
      },
      {
        id: 'source',
        header: 'Source',
        cell: ({ row }) => {
          const item = row.original
          return (
            <div className="flex flex-col gap-0.5">
              <Badge variant="secondary" className="w-fit uppercase text-[10px]">
                {item.source_type}
              </Badge>
              <span className="font-mono text-[11px] text-muted-foreground">
                {item.service_id}
              </span>
            </div>
          )
        },
      },
      {
        id: 'object_key',
        header: 'Object Key & Error Details',
        cell: ({ row }) => {
          const item = row.original
          const sizeLabel = item.size_bytes != null && item.size_bytes > 0 ? formatBytes(item.size_bytes) : null
          return (
            <>
              <div className="font-mono text-xs break-all text-foreground">
                {item.object_key}
              </div>
              {item.last_error ? (
                <div className="mt-1 text-[11px] text-red-600 dark:text-red-400">
                  <span className="font-mono break-all">{item.last_error}</span>
                </div>
              ) : null}
              {sizeLabel ? (
                <div className="mt-0.5 text-[11px] text-muted-foreground">
                  Size: {sizeLabel}
                </div>
              ) : null}
            </>
          )
        },
      },
      {
        id: 'worker',
        header: 'Worker / Lease',
        cell: ({ row }) => {
          const item = row.original
          if (!item.owner) return <span className="text-muted-foreground">—</span>
          return (
            <>
              <div className="font-mono text-[11px]">{item.owner}</div>
              {item.lease_until != null ? (
                <div className="text-[11px] text-muted-foreground">
                  lease until {formatLocalDateTime(item.lease_until * 1000)}
                </div>
              ) : null}
            </>
          )
        },
      },
      {
        id: 'last_activity',
        header: 'Last Activity',
        cell: ({ row }) => {
          const item = row.original
          const tsSec = item.updated_at ?? item.discovered_at ?? null
          return tsSec ? formatLocalDateTime(tsSec * 1000) : '—'
        },
      },
    ],
    [],
  )

  const table = useTable({
    features: basicTableFeatures,
    data: items,
    columns,
    getRowId: (row) => `${row.service_id}:${row.object_key}`,
  })

  return (
    <div
      className="max-h-[380px] overflow-auto rounded-md border border-border bg-card"
      data-testid="admin-queue-ledger-entries"
    >
      <Table className="w-full text-xs border-collapse">
        <TableHeader className="bg-muted/50 text-muted-foreground sticky top-0 z-10 border-b">
          {table.getHeaderGroups().map((headerGroup) => (
            <TableRow key={headerGroup.id}>
              {headerGroup.headers.map((header) => (
                <TableHead
                  key={header.id}
                  className="text-left font-medium px-3 py-2 whitespace-nowrap"
                >
                  {header.isPlaceholder
                    ? null
                    : flexRender(
                        header.column.columnDef.header,
                        header.getContext(),
                      )}
                </TableHead>
              ))}
            </TableRow>
          ))}
        </TableHeader>
        <TableBody className="divide-y divide-border">
          {table.getRowModel().rows.map((row) => (
            <TableRow
              key={row.id}
              data-testid="admin-queue-ledger-row"
              className="hover:bg-muted/30 align-top"
            >
              {row.getVisibleCells().map((cell) => (
                <TableCell
                  key={cell.id}
                  className={
                    cell.column.id === 'object_key'
                      ? 'px-3 py-2.5 min-w-[280px]'
                      : cell.column.id === 'last_activity'
                        ? 'px-3 py-2.5 whitespace-nowrap text-muted-foreground'
                        : 'px-3 py-2.5 whitespace-nowrap'
                  }
                >
                  {flexRender(cell.column.columnDef.cell, cell.getContext())}
                </TableCell>
              ))}
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}

export function IngestLedgerSection({
  isLoading,
  isStatusRefetching,
  error,
  ledger,
  ledgerFilter,
  setLedgerFilter,
  shouldInspectLedger,
  problemCount,
  missingCount,
  ledgerError,
  ledgerLoading,
  ledgerItems,
}: {
  isLoading: boolean
  isStatusRefetching: boolean
  error: unknown
  ledger?: Record<string, number> | null
  ledgerFilter: LedgerStatusFilter
  setLedgerFilter: React.Dispatch<React.SetStateAction<LedgerStatusFilter>>
  shouldInspectLedger: boolean
  problemCount: number
  missingCount: number
  ledgerError: unknown
  ledgerLoading: boolean
  ledgerItems?: LedgerEntry[]
}) {
  const statusCounts = Object.entries(ledger ?? {}).filter(([status]) => status !== 'problem')
  return (
    <div
      data-testid="admin-queue-ledger-reservation"
      className="min-h-[240px] min-w-0 overflow-hidden [contain-intrinsic-size:auto_240px] [content-visibility:visible]"
    >
      <AnalyticsCard
        title="Ingest Ledger Status"
        helpTitle="Ingest Ledger Status"
        className="min-h-[240px]"
        isLoading={isLoading}
        isFetching={isStatusRefetching}
        loadingMessage="Loading queue telemetry..."
        error={error as AnalyticsCardError | null}
        helpContent={
          <div className="space-y-4 text-sm">
            <p>
              Counts every log file the High-Scale workers track, across all services, by
              ingest state.
            </p>
            <ul className="list-disc pl-5 space-y-2">
              <li>
                <strong>DISCOVERED:</strong> Found in Object Storage, waiting for a worker.
              </li>
              <li>
                <strong>CLAIMED:</strong> A worker holds a lease on it and is ingesting it.
              </li>
              <li>
                <strong>APPENDED:</strong> Rows are in ClickHouse; the archive copy is pending.
              </li>
              <li>
                <strong>ARCHIVED / ACKNOWLEDGED:</strong> Fully ingested and archived.
              </li>
              <li>
                <strong>SOURCE_DELETED:</strong> Ingested, then removed from Object Storage.
              </li>
              <li>
                <strong>SOURCE_MISSING:</strong> Gone from Object Storage before it was
                ingested.
              </li>
            </ul>
            <p>
              <strong>Needs attention</strong> lists files whose last attempt failed, whose
              worker lease expired, that went missing, or whose raw log is kept because its
              archive copy is gone. Workers retry failed files on their own; there is nothing to
              requeue by hand.
            </p>
          </div>
        }
      >
        {statusCounts.length === 0 ? (
          <p className="text-sm text-muted-foreground">Ledger is empty.</p>
        ) : (
          <div className="space-y-4">
            <div className="flex flex-wrap gap-4" data-testid="admin-queue-ledger-cards">
              {statusCounts.map(([status, count]) => {
                const isMissing = status === 'source_missing' && count > 0
                const isSelected = ledgerFilter === status
                const validFilterStatus = (
                  VALID_LEDGER_STATUSES as readonly string[]
                ).includes(status)
                return (
                  <button
                    type="button"
                    key={status}
                    data-testid={`admin-queue-ledger-${status}`}
                    onClick={() => {
                      if (validFilterStatus) {
                        setLedgerFilter((prev) =>
                          prev === status ? 'problem' : (status as LedgerStatusFilter),
                        )
                      }
                    }}
                    className={[
                      'flex flex-col items-center justify-center p-4 border rounded-lg bg-card min-w-[120px] transition-colors text-left cursor-pointer hover:border-foreground/30',
                      isMissing ? 'border-red-500/40 bg-red-500/5 text-red-600 dark:text-red-400' : '',
                      isSelected ? 'ring-2 ring-primary/40 border-primary/50' : '',
                    ]
                      .filter(Boolean)
                      .join(' ')}
                  >
                    <span className="text-3xl font-bold tabular-nums">{count}</span>
                    <span className="text-xs text-muted-foreground uppercase mt-1">
                      {status}
                    </span>
                  </button>
                )
              })}
            </div>

            {!shouldInspectLedger ? (
              <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border/60 bg-muted/20 px-3 py-2 text-xs text-muted-foreground">
                <span className="flex items-center gap-1.5">
                  <CheckCircle2 className="h-3.5 w-3.5 text-emerald-500" />
                  No failed, stalled or missing files. Click any status card above to
                  inspect its files.
                </span>
                <Button
                  variant="outline"
                  size="sm"
                  className="h-7 text-xs"
                  data-testid="admin-queue-ledger-inspect-all-btn"
                  onClick={() => setLedgerFilter('all')}
                >
                  Inspect Recent Entries
                </Button>
              </div>
            ) : (
              <div
                data-testid="admin-queue-ledger-inspector"
                className="rounded-lg border border-border bg-muted/10 p-3 space-y-3"
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="text-xs font-medium text-muted-foreground mr-1 flex items-center gap-1">
                      {problemCount > 0 ? (
                        <AlertTriangle className="h-3.5 w-3.5 text-amber-500" />
                      ) : null}
                      Filter:
                    </span>
                    {(
                      [
                        ['problem', `Needs Attention (${problemCount})`],
                        ['source_missing', `Missing (${missingCount})`],
                        ['all', 'All Recent'],
                      ] as const
                    ).map(([filterKey, label]) => (
                      <Button
                        key={filterKey}
                        type="button"
                        variant={ledgerFilter === filterKey ? 'secondary' : 'ghost'}
                        size="sm"
                        data-testid={`admin-queue-ledger-filter-${filterKey}`}
                        className="h-7 px-2.5 text-xs"
                        onClick={() => setLedgerFilter(filterKey)}
                      >
                        {label}
                      </Button>
                    ))}
                  </div>

                </div>

                {ledgerError ? (
                  <p role="alert" className="text-xs text-red-500">
                    Failed to load ledger entries: {(ledgerError as Error).message}
                  </p>
                ) : ledgerLoading ? (
                  <div className="space-y-2 py-2" data-testid="admin-queue-ledger-loading">
                    <Skeleton className="h-10 w-full" />
                    <Skeleton className="h-10 w-full" />
                  </div>
                ) : !ledgerItems || ledgerItems.length === 0 ? (
                  <p className="text-xs text-muted-foreground py-2">
                    No source files match filter{' '}
                    <span className="font-mono">{ledgerFilter}</span>.
                  </p>
                ) : (
                  <LedgerEntriesTable items={ledgerItems} />
                )}
              </div>
            )}
          </div>
        )}
      </AnalyticsCard>
    </div>
  )
}
