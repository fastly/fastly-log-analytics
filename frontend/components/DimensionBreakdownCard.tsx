'use client'

import React from 'react'
import type { Dispatch, SetStateAction } from 'react'
import type { ColumnVisibilityState } from '@tanstack/react-table'
import type { ColumnDef } from '@/lib/table'
import { AnalyticsCard, type AnalyticsCardError } from '@/components/AnalyticsCard'
import { ColumnVisibilityDropdown, DataTable, FilterValueCell } from '@/components/DataTable'
import { approxMark, boundMark, type NetworkRollupMeta } from '@/components/network/rollupLabels'
import { useActiveLogFields } from '@/hooks/useBootstrap'
import { GENERATED_CARD_LABELS } from '@/lib/generated/catalogMeta.generated'
import { useColumnVisibility } from '@/hooks/useSSE'
import { formatCountMaybe } from '@/lib/utils'

const METRIC_COLUMN_LABELS: Record<string, string> = {
  ip_count: 'Unique IPs',
  request_count: 'Requests',
  share_pct: 'Share',
}

export interface DimensionBreakdownSpec {
  section: string
  keyField: string
  keyHeader: string
  filterColumn: string
  keyMaxWidthClass?: string
  includeUniqIp?: boolean
  includeSharePct?: boolean
}

function markCount(mark: string, n: number | null | undefined) {
  const text = formatCountMaybe(n)
  return text === undefined ? '—' : `${mark}${text}`
}

export function createDimensionBreakdownColumns<
  TRow extends { ip_count?: number | null; request_count?: number | null; share_pct?: number | null },
>(
  spec: DimensionBreakdownSpec,
  rollup?: NetworkRollupMeta,
): ColumnDef<TRow>[] {
  const cols: ColumnDef<TRow>[] = [
    {
      accessorKey: spec.keyField,
      header: spec.keyHeader,
      cell: ({ row }) => {
        const raw = (row.original as Record<string, unknown>)[spec.keyField]
        const value = typeof raw === 'string' ? raw : raw == null ? '' : String(raw)
        return (
          <FilterValueCell
            filters={[{ column: spec.filterColumn, value }]}
            className="font-mono text-[10px]"
            containerClassName={spec.keyMaxWidthClass ?? 'max-w-[240px]'}
          />
        )
      },
    },
  ]

  if (spec.includeUniqIp !== false) {
    cols.push({
      accessorKey: 'ip_count',
      header: METRIC_COLUMN_LABELS.ip_count,
      cell: ({ row }) => markCount(approxMark(rollup, `${spec.section}.ip_count`), row.original.ip_count),
    })
  }

  cols.push({
    accessorKey: 'request_count',
    header: METRIC_COLUMN_LABELS.request_count,
    cell: ({ row }) =>
      markCount(boundMark(rollup, `${spec.section}.request_count`), row.original.request_count),
  })

  if (spec.includeSharePct) {
    cols.push({
      accessorKey: 'share_pct',
      header: METRIC_COLUMN_LABELS.share_pct,
      cell: ({ row }) => `${(row.original.share_pct ?? 0).toFixed(2)}%`,
    })
  }

  return cols
}

export function defaultBreakdownColumnIds(spec: DimensionBreakdownSpec): string[] {
  return [
    spec.keyField,
    ...(spec.includeUniqIp !== false ? ['ip_count'] : []),
    'request_count',
    ...(spec.includeSharePct ? ['share_pct'] : []),
  ]
}

export interface DimensionBreakdownCardProps<
  TRow extends { ip_count?: number | null; request_count?: number | null; share_pct?: number | null },
> {
  spec: DimensionBreakdownSpec
  title: string
  icon: React.ReactNode
  helpTitle: string
  helpContent: React.ReactNode
  data: TRow[] | undefined
  isLoading: boolean
  isFetching: boolean
  error: AnalyticsCardError | null
  loadingMessage: string
  emptyMessage: string
  inactiveEmptyMessage?: string
  rollup?: NetworkRollupMeta
  columnIds?: readonly string[]
  visibility?: ColumnVisibilityState
  onVisibilityStateChange?: Dispatch<SetStateAction<ColumnVisibilityState>>
  onColumnVisibilityToggle?: (id: string, visible: boolean) => void
  optInFieldId?: string
  visibleOverride?: boolean
  requiredAnyFieldIds?: readonly string[]
  banner?: React.ReactNode
  wrapperClassName?: string
  cardClassName?: string
  tableContainerClassName?: string
}

export function DimensionBreakdownCard<
  TRow extends { ip_count?: number | null; request_count?: number | null; share_pct?: number | null },
>({
  spec,
  title,
  icon,
  helpTitle,
  helpContent,
  data,
  isLoading,
  isFetching,
  error,
  loadingMessage,
  emptyMessage,
  inactiveEmptyMessage,
  rollup,
  columnIds,
  visibility: controlledVisibility,
  onVisibilityStateChange,
  onColumnVisibilityToggle,
  optInFieldId,
  visibleOverride,
  requiredAnyFieldIds,
  banner,
  wrapperClassName,
  cardClassName = 'h-[360px] [contain-intrinsic-size:360px] [content-visibility:auto]',
  tableContainerClassName = 'max-h-[240px]',
}: DimensionBreakdownCardProps<TRow>) {
  const { ready: activeFieldsReady, isFieldActive } = useActiveLogFields()
  const [internalVis, setInternalVis, onInternalVisChange] = useColumnVisibility()
  const visibility = controlledVisibility ?? internalVis
  const handleVisibilityStateChange = onVisibilityStateChange ?? setInternalVis
  const handleColumnVisibilityToggle = onColumnVisibilityToggle ?? onInternalVisChange
  const resolvedColumnIds = React.useMemo(
    () => columnIds ?? defaultBreakdownColumnIds(spec),
    [columnIds, spec],
  )

  const columns = React.useMemo(() => createDimensionBreakdownColumns<TRow>(spec, rollup), [spec, rollup])
  const labeledColumns = React.useMemo(
    () =>
      resolvedColumnIds.map((id) => ({
        id,
        label: METRIC_COLUMN_LABELS[id] ?? (id === spec.keyField ? spec.keyHeader : (GENERATED_CARD_LABELS[id] ?? id)),
      })),
    [resolvedColumnIds, spec.keyField, spec.keyHeader],
  )

  if (optInFieldId) {
    const visible = visibleOverride ?? (activeFieldsReady && isFieldActive(optInFieldId))
    if (!visible) return null
  }

  const requiredFieldsActive =
    !requiredAnyFieldIds ||
    requiredAnyFieldIds.length === 0 ||
    requiredAnyFieldIds.some((id) => isFieldActive(id))

  const card = (
    <AnalyticsCard
      title={title}
      icon={icon}
      headerAction={
        <ColumnVisibilityDropdown
          columns={labeledColumns}
          visibility={visibility}
          onChange={handleColumnVisibilityToggle}
        />
      }
      isLoading={isLoading}
      isFetching={isFetching}
      loadingMessage={loadingMessage}
      error={error}
      className={cardClassName}
      contentClassName="p-0"
      helpTitle={helpTitle}
      helpContent={helpContent}
    >
      {banner}
      <DataTable
        columns={columns}
        data={data || []}
        emptyMessage={
          isLoading ? '' : requiredFieldsActive ? emptyMessage : (inactiveEmptyMessage ?? emptyMessage)
        }
        hideToolbar
        tableContainerClassName={tableContainerClassName}
        columnVisibility={visibility}
        onColumnVisibilityChange={handleVisibilityStateChange}
      />
    </AnalyticsCard>
  )

  return wrapperClassName ? <div className={wrapperClassName}>{card}</div> : card
}
