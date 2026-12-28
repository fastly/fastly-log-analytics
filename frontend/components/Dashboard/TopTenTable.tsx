'use client'

import React, { useMemo, useState } from 'react'
import { flexRender, useTable } from '@tanstack/react-table'
import { basicTableFeatures, type BasicColumnDef } from '@/lib/table'
import { sanitizeCsvCell } from '@/lib/exportCsv'
import { DashboardTableData } from '@/types/api'
import { useFilterStore, usePopGeoStore } from '@/stores/filterStore'
import { Copy, Check, EyeOff, TrendingUp, TrendingDown, Search, Loader2, X } from 'lucide-react'
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Skeleton } from '@/components/ui/skeleton'
import { Table, TableBody, TableCell, TableRow } from '@/components/ui/table'
import { cn, isIpFamilyField, formatValue, calculateDelta, formatCount, formatCountMaybe } from "@/lib/utils";
import { PopLabel, formatPopGeo } from '@/components/DataTable'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from "@/components/ui/tooltip"
import { useDebounce } from '@/hooks/useDashboardCards'
import { useActiveLogFields, useFieldValues, useLogFieldsCatalog, useMaskIps } from '@/hooks/useBootstrap'
import { GENERATED_VIRTUAL_FIELD_PREREQS } from '@/lib/generated/catalogMeta.generated'
import { useCopyToClipboard } from '@/hooks/useSSE'
import { CardHelpButton } from '@/components/ui/confirm-dialog'
import { TopDimensionTableHelp } from '@/app/dashboard/_sections/DashboardHelp'

interface FieldSearchDialogProps {
  field: string
  title: string
}

export function FieldSearchDialog({ field, title }: FieldSearchDialogProps) {
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const [knownLabels, setKnownLabels] = useState<Record<string, string>>({})
  const [syncedValues, setSyncedValues] = useState<NonNullable<typeof data>['values'] | undefined>(undefined)
  const debouncedSearch = useDebounce(search)

  const addFilter = useFilterStore(s => s.addFilter)
  const removeFilter = useFilterStore(s => s.removeFilter)
  const filters = useFilterStore(s => s.filters)
  const popGeoMap = usePopGeoStore(s => s.map)

  const { data, isLoading, isFetching, error, refetch } = useFieldValues({ field, search: debouncedSearch, limit: 50, enabled: open })

  if (data?.values !== syncedValues) {
    setSyncedValues(data?.values)
    const values = data?.values
    if (values?.length) {
      let next: Record<string, string> | null = null
      for (const entry of values) {
        if (!entry.label) continue
        const key = `${field}:${String(entry.value)}`
        if (knownLabels[key] !== entry.label) {
          if (!next) next = { ...knownLabels }
          next[key] = entry.label
        }
      }
      if (next) setKnownLabels(next)
    }
  }

  const currentLabelByValue = useMemo(
    () =>
      new Map(
        (data?.values ?? [])
          .filter((v): v is typeof v & { label: string } => Boolean(v.label))
          .map((v) => [String(v.value), v.label]),
      ),
    [data?.values],
  )
  const getLabel = (val: string | number) =>
    currentLabelByValue.get(String(val)) ?? knownLabels[`${field}:${String(val)}`]

  // Filters already active for this field are pinned to the top of the list,
  // so re-opening the dialog shows what's currently selected. They follow the
  // live search text (the pins are client-side, no need to wait for the
  // debounced fetch) and clicking a pin removes that filter without closing
  // the dialog, so several can be cleared in one visit.
  const searchLower = search.toLowerCase()
  const selectedPills = filters.filter((f) => {
    if (f.column !== field) return false
    if (!search) return true
    if (f.value.toLowerCase().includes(searchLower)) return true
    const lbl = getLabel(f.value)
    if (lbl && lbl.toLowerCase().includes(searchLower)) return true
    if (field === 'pop') {
      const popGeo = formatPopGeo(popGeoMap[f.value.toUpperCase()])
      if (popGeo && popGeo.toLowerCase().includes(searchLower)) return true
    }
    return String(formatValue(field, f.value)).toLowerCase().includes(searchLower)
  })
  const selectedValues = new Set(selectedPills.map(f => f.value))
  const countByValue = new Map((data?.values ?? []).map(v => [String(v.value), v.count]))
  const unselected = (data?.values ?? []).filter(v => !selectedValues.has(String(v.value)))

  const handleSelect = (value: string | number) => {
    addFilter(field, String(value), 'include')
    setOpen(false)
  }

  const renderValue = (value: string | number, label?: string | null) =>
    field === 'pop'
      ? <PopLabel code={String(value)} />
      : (label || formatValue(field, value))

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger
        render={
          <Button variant="ghost" size="icon" aria-label={`Search ${title}`} className="h-6 w-6 text-muted-foreground hover:text-foreground" />
        }
      >
        <Search className="h-3.5 w-3.5" aria-hidden="true" />
      </DialogTrigger>
      <DialogContent className="sm:max-w-[500px]">
        <DialogHeader>
          <DialogTitle>Search {title}</DialogTitle>
        </DialogHeader>
        <div className="py-2">
          <div className="relative mb-4">
            <Input
              placeholder={`Search for a ${title}...`}
              value={search}
              onChange={e => setSearch(e.target.value)}
              className="pr-9"
              autoFocus
            />
            {isFetching && (
              <div className="absolute right-3 top-1/2 -translate-y-1/2">
                <Loader2 className="h-4 w-4 animate-spin text-muted-foreground" />
              </div>
            )}
          </div>
          <ScrollArea className="h-[300px] border rounded-md p-2">
            <div className="flex flex-col gap-1">
              {selectedPills.length > 0 && (
                <>
                  <div className="px-3 pt-1 pb-0.5 text-[10px] font-bold uppercase tracking-widest text-muted-foreground">
                    Selected
                  </div>
                  {selectedPills.map(pill => (
                    <button
                      key={pill.id}
                      onClick={() => removeFilter(pill.id)}
                      aria-label={`Remove ${pill.mode} filter ${pill.value}`}
                      className="flex items-center justify-between px-3 py-2 text-sm bg-muted/50 hover:bg-muted rounded-sm transition-colors text-left"
                    >
                      <span className="flex items-center gap-2 truncate max-w-[300px]">
                        {pill.mode === 'exclude' ? (
                          <X className="h-3.5 w-3.5 shrink-0 text-red-500" aria-hidden="true" />
                        ) : (
                          <Check className="h-3.5 w-3.5 shrink-0 text-green-500" aria-hidden="true" />
                        )}
                        {renderValue(pill.value, getLabel(pill.value))}
                      </span>
                      <span className="text-muted-foreground text-xs">
                        {formatCountMaybe(countByValue.get(pill.value)) ?? ''}
                      </span>
                    </button>
                  ))}
                  <div className="border-t my-1" aria-hidden="true" />
                </>
              )}
              {error ? (
                <div role="alert" className="space-y-2 p-4 text-sm">
                  <p>{error.message}</p>
                  <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
                    Retry search
                  </Button>
                </div>
              ) : isLoading ? (
                <div className="space-y-2 p-2">
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                </div>
              ) : unselected.length === 0 ? (
                <div className="p-4 text-center text-sm text-muted-foreground">
                  {selectedPills.length > 0 ? 'No other values found' : 'No results found'}
                </div>
              ) : (
                unselected.map(v => (
                  <button
                    key={String(v.value)}
                    onClick={() => handleSelect(v.value as string | number)}
                    className="flex items-center justify-between px-3 py-2 text-sm hover:bg-muted rounded-sm transition-colors text-left"
                  >
                    <span className="truncate max-w-[300px]">
                      {renderValue(v.value as string | number, v.label)}
                    </span>
                    <span className="text-muted-foreground text-xs">{formatCount(v.count)}</span>
                  </button>
                ))
              )}
            </div>
          </ScrollArea>
        </div>
      </DialogContent>
    </Dialog>
  )
}

type DashboardTableDataWithMeta = DashboardTableData & {
  approximate?: boolean
  unattributed?: number
  distinctEstimated?: boolean
}

interface TopTenTableProps {
  title: string
  icon?: React.ReactNode
  field?: string
  data?: DashboardTableDataWithMeta
  compareData?: DashboardTableData
  onRowClick?: (field: string, value: string | number) => void
  inActiveFormat?: boolean
}

function NotLoggedIndicator() {
  return (
    <Tooltip>
      {/* A-8 (a11y, WCAG 2.1.1): tabIndex + role="button" so keyboard
          users can focus the EyeOff icon and reveal the tooltip. We
          can't use a real <button> inside the <h3> tree without
          breaking the heading's inline flow / cursor behavior. */}
      <TooltipTrigger
        render={
          <span
            className="inline-flex items-center rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            tabIndex={0}
            role="button"
            aria-label="Not currently being logged"
          />
        }
      >
        <EyeOff className="h-3 w-3 text-muted-foreground/70" />
      </TooltipTrigger>
      <TooltipContent>
        <p className="text-[10px]">Not currently being logged — showing historical data only.</p>
      </TooltipContent>
    </Tooltip>
  )
}

type TopTenItem = DashboardTableData['top'][number]

export const TopTenTable = React.memo(function TopTenTable({ title, icon, field, data, compareData, onRowClick, inActiveFormat = true }: TopTenTableProps) {
  const { copied, copy } = useCopyToClipboard(2000)
  const { data: catalog } = useLogFieldsCatalog()
  const { ready: activeFieldsReady, isFieldActive } = useActiveLogFields()
  // PII: a masking analyst can't drill down by client IP (value is masked,
  // backend 403s the filter). Make the `ip` card's rows non-interactive and
  // hide its value-search dialog. Other cards (incl. `oip`) are unaffected.
  const maskIps = useMaskIps()
  const filterBlocked = maskIps && isIpFamilyField(field ?? '')

  const isApproximate = data?.approximate === true
  const unattributed = typeof data?.unattributed === 'number' && data.unattributed > 0 ? data.unattributed : 0
  const distinctEstimated = data?.distinctEstimated === true
  const approxTooltip = isApproximate
    ? [
        unattributed > 0
          ? `Counts are lower bounds (≥): ${formatCount(unattributed)} rows fell outside the kept summary values.`
          : 'Counts are lower bounds (≥) from kept summary values.',
        distinctEstimated ? 'Distinct count is estimated (≈) with HyperLogLog.' : '',
      ].filter(Boolean).join(' ')
    : ''
  const topItems = useMemo(() => data?.top?.slice(0, 10) ?? [], [data?.top])
  const maxCount = useMemo(() => (topItems.length > 0 ? Math.max(...topItems.map((i) => i.count)) : 1), [topItems])
  const compareMap = useMemo(() => new Map(compareData?.top?.map((i) => [i.value, i.count]) || []), [compareData?.top])

  const columns = useMemo<BasicColumnDef<TopTenItem>[]>(
    () => [
      {
        id: 'row',
        cell: ({ row: { original: item } }) => {
          const displayVal = item.label || formatValue(field, item.value as string | number)
          const compCount = compareMap.get(item.value)
          const delta = calculateDelta(item.count, compCount)

          // A-5: pair the color signal with a Trending* icon + aria-label so
          // direction is conveyed without relying on red/green alone (WCAG 1.4.1).
          const deltaPct = delta !== null ? delta.toFixed(0) : null
          const deltaAriaLabel = delta === null
            ? undefined
            : delta > 0
              ? `Increased by ${deltaPct}% versus comparison period`
              : delta < 0
                ? `Decreased by ${Math.abs(delta).toFixed(0)}% versus comparison period`
                : 'No change versus comparison period'
          const DeltaIcon = delta !== null && delta > 0 ? TrendingUp : delta !== null && delta < 0 ? TrendingDown : null

          const rowInner = (
            <>
              <div
                className="absolute inset-y-0 left-0 bg-primary/10 transition-all duration-300"
                style={{ width: `${(item.count / maxCount) * 100}%` }}
                aria-hidden="true"
              />
              {/* Let the value use all space the count/delta badge doesn't
                  need (flex-1 + min-w-0 for in-flex truncation) rather than a
                  fixed 65% cap — short values like IPs then fit fully while
                  long URLs/UAs still truncate. The badge is shrink-0 so it
                  always keeps its room. */}
              <span className={cn("relative z-10 truncate pr-4 min-w-0", "flex-1")}>
                {field === 'pop' ? <PopLabel code={String(item.value)} /> : displayVal}
              </span>
              <div className="relative z-10 flex items-center gap-2 shrink-0">
                {delta !== null && (
                  <span
                    className={cn(
                      "inline-flex items-center gap-0.5 text-[10px] font-bold tabular-nums",
                      delta > 0 ? "text-red-500" : delta < 0 ? "text-green-500" : "text-muted-foreground"
                    )}
                    aria-label={deltaAriaLabel}
                  >
                    {DeltaIcon && <DeltaIcon className="h-3 w-3" aria-hidden="true" />}
                    <span aria-hidden="true">{delta > 0 ? '+' : ''}{deltaPct}%</span>
                  </span>
                )}
                <span className="text-xs font-mono tabular-nums text-muted-foreground">{isApproximate ? '≥' : ''}{formatCount(item.count)}</span>
              </div>
            </>
          )

          // PII: for a masking analyst the `ip` card is read-only — render a
          // static row (no filter drill-down) instead of the clickable button.
          if (filterBlocked) {
            return (
              <div
                className="group flex items-center justify-between py-1.5 pl-4.5 pr-2 -mx-2 rounded-sm text-sm text-left relative overflow-hidden w-full"
                title={String(displayVal)}
              >
                {rowInner}
              </div>
            )
          }

          return (
            // A-4: native <button> for keyboard reachability + Enter/Space
            // activation + focus ring for free (WCAG 2.1.1 / 4.1.2). The
            // visual row layout is preserved via the reset classes.
            <button
              type="button"
              className="group flex items-center justify-between py-1.5 pl-4.5 pr-2 -mx-2 rounded-sm cursor-pointer hover:bg-muted/50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring text-sm text-left relative overflow-hidden w-full bg-transparent border-0"
              onClick={() => onRowClick?.(field ?? '', item.value as string | number)}
              title={String(displayVal)}
              aria-label={`Filter to ${displayVal}`}
            >
              {rowInner}
            </button>
          )
        },
      },
    ],
    [field, compareMap, maxCount, filterBlocked, onRowClick, isApproximate],
  )
  const table = useTable({ features: basicTableFeatures, data: topItems, columns })

  if (!data || !data.top || data.top.length === 0) {
    let requiredGroupMessage = ''
    if (field && catalog?.fields) {
      const fieldMeta = catalog.fields.find(f => f.id === field)
      const groupId = fieldMeta?.group
      const prereq = GENERATED_VIRTUAL_FIELD_PREREQS[field]

      if (groupId === 'VIRTUAL' || prereq) {
        if (prereq) {
          const reqAll = prereq.required_fields ?? []
          const reqAny = prereq.required_any_fields ?? []
          const missingAll = activeFieldsReady
            ? reqAll.filter((id) => !isFieldActive(id))
            : !inActiveFormat
              ? reqAll
              : []
          const missingAny = activeFieldsReady
            ? reqAny.length > 0 && !reqAny.some((id) => isFieldActive(id))
            : !inActiveFormat && reqAny.length > 0
          if (missingAll.length > 0 || missingAny) {
            if (prereq.prereq_message) {
              requiredGroupMessage = prereq.prereq_message
            } else {
              const labels = (missingAll.length > 0 ? missingAll : reqAny).map(
                (id) => (catalog.fields ?? []).find((f) => f.id === id)?.label || id,
              )
              requiredGroupMessage = `Requires ${labels.join(' / ')} field${labels.length > 1 ? 's' : ''} to be enabled in Fastly logging.`
            }
          }
        }
      } else if (groupId) {
        if (!inActiveFormat) {
          const groupMeta = catalog.groups?.find(g => g.id === groupId)
          if (groupMeta) {
            requiredGroupMessage = `Requires ${groupMeta.label} fields to be enabled in Fastly logging.`
          }
        }
      }
    }

    return (
      <div className="flex flex-col border rounded-lg p-4 min-h-[392px] h-full bg-card [content-visibility:auto] [contain-intrinsic-size:392px]">
        <div className="flex items-center justify-between mb-3">
          <h3 className="text-sm font-medium tracking-tight flex items-center gap-1.5">
            {icon} {title}
            {!inActiveFormat && <NotLoggedIndicator />}
          </h3>
          <div className="flex items-center gap-1">
            {field && !filterBlocked && <FieldSearchDialog field={field} title={title} />}
            <CardHelpButton title={title} label={`${title} help`}>
              <TopDimensionTableHelp title={title} field={field} />
            </CardHelpButton>
          </div>
        </div>
        <div data-empty-placeholder="true" className="flex flex-col flex-1 items-center justify-center text-muted-foreground text-sm border-t border-dashed mt-1 pt-4 text-center">
          <span className="mb-1">No data available</span>
          {requiredGroupMessage && (
            <span className="text-[10px] opacity-70 px-4">
              {requiredGroupMessage}
            </span>
          )}
        </div>
      </div>
    )
  }

  const handleCopyCSV = (e: React.MouseEvent) => {
    e.stopPropagation()
    const header = `${sanitizeCsvCell(field)},count\n`
    const rows = topItems.map(item =>
      `${sanitizeCsvCell(item.label || item.value, true)},${sanitizeCsvCell(item.count)}`,
    ).join('\n')
    copy(header + rows)
  }

  return (
    <div className="flex flex-col border rounded-lg p-4 min-h-[392px] h-full bg-card [content-visibility:auto] [contain-intrinsic-size:392px]">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium tracking-tight flex items-center gap-1.5">
          {icon} {title} <span className="text-muted-foreground font-normal text-xs ml-1">(Top 10)</span>
          {isApproximate && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <span
                    className="inline-flex items-center px-1.5 py-0.5 rounded bg-muted text-muted-foreground text-[10px] font-semibold cursor-help focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    tabIndex={0}
                    role="note"
                    aria-label={approxTooltip}
                  />
                }
              >
                ≥{distinctEstimated ? ' / ≈' : ''}
              </TooltipTrigger>
              <TooltipContent className="max-w-[260px]">
                <p className="text-[10px]">{approxTooltip}</p>
              </TooltipContent>
            </Tooltip>
          )}
          {!inActiveFormat && <NotLoggedIndicator />}
        </h3>
        <div className="flex items-center gap-1">
          <Tooltip>
            {/* A-8 (a11y, WCAG 2.1.1): render the Button directly as the
                trigger — a wrapping <span> would shadow keyboard focus
                from the underlying button. */}
            <TooltipTrigger
              render={
                <Button
                  variant="ghost"
                  size="icon"
                  aria-label={copied ? 'Copied!' : 'Copy table as CSV'}
                  className="h-7 w-7 text-muted-foreground hover:text-primary"
                  onClick={handleCopyCSV}
                />
              }
            >
              {copied ? <Check className="h-3.5 w-3.5 text-green-500" aria-hidden="true" /> : <Copy className="h-3.5 w-3.5" aria-hidden="true" />}
            </TooltipTrigger>
            <TooltipContent>
              <p className="text-[10px]">{copied ? 'Copied!' : 'Copy as CSV'}</p>
            </TooltipContent>
          </Tooltip>
          {field && !filterBlocked && <FieldSearchDialog field={field} title={title} />}
          <CardHelpButton title={title} label={`${title} help`}>
            <TopDimensionTableHelp title={title} field={field} />
          </CardHelpButton>
        </div>
      </div>
      <Table className="flex-1 table-fixed">
        <TableBody>
          {table.getRowModel().rows.map((row) => (
            <TableRow key={String(row.original.value)} className="border-0 hover:bg-transparent">
              {row.getVisibleCells().map((cell) => (
                <TableCell key={cell.id} className="p-0 py-[1px]">
                  {flexRender(cell.column.columnDef.cell, cell.getContext())}
                </TableCell>
              ))}
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {isApproximate && (
        <p className="mt-2 pt-1.5 border-t border-dashed text-[10px] text-muted-foreground">
          ≥ lower-bound counts
          {unattributed > 0 ? ` · ${formatCount(unattributed)} unattributed` : ''}
          {distinctEstimated ? ' · ≈ est. distinct' : ''}
        </p>
      )}
    </div>
  )
})
