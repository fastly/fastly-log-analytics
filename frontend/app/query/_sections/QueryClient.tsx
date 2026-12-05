'use client'

import React, { Suspense, useState, useEffect, useEffectEvent, useMemo, useCallback } from 'react'
import dynamic from 'next/dynamic'
import { parseAsString, parseAsStringLiteral, useQueryStates } from 'nuqs'
import { useQuery, useMutation } from '@tanstack/react-query'
import { useShallow } from 'zustand/react/shallow'
import type { SortingState } from '@tanstack/react-table'
import type { ColumnDef } from '@/lib/table'
import { adminFetch, client, unwrapClient, queryKeys } from '@/lib/api'
import { useFilterStore } from '@/stores/filterStore'
import {
  useEffectiveServiceId,
  useBootstrapResolved,
  useFieldLabel,
  useLogFieldsCatalog,
} from '@/hooks/useBootstrap'
import { useDebouncedFilterPayload, useFilterUrlWriteback } from '@/hooks/useDashboardCards'
import { useDateFormat, useDerivedState, useLocalStorageString } from '@/hooks/useSSE'
import { Button } from '@/components/ui/button'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Play, Search, AlertCircle, Database, Terminal } from 'lucide-react'
import { NoServiceSelected } from '@/components/ReportLayout'
import { CardHelpButton, PageHeader } from '@/components/ui/confirm-dialog'
import { QueryEditorHelp, QueryResultsHelp } from './QueryHelp'
import { Badge } from '@/components/ui/badge'
import { isCloudMode } from '@/lib/cloud-engine/mode'
import { QueryAccelerationBadge } from '@/components/QueryAccelerationBadge'
import { applyUrlFiltersJsonToStore, downloadAsCsv } from '@/lib/utils'
import { Skeleton } from '@/components/ui/skeleton'
import { buildQueryRequest, buildStructuredSql, isNumericType } from '@/lib/sqlBuilder'
import { NON_BUILTIN_LOGGABLE_GROUPS } from '@/lib/apiLogFields'
import { parseJsonAsync } from '@/lib/workers/parseJson'
import type { components } from '@/types/api.generated'
import {
  ModeToggle,
  StructuredMode,
  DatasetToggle,
  RUM_SCHEMAS,
  DEFAULT_LOG_SCHEMA,
  type QueryMode,
} from './QueryEditorSection'
import { PatternsTab } from '@/components/Insights/PatternsTab'
import { compilePipeToDuckDBSql } from '@/lib/pipe-compiler'
import {
  QueryToolbar,
  QueryInitializingSkeleton,
  SKELETON_ROWS,
  type QueryResponse,
} from './QueryToolbarAndResults'

const RawSqlMode = dynamic(
  () => import('./RawSqlEditor').then((m) => m.RawSqlMode),
  { ssr: false, loading: () => <Skeleton className="h-[424px] w-full rounded-none" /> },
)
const ResultsTable = dynamic(
  () => import('./QueryResultsTable').then((m) => m.ResultsTable),
  { ssr: false, loading: () => <Skeleton className="h-[380px] w-full rounded-lg" /> },
)

export {
  buildStructuredSql,
  QueryToolbar,
  ModeToggle,
  StructuredMode,
  type QueryMode,
}

export const queryPageUrlParsers = {
  q: parseAsString,
  mode: parseAsStringLiteral(['raw'] as const),
  start_time: parseAsString,
  end_time: parseAsString,
  filters: parseAsString,
}

interface ErrorBody {
  detail?: string | { message?: string; error?: string }
  message?: string
}

function errorBodyMessage(body: ErrorBody | null): string | undefined {
  const detail = body?.detail
  return typeof detail === 'string' ? detail : detail?.message || detail?.error || body?.message
}

const HISTORY_KEY = 'fastly_qe_history'

function applyDeepLinkToFilterStore(
  qsStart: string | null,
  qsEnd: string | null,
  qsFilters: string | null,
): boolean {
  if (typeof window === 'undefined') return false
  const store = useFilterStore.getState()
  let mutated = false
  if (qsStart && qsEnd) {
    store.setRange(qsStart, qsEnd)
    mutated = true
  }
  if (applyUrlFiltersJsonToStore(qsFilters, store)) {
    mutated = true
  }
  return mutated
}

function parseHistory(raw: string | null): { sql: string; ts: number }[] {
  if (!raw) return []
  try {
    return JSON.parse(raw)
  } catch {
    return []
  }
}

function QueryPageInner() {
  const [urlParams, setUrlParams] = useQueryStates(queryPageUrlParsers, { history: 'replace', shallow: true })
  const activeServiceId = useEffectiveServiceId() ?? null
  const bootstrapResolved = useBootstrapResolved()
  const { full, abbr } = useDateFormat()
  const getFieldLabel = useFieldLabel()

  const urlQueryParam = urlParams.q
  const urlMode: QueryMode = urlParams.mode === 'raw' || Boolean(urlQueryParam) ? 'raw' : 'structured'
  const [mode, setMode] = useDerivedState<QueryMode>(urlMode)

  const [deepLinked] = useState(() =>
    applyDeepLinkToFilterStore(urlParams.start_time, urlParams.end_time, urlParams.filters),
  )
  const { startTime, endTime } = useFilterStore(
    useShallow((state) => ({ startTime: state.startTime, endTime: state.endTime })),
  )
  const filterPayload = useDebouncedFilterPayload(true)
  useFilterUrlWriteback()

  const [hasUserRun, setHasUserRun] = useState(deepLinked)
  type Dataset = components['schemas']['QueryRequest']['dataset']
  const [dataset, setDataset] = useState<Dataset>('logs')
  const [rawSql, setRawSql] = useState(() => urlQueryParam || 'SELECT * FROM logs LIMIT 100')

  const handleDatasetChange = useCallback((nextDataset: Dataset) => {
    setDataset(nextDataset)
    setRawSql(`SELECT * FROM ${nextDataset} LIMIT 100`)
  }, [])

  const [maxRows, setMaxRows] = useState<number>(100)
  const [pipeExpr, setPipeExpr] = useState<string>('')
  const [explain, setExplain] = useState<boolean>(false)
  const [historyRaw, writeHistoryRaw] = useLocalStorageString(HISTORY_KEY)
  const history = useMemo(() => parseHistory(historyRaw), [historyRaw])
  const [structuredSorting, setStructuredSorting] = useState<SortingState>([{ id: 'timestamp', desc: true }])

  const { data: schemaData } = useQuery({
    queryKey: queryKeys.admin.schema(activeServiceId),
    queryFn: async ({ signal }) => unwrapClient(client.GET('/api/schema', { signal })),
    enabled: !!activeServiceId,
    staleTime: 5 * 60_000,
  })

  const { data: catalog } = useLogFieldsCatalog()
  const activeFieldTypes = useMemo<Record<string, string>>(() => {
    const out: Record<string, string> = {}
    if (dataset === 'logs') {
      for (const f of catalog?.fields ?? []) if (f.id && f.sql_type) out[f.id] = f.sql_type
      const customList = Array.isArray(catalog?.custom_fields) ? catalog.custom_fields : []
      for (const cf of customList) {
        const cfObj = cf as { name?: string; id?: string; sql_type?: string; duckdb_type?: string }
        const cfName = cfObj.name || cfObj.id
        const cfType = cfObj.duckdb_type || cfObj.sql_type
        if (cfName && cfType) out[cfName] = cfType
      }
      for (const col of schemaData?.schema ?? []) {
        if (col.name && col.type && !(col.name in out)) out[col.name] = col.type
      }
    } else {
      const auxCols = schemaData?.auxiliary_tables?.[dataset]
      if (auxCols?.length) {
        for (const col of auxCols) if (col.name && col.type) out[col.name] = col.type
      }
      for (const f of RUM_SCHEMAS[dataset] || []) {
        if (!(f.name in out)) out[f.name] = f.type
      }
    }
    return out
  }, [dataset, catalog, schemaData])

  const activeSchema = useMemo<{ name: string; type: string }[]>(() => {
    if (dataset === 'client_vitals' || dataset === 'client_errors') {
      const auxCols = schemaData?.auxiliary_tables?.[dataset]
      if (auxCols?.length) {
        const byName = new Map<string, string>()
        for (const item of auxCols) {
          if (item.name) byName.set(item.name, item.type || 'VARCHAR')
        }
        for (const item of RUM_SCHEMAS[dataset] || []) {
          if (!byName.has(item.name)) byName.set(item.name, item.type)
        }
        return Array.from(byName, ([name, type]) => ({ name, type }))
      }
      return RUM_SCHEMAS[dataset]
    }
    const rawList = schemaData?.schema ?? []
    if (rawList.length > 0) {
      return rawList
        .map((item) => ({ name: item.name || '', type: item.type || 'VARCHAR' }))
        .filter((item) => Boolean(item.name))
    }
    if (catalog?.fields?.length) {
      return catalog.fields
        .filter((f) => Boolean(f.id) && !(f.group != null && NON_BUILTIN_LOGGABLE_GROUPS.has(f.group)))
        .map((f) => ({ name: f.id, type: f.sql_type || 'VARCHAR' }))
    }
    return DEFAULT_LOG_SCHEMA
  }, [dataset, schemaData, catalog])

  const activeTableName = useMemo(() => {
    if (dataset === 'client_vitals' || dataset === 'client_errors') return dataset
    return schemaData?.table_name || 'logs'
  }, [dataset, schemaData])

  const structuredTableName = dataset === 'client_vitals' || dataset === 'client_errors' ? dataset : 'logs'

  const structuredSql = useMemo(
    () =>
      buildStructuredSql(
        filterPayload,
        startTime,
        endTime,
        structuredSorting,
        maxRows,
        activeFieldTypes,
        structuredTableName,
      ),
    [filterPayload, startTime, endTime, structuredSorting, maxRows, activeFieldTypes, structuredTableName],
  )

  const extraNumericColumns = useMemo(
    () =>
      Object.entries(activeFieldTypes)
        .filter(([, colType]) => isNumericType(colType))
        .map(([colName]) => colName),
    [activeFieldTypes],
  )

  const effectiveSql = useMemo(() => {
    if (mode !== 'structured') return rawSql
    if (pipeExpr.trim()) {
      try {
        return compilePipeToDuckDBSql(pipeExpr, structuredTableName, extraNumericColumns)
      } catch {
        return structuredSql
      }
    }
    return structuredSql
  }, [mode, rawSql, pipeExpr, structuredTableName, extraNumericColumns, structuredSql])

  const { data: presets } = useQuery({
    queryKey: queryKeys.presets(activeServiceId),
    queryFn: async ({ signal }) => (await unwrapClient(client.GET('/api/presets', { signal }))) ?? [],
    enabled: !!activeServiceId,
    staleTime: 5 * 60_000,
  })

  const queryMutation = useMutation({
    mutationFn: async (params: Parameters<typeof buildQueryRequest>[0]) => {
      const body = buildQueryRequest(params, activeServiceId, startTime, endTime)
      const { data, error } = await client.POST('/api/query', { body, parseAs: 'text' })
      if (error) {
        if (typeof error === 'string') {
          let parsed: ErrorBody | null = null
          try {
            parsed = JSON.parse(error)
          } catch {
            throw new Error(error)
          }
          throw new Error(errorBodyMessage(parsed) || error)
        }
        if (error instanceof Error) throw error
        throw new Error(errorBodyMessage(error as ErrorBody) || 'Query execution failed')
      }
      if (!data) throw new Error('No data')
      return typeof data !== 'string' ? (data as QueryResponse) : await parseJsonAsync<QueryResponse>(data)
    },
  })

  const pipeMutation = useMutation({
    mutationFn: async (pipe: string) => {
      const res = await adminFetch('/api/query/pipe', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          ...(activeServiceId ? { 'x-fastly-service-id': activeServiceId } : {}),
        },
        body: JSON.stringify({
          service_id: activeServiceId ?? undefined,
          pipe,
          dataset,
          max_rows: maxRows,
          explain,
          ...(startTime ? { start_time: startTime } : {}),
          ...(endTime ? { end_time: endTime } : {}),
        }),
      })
      const text = await res.text()
      if (!res.ok) {
        let parsed: ErrorBody | null = null
        try {
          parsed = JSON.parse(text) as ErrorBody
        } catch {
          throw new Error(text || `HTTP ${res.status}`)
        }
        throw new Error(errorBodyMessage(parsed) || `HTTP ${res.status}`)
      }
      return await parseJsonAsync<QueryResponse>(text)
    },
  })

  const [lastQueryKind, setLastQueryKind] = useState<'sql' | 'pipe'>('sql')
  const activeResult = lastQueryKind === 'pipe' && pipeMutation.data ? pipeMutation.data : queryMutation.data
  const activeError = lastQueryKind === 'pipe' && pipeMutation.error ? pipeMutation.error : queryMutation.error
  const activePending = lastQueryKind === 'pipe' ? pipeMutation.isPending : queryMutation.isPending

  const pushHistory = useCallback(
    (sqlToRun: string) => {
      const updated = [{ sql: sqlToRun, ts: Date.now() }, ...history.filter((h) => h.sql !== sqlToRun)].slice(0, 20)
      writeHistoryRaw(JSON.stringify(updated))
    },
    [history, writeHistoryRaw],
  )

  const handleRunPipe = useCallback(
    (pipe: string) => {
      const trimmed = pipe.trim()
      if (!trimmed) return
      setLastQueryKind('pipe')
      setHasUserRun(true)
      pushHistory(trimmed)
      pipeMutation.mutate(trimmed)
    },
    [pushHistory, pipeMutation],
  )

  const handleRun = useCallback(() => {
    const trimmedPipe = mode === 'structured' ? pipeExpr.trim() : ''
    if (trimmedPipe) {
      handleRunPipe(trimmedPipe)
      return
    }
    const sqlToRun = effectiveSql.trim()
    if (!sqlToRun) return
    setLastQueryKind('sql')
    setHasUserRun(true)
    pushHistory(sqlToRun)
    queryMutation.mutate({ sql: sqlToRun, max_rows: maxRows, explain, dataset })
  }, [mode, pipeExpr, handleRunPipe, effectiveSql, maxRows, explain, dataset, pushHistory, queryMutation])

  const runStructured = useEffectEvent(() => {
    const trimmedPipe = pipeExpr.trim()
    if (trimmedPipe) {
      setLastQueryKind('pipe')
      pushHistory(trimmedPipe)
      pipeMutation.mutate(trimmedPipe)
      return
    }
    setLastQueryKind('sql')
    pushHistory(structuredSql)
    queryMutation.mutate({ sql: structuredSql, max_rows: maxRows, explain, dataset })
  })
  useEffect(() => {
    if (mode !== 'structured' || !activeServiceId || !hasUserRun) return
    const timer = setTimeout(() => {
      runStructured()
    }, 0)
    return () => clearTimeout(timer)
  }, [structuredSql, mode, activeServiceId, hasUserRun, maxRows, explain, dataset])

  const handleExportCSV = useCallback(() => {
    if (!activeResult?.data?.length) return
    downloadAsCsv(activeResult.data, activeResult.columns || [], 'query_results.csv')
  }, [activeResult])

  const removeHistoryItem = useCallback(
    (e: React.MouseEvent, index: number) => {
      e.stopPropagation()
      const updated = [...history]
      updated.splice(index, 1)
      writeHistoryRaw(JSON.stringify(updated))
    },
    [history, writeHistoryRaw],
  )

  const handleModeChange = useCallback(
    (next: QueryMode) => {
      setMode(next)
      if (next === 'raw') setRawSql((prev) => (prev === 'SELECT * FROM logs LIMIT 100' ? structuredSql : prev))
      void setUrlParams({ mode: next === 'raw' ? 'raw' : null })
    },
    [setUrlParams, structuredSql, setMode],
  )

  const resultColumns = activeResult?.columns
  const columns: ColumnDef<Record<string, unknown>>[] = useMemo(() => {
    if (!resultColumns) return []
    return resultColumns.map((col: string) => ({
      id: col,
      accessorFn: (row: Record<string, unknown>) => row[col],
      meta: { label: getFieldLabel(col) },
      header: () => <span className="font-mono text-xs">{getFieldLabel(col)}</span>,
      cell: ({ row }: { row: { original: Record<string, unknown> } }) => {
        const value = row.original[col]
        if ((col === 'timestamp' || col.endsWith('_at')) && value !== null && value !== undefined && value !== '') {
          let tsArg: string | null = null
          if (typeof value === 'number' && Number.isFinite(value) && value > 1e11) {
            tsArg = new Date(value).toISOString()
          } else if (typeof value === 'string') {
            if (/^\d{11,14}$/.test(value)) tsArg = new Date(Number(value)).toISOString()
            else if (value.includes('T') || /^\d{4}-\d{2}-\d{2} /.test(value)) tsArg = value
          }
          if (tsArg !== null) {
            try {
              return (
                <span className="text-xs font-mono">
                  {full(tsArg)} {abbr()}
                </span>
              )
            } catch {
            }
          }
        }
        return <span className="text-xs font-mono">{value !== null && value !== undefined ? String(value) : 'null'}</span>
      },
    }))
  }, [resultColumns, full, abbr, getFieldLabel])

  if (!activeServiceId && bootstrapResolved) {
    return <NoServiceSelected icon={Search} message="Please select a service from the header to run queries." />
  }
  if (!activeServiceId) {
    return (
      <QueryInitializingSkeleton
        controls={
          <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
            <ModeToggle mode={mode} onModeChange={handleModeChange} />
            <DatasetToggle dataset={dataset} onDatasetChange={handleDatasetChange} />
          </div>
        }
      />
    )
  }

  const isStructured = mode === 'structured'

  return (
    <div
      className="space-y-6 min-h-[820px] [contain-intrinsic-size:auto_820px] [content-visibility:auto]"
      data-testid="query-page-root"
    >
      <PageHeader
        title="Query Explorer"
        description={
          isStructured
            ? 'Browse raw request logs using the global filter bar — column headers sort server-side.'
            : 'Write custom SQL against tables logs, client_vitals, and client_errors. Header sorting is client-side only.'
        }
      >
        <Button
          onClick={handleRun}
          disabled={activePending || !effectiveSql.trim()}
          size="lg"
          data-testid="query-run-btn"
        >
          {activePending ? (
            <Database className="h-4 w-4 mr-2 animate-spin" />
          ) : (
            <Play className="h-4 w-4 mr-2" />
          )}
          Run Query
        </Button>
      </PageHeader>

      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <ModeToggle mode={mode} onModeChange={handleModeChange} />
        <DatasetToggle dataset={dataset} onDatasetChange={handleDatasetChange} />
      </div>

      <div
        className="border rounded-lg bg-card shadow-sm [contain-intrinsic-size:auto_420px] [content-visibility:auto]"
        data-testid="query-editor-container"
      >
        <div className="flex items-center justify-between border-b px-4 py-2 bg-muted/20">
          <span className="text-xs font-medium text-muted-foreground">Query Editor</span>
          <CardHelpButton title="Query Editor" label="Query Editor help">
            <QueryEditorHelp />
          </CardHelpButton>
        </div>
        <QueryToolbar
          presets={presets}
          history={history}
          mode={mode}
          onModeChange={handleModeChange}
          onSelectSql={setRawSql}
          onRemoveHistoryItem={removeHistoryItem}
          explain={explain}
          onExplainChange={setExplain}
          maxRows={maxRows}
          onMaxRowsChange={setMaxRows}
          canExport={!!(activeResult?.data && activeResult.data.length > 0)}
          onExportCsv={handleExportCSV}
        />

        {isStructured ? (
          <StructuredMode
            structuredSql={structuredSql}
            rows={(activeResult?.data as Record<string, unknown>[]) ?? []}
            schemaColumns={activeSchema}
            tableName={structuredTableName}
            pipeValue={pipeExpr}
            onPipeChange={setPipeExpr}
            onRunPipe={handleRunPipe}
            patternsSlot={<PatternsTab windowHours="1" baselineHours="24" />}
          />
        ) : (
          <RawSqlMode
            rawSql={rawSql}
            onRawSqlChange={setRawSql}
            schema={activeSchema}
            tableName={activeTableName}
            auxiliaryTables={schemaData?.auxiliary_tables ?? undefined}
          />
        )}
      </div>

      {activeError && (
        <Alert variant="destructive" data-testid="query-error-alert">
          <AlertCircle className="h-4 w-4" />
          <AlertTitle>Query Error</AlertTitle>
          <AlertDescription className="font-mono text-xs whitespace-pre-wrap break-words mt-2">
            {activeError instanceof Error ? activeError.message : 'An unknown error occurred'}
          </AlertDescription>
        </Alert>
      )}

      {activeResult?.explain_plan && (
        <Alert>
          <AlertTitle className="text-xs font-bold uppercase tracking-wider text-muted-foreground mb-2">
            Query Plan
          </AlertTitle>
          <AlertDescription>
            <pre className="text-xs font-mono bg-muted/50 p-4 rounded-md overflow-x-auto">
              {activeResult.explain_plan}
            </pre>
          </AlertDescription>
        </Alert>
      )}

      {!activeResult && !activePending && (
        <div
          className="flex flex-col items-center justify-center rounded-lg border border-dashed p-8 text-center min-h-[380px] bg-muted/10 [contain-intrinsic-size:auto_380px] [content-visibility:auto]"
          data-testid="query-results-placeholder"
        >
          <div className="mx-auto flex max-w-[420px] flex-col items-center justify-center text-center">
            <Terminal className="h-10 w-10 text-muted-foreground/60 mb-4" />
            <div className="flex items-center gap-1.5">
              <h3 className="text-lg font-semibold">No query results yet</h3>
              <CardHelpButton title="Query Results" label="Query Results help">
                <QueryResultsHelp />
              </CardHelpButton>
            </div>
            <p className="mb-4 mt-2 text-sm text-muted-foreground">
              Configure filters or write custom SQL above and click &quot;Run Query&quot; to fetch logs.
            </p>
          </div>
        </div>
      )}

      {activePending && !activeResult && (
        <div
          className="space-y-3 min-h-[380px] [contain-intrinsic-size:auto_380px] [content-visibility:auto]"
          data-testid="query-results-loading"
        >
          <div className="flex items-center gap-2 text-xs text-muted-foreground">
            <Database className="h-3 w-3 animate-spin" />
            <span>Running query…</span>
          </div>
          <Skeleton className="h-9 w-full rounded-md" />
          {SKELETON_ROWS.map((k) => (
            <Skeleton key={k} className="h-8 w-full rounded-md opacity-60" />
          ))}
        </div>
      )}

      {activeResult && (
        <div
          className="relative min-h-[380px] [contain-intrinsic-size:auto_380px] [content-visibility:auto]"
          data-testid="query-results-container"
        >
          {activePending && (
            <div className="pointer-events-none absolute inset-0 z-10 flex items-start justify-end p-3">
              <div className="flex items-center gap-2 rounded-md border bg-background/90 px-3 py-1.5 text-xs text-muted-foreground shadow-sm backdrop-blur">
                <Database className="h-3 w-3 animate-spin" />
                <span>Re-running…</span>
              </div>
            </div>
          )}
          <div className="flex items-center justify-between px-3 py-2 border border-b-0 rounded-t-lg bg-muted/20">
            <span className="text-xs font-medium text-muted-foreground flex items-center gap-2">
              Query Results
              {!isCloudMode() && lastQueryKind === 'sql' && !/\b(?:event_)?timestamp\b/i.test(effectiveSql) && (
                <Badge variant="outline" className="text-[10px] font-medium text-amber-700 dark:text-amber-300 border-amber-500/40 bg-amber-500/10">
                  Unbounded (all stored history)
                </Badge>
              )}
              {activeResult && (
                <QueryAccelerationBadge
                  accelerated={(activeResult as { accelerated?: unknown }).accelerated === true}
                  source={
                    typeof (activeResult as { acceleration_source?: unknown }).acceleration_source === 'string'
                      ? (activeResult as { acceleration_source?: string }).acceleration_source
                      : null
                  }
                />
              )}
            </span>
            <div className="flex items-center gap-2">
              <CardHelpButton title="Query Results" label="Query Results help">
                <QueryResultsHelp />
              </CardHelpButton>
            </div>
          </div>
          <ResultsTable
            data={activeResult}
            isPending={activePending}
            isStructured={isStructured}
            columns={columns}
            structuredSorting={structuredSorting}
            onStructuredSortingChange={setStructuredSorting}
          />
        </div>
      )}
    </div>
  )
}

export function QueryClient() {
  return (
    <Suspense fallback={<QueryInitializingSkeleton />}>
      <QueryPageInner />
    </Suspense>
  )
}

export default QueryClient
