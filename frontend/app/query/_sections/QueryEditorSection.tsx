'use client'

import React from 'react'
import { useMounted } from '@/hooks/useBootstrap'
import { Terminal, Activity, Bug, Filter, Code2, Play } from 'lucide-react'
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Textarea } from '@/components/ui/textarea'
import { Button } from '@/components/ui/button'
import { useFilterStore } from '@/stores/filterStore'
import { compilePipeToDuckDBSql } from '@/lib/pipe-compiler'
import { formatCount } from '@/lib/format'

export type QueryMode = 'structured' | 'raw'

export function ModeToggle({ mode, onModeChange }: { mode: QueryMode; onModeChange: (next: QueryMode) => void }) {
  return (
    <Tabs value={mode} onValueChange={(v) => onModeChange(v as QueryMode)}>
      <TabsList>
        <TabsTrigger value="structured">
          <Filter className="h-3.5 w-3.5" />
          Structured Explore
        </TabsTrigger>
        <TabsTrigger value="raw">
          <Code2 className="h-3.5 w-3.5" />
          Edit Raw SQL
        </TabsTrigger>
      </TabsList>
    </Tabs>
  )
}

const FACET_FIELDS = ['status', 'method', 'cache', 'pop', 'country'] as const

export function StructuredMode({
  structuredSql,
  patternsSlot,
  rows = [],
  schemaColumns = [],
  tableName = 'logs',
  pipeValue = '',
  onPipeChange,
  onRunPipe,
}: {
  structuredSql: string
  patternsSlot?: React.ReactNode
  rows?: Record<string, unknown>[]
  schemaColumns?: { name: string; type: string }[]
  tableName?: string
  pipeValue?: string
  onPipeChange?: (next: string) => void
  onRunPipe?: (pipe: string) => void
}) {
  const mounted = useMounted()
  const [activeTab, setActiveTab] = React.useState('logs')
  const [localPipe, setLocalPipe] = React.useState(pipeValue)
  const [inspectSql, setInspectSql] = React.useState(false)
  const addFilter = useFilterStore((s) => s.addFilter)

  const currentPipe = onPipeChange ? pipeValue : localPipe
  const handlePipeEdit = (next: string) => {
    setLocalPipe(next)
    onPipeChange?.(next)
  }

  const facetGroups = React.useMemo(() => {
    if (!rows.length) return []
    const total = rows.length
    return FACET_FIELDS.map((field) => {
      const counts = new Map<string, number>()
      for (const row of rows) {
        const raw = row[field]
        if (raw === null || raw === undefined || raw === '') continue
        const key = String(raw)
        counts.set(key, (counts.get(key) ?? 0) + 1)
      }
      if (counts.size === 0) return null
      const top = [...counts.entries()]
        .sort((a, b) => b[1] - a[1])
        .slice(0, 5)
        .map(([value, count]) => ({ value, count, pct: Math.round((count / total) * 100) }))
      return { field, items: top }
    }).filter((g): g is { field: (typeof FACET_FIELDS)[number]; items: { value: string; count: number; pct: number }[] } => g !== null)
  }, [rows])

  const fieldStats = React.useMemo(() => {
    const names = schemaColumns.length
      ? schemaColumns
      : rows[0]
        ? Object.keys(rows[0]).map((name) => ({ name, type: 'VARCHAR' }))
        : []
    return names.map((col) => {
      let present = 0
      const distinct = new Set<string>()
      for (const row of rows) {
        const v = row[col.name]
        if (v !== null && v !== undefined && v !== '') {
          present++
          distinct.add(String(v))
        }
      }
      return { ...col, present, distinctCount: distinct.size }
    })
  }, [schemaColumns, rows])

  const inspectedSqlText = React.useMemo(() => {
    if (!mounted) return 'SELECT *\nFROM logs'
    if (currentPipe.trim()) {
      try {
        return compilePipeToDuckDBSql(currentPipe, tableName)
      } catch (err) {
        return `-- Pipe syntax error: ${err instanceof Error ? err.message : String(err)}`
      }
    }
    return structuredSql
  }, [mounted, currentPipe, tableName, structuredSql])

  return (
    <div className="flex flex-col">
      <div className="flex items-center gap-2 px-4 py-2 border-b bg-muted/5">
        <Tabs value={activeTab} onValueChange={setActiveTab} className="flex-1">
          <TabsList>
            <TabsTrigger value="logs">Logs</TabsTrigger>
            <TabsTrigger value="fields">Fields ({fieldStats.length})</TabsTrigger>
            <TabsTrigger value="patterns">Patterns</TabsTrigger>
          </TabsList>
        </Tabs>
        <Button variant="outline" size="sm" onClick={() => setInspectSql(!inspectSql)}>
          {inspectSql ? 'Hide SQL' : 'Inspect SQL'}
        </Button>
      </div>

      <div className="flex flex-col md:flex-row">
        <div className="w-full md:w-64 border-b md:border-b-0 md:border-r bg-muted/5 p-4 flex flex-col gap-3 max-h-[420px] overflow-y-auto">
          <div className="text-xs font-semibold text-muted-foreground uppercase">Facets</div>
          {facetGroups.length === 0 ? (
            <div className="text-xs text-muted-foreground">
              Run a query to inspect top values by status, method, cache, pop, and country.
            </div>
          ) : (
            facetGroups.map((group) => (
              <div key={group.field} className="space-y-1 text-xs">
                <div className="font-mono font-semibold text-foreground">{group.field}</div>
                {group.items.map((item) => (
                  <button
                    key={item.value}
                    type="button"
                    onClick={() => addFilter(group.field, item.value, 'include')}
                    className="w-full flex items-center justify-between text-left px-1.5 py-0.5 rounded hover:bg-muted text-muted-foreground hover:text-foreground transition-colors"
                    title={`Filter ${group.field} = ${item.value}`}
                  >
                    <span className="truncate font-mono">{item.value}</span>
                    <span className="shrink-0 ml-2 font-mono">{item.pct}%</span>
                  </button>
                ))}
              </div>
            ))
          )}
        </div>

        <div className="flex-1 flex flex-col relative min-w-0">
          <div className="p-4 border-b flex gap-2 items-start">
            <div className="relative flex-1">
              <span className="absolute left-3 top-2.5 text-muted-foreground font-mono text-sm">|</span>
              <Textarea
                value={currentPipe}
                onChange={(e) => handlePipeEdit(e.target.value)}
                onKeyDown={(e) => {
                  if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && currentPipe.trim()) {
                    e.preventDefault()
                    onRunPipe?.(currentPipe)
                  }
                }}
                placeholder="Optional pipe transform: where status >= 400 | stats count() by pop | sort count() desc"
                className="pl-8 font-mono min-h-[40px] resize-y"
              />
            </div>
            {currentPipe.trim() && onRunPipe && (
              <Button size="sm" variant="secondary" onClick={() => onRunPipe(currentPipe)}>
                <Play className="h-3.5 w-3.5 mr-1" />
                Run Pipe
              </Button>
            )}
          </div>

          <div className="p-4 space-y-4">
            {inspectSql && (
              <div>
                <div className="text-[10px] uppercase tracking-wider text-muted-foreground mb-2 font-semibold">
                  Generated SQL
                </div>
                <pre className="text-xs font-mono whitespace-pre-wrap break-words text-foreground/90 bg-background border rounded p-3 overflow-x-auto">
                  {inspectedSqlText}
                </pre>
              </div>
            )}

            {activeTab === 'logs' && (
              <div className="text-xs text-muted-foreground">
                Showing {formatCount(rows.length)} row{rows.length === 1 ? '' : 's'} below. Use the filter bar or facet sidebar to refine your query.
              </div>
            )}
            {activeTab === 'fields' && (
              <div className="max-h-[300px] overflow-y-auto border rounded-md divide-y">
                {fieldStats.map((f) => (
                  <div key={f.name} className="flex items-center justify-between px-3 py-1.5 text-xs">
                    <div className="flex items-center gap-2 min-w-0">
                      <span className="font-mono font-medium truncate">{f.name}</span>
                      <span className="text-[10px] uppercase text-muted-foreground">{f.type}</span>
                    </div>
                    <div className="text-muted-foreground font-mono shrink-0">
                      {rows.length > 0 ? `${f.present}/${rows.length} present · ${f.distinctCount} distinct` : 'ready'}
                    </div>
                  </div>
                ))}
                {fieldStats.length === 0 && (
                  <div className="p-4 text-center text-xs text-muted-foreground">No schema columns loaded.</div>
                )}
              </div>
            )}
            {activeTab === 'patterns' && (
              <div>
                {patternsSlot ?? (
                  <div className="text-xs text-muted-foreground">
                    Select a service to analyze request URL patterns.
                  </div>
                )}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  )
}

export type ToggleDataset = 'logs' | 'client_vitals' | 'client_errors'

const DATASET_OPTIONS: readonly {
  value: ToggleDataset
  label: string
  Icon: React.ComponentType<{ className?: string }>
}[] = [
  { value: 'logs', label: 'CDN Request Logs', Icon: Terminal },
  { value: 'client_vitals', label: 'RUM Web Vitals', Icon: Activity },
  { value: 'client_errors', label: 'RUM JS Errors', Icon: Bug },
]

export function DatasetToggle({
  dataset,
  onDatasetChange,
}: {
  dataset: ToggleDataset
  onDatasetChange: (next: ToggleDataset) => void
}) {
  return (
    <Tabs value={dataset} onValueChange={(v) => onDatasetChange(v as ToggleDataset)}>
      <TabsList className="grid w-full grid-cols-3 max-w-[480px]">
        {DATASET_OPTIONS.map(({ value, label, Icon }) => (
          <TabsTrigger key={value} value={value} className="flex items-center gap-1.5">
            <Icon className="h-3.5 w-3.5" />
            <span className="truncate">{label}</span>
          </TabsTrigger>
        ))}
      </TabsList>
    </Tabs>
  )
}

export const RUM_SCHEMAS: Record<string, { name: string; type: string }[]> = {
  client_vitals: [
    { name: 'timestamp', type: 'timestamp' },
    { name: 'metric_name', type: 'string' },
    { name: 'metric_value', type: 'double' },
    { name: 'metric_rating', type: 'string' },
    { name: 'pathname', type: 'string' },
    { name: 'browser', type: 'string' },
    { name: 'os', type: 'string' },
    { name: 'device', type: 'string' },
    { name: 'cid', type: 'string' },
    { name: 'req_id', type: 'string' },
  ],
  client_errors: [
    { name: 'timestamp', type: 'timestamp' },
    { name: 'error_message', type: 'string' },
    { name: 'error_file', type: 'string' },
    { name: 'error_line', type: 'integer' },
    { name: 'error_col', type: 'integer' },
    { name: 'pathname', type: 'string' },
    { name: 'browser', type: 'string' },
    { name: 'os', type: 'string' },
    { name: 'device', type: 'string' },
    { name: 'cid', type: 'string' },
    { name: 'req_id', type: 'string' },
  ],
}

export const DEFAULT_LOG_SCHEMA: { name: string; type: string }[] = [
  { name: 'timestamp', type: 'TIMESTAMPTZ' },
  { name: 'ip', type: 'VARCHAR' },
  { name: 'url', type: 'VARCHAR' },
  { name: 'host', type: 'VARCHAR' },
  { name: 'method', type: 'VARCHAR' },
  { name: 'status', type: 'INTEGER' },
  { name: 'cache', type: 'VARCHAR' },
  { name: 'country', type: 'VARCHAR' },
  { name: 'pop', type: 'VARCHAR' },
  { name: 'asn', type: 'INTEGER' },
  { name: 'ua', type: 'VARCHAR' },
]
