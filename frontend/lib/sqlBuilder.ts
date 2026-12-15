import type { SortingState } from '@tanstack/react-table'
import { asFilterSpecs, type FiltersPayload } from '@/types/api'
import { GENERATED_VIRTUAL_CSV_COLUMNS } from '@/lib/generated/catalogMeta.generated'

const SIMPLE_IDENT_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/
const NUMERIC_LITERAL_RE = /^-?\d+(\.\d+)?$/
const NUMERIC_SQL_TYPES = new Set([
  'TINYINT',
  'SMALLINT',
  'INTEGER',
  'BIGINT',
  'HUGEINT',
  'UTINYINT',
  'USMALLINT',
  'UINTEGER',
  'UBIGINT',
  'UHUGEINT',
  'FLOAT',
  'DOUBLE',
  'REAL',
  'DECIMAL',
  'INT8',
  'INT16',
  'INT32',
  'INT64',
  'INT128',
  'UINT8',
  'UINT16',
  'UINT32',
  'UINT64',
  'UINT128',
  'FLOAT32',
  'FLOAT64',
])

export function sqlEscape(v: string): string {
  return v.replace(/'/g, "''")
}

export function quoteIdent(name: string): string {
  return SIMPLE_IDENT_RE.test(name) ? name : `"${name.replace(/"/g, '""')}"`
}

export function isNumericType(t: string | undefined): boolean {
  return Boolean(t && NUMERIC_SQL_TYPES.has(t.toUpperCase().split('(')[0].trim()))
}

export function toCanonicalSqlTs(ts: string): string {
  const d = new Date(ts)
  return isNaN(d.getTime()) ? ts : d.toISOString()
}

export function buildWhereClause(
  filters: FiltersPayload,
  startTime: string | null,
  endTime: string | null,
  fieldTypes?: Record<string, string>,
): string {
  const parts: string[] = []
  if (startTime) parts.push(`timestamp >= '${sqlEscape(toCanonicalSqlTs(startTime))}'`)
  if (endTime) parts.push(`timestamp < '${sqlEscape(toCanonicalSqlTs(endTime))}'`)

  for (const [col, rawSpec] of Object.entries(filters)) {
    for (const spec of asFilterSpecs(rawSpec)) {
      if (!Array.isArray(spec.values) || spec.values.length === 0) continue
      const backingCol = (GENERATED_VIRTUAL_CSV_COLUMNS as Readonly<Record<string, string>>)[col]
      if (backingCol) {
        const backingExpr = quoteIdent(backingCol)
        const listExpr = `list_transform(string_split(COALESCE(CAST(${backingExpr} AS VARCHAR), ''), ','), x -> trim(x))`
        if (spec.mode === '~' || spec.mode === '!~') {
          const rxParts = spec.values.map(
            (v) => `list_bool_or(list_transform(${listExpr}, tok -> tok REGEXP '${sqlEscape(String(v))}'))`,
          )
          const combined = rxParts.length === 1 ? rxParts[0] : `(${rxParts.join(' OR ')})`
          parts.push(spec.mode === '!~' ? `NOT (${combined})` : combined)
        } else {
          const matchParts = spec.values.map((v) => `list_contains(${listExpr}, '${sqlEscape(String(v))}')`)
          const combined = matchParts.length === 1 ? matchParts[0] : `(${matchParts.join(' OR ')})`
          parts.push(spec.mode === 'exclude' ? `NOT (${combined})` : combined)
        }
        continue
      }
      const colIsNumeric = isNumericType(fieldTypes?.[col])
      const literals = spec.values
        .map((v) => {
          const s = String(v)
          return colIsNumeric && NUMERIC_LITERAL_RE.test(s) ? s : `'${sqlEscape(s)}'`
        })
        .join(', ')
      const colExpr = quoteIdent(col)
      if (spec.mode === '~' || spec.mode === '!~') {
        const rxParts = spec.values.map((v) => `${colExpr} REGEXP '${sqlEscape(String(v))}'`)
        const combined = rxParts.length === 1 ? rxParts[0] : `(${rxParts.join(' OR ')})`
        parts.push(spec.mode === '!~' ? `NOT (${combined})` : combined)
      } else if (spec.mode === '>' || spec.mode === '<' || spec.mode === '>=' || spec.mode === '<=') {
        const cmpParts = spec.values.map((v) => {
          const s = String(v)
          const lit = colIsNumeric && NUMERIC_LITERAL_RE.test(s) ? s : `'${sqlEscape(s)}'`
          return `${colExpr} ${spec.mode} ${lit}`
        })
        parts.push(cmpParts.length === 1 ? cmpParts[0] : `(${cmpParts.join(' OR ')})`)
      } else {
        parts.push(`${colExpr} ${spec.mode === 'exclude' ? 'NOT IN' : 'IN'} (${literals})`)
      }
    }
  }
  return parts.length > 0 ? `WHERE ${parts.join(' AND ')}` : ''
}

export function buildStructuredSql(
  filters: FiltersPayload,
  startTime: string | null,
  endTime: string | null,
  sorting: SortingState,
  maxRows: number,
  fieldTypes?: Record<string, string>,
  tableName: string = 'logs',
): string {
  const where = buildWhereClause(filters, startTime, endTime, fieldTypes)
  const sort = sorting[0]
  const orderBy = sort ? `ORDER BY ${quoteIdent(sort.id)} ${sort.desc ? 'DESC' : 'ASC'}` : 'ORDER BY timestamp DESC'
  return ['SELECT *', `FROM ${tableName}`, where, orderBy, `LIMIT ${maxRows}`].filter(Boolean).join('\n')
}

export function buildQueryRequest(
  params: {
    sql: string
    max_rows: number
    explain: boolean
    dataset?: 'logs' | 'client_vitals' | 'client_errors'
    service_id?: string
    start_time?: string
    end_time?: string
  },
  serviceId: string | null,
  startTime: string | null,
  endTime: string | null,
) {
  return {
    ...params,
    dataset: params.dataset ?? 'logs',
    service_id: params.service_id ?? serviceId ?? undefined,
    start_time: params.start_time ?? startTime ?? undefined,
    end_time: params.end_time ?? endTime ?? undefined,
  }
}
