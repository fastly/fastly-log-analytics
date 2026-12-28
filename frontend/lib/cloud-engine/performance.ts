/**
 * Feature F19 — Page 9 `/performance` (Performance & Latency Waterfalls) Cloud-Engine Module.
 *
 * Parity with `backend/routers/performance.py`, `backend/high_scale/performance.py`,
 * and `backend/repositories/utils/response_shaping/domains.py` + `asn.py`:
 * - POST `/api/performance/aggregates` (and `/api/performance`)
 *   - `top_urls`: latency percentiles (avg, p50, p95, p99) per URL (`req_count > 5`, top 20)
 *   - `top_asns`: latency percentiles (avg, p50, p95, p99) per ASN (`req_count > 10`, top 20) with ASN label resolution
 *   - `ttl_dist`: TTL distribution across `< 60s`, `1m - 1h`, `1h - 1d`, `> 1d`
 *   - `waterfall`: 4-stage timing decomposition (`edge_processing`, `origin_wait`, `origin_download`, `client_download`)
 *   - `scatter`: currently returned empty (`[]`)
 */

import { sqlEscape } from "@/lib/sqlBuilder";
import { GENERATED_VIRTUAL_CSV_COLUMNS } from "../generated/catalogMeta.generated";
import { compileFiltersToSql, getDuckDBEngine, interpolateSqlParams, type DuckDBReadContext, type DuckDBColumnType } from "./dashboard/duckdb";
import type { DashboardFilter } from "./dashboard/filters";
import { extractFilterFieldNames, filtersPayloadToPredicates, resolveRangeTokenWindow } from "./query-params";
import { readJsonObjectBody, roundTo, toNum } from "./engine-utils";
import { cacheNoOriginSql } from "./cache-state";
import { QueryConsolidator } from "./dashboard/consolidator";
import { Histogram } from "./dashboard/histogram";
import { formatAsnDisplayLabel, getCachedAsnName, loadAsnNames } from "./asn-names";
import type { components, Expect } from "@/types/api";

export type PerformanceSectionName = NonNullable<
  components["schemas"]["PerformanceRequest"]["sections"]
>[number];

export type PerformanceSortBy = "avg" | "p50" | "p95" | "p99";

export const ALL_PERFORMANCE_SECTIONS = [
  "top_urls",
  "top_asns",
  "ttl_dist",
  "waterfall",
  "scatter",
] as const satisfies readonly PerformanceSectionName[];

type _AllPerformanceSectionsComplete = Expect<
  Exclude<PerformanceSectionName, (typeof ALL_PERFORMANCE_SECTIONS)[number]> extends never
    ? true
    : false
>;

export const SCATTER_SAMPLE_SIZE = 300;
export const MIN_URL_REQUESTS = 5;
export const MIN_ASN_REQUESTS = 10;
export const PERF_TOP_N = 20;

export const SORT_COLUMNS: Record<PerformanceSortBy, string> = {
  avg: "avg_ms",
  p50: "p50_ms",
  p95: "p95_ms",
  p99: "p99_ms",
};

export const PERFORMANCE_ROLLUPS = {
  perf_top_urls: "perf_top_urls",
  perf_top_asns: "perf_top_asns",
  perf_ttl_dist: "perf_ttl_dist",
} as const;

const KNOWN_ASN_LABELS: Readonly<Record<string, string>> = {
  "15169": "Google LLC (15169)",
  "13335": "Cloudflare, Inc. (13335)",
  "16509": "Amazon.com, Inc. (16509)",
  "14618": "Amazon.com, Inc. (14618)",
  "8075": "Microsoft Corporation (8075)",
  "7922": "Comcast Cable Communications (7922)",
  "7018": "AT&T Services, Inc. (7018)",
  "701": "Verizon Business (701)",
  "20940": "Akamai International B.V. (20940)",
  "54113": "Fastly, Inc. (54113)",
};

export function formatAsnLabel(asn: string | number): string {
  const clean = String(asn ?? "").replace(/^AS/i, "").trim();
  if (!clean) return "Unknown ASN";
  const cached = getCachedAsnName(clean);
  if (cached) return formatAsnDisplayLabel(clean, cached);
  return KNOWN_ASN_LABELS[clean] ?? `AS${clean}`;
}

export type FilterSpec = Record<
  string,
  string[] | { mode?: string; values?: string[] } | string | undefined
>;

export interface PerformanceRequest {
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>;
  start_time?: string | null;
  end_time?: string | null;
  range_token?: string | null;
  anchor?: string | null;
  service_id?: string | null;
  filters?: FilterSpec | null;
  custom_filters?: FilterSpec | null;
  sort_by?: PerformanceSortBy | string | null;
  sections?: PerformanceSectionName[] | null;
  signal?: AbortSignal;
}

export interface PerfTopUrlItem {
  url: string;
  requests: number;
  avg: number;
  p50: number;
  p95: number;
  p99: number;
}

export interface PerfTopAsnItem {
  asn: number | string;
  label: string;
  requests: number;
  avg: number;
  p50: number;
  p95: number;
  p99: number;
}

export interface PerfTtlDistItem {
  bucket: string;
  count: number;
}

export interface PerfWaterfallAvg {
  edge_processing: number | null;
  origin_wait: number | null;
  origin_download: number | null;
  client_download: number | null;
}

export interface PerfWaterfallTimePoint {
  bucket: string;
  edge_processing: number | null;
  origin_wait: number | null;
  origin_download: number | null;
  client_download: number | null;
  total_requests: number;
  first_byte_requests: number;
  last_byte_requests: number;
}

export interface PerfWaterfall {
  avg: PerfWaterfallAvg | null;
  total_requests: number;
  first_byte_requests: number;
  last_byte_requests: number;
  timeseries?: PerfWaterfallTimePoint[];
}

export interface PerfScatterItem {
  origin: number;
  edge: number;
  cache: string;
}

export interface PerformanceAggregatesResponse {
  top_urls?: PerfTopUrlItem[];
  top_asns?: PerfTopAsnItem[];
  ttl_dist?: PerfTtlDistItem[];
  waterfall?: PerfWaterfall;
  scatter?: PerfScatterItem[];
  _approx?: boolean;
}

export interface PerformanceEngineClient {
  getAvailableColumns: () => Promise<ReadonlySet<string>>;
  tryRollup?: (
    name: string,
    opts: { startTime: string; endTime: string; serviceId: string },
  ) => Promise<Record<string, unknown>[] | null>;
  query: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
}

let customPerformanceClient: PerformanceEngineClient | null = null;

export function setPerformanceEngineClient(client: PerformanceEngineClient | null): void {
  customPerformanceClient = client;
}

export async function getPerformanceEngineClient(context?: DuckDBReadContext): Promise<PerformanceEngineClient> {
  if (customPerformanceClient) return customPerformanceClient;
  const read = context ?? getDuckDBEngine().readContext();
  const engine = read as unknown as {
    querySql?: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
    executeSql?: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
    queryRollup?: (
      name: string,
      opts: { startTime: string; endTime: string; serviceId: string },
    ) => Promise<Record<string, unknown>[] | null>;
  };
  return {
    async getAvailableColumns(): Promise<ReadonlySet<string>> {
      if (typeof engine.querySql === "function") {
        const rows = await engine.querySql("DESCRIBE SELECT * FROM requests").catch(() => {
          read.assertCurrent();
          return [];
        });
        return new Set(rows.map((r) => String(r.column_name ?? "")).filter(Boolean));
      }
      return new Set(["timestamp", "elapsed", "ttfb", "ottfb", "ottlb", "cache", "ttl", "url", "asn"]);
    },
    tryRollup: engine.queryRollup ? (name, opts) => engine.queryRollup!(name, opts) : undefined,
    async query(sql: string, params?: unknown[], signal?: AbortSignal): Promise<Record<string, unknown>[]> {
      const rewritten = sql.replace(/\bFROM\s+logs\b/gi, "FROM requests");
      if (typeof engine.querySql === "function") return engine.querySql(rewritten, params, signal);
      if (typeof engine.executeSql === "function") return engine.executeSql(rewritten, params, signal);
      return [];
    },
  };
}

function hasActiveFilters(filters: FilterSpec | null | undefined): boolean {
  if (!filters || typeof filters !== "object") return false;
  for (const [key, val] of Object.entries(filters)) {
    if (key === "filter_mode" || val == null) continue;
    if (Array.isArray(val) && val.length > 0) return true;
    if (typeof val === "object" && "values" in val && Array.isArray(val.values) && val.values.length > 0) {
      return true;
    }
  }
  return false;
}

export function expandPerformanceSections(
  sections?: readonly string[] | null,
): Set<PerformanceSectionName> {
  if (!sections || sections.length === 0) {
    return new Set(ALL_PERFORMANCE_SECTIONS);
  }
  const out = new Set<PerformanceSectionName>();
  for (const s of sections) {
    if ((ALL_PERFORMANCE_SECTIONS as readonly string[]).includes(s)) {
      out.add(s as PerformanceSectionName);
    }
  }
  if (out.has("top_urls") || out.has("top_asns")) {
    out.add("top_urls");
    out.add("top_asns");
  }
  if (out.has("waterfall") || out.has("scatter")) {
    out.add("waterfall");
    out.add("scatter");
  }
  return out.size > 0 ? out : new Set(ALL_PERFORMANCE_SECTIONS);
}

export function resolveSortColumn(sortBy?: string | null): string {
  const key = (sortBy ?? "p50") as PerformanceSortBy;
  return SORT_COLUMNS[key] ?? SORT_COLUMNS.p50;
}

export function compareCodepointAsc(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

const INT64_MIN = BigInt("-9223372036854775808");
const INT64_MAX = BigInt("9223372036854775807");

function parseInt64Asn(v: unknown): bigint | null {
  const s = String(v ?? "").trim();
  if (!/^-?\d+$/.test(s)) return null;
  const n = BigInt(s);
  return n >= INT64_MIN && n <= INT64_MAX ? n : null;
}

export function compareAsnKeyAsc(a: unknown, b: unknown): number {
  const numA = parseInt64Asn(a);
  const numB = parseInt64Asn(b);
  if (numA !== null && numB !== null) {
    return numA < numB ? -1 : numA > numB ? 1 : compareCodepointAsc(String(a ?? ""), String(b ?? ""));
  }
  if (numA !== null) return -1;
  if (numB !== null) return 1;
  return compareCodepointAsc(String(a ?? ""), String(b ?? ""));
}

/** Deterministic comparator matching High-Scale ORDER BY and 2-decimal rounding across all /performance paths. */
export function comparePerfRankingRows<T extends object>(
  a: T,
  b: T,
  sortColumn: string,
  key: "url" | "asn",
): number {
  const recA = a as Record<string, unknown>;
  const recB = b as Record<string, unknown>;
  const compareDesc = (av: unknown, bv: unknown): number => {
    const x = typeof av === "number" && Number.isFinite(av) ? roundTo(av, 2) : null;
    const y = typeof bv === "number" && Number.isFinite(bv) ? roundTo(bv, 2) : null;
    if (x === null && y === null) return 0;
    if (x === null) return 1;
    if (y === null) return -1;
    return y - x;
  };
  const primary = compareDesc(recA[sortColumn], recB[sortColumn]);
  if (primary !== 0) return primary;
  const avgTie = compareDesc(recA.avg_ms ?? recA.avg, recB.avg_ms ?? recB.avg);
  if (avgTie !== 0) return avgTie;
  const reqTie = Number(recB.req_count ?? recB.requests ?? 0) - Number(recA.req_count ?? recA.requests ?? 0);
  if (reqTie !== 0) return reqTie;
  return key === "asn"
    ? compareAsnKeyAsc(recA.asn, recB.asn)
    : compareCodepointAsc(String(recA.url ?? ""), String(recB.url ?? ""));
}

export function buildBaseWhere(
  req: Pick<PerformanceRequest, "start_time" | "end_time" | "filters" | "custom_filters" | "customColumnTypes">,
  availableColumns?: ReadonlySet<string>,
): { whereSql: string; params: unknown[] } {
  const clauses: string[] = [];
  const params: unknown[] = [];

  if (req.start_time) {
    const ms = Date.parse(req.start_time);
    if (Number.isFinite(ms)) {
      if (availableColumns?.has("ts_ms")) {
        clauses.push(`"ts_ms" >= ${Math.floor(ms)}`);
      } else {
        clauses.push(`timestamp >= CAST('${sqlEscape(new Date(ms).toISOString())}' AS TIMESTAMPTZ)`);
      }
    }
  }
  if (req.end_time) {
    const ms = Date.parse(req.end_time);
    if (Number.isFinite(ms)) {
      if (availableColumns?.has("ts_ms")) {
        clauses.push(`"ts_ms" < ${Math.ceil(ms)}`);
      } else {
        clauses.push(`timestamp < CAST('${sqlEscape(new Date(ms).toISOString())}' AS TIMESTAMPTZ)`);
      }
    }
  }
  if (req.filters || req.custom_filters) {
    const dFilters: DashboardFilter[] = [
      ...filtersPayloadToPredicates(req.filters as Parameters<typeof filtersPayloadToPredicates>[0], req.custom_filters as Parameters<typeof filtersPayloadToPredicates>[1]),
    ].map((f) => ({
      ...f,
      field: GENERATED_VIRTUAL_CSV_COLUMNS[f.field] ?? f.field,
    }));
    if (dFilters.length > 0) {
      clauses.push(`(${compileFiltersToSql(dFilters, false, [], req.customColumnTypes)})`);
    }
  }

  return {
    whereSql: clauses.length > 0 ? clauses.join(" AND ") : "1=1",
    params,
  };
}

export function buildTtlBucketCaseSql(colExpr = "ttl_val"): string {
  return `CASE
    WHEN ${colExpr} < 60 THEN '< 60s'
    WHEN ${colExpr} < 3600 THEN '1m - 1h'
    WHEN ${colExpr} < 86400 THEN '1h - 1d'
    ELSE '> 1d'
  END`;
}

// Exact percentiles hold each group's values (8 bytes a row); approx_quantile's per-group digest took ~50 KB
// of WASM heap outside DuckDB's memory limit, so a day of distinct URLs exhausted the page.
function buildPerfLatencyRankingSql(
  req: PerformanceRequest,
  availableColumns: ReadonlySet<string> | undefined,
  key: "url" | "asn",
  minRequests: number,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const sortColumn = resolveSortColumn(req.sort_by);
  const keyTieOrder = key === "asn" ? `TRY_CAST(asn AS BIGINT) ASC NULLS LAST, asn ASC` : `url ASC`;
  const sql = `
    SELECT ${key}, req_count, avg_ms, p50_ms, p95_ms, p99_ms
    FROM (
      SELECT
        CAST(${key} AS VARCHAR) AS ${key},
        COUNT(*) AS req_count,
        ROUND(AVG(elapsed_ms), 2) AS avg_ms,
        ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]))[1], 2) AS p50_ms,
        ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]))[2], 2) AS p95_ms,
        ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]))[3], 2) AS p99_ms
      FROM (
        SELECT ${key}, TRY_CAST(elapsed AS DOUBLE) / 1000.0 AS elapsed_ms
        FROM logs
        WHERE (${whereSql})
          AND ${key} IS NOT NULL
          AND CAST(${key} AS VARCHAR) != ''
      )
      WHERE elapsed_ms IS NOT NULL
      GROUP BY ${key}
      HAVING COUNT(*) > ${minRequests}
    )
    ORDER BY ${sortColumn} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, ${keyTieOrder}
    LIMIT ${PERF_TOP_N}
  `.trim();
  return { sql, params };
}

export function buildPerfTopUrlsSql(
  req: PerformanceRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  return buildPerfLatencyRankingSql(req, availableColumns, "url", MIN_URL_REQUESTS);
}

export function buildPerfTopAsnsSql(
  req: PerformanceRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  return buildPerfLatencyRankingSql(req, availableColumns, "asn", MIN_ASN_REQUESTS);
}

export function buildPerfTtlDistSql(
  req: PerformanceRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const bucketCase = buildTtlBucketCaseSql("ttl_val");
  const sql = `
    SELECT
      ${bucketCase} AS bucket,
      COUNT(*) AS count,
      MIN(ttl_val) AS min_ttl
    FROM (
      SELECT TRY_CAST(ttl AS DOUBLE) AS ttl_val
      FROM logs
      WHERE (${whereSql})
    )
    WHERE ttl_val IS NOT NULL
    GROUP BY bucket
    ORDER BY min_ttl ASC
  `.trim();
  return { sql, params };
}

/**
 * Per-row origin first- and last-byte times in ms, NULL when unknown. A state
 * with no origin request counts as 0 when it logged no timing; a clustered
 * MISS or PASS usually logs none and stays unknown. `columns` selects
 * `wf_no_origin` first so the later expressions reuse it.
 */
function waterfallOriginColumns(availableColumns?: ReadonlySet<string>): string[] {
  const first = !availableColumns || availableColumns.has("ottfb") ? "TRY_CAST(ottfb AS DOUBLE)" : "NULL";
  const last = !availableColumns || availableColumns.has("ottlb") ? "TRY_CAST(ottlb AS DOUBLE)" : "NULL";
  const noOrigin = !availableColumns || availableColumns.has("cache") ? cacheNoOriginSql("cache") : "FALSE";
  return [
    `${noOrigin} AS wf_no_origin`,
    `CASE WHEN ${first} >= 0 THEN ${first} / 1000.0 WHEN wf_no_origin THEN 0.0 ELSE NULL END AS ottfb_ms`,
    `CASE WHEN ${first} IS NULL AND wf_no_origin THEN 0.0 WHEN (${first} >= 0 OR wf_no_origin) AND ${last} >= 0 THEN ${last} / 1000.0 ELSE NULL END AS ottlb_ms`,
  ];
}

/** Waterfall sums and counts over rows passing `rowFilter`; each component sums only rows whose timing it needs. */
function waterfallMetrics(rowFilter?: string): Record<string, string> {
  const where = (cond: string) => `FILTER (WHERE ${rowFilter ? `${rowFilter} AND ` : ""}${cond})`;
  const first = where("ottfb_ms IS NOT NULL");
  const last = where("ottlb_ms IS NOT NULL");
  return {
    total_requests: rowFilter ? `COUNT(*) FILTER (WHERE ${rowFilter})` : "COUNT(*)",
    first_byte_requests: `COUNT(*) ${first}`,
    last_byte_requests: `COUNT(*) ${last}`,
    edge_processing_sum: `SUM(GREATEST(0.0, ttfb_ms - ottfb_ms)) ${first}`,
    origin_wait_sum: `SUM(ottfb_ms) ${first}`,
    origin_download_sum: `SUM(GREATEST(0.0, ottlb_ms - ottfb_ms)) ${last}`,
    client_download_sum: `SUM(GREATEST(0.0, elapsed_ms - GREATEST(ottlb_ms, ttfb_ms))) ${last}`,
  };
}

const waterfallSelect = (rowFilter?: string) =>
  Object.entries(waterfallMetrics(rowFilter)).map(([name, sql]) => `${sql} AS ${name}`).join(",\n      ");

export function waterfallBucketSeconds(
  startTime?: string | number | null,
  endTime?: string | number | null,
): number {
  const toMs = (v: string | number | null | undefined): number | null => {
    if (typeof v === "number") return Number.isFinite(v) ? (v < 1e12 ? v * 1000 : v) : null;
    if (typeof v !== "string" || !v.trim()) return null;
    const n = Date.parse(v);
    return Number.isFinite(n) ? n : null;
  };
  const s = toMs(startTime);
  const e = toMs(endTime);
  if (s === null || e === null || e <= s) return 3600;
  const spanS = (e - s) / 1000;
  if (spanS <= 7200) return 60;
  if (spanS <= 21600) return 300;
  if (spanS <= 172800) return 3600;
  if (spanS <= 1209600) return 14400;
  return 86400;
}

function waterfallTsExpr(availableColumns?: ReadonlySet<string>): string {
  if (availableColumns?.has("ts_ms")) return 'CAST("ts_ms" AS DOUBLE)';
  if (!availableColumns || availableColumns.has("timestamp")) return 'epoch_ms("timestamp")::DOUBLE';
  return "NULL::DOUBLE";
}

export function buildPerfWaterfallSql(
  req: PerformanceRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const bucketSec = waterfallBucketSeconds(req.start_time, req.end_time);

  const sql = `
    SELECT
      CAST(FLOOR(wf_ts_ms / ${Math.max(60, bucketSec) * 1000}) * ${Math.max(60, bucketSec) * 1000} AS BIGINT) AS bucket_ms,
      ${waterfallSelect()}
    FROM (
      SELECT
        ${waterfallTsExpr(availableColumns)} AS wf_ts_ms,
        TRY_CAST(elapsed AS DOUBLE) / 1000.0 AS elapsed_ms,
        TRY_CAST(ttfb AS DOUBLE) * 1000.0 AS ttfb_ms,
        ${waterfallOriginColumns(availableColumns).join(",\n        ")}
      FROM logs
      WHERE (${whereSql})
    )
    WHERE elapsed_ms IS NOT NULL AND ttfb_ms IS NOT NULL
    GROUP BY bucket_ms
    ORDER BY bucket_ms ASC
  `.trim();
  return { sql, params };
}

export function buildPerfScatterSql(
  req: PerformanceRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const cacheExpr = !availableColumns || availableColumns.has("cache") ? "COALESCE(CAST(cache AS VARCHAR), '')" : "''";
  const ottfbExpr = !availableColumns || availableColumns.has("ottfb")
    ? "TRY_CAST(ottfb AS DOUBLE) / 1000.0"
    : "NULL";
  const sql = `
    SELECT
      ottfb_ms AS origin_ms,
      ttfb_ms - ottfb_ms AS edge_ms,
      cache
    FROM (
      SELECT
        TRY_CAST(ttfb AS DOUBLE) * 1000.0 AS ttfb_ms,
        ${ottfbExpr} AS ottfb_ms,
        ${cacheExpr} AS cache,
        hash(COALESCE(CAST(timestamp AS VARCHAR), '') || '|' || COALESCE(CAST(url AS VARCHAR), '')) AS sample_key
      FROM logs
      WHERE (${whereSql})
    )
    WHERE ottfb_ms > 0
      AND ttfb_ms > 0
      AND (ttfb_ms - ottfb_ms) >= 0
    ORDER BY sample_key ASC
    LIMIT ${SCATTER_SAMPLE_SIZE}
  `.trim();
  return { sql, params };
}

export function shapePerfTopUrlRow(row: Record<string, unknown>): PerfTopUrlItem {
  const url = String(row.url ?? row.value ?? "");
  return {
    url,
    requests: Math.trunc(toNum(row.req_count ?? row.requests)),
    avg: roundTo(toNum(row.avg_ms ?? row.avg), 2),
    p50: roundTo(toNum(row.p50_ms ?? row.p50), 2),
    p95: roundTo(toNum(row.p95_ms ?? row.p95), 2),
    p99: roundTo(toNum(row.p99_ms ?? row.p99), 2),
  };
}

export function shapePerfTopUrlRows(rows: Record<string, unknown>[]): PerfTopUrlItem[] {
  return rows.map(shapePerfTopUrlRow);
}

export function shapePerformanceAsnRows(rows: Record<string, unknown>[]): PerfTopAsnItem[] {
  return rows.map((row) => {
    const rawAsn = row.asn ?? row.value ?? "";
    const asnStr = typeof rawAsn === "number" ? String(Math.trunc(rawAsn)) : String(rawAsn ?? "").trim();
    const asnVal: number | string = /^\d+$/.test(asnStr) ? Number(asnStr) : asnStr;
    const existingLabel = typeof row.label === "string" && row.label.trim() !== "" ? row.label.trim() : null;
    const cachedName = getCachedAsnName(asnStr);
    const label = existingLabel
      ? formatAsnDisplayLabel(asnStr, existingLabel)
      : cachedName
        ? formatAsnDisplayLabel(asnStr, cachedName)
        : formatAsnLabel(asnStr);
    return {
      asn: asnVal,
      label,
      requests: Math.trunc(toNum(row.req_count ?? row.requests)),
      avg: roundTo(toNum(row.avg_ms ?? row.avg), 2),
      p50: roundTo(toNum(row.p50_ms ?? row.p50), 2),
      p95: roundTo(toNum(row.p95_ms ?? row.p95), 2),
      p99: roundTo(toNum(row.p99_ms ?? row.p99), 2),
    };
  });
}

export function shapePerfTtlDistRows(rows: Record<string, unknown>[]): PerfTtlDistItem[] {
  return rows.map((row) => ({
    bucket: String(row.bucket ?? ""),
    count: Math.trunc(toNum(row.count)),
  }));
}

/** A summed timing: a number as it is, so a sum a summary spec left out (NaN) stays visible. */
const sumValue = (v: unknown) => (typeof v === "number" ? v : toNum(v));

export function shapeWaterfallAvg(row: Record<string, unknown> | null | undefined): PerfWaterfallAvg {
  const value = (v: unknown) => v == null ? null : Math.max(0.0, roundTo(sumValue(v), 2));
  return {
    edge_processing: value(row?.edge_processing),
    origin_wait: value(row?.origin_wait),
    origin_download: value(row?.origin_download),
    client_download: value(row?.client_download),
  };
}

/** The waterfall averages and their coverage from `waterfallMetrics` sums and counts; `avg` is null with no rows. */
export function shapeWaterfall(
  row: Record<string, unknown> | null | undefined,
  timeseries?: PerfWaterfallTimePoint[],
): PerfWaterfall {
  const count = (v: unknown) => Math.trunc(toNum(v));
  const total = count(row?.total_requests);
  const firstByte = count(row?.first_byte_requests);
  const lastByte = count(row?.last_byte_requests);
  const avg = (sum: unknown, n: number) => (n > 0 ? sumValue(sum) / n : null);
  return {
    avg: total > 0
      ? shapeWaterfallAvg({
          edge_processing: avg(row?.edge_processing_sum, firstByte),
          origin_wait: avg(row?.origin_wait_sum, firstByte),
          origin_download: avg(row?.origin_download_sum, lastByte),
          client_download: avg(row?.client_download_sum, lastByte),
        })
      : null,
    total_requests: total,
    first_byte_requests: firstByte,
    last_byte_requests: lastByte,
    ...(timeseries ? { timeseries } : {}),
  };
}

export function aggregateWaterfallBuckets(rows: Record<string, unknown>[]): PerfWaterfall {
  const totals: Record<string, number> = {
    total_requests: 0,
    first_byte_requests: 0,
    last_byte_requests: 0,
    edge_processing_sum: 0,
    origin_wait_sum: 0,
    origin_download_sum: 0,
    client_download_sum: 0,
  };
  const timeseries: PerfWaterfallTimePoint[] = [];
  for (const row of rows) {
    const t = Math.trunc(toNum(row.total_requests));
    const f = Math.trunc(toNum(row.first_byte_requests));
    const lb = Math.trunc(toNum(row.last_byte_requests));
    const eS = sumValue(row.edge_processing_sum);
    const wS = sumValue(row.origin_wait_sum);
    const oS = sumValue(row.origin_download_sum);
    const cS = sumValue(row.client_download_sum);
    totals.total_requests += t;
    totals.first_byte_requests += f;
    totals.last_byte_requests += lb;
    totals.edge_processing_sum += eS;
    totals.origin_wait_sum += wS;
    totals.origin_download_sum += oS;
    totals.client_download_sum += cS;
    const rawBucket = row.bucket_ms ?? row.wf_bucket_ms;
    const bucketNum = rawBucket == null ? NaN : Number(rawBucket);
    if (Number.isFinite(bucketNum) && t > 0) {
      const avg = shapeWaterfallAvg({
        edge_processing: f > 0 ? eS / f : null,
        origin_wait: f > 0 ? wS / f : null,
        origin_download: lb > 0 ? oS / lb : null,
        client_download: lb > 0 ? cS / lb : null,
      });
      timeseries.push({
        bucket: new Date(bucketNum).toISOString().replace(".000Z", "Z"),
        ...avg,
        total_requests: t,
        first_byte_requests: f,
        last_byte_requests: lb,
      });
    }
  }
  timeseries.sort((a, b) => a.bucket.localeCompare(b.bucket));
  return shapeWaterfall(totals, timeseries);
}

export function shapePerfScatterRows(rows: Record<string, unknown>[]): PerfScatterItem[] {
  return rows.slice(0, SCATTER_SAMPLE_SIZE).map((row) => ({
    origin: roundTo(toNum(row.origin_ms ?? row.origin), 2),
    edge: roundTo(toNum(row.edge_ms ?? row.edge), 2),
    cache: String(row.cache ?? ""),
  }));
}

export const PERFORMANCE_SCAN_COLUMNS = [
  "timestamp", "ts_ms", "url", "asn", "elapsed", "ttfb", "ottfb", "ottlb", "ttl", "cache",
] as const;

/** The columns a projected /performance load needs, or null when the filters can't name theirs. */
export function performanceScanColumns(filters: unknown, customFilters?: unknown): string[] | null {
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  return [...new Set([...PERFORMANCE_SCAN_COLUMNS, ...filterCols])];
}

export async function executePerformanceAggregates(
  req: PerformanceRequest,
  context?: DuckDBReadContext,
): Promise<PerformanceAggregatesResponse> {
  const tokenWindow = resolveRangeTokenWindow(req.range_token, req.anchor);
  if (tokenWindow) {
    req = { ...req, start_time: tokenWindow.start, end_time: tokenWindow.end };
  }
  const read = context ?? getDuckDBEngine().readContext();
  req = { ...req, customColumnTypes: read.getCustomColumnTypes() };
  const client = await getPerformanceEngineClient(read);
  const availableColumns = await client.getAvailableColumns();
  const sections = expandPerformanceSections(req.sections);
  const filtered = hasActiveFilters(req.filters);
  const window = {
    startTime: req.start_time ?? "1970-01-01T00:00:00Z",
    endTime: req.end_time ?? new Date().toISOString(),
    serviceId: req.service_id ?? "default",
  };

  const response: PerformanceAggregatesResponse = {
    _approx: false,
  };

  const asnNamesReady = sections.has("top_asns") ? loadAsnNames() : null;
  const [rollupTopUrls, rollupTopAsns, rollupTtlDist] = await Promise.all([
    sections.has("top_urls") && !filtered && typeof client.tryRollup === "function"
      ? client.tryRollup(PERFORMANCE_ROLLUPS.perf_top_urls, window)
      : Promise.resolve(null),
    sections.has("top_asns") && !filtered && typeof client.tryRollup === "function"
      ? client.tryRollup(PERFORMANCE_ROLLUPS.perf_top_asns, window)
      : Promise.resolve(null),
    sections.has("ttl_dist") && !filtered && typeof client.tryRollup === "function"
      ? client.tryRollup(PERFORMANCE_ROLLUPS.perf_ttl_dist, window)
      : Promise.resolve(null),
  ]);

  const needSql: ("top_urls" | "top_asns" | "ttl_dist" | "waterfall")[] = [];
  if (sections.has("top_urls")) {
    if (rollupTopUrls) {
      response._approx = true;
      response.top_urls = shapePerfTopUrlRows(rollupTopUrls);
    } else {
      needSql.push("top_urls");
    }
  }
  if (sections.has("top_asns")) {
    if (rollupTopAsns) {
      await asnNamesReady;
      response._approx = true;
      response.top_asns = shapePerformanceAsnRows(rollupTopAsns);
    } else {
      needSql.push("top_asns");
    }
  }
  if (sections.has("ttl_dist")) {
    if (rollupTtlDist) {
      response._approx = true;
      response.ttl_dist = shapePerfTtlDistRows(rollupTtlDist);
    } else {
      needSql.push("ttl_dist");
    }
  }
  if (sections.has("waterfall")) {
    needSql.push("waterfall");
  }

  const tasks: Promise<void>[] = [];

  if (needSql.length === 1) {
    const only = needSql[0];
    tasks.push(
      (async () => {
        if (only === "top_urls") {
          const { sql, params } = buildPerfTopUrlsSql(req, availableColumns);
          response.top_urls = shapePerfTopUrlRows(await client.query(sql, params, req.signal));
        } else if (only === "top_asns") {
          const { sql, params } = buildPerfTopAsnsSql(req, availableColumns);
          const [rows] = await Promise.all([client.query(sql, params, req.signal), asnNamesReady]);
          response.top_asns = shapePerformanceAsnRows(rows);
        } else if (only === "ttl_dist") {
          const { sql, params } = buildPerfTtlDistSql(req, availableColumns);
          response.ttl_dist = shapePerfTtlDistRows(await client.query(sql, params, req.signal));
        } else {
          const { sql, params } = buildPerfWaterfallSql(req, availableColumns);
          const rows = await client.query(sql, params, req.signal);
          response.waterfall = aggregateWaterfallBuckets(rows);
        }
      })(),
    );
  } else if (needSql.length >= 2) {
    tasks.push(
      (async () => {
        const { whereSql, params } = buildBaseWhere(req, availableColumns);
        const sortColumn = resolveSortColumn(req.sort_by);

        const consolidator = new QueryConsolidator(client);
        const selectCols = ["TRY_CAST(elapsed AS DOUBLE) / 1000.0 AS elapsed_ms"];

        if (needSql.includes("top_urls")) {
          selectCols.push(
            "CASE WHEN url IS NOT NULL AND CAST(url AS VARCHAR) != '' AND TRY_CAST(elapsed AS DOUBLE) IS NOT NULL THEN CAST(url AS VARCHAR) END AS url_key",
          );
          consolidator.add({
            key: "top_urls",
            dimensions: ["url_key"],
            metrics: {
              url: "ANY_VALUE(url_key)",
              req_count: "COUNT(*) FILTER (WHERE url_key IS NOT NULL)",
              avg_ms: "ROUND(AVG(elapsed_ms) FILTER (WHERE url_key IS NOT NULL), 2)",
              p50_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE url_key IS NOT NULL))[1], 2)",
              p95_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE url_key IS NOT NULL))[2], 2)",
              p99_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE url_key IS NOT NULL))[3], 2)",
            },
            having: `url_key IS NOT NULL AND req_count > ${MIN_URL_REQUESTS}`,
            orderBy: `${sortColumn} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, url_key ASC`,
            limit: PERF_TOP_N,
          });
        }

        if (needSql.includes("top_asns")) {
          selectCols.push(
            "CASE WHEN asn IS NOT NULL AND CAST(asn AS VARCHAR) != '' AND TRY_CAST(elapsed AS DOUBLE) IS NOT NULL THEN CAST(asn AS VARCHAR) END AS asn_key",
          );
          consolidator.add({
            key: "top_asns",
            dimensions: ["asn_key"],
            metrics: {
              asn: "ANY_VALUE(asn_key)",
              req_count: "COUNT(*) FILTER (WHERE asn_key IS NOT NULL)",
              avg_ms: "ROUND(AVG(elapsed_ms) FILTER (WHERE asn_key IS NOT NULL), 2)",
              p50_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE asn_key IS NOT NULL))[1], 2)",
              p95_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE asn_key IS NOT NULL))[2], 2)",
              p99_ms: "ROUND((QUANTILE_CONT(elapsed_ms, [0.5, 0.95, 0.99]) FILTER (WHERE asn_key IS NOT NULL))[3], 2)",
            },
            having: `asn_key IS NOT NULL AND req_count > ${MIN_ASN_REQUESTS}`,
            orderBy: `${sortColumn} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, TRY_CAST(asn_key AS BIGINT) ASC NULLS LAST, asn_key ASC`,
            limit: PERF_TOP_N,
          });
        }

        if (needSql.includes("ttl_dist")) {
          selectCols.push(
            "TRY_CAST(ttl AS DOUBLE) AS ttl_val",
            `CASE WHEN TRY_CAST(ttl AS DOUBLE) IS NOT NULL THEN ${buildTtlBucketCaseSql("TRY_CAST(ttl AS DOUBLE)")} END AS ttl_bucket`,
          );
          consolidator.add({
            key: "ttl_dist",
            dimensions: ["ttl_bucket"],
            metrics: {
              bucket: "ANY_VALUE(ttl_bucket)",
              count: "COUNT(*) FILTER (WHERE ttl_bucket IS NOT NULL)",
              min_ttl: "MIN(ttl_val) FILTER (WHERE ttl_bucket IS NOT NULL)",
            },
            having: "ttl_bucket IS NOT NULL",
            orderBy: "min_ttl ASC",
          });
        }

        if (needSql.includes("waterfall")) {
          const wfBucketMs = Math.max(60, waterfallBucketSeconds(req.start_time, req.end_time)) * 1000;
          selectCols.push(
            "TRY_CAST(ttfb AS DOUBLE) * 1000.0 AS ttfb_ms",
            ...waterfallOriginColumns(availableColumns),
            "(TRY_CAST(elapsed AS DOUBLE) IS NOT NULL AND TRY_CAST(ttfb AS DOUBLE) IS NOT NULL) AS wf_ok",
            `CASE WHEN TRY_CAST(elapsed AS DOUBLE) IS NOT NULL AND TRY_CAST(ttfb AS DOUBLE) IS NOT NULL THEN CAST(FLOOR(${waterfallTsExpr(availableColumns)} / ${wfBucketMs}) * ${wfBucketMs} AS BIGINT) END AS wf_bucket_ms`,
          );
          consolidator.add({
            key: "waterfall",
            dimensions: ["wf_bucket_ms"],
            metrics: { wf_bucket_ms: "ANY_VALUE(wf_bucket_ms)", ...waterfallMetrics("wf_ok") },
            having: "wf_bucket_ms IS NOT NULL",
            orderBy: "wf_bucket_ms ASC",
          });
        }

        const fromWhere = `FROM (SELECT ${selectCols.join(", ")} FROM logs WHERE (${whereSql})) perf_base`;
        const [grouped] = await Promise.all([
          consolidator.execute(fromWhere, params, req.signal),
          asnNamesReady ?? Promise.resolve(),
        ]);

        if (needSql.includes("top_urls")) {
          response.top_urls = shapePerfTopUrlRows(grouped.top_urls ?? []);
        }
        if (needSql.includes("top_asns")) {
          response.top_asns = shapePerformanceAsnRows(grouped.top_asns ?? []);
        }
        if (needSql.includes("ttl_dist")) {
          response.ttl_dist = shapePerfTtlDistRows(grouped.ttl_dist ?? []);
        }
        if (needSql.includes("waterfall")) {
          response.waterfall = aggregateWaterfallBuckets(grouped.waterfall ?? []);
        }
      })(),
    );
  }

  if (sections.has("scatter")) {
    response.scatter = [];
  }

  await Promise.all(tasks);
  return response;
}

export async function executePerformanceAggregatesChunked(
  req: PerformanceRequest,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
): Promise<PerformanceAggregatesResponse> {
  const tokenWindow = resolveRangeTokenWindow(req.range_token, req.anchor);
  if (tokenWindow) {
    req = { ...req, start_time: tokenWindow.start, end_time: tokenWindow.end };
  }
  const sections = expandPerformanceSections(req.sections);
  const response: PerformanceAggregatesResponse = { _approx: false };
  const asnNamesReady = sections.has("top_asns") ? loadAsnNames() : null;

  type RankingEntry = { reqCount: number; elapsedSumUs: number; hist: Histogram; approx?: boolean };
  const urlMap = new Map<string, number | RankingEntry>();
  const asnMap = new Map<string, number | RankingEntry>();
  const ttlMap = new Map<string, { count: number; minTtl: number }>();
  const wfKeys = Object.keys(waterfallMetrics());
  const wfTotals: Record<string, number> = Object.fromEntries(wfKeys.map((key) => [key, 0]));
  const wfByBucket = new Map<number, Record<string, number>>();
  const wfBucketMs = Math.max(60, waterfallBucketSeconds(req.start_time, req.end_time)) * 1000;

  const mergeHistRow = (target: Map<string, number | RankingEntry>) =>
    (r: Record<string, unknown>) => {
      const key = String(r.k ?? "");
      const cnt = Number(r.cnt ?? 0);
      if (!key || cnt <= 0) return;
      let entry = target.get(key);
      if (entry === undefined && cnt === 1) {
        target.set(key, Number(r.min_us));
        return;
      }
      if (entry === undefined || typeof entry === "number") {
        const hist = new Histogram();
        if (entry !== undefined) hist.add(entry);
        entry = { reqCount: entry === undefined ? 0 : 1, elapsedSumUs: entry ?? 0, hist };
        target.set(key, entry);
      }
      entry.reqCount += cnt;
      entry.elapsedSumUs += Number(r.sum_us ?? 0);
      const minUs = Number(r.min_us ?? 0);
      const maxUs = Number(r.max_us ?? 0);
      if (cnt === 1 || minUs === maxUs) {
        entry.hist.add(minUs, cnt);
      } else {
        entry.hist.add(minUs, 1);
        if (cnt > 2) {
          const midUs = Math.round(Math.sqrt(Math.max(1, minUs) * Math.max(1, maxUs)));
          entry.hist.add(midUs, cnt - 2);
          entry.approx = true;
        }
        entry.hist.add(maxUs, 1);
      }
    };

  await streamChunks(async (read) => {
    const chunkReq: PerformanceRequest = { ...req, customColumnTypes: read.getCustomColumnTypes() };
    const client = await getPerformanceEngineClient(read);
    const availableColumns = await client.getAvailableColumns();
    const { whereSql, params } = buildBaseWhere(chunkReq, availableColumns);

    for (const field of ["url", "asn"] as const) {
      if (!sections.has(`top_${field}s`)) continue;
      const sql =
        `WITH raw AS (
          SELECT CAST(${field} AS VARCHAR) AS k,
            CAST(ROUND(TRY_CAST(elapsed AS DOUBLE)) AS BIGINT) AS us
          FROM requests
          WHERE (${whereSql}) AND ${field} IS NOT NULL AND CAST(${field} AS VARCHAR) != '' AND TRY_CAST(elapsed AS DOUBLE) IS NOT NULL
        )
        SELECT k,
          CASE WHEN us <= 0 THEN -32768
               ELSE CAST(FLOOR(LN(CAST(us AS DOUBLE) / 100.0) / LN(600000.0) * 672.0) AS INTEGER)
          END AS bucket,
          COUNT(*) AS cnt,
          SUM(CAST(us AS DOUBLE)) AS sum_us,
          MIN(us) AS min_us,
          MAX(us) AS max_us
        FROM raw
        GROUP BY 1, 2`;
      await read.forEachRow(interpolateSqlParams(sql, params), mergeHistRow(field === "url" ? urlMap : asnMap), req.signal);
    }

    if (sections.has("ttl_dist")) {
      const { sql, params: ttlParams } = buildPerfTtlDistSql(chunkReq, availableColumns);
      const rows = await client.query(sql, ttlParams, req.signal);
      for (const r of rows) {
        const b = String(r.bucket ?? "");
        const cnt = Number(r.count ?? 0);
        const minTtl = Number(r.min_ttl ?? Infinity);
        const cur = ttlMap.get(b);
        if (!cur) ttlMap.set(b, { count: cnt, minTtl });
        else {
          cur.count += cnt;
          cur.minTtl = Math.min(cur.minTtl, minTtl);
        }
      }
    }

    if (sections.has("waterfall")) {
      const rows = await client.query(
        `WITH base AS (
          SELECT
            CAST(FLOOR(${waterfallTsExpr(availableColumns)} / ${wfBucketMs}) * ${wfBucketMs} AS BIGINT) AS bucket_ms,
            TRY_CAST(elapsed AS DOUBLE) / 1000.0 AS elapsed_ms,
            TRY_CAST(ttfb AS DOUBLE) * 1000.0 AS ttfb_ms,
            ${waterfallOriginColumns(availableColumns).join(",\n            ")}
          FROM logs WHERE (${whereSql}) AND TRY_CAST(elapsed AS DOUBLE) IS NOT NULL AND TRY_CAST(ttfb AS DOUBLE) IS NOT NULL
        )
        SELECT bucket_ms, ${waterfallSelect()}
        FROM base
        GROUP BY bucket_ms
        ORDER BY bucket_ms ASC`,
        params,
        req.signal,
      );
      for (const r of rows) {
        for (const key of wfKeys) wfTotals[key] += Number(r[key] ?? 0);
        const rawBucket = r.bucket_ms;
        const bucketNum = rawBucket == null ? NaN : Number(rawBucket);
        if (Number.isFinite(bucketNum)) {
          let cur = wfByBucket.get(bucketNum);
          if (!cur) {
            cur = Object.fromEntries(wfKeys.map((key) => [key, 0]));
            wfByBucket.set(bucketNum, cur);
          }
          for (const key of wfKeys) cur[key] += Number(r[key] ?? 0);
        }
      }
    }
  });

  const metricKey = resolveSortColumn(req.sort_by) as "avg_ms" | "p50_ms" | "p95_ms" | "p99_ms";
  function* qualifying(entries: Map<string, number | RankingEntry>, minimum: number): Generator<[string, RankingEntry]> {
    for (const [key, entry] of entries) {
      if (typeof entry !== "number" && entry.reqCount > minimum) {
        if (entry.approx) response._approx = true;
        yield [key, entry];
      }
    }
  }
  if (sections.has("top_urls")) {
    const items = Array.from(qualifying(urlMap, MIN_URL_REQUESTS))
      .map(([url, entry]) => ({
        url,
        req_count: entry.reqCount,
        avg_ms: entry.elapsedSumUs / entry.reqCount / 1000,
        p50_ms: (entry.hist.quantile(0.5) ?? 0) / 1000,
        p95_ms: (entry.hist.quantile(0.95) ?? 0) / 1000,
        p99_ms: (entry.hist.quantile(0.99) ?? 0) / 1000,
      }));
    items.sort((a, b) => comparePerfRankingRows(a, b, metricKey, "url"));
    response.top_urls = shapePerfTopUrlRows(items.slice(0, PERF_TOP_N));
  }
  if (sections.has("top_asns")) {
    await asnNamesReady;
    const rawAsns = Array.from(qualifying(asnMap, MIN_ASN_REQUESTS))
      .map(([asn, entry]) => ({
        asn,
        req_count: entry.reqCount,
        avg_ms: entry.elapsedSumUs / entry.reqCount / 1000,
        p50_ms: (entry.hist.quantile(0.5) ?? 0) / 1000,
        p95_ms: (entry.hist.quantile(0.95) ?? 0) / 1000,
        p99_ms: (entry.hist.quantile(0.99) ?? 0) / 1000,
      }));
    rawAsns.sort((a, b) => comparePerfRankingRows(a, b, metricKey, "asn"));
    response.top_asns = shapePerformanceAsnRows(rawAsns.slice(0, PERF_TOP_N));
  }
  if (sections.has("ttl_dist")) {
    response.ttl_dist = shapePerfTtlDistRows(
      [...ttlMap.entries()].map(([bucket, v]) => ({ bucket, count: v.count, min_ttl: v.minTtl })).sort((a, b) => a.min_ttl - b.min_ttl),
    );
  }
  if (sections.has("waterfall")) {
    const bucketRows = [...wfByBucket.entries()]
      .sort(([a], [b]) => a - b)
      .map(([bucket_ms, sums]) => ({ bucket_ms, ...sums }));
    response.waterfall = aggregateWaterfallBuckets(bucketRows);
    if (bucketRows.length === 0 && wfTotals.total_requests > 0) {
      response.waterfall = shapeWaterfall(wfTotals, []);
    }
  }
  if (sections.has("scatter")) {
    response.scatter = [];
  }
  return response;
}

async function parsePerformanceRequest(req: Request, url: URL): Promise<PerformanceRequest> {
  const body = await readJsonObjectBody(req);
  const rangeToken = (body.range_token as string | undefined) ?? url.searchParams.get("range_token");
  const anchor = (body.anchor as string | undefined) ?? url.searchParams.get("anchor");
  const tokenWindow = resolveRangeTokenWindow(rangeToken, anchor);
  return {
    start_time: tokenWindow?.start ?? (body.start_time as string | undefined) ?? url.searchParams.get("start_time"),
    end_time: tokenWindow?.end ?? (body.end_time as string | undefined) ?? url.searchParams.get("end_time"),
    range_token: rangeToken,
    anchor,
    service_id: (body.service_id as string | undefined) ?? url.searchParams.get("service_id"),
    filters: (body.filters as FilterSpec | undefined) ?? null,
    custom_filters: (body.custom_filters as FilterSpec | undefined) ?? null,
    sort_by: (body.sort_by as string | undefined) ?? url.searchParams.get("sort_by") ?? "p50",
    sections: Array.isArray(body.sections) ? (body.sections as PerformanceSectionName[]) : null,
    signal: req.signal,
  };
}

export async function handlePerformanceRequestChunked(
  req: Request,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  path?: string,
  url?: URL,
): Promise<Response | null> {
  const parsedUrl = url ?? new URL(req.url, "http://localhost");
  const pathname = (path ?? parsedUrl.pathname).replace(/\/+$/, "");
  if (pathname === "/api/performance/aggregates" || pathname === "/api/performance") {
    const perfReq = await parsePerformanceRequest(req, parsedUrl);
    const data = await executePerformanceAggregatesChunked(perfReq, streamChunks);
    return Response.json(data, { status: 200 });
  }
  return null;
}

/**
 * Route dispatcher for `/api/performance/aggregates` and `/api/performance`.
 */
export async function handlePerformanceRequest(
  req: Request,
  path?: string,
  url?: URL,
  context?: DuckDBReadContext,
): Promise<Response | null> {
  const parsedUrl = url ?? new URL(req.url, "http://localhost");
  const pathname = (path ?? parsedUrl.pathname).replace(/\/+$/, "");

  if (pathname === "/api/performance/aggregates" || pathname === "/api/performance") {
    const read = context ?? getDuckDBEngine().readContext();
    const perfReq = await parsePerformanceRequest(req, parsedUrl);
    const data = await executePerformanceAggregates(perfReq, read);
    return Response.json(data, { status: 200 });
  }

  return null;
}
