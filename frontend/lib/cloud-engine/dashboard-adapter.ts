import {
  GENERATED_IP_PII_FIELDS,
  GENERATED_SESSION_PII_FIELDS,
  GENERATED_VIRTUAL_CSV_COLUMNS,
  GENERATED_VIRTUAL_FIELD_IDS,
} from "../generated/catalogMeta.generated";
import {
  formatAsnDisplayLabel,
  getCachedAsnName,
  loadAsnNames,
  matchesAsnSearch,
  matchesCountrySearch,
  matchesPopSearch,
} from "./asn-names";
import { BOT_UA_CLASSIFY_LIMIT, classifyUserAgentCounts } from "./bots/classify";
import { bubbleupCloudChunked, DEFAULT_BUBBLEUP_DIMS } from "./bubbleup";
import { cacheOutcomeInSql, cacheRatio, cacheRatioPartsSql, cacheRatioSql } from "./cache-state";
import type { EnsureCloudRangeOptions } from "./chunk-runner";
import { runInWorker, searchFieldValuesInWorker } from "./dashboard/client";
import {
  compileFiltersToSql,
  FIELD_DUCKDB_TYPES,
  getDuckDBEngine,
  type DuckDBColumnType,
  type DuckDBReadContext,
} from "./dashboard/duckdb";
import type { MinuteBucket } from "./dashboard/engine";
import {
  CACHE_V2_COLUMN,
  cacheOutcomesKnown,
  queryRollup,
  rebucketSeries,
  rollupFilteredSeries,
} from "./dashboard/rollup-query";
import {
  CARD_FIELDS,
  CUSTOM_DUCKDB_TYPES,
  customCards,
  type CardField,
  type CustomField,
} from "./dashboard/summaries";
import { defineSummarySpec } from "./dashboard/summary-projection";
import { TDigest } from "./dashboard/tdigest";
import { parseEpochMs } from "./engine-utils";
import { isCatalogHeadBehindError } from "./manifest-error";
import { maskIp } from "./pii-mask";
import { isIpPiiColumn, isPiiSchemaColumn, isSessionPiiColumn } from "./query";
import { filtersPayloadToPredicates, queryOrHeaderServiceId } from "./query-params";
import { cloudFileSource, type CloudBudgetError } from "./range-loader";
import type { CloudQueryContext } from "./readiness";
import { singleLowCardFilter } from "./rollup-sections";
import { sourceFieldCoverageSql } from "./source-coverage";
import { useFilterStore, usePopGeoStore } from "@/stores/filterStore";
import type { ProductRole } from "@/types/product-role";

type BucketInterval = "1s" | "1m" | "5m" | "1h" | "1d";

export type DashboardChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};

export interface DashboardQueryTelemetryPayload {
  files_listed?: number;
  files_fetched?: number;
  files_cached?: number;
  cdn_hits?: number;
  cdn_misses?: number;
  compute_requests?: number;
  vcpu_ms?: number | null;
  bytes_scanned?: number;
  rows_scanned?: number;
  duration_ms?: number;
  surface?: string;
  outcome?: string;
  sql?: string;
  engine?: string;
  endpoint?: string;
}

export interface DashboardAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  jsonResponse: (
    body: unknown,
    request: Request,
    debugQuery?: {
      sql: string;
      duration_ms: number;
      engine?: string;
      vcpu_ms?: number | null;
      rows?: number;
    },
    status?: number,
  ) => Response;
  postCloudQueryTelemetry: (
    payload: DashboardQueryTelemetryPayload,
    serviceId?: string | null,
    origin?: CloudQueryContext,
  ) => Promise<void>;
  loadCloudCatalog: (
    request: Request,
    entryMetaEpoch: number,
  ) => Promise<{
    fields?: Array<{
      id: string;
      label?: string | null;
      is_custom?: boolean | null;
      sql_type?: unknown;
    }> | null;
  } | Response>;
  customFieldType: (sqlType: unknown) => CustomField["type"];
  catalogCustomFields: (
    request: Request,
    ids: ReadonlySet<string>,
    unknownDetail: string,
    entryMetaEpoch: number,
  ) => Promise<CustomField[] | Response>;
  resolveRequestMaskIpsAndRole: (
    request: Request,
    params: Record<string, unknown>,
  ) => { maskIps: boolean; role: ProductRole };
  securityNgwafBotsDecorator: (
    start: string,
    end: string,
    params: Record<string, unknown>,
    signal?: AbortSignal,
  ) => (answer: unknown) => Promise<unknown>;
  chunkedScans: WeakMap<Request, DashboardChunkedScanPlan>;
  runChunkedPlan: (
    plan: DashboardChunkedScanPlan,
    signal: AbortSignal,
    onChunk: (read: DuckDBReadContext) => Promise<void>,
  ) => Promise<void>;
}

export const DASHBOARD_PATH = /^\/api\/(?:dashboard\/(?:bundle|aggregates)|aggregates|timeseries)$/;

export function dashboardPanels(
  path: string,
  body: {
    sections?: string[];
    include_time_series?: boolean;
    include_map_data?: boolean;
  },
) {
  const sections = Array.isArray(body.sections) && body.sections.length ? body.sections : null;
  const chartOnly = path === "/api/timeseries";
  const core = sections?.includes("core");
  const top = !chartOnly && (sections?.includes("topten") ?? true);
  return {
    chart: chartOnly || (core ?? (body.include_time_series !== false)),
    map: !chartOnly && (core ?? (body.include_map_data !== false)),
    top,
    bundleAggregates: path === "/api/dashboard/bundle" && (top || core === true),
    bots: path === "/api/dashboard/bundle" && (sections?.includes("bots") ?? true),
  };
}

const ROLLUP_CHART_METRICS = new Map([
  ["requests", "COUNT(*)"],
  ["5xx", "COUNT(*) FILTER (WHERE status >= 500 AND status < 600)"],
  ["4xx", "COUNT(*) FILTER (WHERE status >= 400 AND status < 500)"],
  ["hit_rate", `ROUND(${cacheRatioSql("cache", "hit_ratio", 100)}, 2)`],
]);
const CHART_SOURCE_COLUMNS = new Set(["_fla_source_fields_v1"]);
const CAPTURED_CHART_METRICS = new Map([
  ["ttfb", { sample: "COALESCE(ottfb / 1000.0, ttfb * 1000.0)", q: 0.95, required: ["ttfb"] }],
  ["ttfb_ms", { sample: "ttfb * 1000.0", q: 0.5, required: ["ttfb"] }],
  ["req_size", { sample: "req_bytes + req_header_bytes", q: 0.5, required: ["req_bytes", "req_header_bytes"] }],
]);
export const RAW_CHART_METRICS = new Map([
  ["p50_latency", "QUANTILE_CONT(elapsed, 0.5) / 1000.0"],
  ["p95_latency", "QUANTILE_CONT(elapsed, 0.95) / 1000.0"],
  ["p99_latency", "QUANTILE_CONT(elapsed, 0.99) / 1000.0"],
  ...Array.from(CAPTURED_CHART_METRICS, ([metric, { sample, q }]) => [metric, `QUANTILE_CONT(${sample}, ${q})`] as const),
  ["throughput", `SUM(CASE WHEN ${cacheOutcomeInSql("cache", ["hit"])} THEN COALESCE(resp_bytes, 0) ELSE 0 END)`],
]);

const DASHBOARD_FILTERED_ROLLUP_SPEC = defineSummarySpec({
  groups: ["filtered_rollups", "dim_totals"],
  columns: ["requests", "errors", "status_5xx", "cache_hits", "hit_requests", "miss_requests", CACHE_V2_COLUMN, "resp_bytes_sum", "elapsed_hist"],
  only: {
    requests: ["filtered_rollups"],
    errors: ["filtered_rollups"],
    status_5xx: ["filtered_rollups"],
    cache_hits: ["filtered_rollups"],
    miss_requests: ["filtered_rollups"],
    [CACHE_V2_COLUMN]: ["filtered_rollups"],
    hit_requests: ["filtered_rollups"],
    resp_bytes_sum: ["filtered_rollups"],
    elapsed_hist: ["filtered_rollups"],
  },
});

const BUBBLEUP_SCAN_COLUMNS = [
  "ts_ms",
  ...DEFAULT_BUBBLEUP_DIMS,
  "ip",
  "edge_sid",
] as const;

const BUBBLEUP_PII_COLUMNS = new Set([...GENERATED_IP_PII_FIELDS, ...GENERATED_SESSION_PII_FIELDS]);
const VIRTUAL_DASHBOARD_FIELDS = new Set<string>(GENERATED_VIRTUAL_FIELD_IDS);
const VIRTUAL_CSV_FIELDS = GENERATED_VIRTUAL_CSV_COLUMNS as Readonly<Record<string, string>>;

export function dashboardChartScanColumns(
  metric: unknown,
  filters: unknown,
  customFilters?: unknown,
): string[] {
  const m = typeof metric === "string" ? metric : "requests";
  const metricCols: Record<string, readonly string[]> = {
    p50_latency: ["elapsed"],
    p95_latency: ["elapsed"],
    p99_latency: ["elapsed"],
    ttfb: ["ottfb"],
    throughput: ["cache", "resp_bytes"],
    "4xx": ["status"],
    "5xx": ["status"],
    hit_rate: ["cache"],
    requests: [],
  };
  const filterCols = filtersPayloadToPredicates(
    filters as Parameters<typeof filtersPayloadToPredicates>[0],
    customFilters as Parameters<typeof filtersPayloadToPredicates>[1],
  ).map((pred) => VIRTUAL_CSV_FIELDS[pred.field] ?? pred.field);
  const captured = CAPTURED_CHART_METRICS.get(m);
  const sourceCols = captured ? [...captured.required, ...CHART_SOURCE_COLUMNS] : [];
  return [...new Set(["timestamp", "ts_ms", ...(metricCols[m] ?? []), ...sourceCols, ...filterCols])];
}

function dashboardHitRate(hits: number, misses: number): number | null {
  const ratio = cacheRatio({ hit: hits, miss: misses });
  return ratio === null ? null : Math.round(ratio * 10_000) / 100;
}

const DASHBOARD_OVERALL_LATENCY_SPEC = defineSummarySpec({
  groups: ["series5"],
  columns: ["requests", "elapsed_hist"],
  only: {
    requests: ["series5"],
    elapsed_hist: ["series5"],
  },
  fields: {
    series5: ["overall"],
  },
});

type DashboardRollupTimeseries = {
  totalRows: number;
  timeSeries: Array<{ time: string; value: number; category: null }>;
  approx?: boolean;
  approxNote?: string;
};

const LATENCY_HIST_APPROX_NOTE = "Latency percentiles are estimated from summary histograms.";
const summaryLatencyByRequest = new WeakMap<Request, DashboardRollupTimeseries>();

const LATENCY_QUANTILES = new Map([
  ["p50_latency", 0.5],
  ["p95_latency", 0.95],
  ["p99_latency", 0.99],
]);

export async function dashboardLatencyFromSummaryRollup(
  serviceId: string | undefined,
  fromMs: number,
  toMs: number,
  bucketMs: number,
  metric: string,
  signal: AbortSignal,
): Promise<DashboardRollupTimeseries | null> {
  const q = LATENCY_QUANTILES.get(metric);
  if (q === undefined || bucketMs < 300_000) return null;
  const result = await queryRollup(cloudFileSource(serviceId), {
    fromMs,
    toMs,
    signal,
    spec: DASHBOARD_OVERALL_LATENCY_SPEC,
  });
  if (!result || result.dataFromMs > fromMs || result.dataThroughMs < toMs) return null;
  const overall = rebucketSeries(result.rollup, "overall", bucketMs)?.get("");
  if (!overall) return null;
  let totalRows = 0;
  const timeSeries: Array<{ time: string; value: number; category: null }> = [];
  for (const [t, agg] of [...overall.entries()].sort((a, b) => a[0] - b[0])) {
    if (t < fromMs || t >= toMs) continue;
    totalRows += agg.requests;
    const val = agg.hists.elapsed?.quantile(q);
    if (val != null && Number.isFinite(val)) {
      timeSeries.push({ time: new Date(t).toISOString(), value: val / 1000, category: null });
    }
  }
  if (totalRows > 0 && timeSeries.length === 0) return null;
  return {
    totalRows,
    timeSeries,
    approx: true,
    approxNote: LATENCY_HIST_APPROX_NOTE,
  };
}

export async function dashboardTimeseriesFromFilteredRollup(
  serviceId: string | undefined,
  fromMs: number,
  toMs: number,
  bucketMs: number,
  metric: string,
  filter: { field: string; value: string },
  signal: AbortSignal,
): Promise<DashboardRollupTimeseries | null> {
  if (bucketMs < 300_000) return null;
  // Separate TTFB histograms cannot reconstruct the per-row origin fallback or prove filtered bucket coverage.
  if (![
    "requests", "5xx", "4xx", "hit_rate",
    "p50_latency", "p95_latency", "p99_latency",
  ].includes(metric)) return null;
  const result = await queryRollup(cloudFileSource(serviceId), {
    fromMs,
    toMs,
    signal,
    spec: DASHBOARD_FILTERED_ROLLUP_SPEC,
  });
  if (!result || result.dataFromMs > fromMs || result.dataThroughMs < toMs) return null;
  if (bucketMs % result.rollup.seriesStepMs !== 0) return null;
  const series = rollupFilteredSeries(result.rollup, filter.field, filter.value);
  if (!series) return null;
  if (series.size === 0 && result.rollup.truncated.has(`filtered_rollups/${filter.field}`)) {
    return null;
  }
  const rebucketed = new Map<number, ReturnType<typeof rebucketSeries> extends Map<string, infer V> | null ? (V extends Map<number, infer A> ? A : never) : never>();
  let totalRows = 0;
  for (const [t, agg] of series) {
    if (t < fromMs || t >= toMs) continue;
    if (metric === "hit_rate" && !cacheOutcomesKnown(agg)) return null;
    totalRows += agg.requests;
    const at = Math.floor(t / bucketMs) * bucketMs;
    const existing = rebucketed.get(at);
    if (!existing) {
      rebucketed.set(at, {
        ...agg,
        hists: {
          ttfb: null,
          elapsed: agg.hists.elapsed ? Object.assign(Object.create(Object.getPrototypeOf(agg.hists.elapsed)), agg.hists.elapsed, { buckets: new Map(agg.hists.elapsed.buckets) }) : null,
          rtt: null, ottfb: null, ottlb: null, obytes: null, overhead: null,
        },
        sketches: { authPath: null, notFoundPath: null },
      });
    } else {
      existing.requests += agg.requests;
      existing.errors += agg.errors;
      existing.status5xx += agg.status5xx;
      existing.cacheHits += agg.cacheHits;
      existing.missRequests += agg.missRequests;
      existing.respBytes += agg.respBytes;
      if (agg.hists.elapsed) {
        if (existing.hists.elapsed) existing.hists.elapsed.merge(agg.hists.elapsed);
        else existing.hists.elapsed = Object.assign(Object.create(Object.getPrototypeOf(agg.hists.elapsed)), agg.hists.elapsed, { buckets: new Map(agg.hists.elapsed.buckets) });
      }
    }
  }
  const timeSeries: Array<{ time: string; value: number; category: null }> = [];
  for (const [t, agg] of [...rebucketed.entries()].sort((a, b) => a[0] - b[0])) {
    let value: number | null = null;
    if (metric === "requests") value = agg.requests;
    else if (metric === "5xx") value = agg.status5xx;
    else if (metric === "4xx") value = Math.max(0, agg.errors - agg.status5xx);
    else if (metric === "hit_rate") value = dashboardHitRate(agg.cacheHits, agg.missRequests);
    else if (metric === "p50_latency") { const q = agg.hists.elapsed?.quantile(0.5); value = q == null ? null : q / 1000; }
    else if (metric === "p95_latency") { const q = agg.hists.elapsed?.quantile(0.95); value = q == null ? null : q / 1000; }
    else if (metric === "p99_latency") { const q = agg.hists.elapsed?.quantile(0.99); value = q == null ? null : q / 1000; }
    if (value !== null && Number.isFinite(value)) {
      timeSeries.push({ time: new Date(t).toISOString(), value, category: null });
    }
  }
  const isLatencyMetric = LATENCY_QUANTILES.has(metric);
  return {
    totalRows,
    timeSeries,
    ...(isLatencyMetric ? { approx: true, approxNote: LATENCY_HIST_APPROX_NOTE } : {}),
  };
}

export function toBucketInterval(
  raw: string | undefined,
  fromMs: number,
  toMs: number,
): BucketInterval {
  const aliases: Record<string, BucketInterval> = {
    "1 second": "1s",
    "1 minute": "1m",
    "5 minutes": "5m",
    "1 hour": "1h",
    "1 day": "1d",
  };
  if (raw && aliases[raw]) return aliases[raw];
  if (raw === "1s" || raw === "1m" || raw === "5m" || raw === "1h" || raw === "1d") {
    return raw;
  }
  const spanHours = (toMs - fromMs) / 3_600_000;
  if (spanHours <= 2) return "1m";
  if (spanHours <= 12) return "5m";
  if (spanHours <= 72) return "1h";
  return "1d";
}

export function maskDashboardCardTop<T extends { value: unknown; count: number; label?: string }>(
  field: string,
  top: T[],
  maskIps: boolean,
  limit: number,
): T[] {
  if (!maskIps || top.length === 0) return top;
  if (isSessionPiiColumn(field)) {
    const count = top.reduce((sum, row) => sum + row.count, 0);
    return [{ value: "[redacted]", count } as T];
  }
  if (!isIpPiiColumn(field)) return top;
  const merged = new Map<string, number>();
  for (const row of top) {
    const masked = maskIp(String(row.value ?? ""));
    merged.set(masked, (merged.get(masked) ?? 0) + row.count);
  }
  return [...merged.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, limit)
    .map(([value, count]) => ({ value, count } as T));
}

export function bubbleupScanColumns(
  filters: unknown,
  customFilters?: unknown,
  maskIps = false,
  dimensions?: unknown,
): string[] | null {
  if (
    filters !== undefined &&
    filters !== null &&
    filters !== "" &&
    ((typeof filters !== "object" && typeof filters !== "string") || Array.isArray(filters))
  ) {
    return null;
  }
  const requestedDims = Array.isArray(dimensions)
    ? dimensions
        .filter((d): d is string => typeof d === "string" && (d in VIRTUAL_CSV_FIELDS || !VIRTUAL_DASHBOARD_FIELDS.has(d)))
        .map((d) => VIRTUAL_CSV_FIELDS[d] ?? (d === "client_ip" ? "ip" : d))
    : BUBBLEUP_SCAN_COLUMNS;
  const baseCols = (maskIps
    ? requestedDims.filter((col) => !BUBBLEUP_PII_COLUMNS.has(col) && !isPiiSchemaColumn(col))
    : requestedDims);
  const filterCols = filtersPayloadToPredicates(
    filters as Parameters<typeof filtersPayloadToPredicates>[0],
    customFilters as Parameters<typeof filtersPayloadToPredicates>[1],
  )
    .map((pred) => VIRTUAL_CSV_FIELDS[pred.field] ?? pred.field)
    .filter((field) => !maskIps || !isPiiSchemaColumn(field));
  return [...new Set(["ts_ms", ...baseCols, ...filterCols])];
}

export async function tryDashboardFilteredRollupFastPath(
  request: Request,
  path: string,
  url: URL,
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
  deps: Pick<
    DashboardAdapterDeps,
    "assertAdapterEpoch" | "jsonResponse" | "postCloudQueryTelemetry" | "resolveRequestMaskIpsAndRole"
  >,
): Promise<Response | boolean> {
  const body = await request.clone().json().catch(() => ({})) as {
    start_time?: string | number;
    end_time?: string | number;
    chart_metric?: string;
    metric?: string;
    chart_interval?: string;
    interval?: string;
    filters?: Record<string, { mode?: string; values?: string[] }>;
    custom_filters?: Record<string, { mode?: string; values?: string[] }>;
    fields?: string[];
    sections?: string[];
    include_time_series?: boolean;
    include_map_data?: boolean;
    service_id?: string;
  };
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const { maskIps: fastPathMaskIps } = deps.resolveRequestMaskIpsAndRole(
    request,
    body as Record<string, unknown>,
  );
  if (
    fastPathMaskIps &&
    filtersPayloadToPredicates(body.filters, body.custom_filters).some((f) => isPiiSchemaColumn(f.field))
  ) {
    return deps.jsonResponse(
      { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
      request,
      undefined,
      403,
    );
  }
  const chartInterval = body.chart_interval ?? body.interval;
  const metric = body.chart_metric ?? body.metric ?? "requests";
  const panels = dashboardPanels(path, body);
  const isChartOnly =
    path === "/api/timeseries" ||
    (path === "/api/dashboard/aggregates" &&
      Array.isArray(body.fields) &&
      body.fields.length === 0 &&
      panels.chart && !panels.map &&
      body.include_time_series === true &&
      body.include_map_data === false);
  const now = Date.now();
  const fromMs = parseEpochMs(body.start_time) ?? now - 86_400_000;
  const toMs = parseEpochMs(body.end_time) ?? now;
  const interval = toBucketInterval(chartInterval, fromMs, toMs);
  if (panels.chart && interval !== "1s" && Number.isFinite(fromMs) && Number.isFinite(toMs) && fromMs < toMs) {
    const startedAt = typeof performance !== "undefined" ? performance.now() : Date.now();
    const bucketMs = { "1m": 60_000, "5m": 300_000, "1h": 3_600_000, "1d": 86_400_000 }[interval];
    const serviceId =
      url.searchParams.get("service_id") ??
      request.headers.get("x-service-id") ??
      (typeof body.service_id === "string" && body.service_id ? body.service_id : undefined);
    const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
    const filter = singleLowCardFilter(body.filters, body.custom_filters, body);
    const respondFromRollup = (
      answer: DashboardRollupTimeseries,
      sqlText: string,
    ) => {
      const whereClause = compileFiltersToSql(filters, false, [], new Map());
      const durationMs = Math.max(1, Math.round(
        (typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt,
      ));
      useFilterStore.getState().setLastFetchMeta({
        vcpuMs: null,
        engine: "Rollups",
        cachedFiles: 0,
        fetchedFiles: 0,
      });
      void deps.postCloudQueryTelemetry({
        files_listed: 0,
        files_fetched: 0,
        files_cached: 0,
        cdn_hits: 0,
        vcpu_ms: null,
        bytes_scanned: 0,
        rows_scanned: answer.totalRows,
        duration_ms: durationMs,
        surface: "dashboard",
        outcome: "ok",
        sql: sqlText,
        engine: "Rollups",
        endpoint: path,
      }, serviceId, origin);
      return deps.jsonResponse({
        _is_cached: false,
        ...(answer.approx ? { _approx: true, _approx_note: answer.approxNote } : {}),
        earliest_log_at: answer.totalRows > 0 ? new Date(fromMs).toISOString() : null,
        latest_log_at: answer.totalRows > 0 ? new Date(toMs).toISOString() : null,
        data: {},
        map_data: [],
        total_rows: answer.totalRows,
        total_rows_total: answer.totalRows,
        where_clause: whereClause,
        interval: { "1m": "1 minute", "5m": "5 minutes", "1h": "1 hour", "1d": "1 day" }[interval],
        metric,
        time_series: answer.timeSeries,
      }, request, {
        sql: sqlText,
        duration_ms: durationMs,
        engine: "Rollups",
        vcpu_ms: null,
        rows: answer.totalRows,
      });
    };

    if (isChartOnly && filter) {
      const filteredRollupAnswer = await dashboardTimeseriesFromFilteredRollup(
        serviceId,
        fromMs,
        toMs,
        bucketMs,
        metric,
        filter,
        request.signal,
      ).catch((error: unknown) => {
        if (isCatalogHeadBehindError(error)) throw error;
        return null;
      });
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      if (filteredRollupAnswer) {
        return respondFromRollup(
          filteredRollupAnswer,
          `ROLLUP_FILTERED_SLICE(${filter.field}=${filter.value})`,
        );
      }
    } else if (filters.length === 0 && bucketMs >= 300_000 && LATENCY_QUANTILES.has(metric)) {
      const summaryLatencyAnswer = await dashboardLatencyFromSummaryRollup(
        serviceId,
        fromMs,
        toMs,
        bucketMs,
        metric,
        request.signal,
      ).catch((error: unknown) => {
        if (isCatalogHeadBehindError(error)) throw error;
        return null;
      });
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      if (summaryLatencyAnswer) {
        if (isChartOnly) {
          return respondFromRollup(
            summaryLatencyAnswer,
            "ROLLUP_SERIES5_OVERALL(elapsed_hist)",
          );
        }
        summaryLatencyByRequest.set(request, summaryLatencyAnswer);
        return false;
      }
    }
  }
  return panels.chart && (RAW_CHART_METRICS.has(metric) ||
    chartInterval === "1 second" || chartInterval === "1s");
}

export async function dispatchDashboardRequest(
  ctx: {
    request: Request;
    pathname: string;
    searchParams: URLSearchParams;
    method: string;
    origin: CloudQueryContext | undefined;
    read: DuckDBReadContext | undefined;
    entryMetaEpoch: number;
    executeSql: (sql: string, params?: readonly unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
    getPresentColumns: (keys?: readonly string[], signal?: AbortSignal) => Promise<Set<string>>;
  },
  deps: DashboardAdapterDeps,
): Promise<Response | null> {
  const { request, pathname, searchParams, method, origin, read, entryMetaEpoch, executeSql, getPresentColumns } = ctx;
  const resolveMaskIpsAndRole = (params: Record<string, unknown>) =>
    deps.resolveRequestMaskIpsAndRole(request, params);

  if (
    (pathname === "/api/dashboard/bundle" ||
      pathname === "/api/dashboard/aggregates" ||
      pathname === "/api/aggregates" ||
      pathname === "/api/timeseries") &&
    method === "POST"
  ) {
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const startedAt =
      typeof performance !== "undefined" ? performance.now() : Date.now();
    const body = (await request.clone().json().catch(() => ({}))) as {
      start_time?: string;
      end_time?: string;
      interval?: string;
      metric?: string;
      chart_interval?: string;
      chart_metric?: string;
      filters?: Record<string, { mode?: string; values?: string[] }>;
      custom_filters?: Record<string, { mode?: string; values?: string[] }>;
      fields?: string[];
      sections?: string[];
      include_time_series?: boolean;
      include_map_data?: boolean;
    };
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const now = Date.now();
    const fromMs = body.start_time ? Date.parse(body.start_time) : now - 86_400_000;
    const toMs = body.end_time ? Date.parse(body.end_time) : now;
    const interval = toBucketInterval(body.chart_interval ?? body.interval, fromMs, toMs);
    const metric = body.chart_metric ?? body.metric ?? "requests";
    if (!ROLLUP_CHART_METRICS.has(metric) && !RAW_CHART_METRICS.has(metric)) {
      return deps.jsonResponse({ detail: { error: "unsupported_chart_metric" } }, request, undefined, 400);
    }
    const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
    const { maskIps } = resolveMaskIpsAndRole(body as Record<string, unknown>);
    if (maskIps && filters.some((f) => isPiiSchemaColumn(f.field))) {
      return deps.jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const panels = dashboardPanels(pathname, body);
    const requestedFields = new Set(panels.top ? body.fields ?? CARD_FIELDS : []);
    const builtinFields = CARD_FIELDS.filter((id) =>
      requestedFields.has(id) ||
      (id === "ip" && panels.bundleAggregates) ||
      (id === "country" && panels.map) ||
      (id === "ua" && panels.bots),
    );
    const customRequestedIds = [...requestedFields].filter(
      (id) =>
        !Object.hasOwn(FIELD_DUCKDB_TYPES, id) &&
        !VIRTUAL_DASHBOARD_FIELDS.has(id) &&
        !CARD_FIELDS.includes(id),
    );
    let customFields = [] as ReturnType<typeof customCards>;
    const resolvedCustomIds = new Set<string>();
    if (customRequestedIds.length > 0) {
      const resolvedCatalog = await deps.loadCloudCatalog(request, entryMetaEpoch);
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      if (resolvedCatalog instanceof Response) {
        if (resolvedCatalog.status >= 400) return resolvedCatalog;
      }
      const catalogFields = resolvedCatalog instanceof Response ? [] : (resolvedCatalog.fields ?? []);
      const byId = new Map(
        catalogFields
          .filter((f) => f.is_custom)
          .map((f) => [f.id, f]),
      );
      customFields = customCards(
        customRequestedIds.map((id) => {
          const cf = byId.get(id);
          if (cf) resolvedCustomIds.add(id);
          return { id, label: cf?.label || id, type: deps.customFieldType(cf?.sql_type) };
        }),
      );
    }
    const filterFields = await deps.catalogCustomFields(
      request,
      new Set(
        filters
          .map((filter) => filter.field)
          .filter(
            (id) =>
              !Object.hasOwn(FIELD_DUCKDB_TYPES, id) &&
              !VIRTUAL_DASHBOARD_FIELDS.has(id) &&
              !resolvedCustomIds.has(id),
          ),
      ),
      "Unknown field in Cloud dashboard filter",
      entryMetaEpoch,
    );
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (filterFields instanceof Response) return filterFields;

    const bundleServiceId =
      queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const finishBundleBots = panels.bots
      ? deps.securityNgwafBotsDecorator(
          new Date(fromMs).toISOString(),
          new Date(toMs).toISOString(),
          { ...(bundleServiceId ? { service_id: bundleServiceId } : {}), sections: ["top_bots"] },
        )
      : null;

    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const asnNamesReady = requestedFields.has("asn") || requestedFields.has("client_asn") ? loadAsnNames() : null;
    const result = await runInWorker(
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(toMs).toISOString(),
        serviceId: bundleServiceId,
        filters,
        builtinFields,
        customFields,
        filterFields,
      },
      request.signal,
    );
    deps.assertAdapterEpoch(request, entryMetaEpoch);

    const totalReqs = result.totalRequests;
    let totalBytes = 0;
    let total4xx = 0;
    let total5xx = 0;
    let totalHits = 0;
    let totalMisses = 0;
    let cacheUnknown = false;
    for (const b of result.buckets) {
      if (b.cacheUnknown) cacheUnknown = true;
      totalBytes += b.bytes;
      total4xx += b.s4xx;
      total5xx += b.s5xx;
      totalHits += b.hits;
      totalMisses += b.misses;
    }

    const bucketMs = { "1s": 1000, "1m": 60_000, "5m": 300_000, "1h": 3_600_000, "1d": 86_400_000 }[interval];
    const series = new Map<number, MinuteBucket>();
    for (const point of panels.chart ? result.buckets : []) {
      const time = Math.floor(point.t / bucketMs) * bucketMs;
      const bucket = series.get(time);
      if (!bucket) {
        series.set(time, { ...point, t: time });
      } else {
        bucket.requests += point.requests;
        bucket.bytes += point.bytes;
        bucket.s4xx += point.s4xx;
        bucket.s5xx += point.s5xx;
        bucket.hits += point.hits;
        bucket.misses += point.misses;
        bucket.cacheRows += point.cacheRows;
        if (point.cacheUnknown) bucket.cacheUnknown = (bucket.cacheUnknown ?? 0) + point.cacheUnknown;
      }
    }

    const summaryLatency = summaryLatencyByRequest.get(request);
    summaryLatencyByRequest.delete(request);
    const rawMetric = panels.chart && !summaryLatency ? RAW_CHART_METRICS.get(metric) ??
      (interval === "1s" ? ROLLUP_CHART_METRICS.get(metric) : undefined) : undefined;

    const filterTypes = new Map<string, DuckDBColumnType>();
    const readCustomTypes = read?.getCustomColumnTypes();
    if (readCustomTypes) {
      for (const [k, v] of readCustomTypes) filterTypes.set(k, v);
    }
    for (const cf of [...customFields, ...filterFields]) {
      filterTypes.set(cf.id, CUSTOM_DUCKDB_TYPES[cf.type]);
    }
    const needsDescribe = rawMetric && filters.some(
      (f) => !Object.hasOwn(FIELD_DUCKDB_TYPES, f.field) && !filterTypes.has(f.field),
    );
    if (needsDescribe && !deps.chunkedScans.has(request)) {
      const columns = await executeSql("DESCRIBE requests", [], request.signal);
      for (const column of columns) {
        filterTypes.set(
          String(column.column_name),
          CUSTOM_DUCKDB_TYPES[deps.customFieldType(column.column_type)],
        );
      }
    }
    const whereClause = compileFiltersToSql(filters, false, [], filterTypes);
    const captured = CAPTURED_CHART_METRICS.get(metric);
    const coverage = captured?.required.map(field =>
      sourceFieldCoverageSql(CHART_SOURCE_COLUMNS, field),
    ).join(" AND ");
    const rawSql = `
      SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
        ${rawMetric}${metric === "throughput" ? ` / ${bucketMs / 1000}` : ""} AS value
      FROM requests
      WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause})
      GROUP BY 1${coverage ? ` HAVING BOOL_AND(${coverage})` : ""} ORDER BY 1
    `;
    const chunkPlan = deps.chunkedScans.get(request);
    let rawSeries: Record<string, unknown>[] | null = null;
    let chunkedQuantileApprox = false;
    if (rawMetric && chunkPlan) {
      if (captured || ["p50_latency", "p95_latency", "p99_latency"].includes(metric)) {
        const valExpr = captured?.sample ?? "elapsed / 1000.0";
        const byBucket = new Map<number, TDigest>();
        const uncovered = new Set<number>();
        let usedTDigest = false;
        await deps.runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(
            `SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
              ${coverage ? `BOOL_AND(${coverage}) AS covered,` : ""}
              COUNT(${valExpr}) AS n, MIN(${valExpr}) AS min_v,
              QUANTILE_CONT(${valExpr}, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS qs,
              MAX(${valExpr}) AS max_v
             FROM requests
             WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause})
             GROUP BY 1`,
            [fromMs, toMs],
            request.signal,
          );
          for (const r of rows) {
            const b = Number(r.bucket_ms);
            if (coverage && !r.covered) {
              uncovered.add(b);
              byBucket.delete(b);
            }
            const n = Number(r.n ?? 0);
            if (!Number.isFinite(b) || n <= 0 || uncovered.has(b)) continue;
            const d = byBucket.get(b) ?? new TDigest();
            const qs = r.qs as unknown[] | undefined;
            usedTDigest = true;
            d.addQuantileSummary({
              count: n,
              min: r.min_v != null ? Number(r.min_v) : null,
              p10: qs?.[0] != null ? Number(qs[0]) : null,
              p25: qs?.[1] != null ? Number(qs[1]) : null,
              p50: qs?.[2] != null ? Number(qs[2]) : null,
              p75: qs?.[3] != null ? Number(qs[3]) : null,
              p90: qs?.[4] != null ? Number(qs[4]) : null,
              p95: qs?.[5] != null ? Number(qs[5]) : null,
              p99: qs?.[6] != null ? Number(qs[6]) : null,
              max: r.max_v != null ? Number(r.max_v) : null,
            });
            byBucket.set(b, d);
          }
        });
        const q = captured?.q ?? (metric === "p50_latency" ? 0.5 : metric === "p99_latency" ? 0.99 : 0.95);
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, d]) => ({ bucket_ms, value: d.quantile(q) }));
        chunkedQuantileApprox = usedTDigest && byBucket.size > 0;
      } else if (metric === "hit_rate") {
        const byBucket = new Map<number, { num: number; total: number }>();
        const { numerator, denominator } = cacheRatioPartsSql("cache", "hit_ratio");
        await deps.runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(
            `SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
              COUNT(*) FILTER (WHERE ${numerator}) AS num,
              COUNT(*) FILTER (WHERE ${denominator}) AS total
             FROM requests WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause}) GROUP BY 1`,
            [fromMs, toMs],
            request.signal,
          );
          for (const r of rows) {
            const b = Number(r.bucket_ms);
            const cur = byBucket.get(b) ?? { num: 0, total: 0 };
            cur.num += Number(r.num ?? 0);
            cur.total += Number(r.total ?? 0);
            byBucket.set(b, cur);
          }
        });
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, v]) => ({
            bucket_ms,
            value: v.total > 0 ? Math.round((100.0 * v.num / v.total) * 100) / 100 : null,
          }));
      } else {
        const byBucket = new Map<number, number>();
        await deps.runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(rawSql, [fromMs, toMs], request.signal);
          for (const r of rows) {
            if (r.value == null) continue;
            const b = Number(r.bucket_ms);
            byBucket.set(b, (byBucket.get(b) ?? 0) + Number(r.value));
          }
        });
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, value]) => ({ bucket_ms, value }));
      }
    } else if (rawMetric) {
      rawSeries = await executeSql(rawSql, [fromMs, toMs], request.signal);
    }
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const durationMs = Math.max(1, Math.round(
      (typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt,
    ));
    const engineName = rawMetric || result.stats.fetched > 0 ? "DuckDB-Wasm" : "Rollups";
    const vcpuMs: number | null = null;
    const sqlText = rawMetric ? rawSql : summaryLatency
      ? "ROLLUP_SERIES5_OVERALL(elapsed_hist)"
      : result.stats.fetched > 0
        ? `SELECT time_bucket('${interval}', timestamp), ... FROM read_parquet(${result.stats.fetched} window files)`
        : `ROLLUP_FAST_PATH(${result.stats.cached} summary files)`;

    useFilterStore.getState().setLastFetchMeta({
      vcpuMs,
      engine: engineName,
      cachedFiles: result.stats.cached,
      fetchedFiles: result.stats.fetched,
    });
    void deps.postCloudQueryTelemetry({
      files_listed: result.stats.listed,
      files_fetched: result.stats.fetched,
      files_cached: result.stats.cached,
      cdn_hits: result.stats.cdnHits,
      vcpu_ms: vcpuMs,
      bytes_scanned: result.stats.bytes,
      rows_scanned: result.totalRequests,
      duration_ms: durationMs,
      surface: "dashboard",
      outcome: "ok",
      sql: sqlText,
      engine: engineName,
      endpoint: pathname,
    }, queryOrHeaderServiceId(request, searchParams), origin);
    await asnNamesReady;
    const decorateCardTop = <T extends { value: unknown; count: number; label?: string }>(field: string, top: T[]): T[] => {
      if (field !== "asn" && field !== "client_asn") return top;
      return top.map((row) => {
        const val = typeof row.value === "string" || typeof row.value === "number" ? row.value : null;
        return row.label || val == null || !getCachedAsnName(val)
          ? row
          : { ...row, label: formatAsnDisplayLabel(val) };
      });
    };
    const maskedCards = Object.entries(result.cards ?? {}).filter(([field]) => requestedFields.has(field)).map(([field, card]) => {
      const limit = card.topNLimit ?? 10;
      const top = maskDashboardCardTop(field, card.top ?? [], maskIps, limit);
      const total = maskIps && isSessionPiiColumn(field) ? (top.length > 0 ? 1 : 0) : card.total;
      return [field, card, top, total] as const;
    });
    const approxNotes: string[] = [];
    if (result.sampling) {
      approxNotes.push("Request counts are inverse-probability estimates from sample_prob.");
    }
    if (summaryLatency?.approxNote) {
      approxNotes.push(summaryLatency.approxNote);
    }
    if (chunkedQuantileApprox) {
      approxNotes.push("Latency and size percentiles across chunks are merged from per-chunk quantile summaries (TDigest).");
    }
    const visitorCard = result.cards?.ip ?? result.cards?.client_ip;
    const aggregates = {
      _is_cached: false,
      ...(approxNotes.length > 0
        ? {
            _approx: true,
            _approx_note: approxNotes.join(" "),
          }
        : {}),
      ...(result.sampling ? { sampling: result.sampling } : {}),
      earliest_log_at: totalReqs > 0 ? (result.from ?? null) : null,
      latest_log_at: totalReqs > 0 ? (result.to ?? null) : null,
      data: Object.fromEntries(maskedCards.map(([field, card, top, total]) => {
        const isRedactedSession = maskIps && isSessionPiiColumn(field);
        return [field, {
          top: decorateCardTop(field, top),
          total,
          top_n_limit: card.topNLimit ?? 10,
          top_n_cutoff_count: card.topNCutoffCount ?? top.at(-1)?.count ?? null,
          top_n_tie_count: card.topNTieCount ?? (
            top.at(-1) ? top.filter((row) => row.count === top.at(-1)?.count).length : 0
          ),
          top_n_order: card.topNOrder ?? "count_desc_value_asc",
          ...(card.approximate && !isRedactedSession ? { approximate: true } : {}),
          ...(card.approximate && !isRedactedSession && card.unattributed !== undefined
            ? { unattributed: card.unattributed }
            : {}),
          ...(card.distinctEstimated && !isRedactedSession ? { distinctEstimated: true } : {}),
        }];
      })),
      map_data: panels.map ? (result.cards.country?.all ?? result.cards.country?.top ?? [])
        .map((row) => ({ country: String(row.value), count: row.count })) : [],
      total_rows: totalReqs,
      total_rows_total: result.stats.rows,
      where_clause: whereClause,
      interval: { "1s": "1 second", "1m": "1 minute", "5m": "5 minutes", "1h": "1 hour", "1d": "1 day" }[interval],
      metric,
      time_series: !panels.chart ? [] : summaryLatency ? summaryLatency.timeSeries : rawSeries ? rawSeries.filter((row) => row.value !== null).map((row) => ({
        time: new Date(Number(row.bucket_ms)).toISOString(),
        value: Number(row.value),
        category: null,
      })) : [...series.values()]
        .filter((pt) => metric !== "hit_rate" || !pt.cacheUnknown)
        .sort((a, b) => a.t - b.t).flatMap((pt) => {
          let value: number | null = pt.requests;
          if (metric === "5xx") value = pt.s5xx;
          else if (metric === "4xx") value = pt.s4xx;
          else if (metric === "hit_rate") value = dashboardHitRate(pt.hits, pt.misses);
          return value === null ? [] : [{ time: new Date(pt.t).toISOString(), value, category: null }];
        }),
    };

    if (pathname !== "/api/dashboard/bundle") {
      return deps.jsonResponse(aggregates, request, {
        sql: sqlText,
        duration_ms: durationMs,
        engine: engineName,
        vcpu_ms: vcpuMs,
        rows: totalReqs,
      });
    }

    const fields: Record<
      string,
      {
        field: string;
        rows: Array<{ value: string; count: number; pct: number }>;
        total_count: number;
      }
    > = {};
    for (const [fieldKey, , topRows, cardTotal] of maskedCards) {
      fields[fieldKey] = {
        field: fieldKey,
        rows: topRows.map((r) => ({
          value: String(r.value),
          count: r.count,
          pct: totalReqs > 0 ? (r.count / totalReqs) * 100 : 0,
        })),
        total_count: cardTotal ?? topRows.length,
      };
    }
    const uaCounts = (result.cards?.ua?.ranked ?? [])
      .map((row) => [String(row.value), row.count] as const);

    return deps.jsonResponse(
      {
        _is_cached: false,
        ...(panels.bundleAggregates
          ? {
              summary: {
                total_requests: totalReqs,
                error_rate: totalReqs > 0 ? ((total4xx + total5xx) / totalReqs) * 100 : 0,
                error_5xx_rate: totalReqs > 0 ? (total5xx / totalReqs) * 100 : 0,
                error_4xx_rate: totalReqs > 0 ? (total4xx / totalReqs) * 100 : 0,
                avg_latency_ms: 0,
                p95_latency_ms: 0,
                p99_latency_ms: 0,
                cache_hit_ratio: cacheUnknown ? null : cacheRatio({ hit: totalHits, miss: totalMisses }, "hit_ratio", 100),
                total_bandwidth_bytes: totalBytes,
                unique_visitors: visitorCard?.distinct ?? 0,
                ...(visitorCard?.distinctEstimated
                  ? { unique_visitors_estimated: true }
                  : visitorCard?.approximate
                    ? { unique_visitors_lower_bound: true }
                    : {}),
              },
              aggregates,
              fields,
            }
          : {}),
        ...(panels.bots
          ? {
              top_bots: await (async () => {
                const classified = await classifyUserAgentCounts(uaCounts, 10);
                const decorated = finishBundleBots
                  ? ((await finishBundleBots({ ngwaf_bots: [] })) as { ngwaf_bots?: unknown[] })
                  : { ngwaf_bots: [] };
                return { bots: classified, ngwaf_bots: decorated.ngwaf_bots ?? [] };
              })(),
            }
          : {}),
      },
      request,
      {
        sql: sqlText,
        duration_ms: durationMs,
        engine: engineName,
        vcpu_ms: vcpuMs,
        rows: totalReqs,
      },
    );
  }

  if (pathname === "/api/dashboard/bubbleup" && method === "POST") {
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const body = (await request.clone().json().catch(() => ({}))) as Record<string, unknown>;
    const { maskIps } = resolveMaskIpsAndRole(body);
    const hasBaseline =
      (typeof body.baseline_start_time === "string" || typeof body.baseline_start_time === "number") &&
      (typeof body.baseline_end_time === "string" || typeof body.baseline_end_time === "number") &&
      parseEpochMs(body.baseline_start_time) !== null &&
      parseEpochMs(body.baseline_end_time) !== null;
    const normalizedBody = hasBaseline
      ? body
      : { ...body, baseline_start_time: undefined, baseline_end_time: undefined };
    const engineCustomTypes = getDuckDBEngine().getCustomColumnTypes();
    const chunkPlan = deps.chunkedScans.get(request);
    if (chunkPlan) {
      const result = await bubbleupCloudChunked(
        { ...normalizedBody, maskIps },
        (onChunk) => deps.runChunkedPlan(chunkPlan, request.signal, onChunk),
        request.signal,
        false,
        engineCustomTypes,
      );
      return deps.jsonResponse(result, request);
    }
    const { bubbleupCloud } = await import("./bubbleup");
    const result = await bubbleupCloud(
      { ...normalizedBody, maskIps },
      executeSql,
      getPresentColumns,
      request.signal,
      engineCustomTypes,
    );
    return deps.jsonResponse(result, request);
  }

  if (
    (pathname === "/api/dashboard/field-values" ||
      pathname === "/api/field-values") &&
    (method === "POST" || method === "GET")
  ) {
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const body =
      method === "POST"
        ? ((await request.clone().json().catch(() => ({}))) as {
            field?: string;
            fields?: string[];
            search?: string;
            start_time?: string;
            end_time?: string;
            limit?: number;
            filters?: Record<string, { mode?: string; values?: string[] }>;
            custom_filters?: Record<string, { mode?: string; values?: string[] }>;
          })
        : {
            field: searchParams.get("field") ?? undefined,
            search: searchParams.get("search") ?? undefined,
            start_time: searchParams.get("start_time") ?? undefined,
            end_time: searchParams.get("end_time") ?? undefined,
            limit: Number(searchParams.get("limit") ?? 50),
          };
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const now = Date.now();
    const fromIso = body.start_time ?? new Date(now - 86_400_000).toISOString();
    const toIso = body.end_time ?? new Date(now).toISOString();
    const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
    const { maskIps } = deps.resolveRequestMaskIpsAndRole(request, body as Record<string, unknown>);
    if (maskIps && filters.some((f) => isPiiSchemaColumn(f.field))) {
      return deps.jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const serviceId = queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const fieldName = (body.fields?.[0] ?? body.field ?? "url") as CardField;
    const customIds = new Set([fieldName, ...filters.map((filter) => filter.field)]
      .filter((id) => !Object.hasOwn(FIELD_DUCKDB_TYPES, id) && !VIRTUAL_DASHBOARD_FIELDS.has(id)));
    const customFields = await deps.catalogCustomFields(
      request,
      customIds,
      "Unknown field in Cloud field search",
      entryMetaEpoch,
    );
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (customFields instanceof Response) return customFields;
    if (maskIps && isPiiSchemaColumn(fieldName)) {
      return deps.jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const searchFilters = filters.filter((f) => f.field !== fieldName);
    const workerFilters = searchFilters.filter(
      (f) => !VIRTUAL_DASHBOARD_FIELDS.has(f.field) || Object.hasOwn(VIRTUAL_CSV_FIELDS, f.field),
    );
    const requestedLimit = body.limit ?? 50;
    const rawSearch = body.search ?? "";
    const trimmedSearch = rawSearch.trim();
    const needle = trimmedSearch.toLowerCase();

    if (fieldName === "_bot_name") {
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const uaItems = await searchFieldValuesInWorker(
        fromIso,
        toIso,
        "ua",
        "",
        workerFilters,
        {
          limit: needle ? BOT_UA_CLASSIFY_LIMIT : 500,
          signal: request.signal,
          serviceId,
          customFields,
        },
      );
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const classified = await classifyUserAgentCounts(
        uaItems.map((i) => [String(i.value), i.count] as const),
        500,
      );
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const botValues = classified
        .map((b) => ({
          value: b.id || b.name,
          count: b.request_count,
          label: b.name,
        }))
        .filter((entry) =>
          needle === "" ||
          String(entry.value).toLowerCase().includes(needle) ||
          entry.label.toLowerCase().includes(needle),
        )
        .slice(0, requestedLimit);
      return deps.jsonResponse({ field: fieldName, values: botValues }, request);
    }

    if (fieldName === "_ngwaf_bot_name") {
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const decorated = (await deps.securityNgwafBotsDecorator(fromIso, toIso, {
        ...(serviceId ? { service_id: serviceId } : {}),
        sections: ["top_bots"],
      })({ ngwaf_bots: [] })) as { ngwaf_bots?: Array<{ name: string; request_count: number }> };
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const ngwafValues = (decorated.ngwaf_bots ?? [])
        .map((b) => ({
          value: b.name,
          count: b.request_count,
          label: b.name,
        }))
        .filter((entry) => needle === "" || entry.label.toLowerCase().includes(needle))
        .slice(0, requestedLimit);
      return deps.jsonResponse({ field: fieldName, values: ngwafValues }, request);
    }

    if (Object.hasOwn(VIRTUAL_CSV_FIELDS, fieldName)) {
      const backingCol = VIRTUAL_CSV_FIELDS[fieldName] as CardField;
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const rawItems = await searchFieldValuesInWorker(
        fromIso,
        toIso,
        backingCol,
        "",
        workerFilters,
        {
          limit: 100_000,
          signal: request.signal,
          serviceId,
          customFields,
        },
      );
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const splitCounts = new Map<string, number>();
      for (const item of rawItems) {
        for (const part of String(item.value).split(",")) {
          const token = part.trim();
          if (!token) continue;
          splitCounts.set(token, (splitCounts.get(token) ?? 0) + item.count);
        }
      }
      const splitValues = [...splitCounts.entries()]
        .filter(([val]) => needle === "" || val.toLowerCase().includes(needle))
        .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
        .slice(0, requestedLimit)
        .map(([value, count]) => ({ value, count }));
      return deps.jsonResponse({ field: fieldName, values: splitValues }, request);
    }

    const isAsnField = fieldName === "asn" || fieldName === "client_asn";
    const isLabelMatchedGeoField = fieldName === "country" || fieldName === "pop";
    const clientFilteredSearch = (isAsnField || isLabelMatchedGeoField) && trimmedSearch !== "";
    const asnNamesReady = isAsnField ? loadAsnNames() : null;
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const items = await searchFieldValuesInWorker(
      fromIso,
      toIso,
      fieldName,
      isAsnField || isLabelMatchedGeoField ? "" : rawSearch,
      workerFilters,
      {
        limit: clientFilteredSearch ? (isAsnField ? 100_000 : 1000) : requestedLimit,
        signal: request.signal,
        serviceId,
        customFields,
      },
    );
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (isAsnField) {
      await asnNamesReady;
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const enriched = items
        .map((i) => ({
          value: i.value,
          count: i.count,
          label: formatAsnDisplayLabel(i.value as string | number),
        }))
        .filter((entry) =>
          trimmedSearch === "" ||
          matchesAsnSearch(entry.value as string | number, entry.label, trimmedSearch),
        )
        .slice(0, requestedLimit);
      return deps.jsonResponse({ field: fieldName, values: enriched }, request);
    }
    if (fieldName === "country") {
      const matchedCountries = items
        .filter((i) => matchesCountrySearch(i.value as string | number, trimmedSearch))
        .slice(0, requestedLimit)
        .map((i) => ({ value: i.value, count: i.count }));
      return deps.jsonResponse({ field: fieldName, values: matchedCountries }, request);
    }
    if (fieldName === "pop") {
      const popGeoMap = usePopGeoStore.getState().map;
      const matchedPops = items
        .filter((i) => matchesPopSearch(i.value as string | number, trimmedSearch, popGeoMap))
        .slice(0, requestedLimit)
        .map((i) => ({ value: i.value, count: i.count }));
      return deps.jsonResponse({ field: fieldName, values: matchedPops }, request);
    }
    return deps.jsonResponse(
      {
        field: fieldName,
        values: items.map((i) => ({ value: i.value, count: i.count })),
      },
      request,
    );
  }

  return null;
}
