import {
  duckSqlString,
  getDuckDBEngine,
  RUM_VITALS_COLUMNS,
  RUM_ERRORS_COLUMNS,
  type DuckDBAnalyticalEngine,
} from "./dashboard/duckdb";
import type { FiltersPayload } from "@/types/api";
import { parseEpochMs, roundTo } from "./engine-utils";
import { cloudRumRequestLog } from "./rum-wire";
import { queryRumFromRollup, rumRollupEligible, type RumRollupSource } from "./rum-rollup";
import { dashboardFiltersToSql, rangeServiceSql } from "./query-params";

export const CWV_THRESHOLDS = {
  LCP: { good: 2500, poor: 4000 },
  CLS: { good: 0.1, poor: 0.25 },
  INP: { good: 200, poor: 500 },
  FCP: { good: 1800, poor: 3000 },
  TTFB: { good: 800, poor: 1800 },
} as const;

export type CwvMetricName = keyof typeof CWV_THRESHOLDS;

export interface RumQueryParams {
  service_id?: string;
  start_time?: string | number;
  end_time?: string | number;
  device_type?: string;
  country?: string;
  page_url?: string;
  since?: string | number;
  limit?: number;
  filters?: FiltersPayload | string;
  engine?: Pick<DuckDBAnalyticalEngine, "executeSql" | "getPresentColumns">;
  rollupSource?: RumRollupSource;
  loadRequestEdges?: (
    fromMs: number,
    toMs: number,
    rids: readonly string[],
  ) => Promise<Map<string, { edgeMs: number | null; asn: number | null }>>;
  maskIps?: boolean;
  signal?: AbortSignal;
}

export function classifyCwvRating(
  metricName: string,
  value: number,
): "good" | "needs-improvement" | "poor" {
  const upper = metricName.toUpperCase() as CwvMetricName;
  const bounds = CWV_THRESHOLDS[upper] ?? CWV_THRESHOLDS.LCP;
  if (value <= bounds.good) return "good";
  if (value > bounds.poor) return "poor";
  return "needs-improvement";
}

function emptyMetricSummary() {
  return {
    p50: 0,
    p75: 0,
    p95: 0,
    good_pct: 0,
    needs_improvement_pct: 0,
    poor_pct: 0,
    count: 0,
  };
}

export function emptyRumAnalytics(options?: { noData?: boolean }) {
  return {
    no_data: options?.noData ?? true,
    summary: {
      total_pageviews: 0,
      unique_sessions: 0,
      total_vitals_events: 0,
      total_errors: 0,
      error_rate_pct: 0,
      overall_cwv_good_pct: 0,
    },
    metrics: {
      LCP: emptyMetricSummary(),
      CLS: emptyMetricSummary(),
      INP: emptyMetricSummary(),
      FCP: emptyMetricSummary(),
      TTFB: emptyMetricSummary(),
    },
    timeseries: [] as Record<string, unknown>[],
    worst_pages: [] as Record<string, unknown>[],
    environments: {
      browsers: [] as { name: string; count: number; pct: number }[],
      os: [] as { name: string; count: number; pct: number }[],
      devices: [] as { name: string; count: number; pct: number }[],
      connections: [] as { name: string; count: number; pct: number }[],
    },
    error_summary: {
      total_errors: 0,
      affected_sessions: 0,
      unique_error_messages: 0,
    },
    top_errors: [] as Record<string, unknown>[],
    geo_breakdown: [] as Record<string, unknown>[],
    navigation_types: [] as Record<string, unknown>[],
    attributions: [] as Record<string, unknown>[],
  };
}


export function shapeRumEnvironments(
  envRows:
    | Record<
        string,
        readonly ({ name?: string; value?: string; count?: number; cnt?: number } | readonly [string, number])[]
      >
    | null
    | undefined,
) {
  const result: {
    browsers: { name: string; count: number; pct: number }[];
    os: { name: string; count: number; pct: number }[];
    devices: { name: string; count: number; pct: number }[];
    connections: { name: string; count: number; pct: number }[];
  } = {
    browsers: [],
    os: [],
    devices: [],
    connections: [],
  };
  if (!envRows) return result;

  for (const key of ["browsers", "os", "devices", "connections"] as const) {
    const rawList = envRows[key] ?? [];
    let total = 0;
    const normalized: { name: string; count: number }[] = [];
    for (const item of rawList) {
      if (Array.isArray(item)) {
        const name = String(item[0] ?? "Unknown");
        const count = Number(item[1] ?? 0);
        total += count;
        normalized.push({ name, count });
      } else if (item && typeof item === "object") {
        const obj = item as {
          name?: string;
          value?: string;
          count?: number;
          cnt?: number;
        };
        const name = String(obj.name ?? obj.value ?? "Unknown");
        const count = Number(obj.count ?? obj.cnt ?? 0);
        total += count;
        normalized.push({ name, count });
      }
    }
    result[key] = normalized.map((entry) => ({
      name: entry.name,
      count: entry.count,
      pct: total > 0 ? roundTo((entry.count * 100) / total, 2) : 0,
    }));
  }

  return result;
}


export class UnsupportedRumFilterError extends Error {
  constructor() {
    super("Unsupported RUM filter");
    this.name = "UnsupportedRumFilterError";
  }
}

const RUM_FILTER_ALIASES: Readonly<Record<string, string>> = {
  browser: "browser_name", os: "os_name", device: "device_type", pathname: "path",
};
const RUM_FILTER_FIELDS = new Set([...Object.keys(RUM_VITALS_COLUMNS), ...Object.keys(RUM_ERRORS_COLUMNS)]);

const RUM_CASE_INSENSITIVE_FIELDS = new Set(["device_type", "browser_name", "os_name", "country", "pop", "tls"]);

export function buildRumWhere(
  params: RumQueryParams,
  table: "client_vitals" | "client_errors" = "client_vitals",
  options?: { includeTtlb?: boolean },
): string {
  const clauses: string[] = [rangeServiceSql({ ...params, service_id: undefined })];
  if (params.service_id) {
    clauses.push(`service_id = ${duckSqlString(String(params.service_id))}`);
  }
  // A resource timing (`ttlb`) measures one request, not a page view: page-level readers skip it.
  if (table === "client_vitals" && !options?.includeTtlb) {
    clauses.push("metric_name IS DISTINCT FROM 'ttlb'");
  }
  if (params.device_type) {
    clauses.push(`LOWER(CAST(device_type AS VARCHAR)) = ${duckSqlString(String(params.device_type).toLowerCase())}`);
  }
  if (params.country) {
    clauses.push(`LOWER(CAST(country AS VARCHAR)) = ${duckSqlString(String(params.country).toLowerCase())}`);
  }
  if (params.page_url) {
    clauses.push(`COALESCE(page_url, url, path) = ${duckSqlString(String(params.page_url))}`);
  }
  let filters: FiltersPayload;
  try {
    filters = typeof params.filters === "string" ? JSON.parse(params.filters) : params.filters ?? {};
  } catch {
    throw new UnsupportedRumFilterError();
  }
  if (!filters || typeof filters !== "object" || Array.isArray(filters)) throw new UnsupportedRumFilterError();
  const columns = table === "client_vitals" ? RUM_VITALS_COLUMNS : RUM_ERRORS_COLUMNS;
  const predicates = Object.entries(filters).flatMap(([rawField, spec]) => {
    if (!spec || !Array.isArray(spec.values) || spec.mode && !["include", "exclude"].includes(spec.mode)) {
      throw new UnsupportedRumFilterError();
    }
    if (!spec.values.length) return [];
    const name = rawField.replace(/_\d+$/, "");
    const field = RUM_FILTER_ALIASES[name] ?? name;
    if (!RUM_FILTER_FIELDS.has(field)) throw new UnsupportedRumFilterError();
    if (!Object.hasOwn(columns, field)) {
      // Missing columns have NULL semantics in the other RUM dataset.
      if (spec.mode !== "exclude") clauses.push("FALSE");
      return [];
    }
    if (RUM_CASE_INSENSITIVE_FIELDS.has(field)) {
      const loweredList = spec.values.map((v) => duckSqlString(String(v).toLowerCase())).join(", ");
      clauses.push(
        spec.mode === "exclude"
          ? `(${field} IS NULL OR LOWER(CAST(${field} AS VARCHAR)) NOT IN (${loweredList}))`
          : `LOWER(CAST(${field} AS VARCHAR)) IN (${loweredList})`,
      );
      return [];
    }
    return spec.values.map((value) => ({
      field, value: String(value), mode: spec.mode === "exclude" ? "exclude" as const : "include" as const,
    }));
  });
  clauses.push(dashboardFiltersToSql(predicates, new Map(Object.entries(columns))));
  return clauses.join(" AND ");
}

const RUM_SAMPLED_ROW_WEIGHT = "CASE WHEN coalesce(sample_rate, 1.0) > 0 AND coalesce(sample_rate, 1.0) < 1.0 THEN 1.0 / sample_rate ELSE 1.0 END";
const RUM_SAMPLED_FLAG = "coalesce(bool_or(coalesce(sample_rate, 1.0) > 0 AND coalesce(sample_rate, 1.0) < 1.0), FALSE)";

export interface RumWeightExpr {
  weight: string;
  weightWithAlias: (alias: string) => string;
  sampled: string;
}

const SAMPLED_WEIGHT_EXPR: RumWeightExpr = {
  weight: RUM_SAMPLED_ROW_WEIGHT,
  weightWithAlias: (alias: string) =>
    `CASE WHEN coalesce(${alias}.sample_rate, 1.0) > 0 AND coalesce(${alias}.sample_rate, 1.0) < 1.0 THEN 1.0 / ${alias}.sample_rate ELSE 1.0 END`,
  sampled: RUM_SAMPLED_FLAG,
};

const UNWEIGHTED_EXPR: RumWeightExpr = {
  weight: "1.0",
  weightWithAlias: () => "1.0",
  sampled: "FALSE",
};

/** Probe whether a RUM table exposes `sample_rate` before interpolating weight SQL. */
export async function rumRowWeightExpr(
  engine: Pick<ReturnType<typeof getDuckDBEngine>["readContext"] extends () => infer T ? T : never, "executeSql">,
  table: "client_vitals" | "client_errors",
  signal?: AbortSignal,
): Promise<RumWeightExpr> {
  try {
    await engine.executeSql(`SELECT sample_rate FROM ${table} LIMIT 0`, [], signal);
    return SAMPLED_WEIGHT_EXPR;
  } catch (err) {
    if (signal?.aborted) throw err;
    return UNWEIGHTED_EXPR;
  }
}

export async function queryRumAnalytics(params: RumQueryParams = {}) {
  if (params.rollupSource && rumRollupEligible(params)) {
    const rolled = await queryRumFromRollup(params.rollupSource, params);
    if (rolled) return rolled;
  }
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const where = buildRumWhere(params);
  const errorWhere = buildRumWhere(params, "client_errors");
  const [vitalsWeight, errorsWeight] = await Promise.all([
    rumRowWeightExpr(engine, "client_vitals", params.signal),
    rumRowWeightExpr(engine, "client_errors", params.signal),
  ]);

  const countRows = await engine.executeSql<{
    vitals_cnt: number;
    sessions_cnt: number;
    sampled: boolean;
  }>(
    `SELECT
      coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS vitals_cnt,
      COUNT(DISTINCT COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')))::BIGINT AS sessions_cnt,
      ${vitalsWeight.sampled} AS sampled
    FROM client_vitals
    WHERE ${where}`,
    [],
    params.signal,
  );
  const errorCountRows = await engine.executeSql<{
    errors_cnt: number;
    affected_sessions: number;
    unique_msgs: number;
    sampled: boolean;
  }>(
    `SELECT
      coalesce(round(sum(${errorsWeight.weight})), 0)::BIGINT AS errors_cnt,
      COUNT(DISTINCT COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')))::BIGINT AS affected_sessions,
      COUNT(DISTINCT COALESCE(NULLIF(error_message, ''), NULLIF(message, '')))::BIGINT AS unique_msgs,
      ${errorsWeight.sampled} AS sampled
    FROM client_errors
    WHERE ${errorWhere}`,
    [],
    params.signal,
  );

  const totalVitals = Number(countRows[0]?.vitals_cnt ?? 0);
  const totalErrors = Number(errorCountRows[0]?.errors_cnt ?? 0);
  if (totalVitals === 0 && totalErrors === 0) {
    const hasFilters = Boolean(params.device_type || params.country || params.page_url || params.filters);
    const hasBounds = params.start_time != null || params.end_time != null;
    let noData = true;
    if (hasFilters || hasBounds) {
      const svcClause = params.service_id
        ? `service_id = ${duckSqlString(String(params.service_id))}`
        : "1=1";
      const [anyV, anyE] = await Promise.all([
        engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_vitals WHERE ${svcClause} LIMIT 1`, [], params.signal),
        engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_errors WHERE ${svcClause} LIMIT 1`, [], params.signal),
      ]);
      noData = anyV.length === 0 && anyE.length === 0;
    }
    return emptyRumAnalytics({ noData });
  }

  const effectiveRating = `LOWER(COALESCE(NULLIF(rating, ''), CASE UPPER(COALESCE(metric_name, ''))
    WHEN 'LCP' THEN CASE WHEN metric_value <= 2500 THEN 'good' WHEN metric_value > 4000 THEN 'poor' ELSE 'needs-improvement' END
    WHEN 'CLS' THEN CASE WHEN metric_value <= 0.1 THEN 'good' WHEN metric_value > 0.25 THEN 'poor' ELSE 'needs-improvement' END
    WHEN 'INP' THEN CASE WHEN metric_value <= 200 THEN 'good' WHEN metric_value > 500 THEN 'poor' ELSE 'needs-improvement' END
    WHEN 'FCP' THEN CASE WHEN metric_value <= 1800 THEN 'good' WHEN metric_value > 3000 THEN 'poor' ELSE 'needs-improvement' END
    WHEN 'TTFB' THEN CASE WHEN metric_value <= 800 THEN 'good' WHEN metric_value > 1800 THEN 'poor' ELSE 'needs-improvement' END
    ELSE CASE WHEN metric_value <= 2500 THEN 'good' WHEN metric_value > 4000 THEN 'poor' ELSE 'needs-improvement' END
  END))`;
  const metricRows = await engine.executeSql<{
    metric: string;
    cnt: number;
    p50: number | null;
    p75: number | null;
    p95: number | null;
    good_cnt: number;
    poor_cnt: number;
  }>(
    `SELECT
      UPPER(COALESCE(metric_name, '')) AS metric,
      coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS cnt,
      QUANTILE_CONT(metric_value, 0.5)::DOUBLE AS p50,
      QUANTILE_CONT(metric_value, 0.75)::DOUBLE AS p75,
      QUANTILE_CONT(metric_value, 0.95)::DOUBLE AS p95,
      coalesce(round(sum(${vitalsWeight.weight}) FILTER (WHERE ${effectiveRating} = 'good')), 0)::BIGINT AS good_cnt,
      coalesce(round(sum(${vitalsWeight.weight}) FILTER (WHERE ${effectiveRating} = 'poor')), 0)::BIGINT AS poor_cnt
    FROM client_vitals
    WHERE ${where}
    GROUP BY 1`,
    [],
    params.signal,
  );

  const metrics = {
    LCP: emptyMetricSummary(),
    CLS: emptyMetricSummary(),
    INP: emptyMetricSummary(),
    FCP: emptyMetricSummary(),
    TTFB: emptyMetricSummary(),
  };

  let totalGoodEvents = 0;
  for (const row of metricRows) {
    const mName = row.metric as CwvMetricName;
    if (!(mName in metrics)) continue;
    const cnt = Number(row.cnt ?? 0);
    const goodCnt = Number(row.good_cnt ?? 0);
    const poorCnt = Number(row.poor_cnt ?? 0);
    const niCnt = Math.max(0, cnt - goodCnt - poorCnt);
    totalGoodEvents += goodCnt;
    metrics[mName] = {
      p50: roundTo(Number(row.p50 ?? 0), mName === "CLS" ? 3 : 1),
      p75: roundTo(Number(row.p75 ?? 0), mName === "CLS" ? 3 : 1),
      p95: roundTo(Number(row.p95 ?? 0), mName === "CLS" ? 3 : 1),
      good_pct: cnt > 0 ? roundTo((goodCnt * 100) / cnt, 2) : 0,
      needs_improvement_pct: cnt > 0 ? roundTo((niCnt * 100) / cnt, 2) : 0,
      poor_pct: cnt > 0 ? roundTo((poorCnt * 100) / cnt, 2) : 0,
      count: cnt,
    };
  }

  // Worst pages (minimum sample threshold HAVING COUNT(*) >= 3, ordered by LCP p75 DESC)
  const worstPageRows = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      COALESCE(page_url, url, path, '/') AS page_url,
      coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS sample_count,
      QUANTILE_CONT(metric_value, 0.75) FILTER (WHERE UPPER(metric_name) = 'LCP')::DOUBLE AS lcp_p75,
      QUANTILE_CONT(metric_value, 0.75) FILTER (WHERE UPPER(metric_name) = 'CLS')::DOUBLE AS cls_p75,
      QUANTILE_CONT(metric_value, 0.75) FILTER (WHERE UPPER(metric_name) = 'INP')::DOUBLE AS inp_p75
    FROM client_vitals
    WHERE ${where}
    GROUP BY 1
    HAVING COUNT(*) >= 3
    ORDER BY lcp_p75 DESC NULLS LAST, sample_count DESC
    LIMIT 20`,
    [],
    params.signal,
  );

  const worst_pages = worstPageRows.map((r) => ({
    page_url: String(r.page_url ?? "/"),
    sample_count: Number(r.sample_count ?? 0),
    lcp_p75: roundTo(Number(r.lcp_p75 ?? 0), 1),
    cls_p75: roundTo(Number(r.cls_p75 ?? 0), 3),
    inp_p75: roundTo(Number(r.inp_p75 ?? 0), 1),
  }));

  const [browserRows, osRows, deviceRows, connRows] = await Promise.all([
    engine.executeSql<{ name: string; count: number }>(
      `SELECT COALESCE(browser_name, 'Unknown') AS name, coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS count FROM client_vitals WHERE ${where} GROUP BY 1 ORDER BY count DESC LIMIT 20`,
      [],
      params.signal,
    ),
    engine.executeSql<{ name: string; count: number }>(
      `SELECT COALESCE(os_name, 'Unknown') AS name, coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS count FROM client_vitals WHERE ${where} GROUP BY 1 ORDER BY count DESC LIMIT 20`,
      [],
      params.signal,
    ),
    engine.executeSql<{ name: string; count: number }>(
      `SELECT COALESCE(device_type, 'Unknown') AS name, coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS count FROM client_vitals WHERE ${where} GROUP BY 1 ORDER BY count DESC LIMIT 20`,
      [],
      params.signal,
    ),
    engine.executeSql<{ name: string; count: number }>(
      `SELECT COALESCE(connection_type, 'Unknown') AS name, coalesce(round(sum(${vitalsWeight.weight})), 0)::BIGINT AS count FROM client_vitals WHERE ${where} GROUP BY 1 ORDER BY count DESC LIMIT 20`,
      [],
      params.signal,
    ),
  ]);

  const environments = shapeRumEnvironments({
    browsers: browserRows,
    os: osRows,
    devices: deviceRows,
    connections: connRows,
  });

  const topErrorRows = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      COALESCE(NULLIF(error_message, ''), NULLIF(message, ''), 'Unknown Error') AS message,
      COALESCE(filename, source, '') AS source,
      coalesce(round(sum(${errorsWeight.weight})), 0)::BIGINT AS count,
      MIN(lineno)::BIGINT AS lineno,
      MIN(colno)::BIGINT AS colno,
      COUNT(DISTINCT COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')))::BIGINT AS affected_sessions,
      MAX(ts_ms)::BIGINT AS last_seen_ms
    FROM client_errors
    WHERE ${errorWhere}
    GROUP BY 1, 2
    ORDER BY count DESC
    LIMIT 25`,
    [],
    params.signal,
  );

  const uniqueSessions = Math.max(
    1,
    Number(countRows[0]?.sessions_cnt ?? 0),
  );

  const estimated = Boolean(countRows[0]?.sampled || errorCountRows[0]?.sampled);
  return {
    no_data: false,
    estimated,
    ...(estimated ? {
      _approx: true,
      _approx_note: "Counts are inverse-probability estimates from sampled RUM sessions.",
    } : {}),
    summary: {
      total_pageviews: Math.max(uniqueSessions, metrics.LCP.count),
      unique_sessions: Number(countRows[0]?.sessions_cnt ?? 0),
      total_vitals_events: totalVitals,
      total_errors: totalErrors,
      error_rate_pct:
        totalVitals > 0 ? roundTo((totalErrors * 100) / totalVitals, 2) : 0,
      overall_cwv_good_pct:
        totalVitals > 0
          ? roundTo((totalGoodEvents * 100) / totalVitals, 2)
          : 0,
    },
    metrics,
    timeseries: [] as Record<string, unknown>[],
    worst_pages,
    environments,
    error_summary: {
      total_errors: totalErrors,
      affected_sessions: Number(errorCountRows[0]?.affected_sessions ?? 0),
      unique_error_messages: Number(errorCountRows[0]?.unique_msgs ?? 0),
    },
    top_errors: topErrorRows.map((r) => ({
      message: String(r.message ?? "Unknown Error"),
      source: String(r.source ?? ""),
      lineno: r.lineno == null ? null : Number(r.lineno),
      colno: r.colno == null ? null : Number(r.colno),
      count: Number(r.count ?? 0),
      affected_sessions: Number(r.affected_sessions ?? 0),
      last_seen: r.last_seen_ms
        ? new Date(Number(r.last_seen_ms)).toISOString()
        : null,
    })),
    geo_breakdown: [] as Record<string, unknown>[],
    navigation_types: [] as Record<string, unknown>[],
    attributions: [] as Record<string, unknown>[],
  };
}

export async function queryRumLiveEvents(params: RumQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const sinceMs = parseEpochMs(params.since) ?? 0;
  const limit = Math.min(200, Math.max(1, Number(params.limit ?? 50)));

  const vitals = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      CASE WHEN metric_name = 'ttlb' THEN 'resource' ELSE 'pageview' END AS event_type,
      ts_ms,
      metric_name,
      metric_value,
      rating AS metric_rating,
      COALESCE(CASE WHEN metric_name = 'ttlb' THEN NULLIF(resource_url, '') END, page_url, url, path, '/') AS page_url,
      COALESCE(page_url, url, path, '/') AS raw_page_url,
      browser_name,
      os_name,
      device_type,
      country,
      region,
      city,
      pop,
      tls,
      ttfb,
      COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')) AS session_id,
      COALESCE(NULLIF(req_id, ''), NULLIF(request_event_id, '')) AS req_id,
      resource_url
    FROM client_vitals
    WHERE ts_ms > ${sinceMs} AND ${buildRumWhere(params, "client_vitals", { includeTtlb: true })}
    ORDER BY ts_ms DESC
    LIMIT ${limit}`,
    [],
    params.signal,
  );

  const errors = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      'error' AS event_type,
      ts_ms,
      COALESCE(error_message, message) AS message,
      COALESCE(page_url, url, path, '/') AS page_url,
      COALESCE(page_url, url, path, '/') AS raw_page_url,
      browser_name,
      os_name,
      device_type,
      country,
      region,
      city,
      pop,
      tls,
      ttfb,
      COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')) AS session_id,
      COALESCE(NULLIF(req_id, ''), NULLIF(request_event_id, '')) AS req_id,
      '' AS resource_url
    FROM client_errors
    WHERE ts_ms > ${sinceMs} AND ${buildRumWhere(params, "client_errors")}
    ORDER BY ts_ms DESC
    LIMIT ${limit}`,
    [],
    params.signal,
  );

  const combined = [...vitals, ...errors]
    .sort((a, b) => Number(b.ts_ms ?? 0) - Number(a.ts_ms ?? 0))
    .slice(0, limit);

  if (combined.length > 0) {
    const isHexReqId = (rid: unknown) => typeof rid === "string" && /^[0-9a-fA-F]{24,}$/.test(rid);
    const needsNavRid = (row: Record<string, unknown>) =>
      row.event_type !== "resource" && (!row.req_id || isHexReqId(row.req_id));
    const needsTtfb = (row: Record<string, unknown>) => {
      const edgeVal = row.ttfb != null ? Number(row.ttfb) : NaN;
      if (Number.isFinite(edgeVal) && edgeVal > 0) return false;
      if (String(row.metric_name ?? "").toUpperCase() === "TTFB" && Number(row.metric_value) > 0) return false;
      return true;
    };

    const navNeedRows = combined.filter(needsNavRid);
    const ttfbNeedRows = combined.filter(needsTtfb);
    if (navNeedRows.length > 0 || ttfbNeedRows.length > 0) {
      const tsValues = [...navNeedRows, ...ttfbNeedRows]
        .map((r) => Number(r.ts_ms))
        .filter((n) => Number.isFinite(n));
      if (tsValues.length > 0) {
        const minTs = Math.min(...tsValues);
        const maxTs = Math.max(...tsValues);
        const enrichRows = await engine.executeSql<Record<string, unknown>>(
          `SELECT
            ts_ms,
            metric_name,
            metric_value,
            COALESCE(NULLIF(session_id, ''), NULLIF(client_id, '')) AS sid,
            COALESCE(page_url, url, path, '/') AS purl,
            COALESCE(NULLIF(req_id, ''), NULLIF(request_event_id, '')) AS req_id,
            resource_url,
            ttfb
          FROM client_vitals
          WHERE ts_ms >= ${Math.floor(minTs) - 300_000}
            AND ts_ms <= ${Math.ceil(maxTs) + 60_000}
            AND ${buildRumWhere(params, "client_vitals", { includeTtlb: true })}
            AND (
              (metric_name = 'ttlb' AND COALESCE(NULLIF(req_id, ''), NULLIF(request_event_id, '')) IS NOT NULL
                AND COALESCE(resource_url, '') = COALESCE(page_url, url, path, '/'))
              OR upper(coalesce(metric_name, '')) = 'TTFB'
              OR (ttfb IS NOT NULL AND ttfb > 0)
            )
          ORDER BY ts_ms DESC
          LIMIT 500`,
          [],
          params.signal,
        );
        const navCandidates = enrichRows.filter(
          (r) => r.metric_name === "ttlb" && typeof r.req_id === "string" && r.req_id.length > 0,
        );
        for (const row of navNeedRows) {
          const rowSid = String(row.session_id ?? "");
          const rowPath = String(row.raw_page_url ?? row.page_url ?? "/");
          const rowTs = Number(row.ts_ms ?? 0);
          let bestRid: string | null = null;
          let bestDiff = Infinity;
          for (const nav of navCandidates) {
            if (String(nav.purl ?? "/") !== rowPath) continue;
            const navSid = String(nav.sid ?? "");
            if (rowSid && navSid && rowSid !== navSid) continue;
            const diff = Math.abs(Number(nav.ts_ms ?? 0) - rowTs);
            if (!rowSid && diff > 0) continue;
            if (diff < bestDiff) {
              bestDiff = diff;
              bestRid = String(nav.req_id);
            }
          }
          if (bestRid) row.req_id = bestRid;
        }
        const ttfbCandidates = enrichRows.filter((r) => {
          const eVal = r.ttfb != null ? Number(r.ttfb) : NaN;
          const mVal = String(r.metric_name ?? "").toUpperCase() === "TTFB" ? Number(r.metric_value) : NaN;
          return (Number.isFinite(eVal) && eVal > 0) || (Number.isFinite(mVal) && mVal > 0);
        });
        for (const row of ttfbNeedRows) {
          const rowSid = String(row.session_id ?? "");
          const rowPath = String(row.raw_page_url ?? row.page_url ?? "/");
          const rowTs = Number(row.ts_ms ?? 0);
          let bestTtfbMs: number | null = null;
          let bestDiff = Infinity;
          for (const cand of ttfbCandidates) {
            const candSid = String(cand.sid ?? "");
            const candPath = String(cand.purl ?? "/");
            if (rowSid) {
              if (candSid !== rowSid) continue;
            } else if (candPath !== rowPath || Number(cand.ts_ms ?? 0) !== rowTs) {
              continue;
            }
            const eVal = cand.ttfb != null ? Number(cand.ttfb) : NaN;
            const ms = Number.isFinite(eVal) && eVal > 0
              ? Math.trunc(eVal < 15 ? eVal * 1000 : eVal)
              : Math.round(Number(cand.metric_value));
            if (!(Number.isFinite(ms) && ms > 0)) continue;
            const diff = Math.abs(Number(cand.ts_ms ?? 0) - rowTs);
            if (diff < bestDiff) {
              bestDiff = diff;
              bestTtfbMs = ms;
            }
          }
          if (bestTtfbMs !== null) row.vital_ttfb_ms = bestTtfbMs;
        }
      }
    }
    for (const row of combined) {
      delete row.raw_page_url;
    }
  }

  return {
    events: combined,
    next_since:
      combined.length > 0 ? Number(combined[0].ts_ms ?? sinceMs) : sinceMs,
  };
}

export async function queryRumBeaconHealth(params: RumQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const cutoffMs = Date.now() - 15 * 60_000;
  const clauses = [`ts_ms >= ${Math.floor(cutoffMs)}`];
  if (params.service_id && params.service_id !== "default") {
    clauses.push(`service_id = ${duckSqlString(String(params.service_id))}`);
  }
  const where = clauses.join(" AND ");
  const rows = await engine.executeSql<{
    c: number;
    last_ts: number | null;
  }>(
    `SELECT COUNT(*)::BIGINT AS c, MAX(ts_ms)::BIGINT AS last_ts FROM (
      SELECT ts_ms FROM client_vitals WHERE ${where}
      UNION ALL
      SELECT ts_ms FROM client_errors WHERE ${where}
    ) t`,
    [],
    params.signal,
  );

  const r = rows[0];
  const beacons = Number(r?.c ?? 0);
  const hasData = beacons > 0;
  const rawLastTs = hasData && r?.last_ts != null ? Number(r.last_ts) : null;
  const lastBeaconTime =
    rawLastTs != null && Number.isFinite(rawLastTs) ? new Date(rawLastTs).toISOString() : null;
  return {
    enabled: true,
    beacon_fire_rate: beacons,
    recent_beacons: beacons,
    last_beacon_time: lastBeaconTime,
    setup_complete: hasData,
    message: hasData
      ? `RUM is working! Received ${beacons} beacon(s) in the last 15 minutes.`
      : "No beacons received in the last 15 minutes. Ensure the RUM script is installed and your site is receiving traffic.",
  };
}

export async function updateRumSettings(
  serviceId: string,
  settings: Record<string, unknown> = {},
) {
  return {
    service_id: serviceId,
    updated: true,
    settings,
  };
}

export async function handleRumRequest(
  path: string,
  params: RumQueryParams = {},
) {
  if (path.includes("rum/analytics")) {
    return queryRumAnalytics(params);
  }
  if (path.includes("rum/live-events")) {
    return queryRumLiveEvents(params);
  }
  if (path.includes("rum/request-log")) {
    return cloudRumRequestLog(params);
  }
  if (path.includes("rum/beacon-health")) {
    return queryRumBeaconHealth(params);
  }
  if (path.includes("rum/settings")) {
    return updateRumSettings(params.service_id ?? "default");
  }
  if (
    path.includes("rum/enable") ||
    path.includes("rum/disable") ||
    path.includes("rum/upgrade")
  ) {
    return { status: "complete", service_id: params.service_id ?? "default" };
  }
  return queryRumAnalytics(params);
}
