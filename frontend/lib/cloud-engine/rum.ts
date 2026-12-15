import {
  duckSqlString,
  getDuckDBEngine,
  RUM_VITALS_COLUMNS,
  RUM_ERRORS_COLUMNS,
  type DuckDBAnalyticalEngine,
} from "./dashboard/duckdb";
import { asFilterSpecs, type FiltersPayload } from "@/types/api";
import { parseEpochMs, roundTo } from "./engine-utils";
import type { RumRollupSource } from "./rum-rollup";
import { dashboardFiltersToSql, rangeServiceSql, serviceScopeSql } from "./query-params";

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
    clauses.push(serviceScopeSql(params.service_id, table));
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
  const predicates = Object.entries(filters).flatMap(([name, rawSpec]) => {
    const specs = asFilterSpecs(rawSpec);
    if (!specs.length && rawSpec !== undefined) {
      throw new UnsupportedRumFilterError();
    }
    const field = RUM_FILTER_ALIASES[name] ?? name;
    return specs.flatMap((spec) => {
      if (!spec || !Array.isArray(spec.values) || spec.mode && !["include", "exclude"].includes(spec.mode)) {
        throw new UnsupportedRumFilterError();
      }
      if (!spec.values.length) return [];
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

export function isHexReqId(rid: unknown): boolean {
  return typeof rid === "string" && /^[0-9a-fA-F]{24,}$/.test(rid);
}

export function isUsableReqId(rid: unknown): rid is string {
  return typeof rid === "string" && rid.length > 0 && !isHexReqId(rid);
}

export function isTtfbVitalName(name: unknown): boolean {
  const upper = String(name ?? "").toUpperCase();
  return upper === "TTFB" || upper === "TIME_TO_FIRST_BYTE";
}

export function parseVitalTtfbMs(val: unknown): number | null {
  const n = val != null ? Number(val) : NaN;
  if (!Number.isFinite(n) || n <= 0) return null;
  const rounded = Math.round(n);
  return rounded > 0 ? rounded : null;
}

export function parseRealEdgeTtfbMs(val: unknown): number | null {
  const n = val != null ? Number(val) : NaN;
  if (!Number.isFinite(n) || n < 0.005) return null;
  return Math.trunc(n < 15 ? n * 1000 : n);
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
    const needsNavRid = (row: Record<string, unknown>) =>
      row.event_type !== "resource" && (!row.req_id || isHexReqId(row.req_id));
    const needsTtfb = (row: Record<string, unknown>) =>
      !(isTtfbVitalName(row.metric_name) && parseVitalTtfbMs(row.metric_value) !== null);

    const navNeedRows = combined.filter(needsNavRid);
    const ttfbNeedRows = combined.filter(needsTtfb);
    if (navNeedRows.length > 0 || ttfbNeedRows.length > 0) {
      const tsValues = [...navNeedRows, ...ttfbNeedRows]
        .map((r) => Number(r.ts_ms))
        .filter((n) => Number.isFinite(n));
      if (tsValues.length > 0) {
        const minTs = Math.min(...tsValues);
        const maxTs = Math.max(...tsValues);
        const enrichScope = [
          rangeServiceSql({ ...params, service_id: undefined }),
          ...(params.service_id ? [serviceScopeSql(params.service_id, "client_vitals")] : []),
        ].join(" AND ");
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
            AND ${enrichScope}
            AND (
              (metric_name = 'ttlb' AND COALESCE(NULLIF(req_id, ''), NULLIF(request_event_id, '')) IS NOT NULL
                AND COALESCE(resource_url, '') = COALESCE(page_url, url, path, '/'))
              OR upper(coalesce(metric_name, '')) IN ('TTFB', 'TIME_TO_FIRST_BYTE')
              OR (ttfb IS NOT NULL AND ttfb >= 0.005)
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
        const vitalTtfbCandidates = enrichRows.filter(
          (r) => isTtfbVitalName(r.metric_name) && parseVitalTtfbMs(r.metric_value) !== null,
        );
        const edgeTtfbCandidates = enrichRows.filter((r) => parseRealEdgeTtfbMs(r.ttfb) !== null);
        const pickClosestTtfb = (
          row: Record<string, unknown>,
          candidates: Record<string, unknown>[],
          extractMs: (cand: Record<string, unknown>) => number | null,
        ): number | null => {
          const rowSid = String(row.session_id ?? "");
          const rowPath = String(row.raw_page_url ?? row.page_url ?? "/");
          const rowReqId = isUsableReqId(row.req_id) ? row.req_id : "";
          const rowTs = Number(row.ts_ms ?? 0);
          if (rowReqId) {
            let bestByReq: number | null = null;
            let bestReqDiff = Infinity;
            for (const cand of candidates) {
              if (String(cand.req_id ?? "") !== rowReqId) continue;
              const ms = extractMs(cand);
              if (!(ms !== null && ms > 0)) continue;
              const diff = Math.abs(Number(cand.ts_ms ?? 0) - rowTs);
              if (diff < bestReqDiff) {
                bestReqDiff = diff;
                bestByReq = ms;
              }
            }
            if (bestByReq !== null) return bestByReq;
          }
          let bestTtfbMs: number | null = null;
          let bestDiff = Infinity;
          for (const cand of candidates) {
            const candSid = String(cand.sid ?? "");
            const candPath = String(cand.purl ?? "/");
            if (rowSid) {
              if (candSid !== rowSid) continue;
            } else if (candPath !== rowPath || Number(cand.ts_ms ?? 0) !== rowTs) {
              continue;
            }
            const ms = extractMs(cand);
            if (!(ms !== null && ms > 0)) continue;
            const diff = Math.abs(Number(cand.ts_ms ?? 0) - rowTs);
            if (diff < bestDiff) {
              bestDiff = diff;
              bestTtfbMs = ms;
            }
          }
          return bestTtfbMs;
        };
        for (const row of ttfbNeedRows) {
          const vitalMs = pickClosestTtfb(row, vitalTtfbCandidates, (c) => parseVitalTtfbMs(c.metric_value));
          if (vitalMs !== null) {
            row.vital_ttfb_ms = vitalMs;
          } else if (parseRealEdgeTtfbMs(row.ttfb) === null) {
            const edgeMs = pickClosestTtfb(row, edgeTtfbCandidates, (c) => parseRealEdgeTtfbMs(c.ttfb));
            if (edgeMs !== null) row.edge_ttfb_ms = edgeMs;
          }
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
