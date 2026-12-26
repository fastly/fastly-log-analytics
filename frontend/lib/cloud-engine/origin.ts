import { sqlEscape } from "@/lib/sqlBuilder";
import { arrowValueToJs, getDuckDBEngine, type DuckDBColumnType, type DuckDBReadContext } from "./dashboard/duckdb";
import { compileFiltersToSql } from "./dashboard/duckdb";
import { QueryConsolidator } from "./dashboard/consolidator";
import { TDigest } from "./dashboard/tdigest";
import { cacheNoOriginSql, cacheOutcomeInSql } from "./cache-state";
import { extractFilterFieldNames, filtersPayloadToPredicates } from "./query-params";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { rangeSources } from "./source-coverage";
import popCoordinatesJson from "../../../catalog_data/pop_locations.json";
import type { components, Schema } from "@/types/api";

export type OriginSectionName = NonNullable<
  components["schemas"]["OriginAggregatesRequest"]["sections"]
>[number];

export type OriginSummarySection = Schema<"OriginSummarySection">;

export type OriginTimeseriesPoint = Schema<"OriginTimeseriesPoint">;

export type OriginTimeseriesSection = Schema<"OriginTimeseriesSection">;

export type OriginSlowUrlRow = Schema<"OriginSlowUrlRow">;

export type OriginSlowUrlsSection = Schema<"OriginSlowUrlsSection">;

export type OriginStatusCodesSection = Schema<"OriginStatusCodesSection">;

type OriginPathRow = Schema<"OriginPathRow">;

export type OriginPathBreakdownSection = Schema<"OriginPathBreakdownSection">;

export type OriginPopLatencySection = Schema<"OriginPopLatencySection">;

export type OriginIpHealthRow = Schema<"OriginIpHealthRow">;

export type OriginIpHealthSection = Schema<"OriginIpHealthSection">;

export interface OriginAggregatesResponse {
  has_data: boolean;
  summary: OriginSummarySection;
  timeseries: OriginTimeseriesSection;
  slow_urls: OriginSlowUrlsSection;
  status_codes: OriginStatusCodesSection;
  path_breakdown: OriginPathBreakdownSection;
  pop_latency: OriginPopLatencySection;
  ip_health: OriginIpHealthSection;
  section_timings?: Array<Record<string, unknown>>;
}

export interface ShieldingRouteRow {
  edge_pop: string;
  shield_pop: string;
  requests: number;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  distance_km: number | null;
  light_speed_rtt_ms: number | null;
  efficiency_ratio: number | null;
  low_sample: boolean;
  anomaly_eligible: boolean;
  anomaly_static: boolean;
  edge_lat: number | null;
  edge_lon: number | null;
  shield_lat: number | null;
  shield_lon: number | null;
}

export type OriginSqlRow = Record<string, unknown>;

export interface OriginSqlExecutor {
  query(sql: string, signal?: AbortSignal): Promise<OriginSqlRow[]>;
  getColumns?(tableName?: string, signal?: AbortSignal): Promise<Set<string>>;
  getCustomColumnTypes?(): ReadonlyMap<string, DuckDBColumnType>;
  tableName?: string;
}

export const POP_COORDINATES: Readonly<Record<string, readonly [number, number]>> = Object.fromEntries(
  Object.entries(popCoordinatesJson).map(([code, coords]) => [code, [coords[0], coords[1]] as const]),
);

function optFloat(val: unknown, ndigits?: number): number | null {
  if (val === null || val === undefined || val === "") return null;
  const n = typeof val === "bigint" ? Number(val) : Number(val);
  if (!Number.isFinite(n)) return null;
  if (ndigits === undefined) return n;
  const factor = 10 ** ndigits;
  return Math.round(n * factor) / factor;
}

function intOrZero(val: unknown): number {
  if (val === null || val === undefined) return 0;
  const n = typeof val === "bigint" ? Number(val) : Number(val);
  return Number.isFinite(n) ? Math.trunc(n) : 0;
}

export function haversineKm(
  lat1: number,
  lon1: number,
  lat2: number,
  lon2: number,
): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * 6371 * Math.asin(Math.min(1, Math.sqrt(a)));
}

export function isPopLatencyElevated(
  p95Ms: number | null | undefined,
  medianP95Ms: number | null | undefined,
  factor = 1.5,
): boolean {
  return (
    p95Ms !== null &&
    p95Ms !== undefined &&
    medianP95Ms !== null &&
    medianP95Ms !== undefined &&
    p95Ms > medianP95Ms * factor
  );
}

export function originLatencyUsExpr(
  actualCols: ReadonlySet<string>,
  absent: string | null = "NULL",
): string | null {
  const hasOttfb = actualCols.has("ottfb");
  const hasTtfb = actualCols.has("ttfb");
  const hasCache = actualCols.has("cache");
  const nonCacheFallback = hasCache
    ? `CASE WHEN NOT ${cacheNoOriginSql('"cache"')} THEN "ttfb" * 1000000.0 ELSE NULL END`
    : '"ttfb" * 1000000.0';
  if (hasOttfb && hasTtfb) {
    return hasCache
      ? `CASE WHEN "ottfb" IS NOT NULL THEN "ottfb" WHEN NOT ${cacheNoOriginSql('"cache"')} THEN "ttfb" * 1000000.0 ELSE NULL END`
      : 'COALESCE("ottfb", "ttfb" * 1000000.0)';
  }
  if (hasOttfb) return '"ottfb"';
  if (hasTtfb) return nonCacheFallback;
  return absent;
}

export function emptyOriginSummary(): OriginSummarySection {
  return {
    has_data: false,
    total_misses: 0,
    total_passes: 0,
    ottfb_p50_ms: null,
    ottfb_p75_ms: null,
    ottfb_p95_ms: null,
    ottfb_p99_ms: null,
    ottlb_p50_ms: null,
    ottlb_p95_ms: null,
    cdn_overhead_p50_ms: null,
    origin_error_rate: null,
    obytes_p50: null,
  };
}

export function emptyOriginAggregates(): OriginAggregatesResponse {
  return {
    has_data: false,
    summary: emptyOriginSummary(),
    timeseries: { has_data: false, series: [] },
    slow_urls: { has_data: false, rows: [] },
    status_codes: { has_data: false, rows: [] },
    path_breakdown: { has_data: false, shielding_detected: false, rows: [] },
    pop_latency: { has_data: false, requires_group_c: false, rows: [] },
    ip_health: { has_data: false, rows: [] },
  };
}

export function buildOriginSummarySql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
): string {
  const latVal = originLatencyUsExpr(actualCols) ?? "NULL";
  const hasCache = actualCols.has("cache");
  const hasOttlb = actualCols.has("ottlb");
  const hasElapsed = actualCols.has("elapsed");
  const hasOst = actualCols.has("ost");
  const hasObytes = actualCols.has("obytes");

  const totalMisses = hasCache
    ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql('"cache"', ["miss"])})`
    : "0";
  const totalPasses = hasCache
    ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql('"cache"', ["pass"])})`
    : "0";
  const ottlbP50 = hasOttlb ? `QUANTILE_CONT("ottlb", [0.5, 0.95])[1] / 1000.0` : "NULL";
  const ottlbP95 = hasOttlb ? `QUANTILE_CONT("ottlb", [0.5, 0.95])[2] / 1000.0` : "NULL";
  const cdnOvh =
    hasElapsed && hasOttlb ? `MEDIAN("elapsed" - "ottlb") / 1000.0` : "NULL";
  const ost5xx = hasOst
    ? `COUNT(*) FILTER (WHERE "ost" >= 500 AND "ost" < 600) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE "ost" IS NOT NULL), 0)`
    : "NULL";
  const obytesP50 = hasObytes ? `MEDIAN("obytes")` : "NULL";

  return `
    SELECT
      COUNT(*) AS requests,
      ${totalMisses} AS total_misses,
      ${totalPasses} AS total_passes,
      QUANTILE_CONT(${latVal}, [0.5, 0.75, 0.95, 0.99])[1] / 1000.0 AS ottfb_p50_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.75, 0.95, 0.99])[2] / 1000.0 AS ottfb_p75_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.75, 0.95, 0.99])[3] / 1000.0 AS ottfb_p95_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.75, 0.95, 0.99])[4] / 1000.0 AS ottfb_p99_ms,
      ${ottlbP50} AS ottlb_p50_ms,
      ${ottlbP95} AS ottlb_p95_ms,
      ${cdnOvh} AS cdn_overhead_p50_ms,
      ${ost5xx} AS origin_error_rate,
      ${obytesP50} AS obytes_p50
    FROM ${table}
    WHERE ${where} AND (${latVal} IS NOT NULL)
  `;
}

export function shapeOriginSummaryRow(
  row: OriginSqlRow | null | undefined,
): OriginSummarySection {
  if (!row || optFloat(row.ottfb_p50_ms) === null) {
    return emptyOriginSummary();
  }
  return {
    has_data: true,
    total_misses: row.total_misses != null ? intOrZero(row.total_misses) : 0,
    total_passes: row.total_passes != null ? intOrZero(row.total_passes) : 0,
    ottfb_p50_ms: optFloat(row.ottfb_p50_ms, 2),
    ottfb_p75_ms: optFloat(row.ottfb_p75_ms, 2),
    ottfb_p95_ms: optFloat(row.ottfb_p95_ms, 2),
    ottfb_p99_ms: optFloat(row.ottfb_p99_ms, 2),
    ottlb_p50_ms: optFloat(row.ottlb_p50_ms, 2),
    ottlb_p95_ms: optFloat(row.ottlb_p95_ms, 2),
    cdn_overhead_p50_ms: optFloat(row.cdn_overhead_p50_ms, 2),
    origin_error_rate: optFloat(row.origin_error_rate, 4),
    obytes_p50: optFloat(row.obytes_p50, 1),
  };
}

export function buildOriginTimeseriesSql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  options: {
    metric?: "ttfb" | "ttlb";
    percentile?: "p50" | "p95" | "p99";
    bucketMinutes?: number;
    splitByLeg?: boolean;
  } = {},
): string | null {
  const metric = options.metric ?? "ttfb";
  const percentile = options.percentile ?? "p95";
  const bucketMinutes = Math.max(1, Math.trunc(options.bucketMinutes ?? 5));
  const splitByLeg = Boolean(options.splitByLeg && actualCols.has("edge"));

  const latExpr =
    metric === "ttlb"
      ? actualCols.has("ottlb")
        ? '"ottlb"'
        : null
      : originLatencyUsExpr(actualCols, null);
  if (!latExpr) return null;

  const pctVal = percentile === "p50" ? 0.5 : percentile === "p99" ? 0.99 : 0.95;
  const aggExpr =
    percentile === "p50"
      ? `MEDIAN(${latExpr})`
      : `QUANTILE_CONT(${latExpr}, ${pctVal})`;
  const tsExpr = 'EPOCH_MS(CAST("ts_ms" AS BIGINT))';
  const edgeCol = splitByLeg ? `, "edge"` : "";
  const cacheCol = actualCols.has("cache") ? '"cache"' : actualCols.has("cache_status") ? '"cache_status"' : null;
  const missExpr = cacheCol ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql(cacheCol, ["miss"])})` : "0";

  return `
    SELECT
      time_bucket(INTERVAL '${bucketMinutes} minutes', ${tsExpr}) AS ts,
      ${missExpr} AS miss_count,
      ${aggExpr} / 1000.0 AS value
      ${edgeCol}
    FROM ${table}
    WHERE ${where} AND (${latExpr} IS NOT NULL)
    GROUP BY ts ${edgeCol}
    ORDER BY ts
  `;
}

export function shapeOriginTimeseriesRows(
  rows: readonly OriginSqlRow[],
  splitByLeg = false,
): OriginTimeseriesSection {
  if (!rows.length) {
    return { has_data: false, series: [] };
  }
  const series: OriginTimeseriesPoint[] = rows.map((r) => {
    const rawTs = r.ts ?? r.time;
    const iso =
      rawTs instanceof Date
        ? rawTs.toISOString()
        : typeof rawTs === "number"
          ? new Date(rawTs).toISOString()
          : String(rawTs ?? "");
    const pt: OriginTimeseriesPoint = {
      time: iso,
      miss_count: intOrZero(r.miss_count),
      value: optFloat(r.value, 2),
    };
    if (splitByLeg || r.edge !== undefined) {
      pt.edge = r.edge === null || r.edge === undefined ? null : Boolean(r.edge);
    }
    return pt;
  });
  return { has_data: series.length > 0, series };
}

// Exact percentiles hold each group's values (8 bytes a row); APPROX_QUANTILE's per-group digest took ~50 KB
// of WASM heap outside DuckDB's memory limit, so a day of distinct URLs or origin IPs exhausted the page.
// Identical QUANTILE_CONT calls in one SELECT share a single aggregate state.
export function buildOriginSlowUrlsSql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  minRequests = 10,
  limit = 20,
): string | null {
  if (!actualCols.has("url")) return null;
  const latVal = originLatencyUsExpr(actualCols, null);
  if (!latVal) return null;
  const safeMin = Math.max(1, Math.trunc(minRequests));
  const safeLimit = Math.max(1, Math.min(100, Math.trunc(limit)));
  return `
    WITH base AS (
      SELECT "url", ${latVal} AS _lat_val
      FROM ${table}
      WHERE ${where} AND (${latVal} IS NOT NULL) AND "url" IS NOT NULL AND "url" != ''
    ),
    qualified AS (
      SELECT "url"
      FROM base
      GROUP BY "url"
      HAVING COUNT(*) >= ${safeMin}
    )
    SELECT
      b."url" AS url,
      COUNT(*) AS requests,
      QUANTILE_CONT(b._lat_val, [0.5, 0.95, 0.99])[1] / 1000.0 AS p50_ms,
      QUANTILE_CONT(b._lat_val, [0.5, 0.95, 0.99])[2] / 1000.0 AS p95_ms,
      QUANTILE_CONT(b._lat_val, [0.5, 0.95, 0.99])[3] / 1000.0 AS p99_ms
    FROM base b
    SEMI JOIN qualified q USING ("url")
    GROUP BY b."url"
    ORDER BY p50_ms DESC NULLS LAST, requests DESC, url ASC
    LIMIT ${safeLimit}
  `;
}

export function shapeOriginSlowUrlsRows(
  rows: readonly OriginSqlRow[],
): OriginSlowUrlsSection {
  if (!rows.length) return { has_data: false, rows: [] };
  return {
    has_data: true,
    rows: rows.map((r) => ({
      url: String(r.url ?? ""),
      requests: intOrZero(r.requests),
      p50_ms: optFloat(r.p50_ms, 2),
      p95_ms: optFloat(r.p95_ms, 2),
      p99_ms: optFloat(r.p99_ms, 2),
    })),
  };
}

export function buildOriginStatusCodesSql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
): string | null {
  if (!actualCols.has("ost")) return null;
  return `
    SELECT
      CASE
        WHEN "ost" BETWEEN 100 AND 599 THEN "ost"
        ELSE -1
      END AS status,
      COUNT(*) AS count,
      COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS pct
    FROM ${table}
    WHERE ${where} AND "ost" IS NOT NULL
    GROUP BY 1
    ORDER BY count DESC
  `;
}

export function shapeOriginStatusCodesRows(
  rows: readonly OriginSqlRow[],
): OriginStatusCodesSection {
  if (!rows.length) return { has_data: false, rows: [] };
  const total = rows.reduce((acc, r) => acc + intOrZero(r.count), 0);
  return {
    has_data: true,
    rows: rows.map((r) => {
      const count = intOrZero(r.count);
      const pct =
        r.pct !== undefined && r.pct !== null
          ? optFloat(r.pct, 2)
          : total > 0
            ? optFloat((count * 100.0) / total, 2)
            : 0;
      return {
        status: intOrZero(r.status),
        count,
        pct,
      };
    }),
  };
}

export function buildOriginPathBreakdownSql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
): string | null {
  if (!actualCols.has("edge")) return null;
  const latVal = originLatencyUsExpr(actualCols, null);
  if (!latVal) return null;
  return `
    SELECT
      "edge",
      COUNT(*) AS requests,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[1] / 1000.0 AS p50_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[2] / 1000.0 AS p95_ms
    FROM ${table}
    WHERE ${where} AND (${latVal} IS NOT NULL)
    GROUP BY "edge"
  `;
}

export function shapeOriginPathBreakdownRows(
  rows: readonly OriginSqlRow[],
): OriginPathBreakdownSection {
  if (!rows.length) {
    return { has_data: false, shielding_detected: false, rows: [] };
  }
  const shaped: OriginPathRow[] = rows.map((r) => ({
    edge: r.edge === null || r.edge === undefined ? null : Boolean(r.edge),
    requests: intOrZero(r.requests),
    p50_ms: optFloat(r.p50_ms, 2),
    p95_ms: optFloat(r.p95_ms, 2),
  }));
  return {
    has_data: true,
    shielding_detected: shaped.some((r) => r.edge === false),
    rows: shaped,
  };
}

export function buildOriginPopLatencySql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  limit = 30,
): string | null {
  if (!actualCols.has("pop")) return null;
  const latVal = originLatencyUsExpr(actualCols, null);
  if (!latVal) return null;
  const safeLimit = Math.max(1, Math.min(100, Math.trunc(limit)));
  return `
    SELECT
      "pop",
      COUNT(*) AS requests,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[1] / 1000.0 AS p50_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[2] / 1000.0 AS p95_ms
    FROM ${table}
    WHERE ${where} AND (${latVal} IS NOT NULL) AND "pop" IS NOT NULL AND "pop" != ''
    GROUP BY "pop"
    ORDER BY p95_ms DESC
    LIMIT ${safeLimit}
  `;
}

export function shapeOriginPopLatencyRows(
  rows: readonly OriginSqlRow[],
  options: { requiresGroupC?: boolean; factor?: number } = {},
): OriginPopLatencySection {
  const requiresGroupC = Boolean(options.requiresGroupC);
  const factor = options.factor ?? 1.5;
  if (!rows.length) {
    return {
      has_data: false,
      requires_group_c: requiresGroupC,
      median_p95_ms: 0,
      rows: [],
    };
  }
  const parsed = rows.map((r) => ({
    pop: String(r.pop ?? ""),
    requests: intOrZero(r.requests),
    p50_ms: optFloat(r.p50_ms, 2),
    p95_ms: optFloat(r.p95_ms, 2),
  }));
  const validP95s = parsed
    .map((r) => r.p95_ms)
    .filter((v): v is number => v !== null)
    .sort((a, b) => a - b);
  const medianP95 =
    validP95s.length > 0 ? validP95s[Math.floor(validP95s.length / 2)] : 0;

  return {
    has_data: true,
    requires_group_c: requiresGroupC,
    median_p95_ms: medianP95,
    rows: parsed.map((r) => ({
      ...r,
      elevated: isPopLatencyElevated(r.p95_ms, medianP95, factor),
    })),
  };
}

export function buildOriginIpHealthSql(
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  limit = 30,
  minRequests = 10,
): string | null {
  if (!actualCols.has("oip") || !actualCols.has("ost")) return null;
  const latVal = originLatencyUsExpr(actualCols) ?? "NULL";
  const safeLimit = Math.max(1, Math.min(100, Math.trunc(limit)));
  const safeMin = Math.max(1, Math.trunc(minRequests));
  return `
    SELECT
      "oip",
      COUNT(*) AS requests,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[1] / 1000.0 AS p50_ms,
      QUANTILE_CONT(${latVal}, [0.5, 0.95])[2] / 1000.0 AS p95_ms,
      ROUND(COUNT(*) FILTER (WHERE "ost" >= 500 AND "ost" < 600) * 100.0 / NULLIF(COUNT(*), 0), 1) AS error_pct
    FROM ${table}
    WHERE ${where} AND "oip" IS NOT NULL AND "oip" != '' AND "oip" != '-' AND "ost" IS NOT NULL
    GROUP BY "oip"
    HAVING COUNT(*) >= ${safeMin}
    ORDER BY p95_ms DESC NULLS LAST, error_pct DESC
    LIMIT ${safeLimit}
  `;
}

export function shapeOriginIpHealthRows(
  rows: readonly OriginSqlRow[],
): OriginIpHealthSection {
  if (!rows.length) return { has_data: false, rows: [] };
  return {
    has_data: true,
    rows: rows.map((r) => ({
      oip: String(r.oip ?? ""),
      requests: intOrZero(r.requests),
      p50_ms: optFloat(r.p50_ms, 2),
      p95_ms: optFloat(r.p95_ms, 2),
      error_pct: optFloat(r.error_pct, 1),
    })),
  };
}

export function enrichShieldingRouteWithPopDistance(
  row: OriginSqlRow,
  minRequests = 30,
): ShieldingRouteRow {
  const edgePop = String(row.edge_pop ?? "").toUpperCase();
  const shieldPop = String(row.shield_pop ?? "").toUpperCase();
  const requests = intOrZero(row.requests);
  const p50Ms = optFloat(row.p50_ms, 2);
  const p95Ms = optFloat(row.p95_ms, 2);
  const p99Ms = optFloat(row.p99_ms, 2);

  const eCoords = POP_COORDINATES[edgePop];
  const sCoords = POP_COORDINATES[shieldPop];
  const lowSample = requests < minRequests;

  let distanceKm: number | null = null;
  let lightSpeedRttMs: number | null = null;
  let efficiencyRatio: number | null = null;
  let anomalyEligible = false;

  if (eCoords && sCoords) {
    const dist = haversineKm(eCoords[0], eCoords[1], sCoords[0], sCoords[1]);
    distanceKm = optFloat(dist, 1);
    lightSpeedRttMs = optFloat((2.0 * dist * 1000.0) / 200_000.0, 2);
    if (lightSpeedRttMs !== null && lightSpeedRttMs > 0.5 && p50Ms !== null) {
      efficiencyRatio = optFloat(p50Ms / lightSpeedRttMs, 2);
    }
    anomalyEligible = Boolean(
      efficiencyRatio !== null &&
        efficiencyRatio > 3.0 &&
        p50Ms !== null &&
        lightSpeedRttMs !== null &&
        p50Ms - lightSpeedRttMs >= 20.0,
    );
  }

  return {
    edge_pop: edgePop,
    shield_pop: shieldPop,
    requests,
    p50_ms: p50Ms,
    p95_ms: p95Ms,
    p99_ms: p99Ms,
    distance_km: distanceKm,
    light_speed_rtt_ms: lightSpeedRttMs,
    efficiency_ratio: efficiencyRatio,
    low_sample: lowSample,
    anomaly_eligible: anomalyEligible,
    anomaly_static: anomalyEligible && !lowSample,
    edge_lat: eCoords ? eCoords[0] : null,
    edge_lon: eCoords ? eCoords[1] : null,
    shield_lat: sCoords ? sCoords[0] : null,
    shield_lon: sCoords ? sCoords[1] : null,
  };
}

export function buildOriginShieldingAnalysisSql(
  table: string,
  where: string,
  timeWhere: string,
  limit = 50,
): string {
  const safeLimit = Math.max(1, Math.min(200, Math.trunc(limit)));
  const edgeMinusShieldOttfb = `(COALESCE(e."ottfb", e."ttfb" * 1000000.0) - COALESCE(s."ottfb", s."ttfb" * 1000000.0))`;
  return `
    WITH edge_logs AS (
      SELECT "rid", "pop", "ottfb", "ttfb"
      FROM ${table}
      WHERE ${where} AND "edge" = true
    ),
    shield_logs AS MATERIALIZED (
      SELECT "prid", "pop", "ottfb", "ttfb"
      FROM ${table}
      WHERE ${timeWhere} AND "edge" = false AND "prid" IS NOT NULL AND "prid" != ''
    ),
    pairs AS (
      SELECT
        e."pop" AS edge_pop,
        s."pop" AS shield_pop,
        COUNT(*) AS requests,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ${edgeMinusShieldOttfb}) / 1000.0 AS p50_ms,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ${edgeMinusShieldOttfb}) / 1000.0 AS p95_ms,
        PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY ${edgeMinusShieldOttfb}) / 1000.0 AS p99_ms
      FROM edge_logs e
      INNER JOIN shield_logs s ON s."prid" = e."rid"
      GROUP BY 1, 2
    ),
    ranked AS (
      SELECT
        *,
        COUNT(*) OVER () AS total_routes,
        ROW_NUMBER() OVER (ORDER BY requests DESC) AS rn_requests,
        ROW_NUMBER() OVER (ORDER BY p50_ms DESC NULLS LAST) AS rn_overhead
      FROM pairs
    )
    SELECT edge_pop, shield_pop, requests, p50_ms, p95_ms, p99_ms, total_routes
    FROM ranked
    WHERE rn_requests <= ${safeLimit} OR rn_overhead <= ${safeLimit}
    ORDER BY requests DESC
  `;
}

let customOriginExecutor: OriginSqlExecutor | null = null;

export function setOriginSqlExecutor(executor: OriginSqlExecutor | null): void {
  customOriginExecutor = executor;
}

function createDefaultOriginExecutor(context?: DuckDBReadContext): OriginSqlExecutor {
  const read = context ?? getDuckDBEngine().readContext();
  return {
    tableName: "requests",
    getCustomColumnTypes: () => read.getCustomColumnTypes(),
    async query(sql: string, signal?: AbortSignal): Promise<OriginSqlRow[]> {
      const engine = read as unknown as {
        querySql?: (sql: string, params: readonly unknown[], signal?: AbortSignal) => Promise<OriginSqlRow[]>;
        executeSql?: (sql: string, params: readonly unknown[], signal?: AbortSignal) => Promise<OriginSqlRow[]>;
        ensureBackend?: () => Promise<{
          query: (
            sql: string,
            signal?: AbortSignal,
          ) => Promise<{
            numRows: number;
            schema?: { fields?: Array<{ name: string }> };
            getChild: (name: string) => { toJSON: () => unknown[] } | null;
          }>;
        }>;
      };
      if (typeof engine.querySql === "function") {
        return engine.querySql(sql, [], signal);
      }
      if (typeof engine.executeSql === "function") {
        return engine.executeSql(sql, [], signal);
      }
      if (typeof engine.ensureBackend === "function") {
        const backend = await engine.ensureBackend();
        const table = await backend.query(sql, signal);
        const describeTable = await backend
          .query(`DESCRIBE (${sql})`, signal)
          .catch(() => null);
        const colNames =
          (describeTable?.getChild("column_name")?.toJSON() as string[]) ??
          table.schema?.fields?.map((f) => f.name) ??
          [];
        const colArrays = colNames.map((name) => [
          name,
          table.getChild(name)?.toJSON() ?? [],
        ] as const);
        const rows: OriginSqlRow[] = [];
        for (let i = 0; i < table.numRows; i++) {
          const obj: OriginSqlRow = {};
          for (const [col, arr] of colArrays) {
            obj[col] = arrowValueToJs(arr[i]);
          }
          rows.push(obj);
        }
        return rows;
      }
      return [];
    },
    async getColumns(tableName = "requests", signal?: AbortSignal): Promise<Set<string>> {
      const rows = await this.query(`DESCRIBE SELECT * FROM ${tableName}`, signal).catch(() => {
        signal?.throwIfAborted();
        read.assertCurrent();
        return [];
      });
      return new Set(rows.map((r) => String(r.column_name ?? "")).filter(Boolean));
    },
  };
}

const ORIGIN_LATENCY_COLUMNS = ["timestamp", "ts_ms", "_fla_source_fields_v1", "ottfb", "ttfb"] as const;

export const ORIGIN_SOURCES = ["ottfb", "ottlb", "cache", "elapsed", "ost", "obytes", "url", "edge", "pop", "oip"];

export function applyOriginCoverage(
  out: OriginAggregatesResponse,
  has: (field: string) => boolean,
  options: { timeseries_metric?: string; split_by_leg?: boolean },
) {
  const empty = emptyOriginAggregates();
  if (!has("ottfb")) out.summary = empty.summary;
  if (!has("ottlb")) out.summary.ottlb_p50_ms = out.summary.ottlb_p95_ms = null;
  if (!has("ottlb") || !has("elapsed")) out.summary.cdn_overhead_p50_ms = null;
  if (!has("obytes")) out.summary.obytes_p50 = null;
  if (!has("ost")) out.summary.origin_error_rate = null;
  if (!has("cache")) out.summary.total_misses = out.summary.total_passes = null;
  if (!has("ottfb") || (options.timeseries_metric === "ttlb" && !has("ottlb")) ||
      (options.split_by_leg && !has("edge"))) out.timeseries = empty.timeseries;
  if (!has("ottfb") || !has("url")) out.slow_urls = empty.slow_urls;
  if (!has("ost")) out.status_codes = empty.status_codes;
  if (!has("ottfb") || !has("edge")) out.path_breakdown = empty.path_breakdown;
  if (!has("ottfb") || !has("pop")) out.pop_latency = { ...empty.pop_latency, requires_group_c: out.pop_latency.requires_group_c };
  if (!has("ottfb") || !has("ost") || !has("oip")) out.ip_health = empty.ip_health;
  out.has_data = out.summary.has_data || out.timeseries.has_data || out.slow_urls.has_data ||
    out.status_codes.has_data || out.path_breakdown.has_data || out.pop_latency.has_data || out.ip_health.has_data;
  return out;
}

async function observeOriginSources(
  coverage: ReturnType<typeof rangeSources>,
  executor: OriginSqlExecutor,
  columns: ReadonlySet<string>,
  table: string,
  where: string,
  signal?: AbortSignal,
) {
  if (!columns.has("_fla_source_fields_v1")) {
    coverage.observe(null);
    return;
  }
  const rows = await executor.query(
    `SELECT DISTINCT "_fla_source_fields_v1" AS marker FROM ${table} WHERE ${where} LIMIT 257`, signal,
  );
  if (rows.length > 256) coverage.observe(null);
  else for (const row of rows) coverage.observe(row.marker);
}

/** Every request column each /api/origin scan reads, by route. */
export const ORIGIN_SCAN_COLUMNS = {
  aggregates: [...ORIGIN_LATENCY_COLUMNS, "cache", "ottlb", "elapsed", "ost", "obytes", "edge", "url", "pop", "oip"],
} as const;

function originSectionColumns(sections: readonly string[], body: Record<string, unknown>, ttlb: boolean): string[] {
  const latency = ["ottfb", "ttfb", "cache"];
  const columns: Record<string, string[]> = {
    summary: [...latency, "cache", "ottlb", "elapsed", "ost", "obytes"],
    timeseries: [...ttlb ? ["ottlb", "cache"] : latency, ...body.split_by_leg ? ["edge"] : []],
    slow_urls: [...latency, "url"],
    status_codes: ["ost"],
    path_breakdown: [...latency, "edge"],
    pop_latency: [...latency, "pop"],
    ip_health: [...latency, "oip", "ost"],
  };
  return sections.flatMap((section) => columns[section] ?? ORIGIN_SCAN_COLUMNS.aggregates);
}

export function originScanColumns(pathname: string, body: Record<string, unknown>): string[] | null {
  if (pathname !== "/api/origin/aggregates") return null;
  const sections = Array.isArray(body.sections) && body.sections.length > 0 ? body.sections.map(String) : null;
  const base = sections
    ? ["timestamp", "ts_ms", "_fla_source_fields_v1", ...originSectionColumns(sections, body, body.timeseries_metric === "ttlb")]
    : ORIGIN_SCAN_COLUMNS.aggregates;
  const filterCols = extractFilterFieldNames(body.filters, body.custom_filters);
  if (filterCols === null) return null;
  return [...new Set([...base, ...filterCols])];
}

type OriginFiltersPayload = Parameters<typeof filtersPayloadToPredicates>[0];

function buildWhereClause(
  body: {
    start_time?: string;
    end_time?: string;
    filters?: OriginFiltersPayload;
    custom_filters?: OriginFiltersPayload;
  },
  actualCols: ReadonlySet<string>,
  customTypes: ReadonlyMap<string, DuckDBColumnType>,
): { where: string; timeWhere: string } {
  const clauses: string[] = [];
  const startMs = body.start_time ? Date.parse(body.start_time) : NaN;
  const endMs = body.end_time ? Date.parse(body.end_time) : NaN;
  if (Number.isFinite(startMs)) {
    if (actualCols.has("ts_ms")) {
      clauses.push(`"ts_ms" >= ${Math.floor(startMs)}`);
    } else if (actualCols.has("timestamp")) {
      clauses.push(
        `"timestamp" >= CAST('${sqlEscape(new Date(startMs).toISOString())}' AS TIMESTAMPTZ)`,
      );
    }
  }
  if (Number.isFinite(endMs)) {
    if (actualCols.has("ts_ms")) {
      clauses.push(`"ts_ms" < ${Math.ceil(endMs)}`);
    } else if (actualCols.has("timestamp")) {
      clauses.push(
        `"timestamp" < CAST('${sqlEscape(new Date(endMs).toISOString())}' AS TIMESTAMPTZ)`,
      );
    }
  }
  const timeWhere = clauses.length > 0 ? clauses.join(" AND ") : "TRUE";
  const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
  const filterSql = filters.length > 0 ? compileFiltersToSql(filters, false, [], customTypes) : "TRUE";
  const where = `${timeWhere} AND (${filterSql})`;
  return { where, timeWhere };
}

export async function queryOriginSlowUrlsWithFallback(
  executor: OriginSqlExecutor,
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  minRequests = 50,
  limit = 20,
  signal?: AbortSignal,
): Promise<OriginSlowUrlsSection> {
  const primarySql = buildOriginSlowUrlsSql(
    table,
    where,
    actualCols,
    minRequests,
    limit,
  );
  if (!primarySql) return { has_data: false, rows: [] };
  const rows = await executor.query(primarySql, signal);
  return shapeOriginSlowUrlsRows(rows);
}

export async function queryOriginIpHealthWithFallback(
  executor: OriginSqlExecutor,
  table: string,
  where: string,
  actualCols: ReadonlySet<string>,
  limit = 30,
  minRequests = 10,
  signal?: AbortSignal,
): Promise<OriginIpHealthSection> {
  const primarySql = buildOriginIpHealthSql(
    table,
    where,
    actualCols,
    limit,
    minRequests,
  );
  if (!primarySql) return { has_data: false, rows: [] };
  const rows = await executor.query(primarySql, signal);
  return shapeOriginIpHealthRows(rows);
}

export async function queryOriginAggregates(
  body: {
    service_id?: string;
    start_time?: string;
    end_time?: string;
    filters?: OriginFiltersPayload;
    custom_filters?: OriginFiltersPayload;
    bucket_minutes?: number;
    split_by_leg?: boolean;
    timeseries_metric?: "ttfb" | "ttlb";
    timeseries_percentile?: "p50" | "p95" | "p99";
    slow_urls_limit?: number;
    slow_urls_min_requests?: number;
    min_requests?: number;
    ip_health_limit?: number;
    pop_latency_limit?: number;
    sections?: OriginSectionName[] | null;
  } = {},
  signal?: AbortSignal,
  executor: OriginSqlExecutor = customOriginExecutor ?? createDefaultOriginExecutor(),
): Promise<OriginAggregatesResponse> {
  const table = executor.tableName ?? "requests";
  const actualCols = executor.getColumns
    ? await executor.getColumns(table, signal)
    : new Set<string>();
  if (actualCols.size === 0 || !originLatencyUsExpr(actualCols, null)) {
    return emptyOriginAggregates();
  }

  const wanted = body.sections ? new Set(body.sections) : null;
  const want = (s: OriginSectionName) => !wanted || wanted.has(s);
  const { where } = buildWhereClause(body, actualCols, executor.getCustomColumnTypes?.() ?? new Map());
  const out = emptyOriginAggregates();
  if (wanted && wanted.size === 0) return out;
  const coverage = rangeSources(ORIGIN_SOURCES);
  await observeOriginSources(coverage, executor, actualCols, table, where, signal);

  const wantSummary = want("summary") && coverage.has("ottfb");
  const tsMetric = body.timeseries_metric ?? "ttfb";
  const tsSplit = body.split_by_leg ?? false;
  const tsLatExpr =
    tsMetric === "ttlb"
      ? actualCols.has("ottlb")
        ? '"ottlb"'
        : null
      : originLatencyUsExpr(actualCols, null);
  const wantTimeseries =
    want("timeseries")
    && coverage.has("ottfb")
    && (tsMetric !== "ttlb" || coverage.has("ottlb"))
    && (!tsSplit || coverage.has("edge"))
    && tsLatExpr !== null;
  const wantStatus = want("status_codes") && coverage.has("ost") && actualCols.has("ost");
  const latVal = originLatencyUsExpr(actualCols, null);
  const wantPath = want("path_breakdown") && coverage.has("ottfb") && coverage.has("edge") && actualCols.has("edge") && latVal !== null;
  const popActiveFieldsPromise = want("pop_latency")
    ? cloudActiveLogFieldIds(body.service_id, signal ?? new AbortController().signal)
    : null;
  const wantPop = want("pop_latency") && coverage.has("ottfb") && coverage.has("pop") && actualCols.has("pop") && latVal !== null;

  const coreCount = [wantSummary, wantTimeseries, wantStatus, wantPath, wantPop].filter(Boolean).length;
  if (coreCount >= 2 && latVal !== null) {
    const baseExprs: string[] = [`${latVal} AS __lat`];
    const hasCache = actualCols.has("cache");
    const hasCacheStatus = actualCols.has("cache_status");
    const hasOttlb = actualCols.has("ottlb");
    const hasElapsed = actualCols.has("elapsed");
    const hasOst = actualCols.has("ost");
    const hasObytes = actualCols.has("obytes");
    if (hasCache) baseExprs.push('"cache" AS __cache');
    else if (hasCacheStatus) baseExprs.push('"cache_status" AS __cache_status');
    if (hasOttlb) baseExprs.push('"ottlb" AS __ottlb');
    if (hasElapsed) baseExprs.push('"elapsed" AS __elapsed');
    if (hasOst) baseExprs.push('"ost" AS __ost');
    if (hasObytes) baseExprs.push('"obytes" AS __obytes');

    const bucketMinutes = Math.max(1, Math.trunc(body.bucket_minutes ?? 5));
    const tsPercentile = body.timeseries_percentile ?? "p95";
    const tsAggExpr =
      tsPercentile === "p50"
        ? "MEDIAN(__ts_lat) FILTER (WHERE __ts_lat IS NOT NULL)"
        : `QUANTILE_CONT(__ts_lat, ${tsPercentile === "p99" ? 0.99 : 0.95}) FILTER (WHERE __ts_lat IS NOT NULL)`;
    const tsEdge = Boolean(tsSplit && actualCols.has("edge"));
    if (wantTimeseries && tsLatExpr !== null) {
      baseExprs.push(
        `time_bucket(INTERVAL '${bucketMinutes} minutes', EPOCH_MS(CAST("ts_ms" AS BIGINT))) AS __ts_bucket`,
        `${tsLatExpr} AS __ts_lat`,
      );
    }
    if (wantStatus) {
      baseExprs.push(`CASE WHEN "ost" IS NULL THEN NULL WHEN "ost" BETWEEN 100 AND 599 THEN "ost" ELSE -1 END AS __ost_bucket`);
    }
    if (wantPath || (wantTimeseries && tsEdge)) {
      baseExprs.push('"edge" AS __edge');
    }
    if (wantPop) {
      baseExprs.push('"pop" AS __pop');
    }

    const consolidator = new QueryConsolidator({
      query: (sql, _params, sig) => executor.query(sql, sig),
    });
    if (wantSummary) {
      consolidator.add({
        key: "summary",
        dimensions: [],
        metrics: {
          requests: "COUNT(*) FILTER (WHERE __lat IS NOT NULL)",
          total_misses: hasCache
            ? `COUNT(*) FILTER (WHERE __lat IS NOT NULL AND ${cacheOutcomeInSql("__cache", ["miss"])})`
            : "0",
          total_passes: hasCache
            ? `COUNT(*) FILTER (WHERE __lat IS NOT NULL AND ${cacheOutcomeInSql("__cache", ["pass"])})`
            : "0",
          ottfb_p50_ms: "QUANTILE_CONT(__lat, [0.5, 0.75, 0.95, 0.99]) FILTER (WHERE __lat IS NOT NULL)[1] / 1000.0",
          ottfb_p75_ms: "QUANTILE_CONT(__lat, [0.5, 0.75, 0.95, 0.99]) FILTER (WHERE __lat IS NOT NULL)[2] / 1000.0",
          ottfb_p95_ms: "QUANTILE_CONT(__lat, [0.5, 0.75, 0.95, 0.99]) FILTER (WHERE __lat IS NOT NULL)[3] / 1000.0",
          ottfb_p99_ms: "QUANTILE_CONT(__lat, [0.5, 0.75, 0.95, 0.99]) FILTER (WHERE __lat IS NOT NULL)[4] / 1000.0",
          ottlb_p50_ms: hasOttlb
            ? "QUANTILE_CONT(__ottlb, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[1] / 1000.0"
            : "NULL",
          ottlb_p95_ms: hasOttlb
            ? "QUANTILE_CONT(__ottlb, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[2] / 1000.0"
            : "NULL",
          cdn_overhead_p50_ms: hasElapsed && hasOttlb
            ? "MEDIAN(__elapsed - __ottlb) FILTER (WHERE __lat IS NOT NULL) / 1000.0"
            : "NULL",
          origin_error_rate: hasOst
            ? "COUNT(*) FILTER (WHERE __lat IS NOT NULL AND __ost >= 500 AND __ost < 600) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE __lat IS NOT NULL AND __ost IS NOT NULL), 0)"
            : "NULL",
          obytes_p50: hasObytes ? "MEDIAN(__obytes) FILTER (WHERE __lat IS NOT NULL)" : "NULL",
        },
      });
    }
    if (wantTimeseries) {
      const tsCacheCol = hasCache ? "__cache" : hasCacheStatus ? "__cache_status" : null;
      consolidator.add({
        key: "timeseries",
        dimensions: tsEdge ? ["__ts_bucket", "__edge"] : ["__ts_bucket"],
        metrics: {
          ts_requests: "COUNT(*) FILTER (WHERE __ts_lat IS NOT NULL)",
          miss_count: tsCacheCol
            ? `COUNT(*) FILTER (WHERE __ts_lat IS NOT NULL AND ${cacheOutcomeInSql(tsCacheCol, ["miss"])})`
            : "0",
          value: `${tsAggExpr} / 1000.0`,
        },
        having: "ts_requests > 0",
        orderBy: "__ts_bucket ASC",
      });
    }
    if (wantStatus) {
      consolidator.add({
        key: "status_codes",
        dimensions: ["__ost_bucket"],
        metrics: {
          count: "COUNT(*) FILTER (WHERE __ost IS NOT NULL)",
        },
        having: "__ost_bucket IS NOT NULL",
        orderBy: "count DESC",
      });
    }
    if (wantPath) {
      consolidator.add({
        key: "path_breakdown",
        dimensions: ["__edge"],
        metrics: {
          requests: "COUNT(*) FILTER (WHERE __lat IS NOT NULL)",
          p50_ms: "QUANTILE_CONT(__lat, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[1] / 1000.0",
          p95_ms: "QUANTILE_CONT(__lat, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[2] / 1000.0",
        },
        having: "requests > 0",
      });
    }
    if (wantPop) {
      const safePopLimit = Math.max(1, Math.min(100, Math.trunc(body.pop_latency_limit ?? 30)));
      consolidator.add({
        key: "pop_latency",
        dimensions: ["__pop"],
        metrics: {
          requests: "COUNT(*) FILTER (WHERE __lat IS NOT NULL)",
          p50_ms: "QUANTILE_CONT(__lat, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[1] / 1000.0",
          p95_ms: "QUANTILE_CONT(__lat, [0.5, 0.95]) FILTER (WHERE __lat IS NOT NULL)[2] / 1000.0",
        },
        having: "requests > 0 AND __pop IS NOT NULL AND __pop != ''",
        orderBy: "p95_ms DESC",
        limit: safePopLimit,
      });
    }

    const fromWhere = `FROM (SELECT ${baseExprs.join(", ")} FROM ${table} WHERE ${where}) AS __origin_base`;
    const [grouped, activeFields] = await Promise.all([
      consolidator.execute(fromWhere, [], signal),
      popActiveFieldsPromise ?? Promise.resolve(null),
    ]);
    if (wantSummary) {
      out.summary = shapeOriginSummaryRow(grouped.summary?.[0] as OriginSqlRow | undefined);
    }
    if (wantTimeseries) {
      const tsRows = (grouped.timeseries ?? []).map((r) => ({
        ts: r.__ts_bucket,
        miss_count: r.miss_count,
        value: r.value,
        ...(tsEdge ? { edge: r.__edge } : {}),
      })) as OriginSqlRow[];
      out.timeseries = shapeOriginTimeseriesRows(tsRows, tsEdge);
    }
    if (wantStatus) {
      const stRows = (grouped.status_codes ?? []).map((r) => ({
        status: r.__ost_bucket,
        count: r.count,
      })) as OriginSqlRow[];
      out.status_codes = shapeOriginStatusCodesRows(stRows);
    }
    if (wantPath) {
      const pathRows = (grouped.path_breakdown ?? []).map((r) => ({
        edge: r.__edge,
        requests: r.requests,
        p50_ms: r.p50_ms,
        p95_ms: r.p95_ms,
      })) as OriginSqlRow[];
      out.path_breakdown = shapeOriginPathBreakdownRows(pathRows);
    }
    if (want("pop_latency")) {
      const requiresGroupC = activeFields ? !activeFields.has("edge") : false;
      if (wantPop) {
        const popRows = (grouped.pop_latency ?? []).map((r) => ({
          pop: r.__pop,
          requests: r.requests,
          p50_ms: r.p50_ms,
          p95_ms: r.p95_ms,
        })) as OriginSqlRow[];
        out.pop_latency = shapeOriginPopLatencyRows(popRows, { requiresGroupC });
      } else {
        out.pop_latency = {
          has_data: false,
          requires_group_c: requiresGroupC,
          median_p95_ms: 0,
          rows: [],
        };
      }
    }
  } else {
    if (wantSummary) {
      const sql = buildOriginSummarySql(table, where, actualCols);
      const rows = await executor.query(sql, signal);
      out.summary = shapeOriginSummaryRow(rows[0]);
    }

    if (wantTimeseries) {
      const sql = buildOriginTimeseriesSql(table, where, actualCols, {
        metric: tsMetric,
        percentile: body.timeseries_percentile ?? "p95",
        bucketMinutes: body.bucket_minutes ?? 5,
        splitByLeg: tsSplit,
      });
      if (sql) {
        const rows = await executor.query(sql, signal);
        out.timeseries = shapeOriginTimeseriesRows(rows, tsSplit);
      }
    }

    if (wantStatus) {
      const sql = buildOriginStatusCodesSql(table, where, actualCols);
      if (sql) {
        const rows = await executor.query(sql, signal);
        out.status_codes = shapeOriginStatusCodesRows(rows);
      }
    }

    if (wantPath) {
      const sql = buildOriginPathBreakdownSql(table, where, actualCols);
      if (sql) {
        const rows = await executor.query(sql, signal);
        out.path_breakdown = shapeOriginPathBreakdownRows(rows);
      }
    }

    if (want("pop_latency")) {
      const activeFields = await (popActiveFieldsPromise ?? cloudActiveLogFieldIds(
        body.service_id,
        signal ?? new AbortController().signal,
      ));
      const requiresGroupC = !activeFields.has("edge");
      const sql = wantPop
        ? buildOriginPopLatencySql(
          table,
          where,
          actualCols,
          body.pop_latency_limit ?? 30,
        )
        : null;
      if (sql) {
        const rows = await executor.query(sql, signal);
        out.pop_latency = shapeOriginPopLatencyRows(rows, {
          requiresGroupC,
        });
      } else {
        out.pop_latency = {
          has_data: false,
          requires_group_c: requiresGroupC,
          median_p95_ms: 0,
          rows: [],
        };
      }
    }
  }

  if (want("slow_urls") && coverage.has("ottfb") && coverage.has("url")) {
    out.slow_urls = await queryOriginSlowUrlsWithFallback(
      executor,
      table,
      where,
      actualCols,
      body.slow_urls_min_requests ?? body.min_requests ?? 50,
      body.slow_urls_limit ?? 20,
      signal,
    );
  }

  if (want("ip_health") && coverage.has("ottfb") && coverage.has("ost") && coverage.has("oip")) {
    out.ip_health = await queryOriginIpHealthWithFallback(
      executor,
      table,
      where,
      actualCols,
      body.ip_health_limit ?? 30,
      body.min_requests ?? 10,
      signal,
    );
  }

  return applyOriginCoverage(out, coverage.has, body);
}

function jsonResp(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function addSummaryToDigest(
  digest: TDigest,
  row: OriginSqlRow,
  prefix: string,
  countKey = `${prefix}_n`,
): void {
  const n = Number(row[countKey] ?? 0);
  if (!Number.isFinite(n) || n <= 0) return;
  const qs = row[`${prefix}_qs`] as unknown[] | undefined;
  digest.addQuantileSummary({
    count: n,
    min: row[`${prefix}_min`] != null ? Number(row[`${prefix}_min`]) : null,
    p10: qs?.[0] != null ? Number(qs[0]) : null,
    p25: qs?.[1] != null ? Number(qs[1]) : null,
    p50: qs?.[2] != null ? Number(qs[2]) : null,
    p75: qs?.[3] != null ? Number(qs[3]) : null,
    p90: qs?.[4] != null ? Number(qs[4]) : null,
    p95: qs?.[5] != null ? Number(qs[5]) : null,
    p99: qs?.[6] != null ? Number(qs[6]) : null,
    max: row[`${prefix}_max`] != null ? Number(row[`${prefix}_max`]) : null,
  });
}

export async function queryOriginAggregatesChunked(
  body: Parameters<typeof queryOriginAggregates>[0] = {},
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  signal?: AbortSignal,
): Promise<OriginAggregatesResponse> {
  const wanted = body.sections ? new Set(body.sections) : null;
  const want = (s: OriginSectionName) => !wanted || wanted.has(s);

  const coverage = rangeSources(ORIGIN_SOURCES);
  let anySummaryRows = 0;
  let totalMisses = 0;
  let totalPasses = 0;
  let ost5xx = 0;
  let ostTotal = 0;
  const ottfbDigest = new TDigest();
  const ottlbDigest = new TDigest();
  const overheadDigest = new TDigest();
  const obytesDigest = new TDigest();

  const tsMap = new Map<string, { ts: string; edge: boolean | null | undefined; missCount: number; digest: TDigest }>();
  // Keep one-off URLs as scalars until another chunk contributes a sample.
  const urlMap = new Map<string, number | { requests: number; digest: TDigest }>();
  const statusMap = new Map<number, number>();
  const pathMap = new Map<string, { edge: boolean | null; requests: number; digest: TDigest }>();
  const popMap = new Map<string, { requests: number; digest: TDigest }>();
  const ipMap = new Map<string, { requests: number; ost5xx: number; ostTotal: number; digest: TDigest }>();

  const metric = body.timeseries_metric ?? "ttfb";
  const percentile = body.timeseries_percentile ?? "p95";
  const bucketMinutes = Math.max(1, Math.trunc(body.bucket_minutes ?? 5));
  const minUrlReqs = Math.max(1, Math.trunc(body.slow_urls_min_requests ?? body.min_requests ?? 50));
  const slowUrlsLimit = Math.max(1, Math.min(100, Math.trunc(body.slow_urls_limit ?? 20)));
  const popLimit = Math.max(1, Math.min(100, Math.trunc(body.pop_latency_limit ?? 30)));
  const ipLimit = Math.max(1, Math.min(100, Math.trunc(body.ip_health_limit ?? 30)));
  const ipMinReqs = Math.max(1, Math.trunc(body.min_requests ?? 10));
  let requiresGroupC = false;
  if (want("pop_latency")) {
    const activeFields = await cloudActiveLogFieldIds(
      body.service_id,
      signal ?? new AbortController().signal,
    );
    requiresGroupC = !activeFields.has("edge");
  }

  await streamChunks(async (read) => {
    const executor = createDefaultOriginExecutor(read);
    const table = executor.tableName ?? "requests";
    const actualCols = await executor.getColumns!(table, signal);
    const { where } = buildWhereClause(body, actualCols, executor.getCustomColumnTypes?.() ?? new Map());
    await observeOriginSources(coverage, executor, actualCols, table, where, signal);
    if (actualCols.size === 0 || !originLatencyUsExpr(actualCols, null)) return;
    const latVal = originLatencyUsExpr(actualCols) ?? "NULL";

    if (want("summary")) {
      const hasCache = actualCols.has("cache");
      const hasOttlb = actualCols.has("ottlb");
      const hasElapsed = actualCols.has("elapsed");
      const hasOst = actualCols.has("ost");
      const hasObytes = actualCols.has("obytes");
      const rows = await executor.query(`
        SELECT
          COUNT(*) AS n,
          ${hasCache ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql('"cache"', ["miss"])})` : "0"} AS total_misses,
          ${hasCache ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql('"cache"', ["pass"])})` : "0"} AS total_passes,
          ${hasOst ? `COUNT(*) FILTER (WHERE "ost" >= 500 AND "ost" < 600)` : "0"} AS ost_5xx,
          ${hasOst ? `COUNT(*) FILTER (WHERE "ost" IS NOT NULL)` : "0"} AS ost_total,
          COUNT(${latVal}) AS ottfb_n, MIN(${latVal}) / 1000.0 AS ottfb_min,
          QUANTILE_CONT((${latVal}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ottfb_qs,
          MAX(${latVal}) / 1000.0 AS ottfb_max,
          ${hasOttlb ? `COUNT("ottlb") AS ottlb_n, MIN("ottlb") / 1000.0 AS ottlb_min, QUANTILE_CONT("ottlb" / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ottlb_qs, MAX("ottlb") / 1000.0 AS ottlb_max` : "0 AS ottlb_n"},
          ${hasElapsed && hasOttlb ? `COUNT("elapsed" - "ottlb") AS ovh_n, MIN("elapsed" - "ottlb") / 1000.0 AS ovh_min, QUANTILE_CONT(("elapsed" - "ottlb") / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ovh_qs, MAX("elapsed" - "ottlb") / 1000.0 AS ovh_max` : "0 AS ovh_n"},
          ${hasObytes ? `COUNT("obytes") AS ob_n, MIN("obytes") AS ob_min, QUANTILE_CONT("obytes", [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ob_qs, MAX("obytes") AS ob_max` : "0 AS ob_n"}
        FROM ${table}
        WHERE ${where} AND (${latVal} IS NOT NULL)
      `, signal);
      const r = rows[0];
      if (r && Number(r.n ?? 0) > 0) {
        anySummaryRows += Number(r.n);
        totalMisses += intOrZero(r.total_misses);
        totalPasses += intOrZero(r.total_passes);
        ost5xx += intOrZero(r.ost_5xx);
        ostTotal += intOrZero(r.ost_total);
        addSummaryToDigest(ottfbDigest, r, "ottfb");
        addSummaryToDigest(ottlbDigest, r, "ottlb");
        addSummaryToDigest(overheadDigest, r, "ovh");
        addSummaryToDigest(obytesDigest, r, "ob");
      }
    }

    if (want("timeseries")) {
      const splitByLeg = Boolean(body.split_by_leg && actualCols.has("edge"));
      const tsLatExpr = metric === "ttlb" ? (actualCols.has("ottlb") ? '"ottlb"' : null) : originLatencyUsExpr(actualCols, null);
      if (tsLatExpr) {
        const tsExpr = 'EPOCH_MS(CAST("ts_ms" AS BIGINT))';
        const edgeCol = splitByLeg ? `, "edge"` : "";
        const cacheCol = actualCols.has("cache") ? '"cache"' : actualCols.has("cache_status") ? '"cache_status"' : null;
        const missExpr = cacheCol ? `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql(cacheCol, ["miss"])})` : "0";
        const rows = await executor.query(`
          SELECT
            time_bucket(INTERVAL '${bucketMinutes} minutes', ${tsExpr}) AS ts,
            ${missExpr} AS miss_count,
            COUNT(${tsLatExpr}) AS lat_n,
            MIN(${tsLatExpr}) / 1000.0 AS lat_min,
            QUANTILE_CONT((${tsLatExpr}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS lat_qs,
            MAX(${tsLatExpr}) / 1000.0 AS lat_max
            ${edgeCol}
          FROM ${table}
          WHERE ${where} AND (${tsLatExpr} IS NOT NULL)
          GROUP BY ts ${edgeCol}
        `, signal);
        for (const r of rows) {
          const rawTs = r.ts;
          const iso = rawTs instanceof Date ? rawTs.toISOString() : typeof rawTs === "number" ? new Date(rawTs).toISOString() : String(rawTs ?? "");
          const edgeVal = splitByLeg || r.edge !== undefined ? (r.edge == null ? null : Boolean(r.edge)) : undefined;
          const k = `${iso}\0${String(edgeVal)}`;
          let entry = tsMap.get(k);
          if (!entry) {
            entry = { ts: iso, edge: edgeVal, missCount: 0, digest: new TDigest() };
            tsMap.set(k, entry);
          }
          entry.missCount += intOrZero(r.miss_count);
          addSummaryToDigest(entry.digest, r, "lat");
        }
      }
    }

    if (want("slow_urls") && actualCols.has("url")) {
      await read.forEachRow(`
        SELECT "url", COUNT(*) AS n,
          MIN(${latVal}) / 1000.0 AS lat_min,
          QUANTILE_CONT((${latVal}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS lat_qs,
          MAX(${latVal}) / 1000.0 AS lat_max
        FROM ${table}
        WHERE ${where} AND (${latVal} IS NOT NULL) AND "url" IS NOT NULL AND "url" != ''
        GROUP BY "url"
      `, r => {
        const u = String(r.url ?? "");
        const prev = urlMap.get(u);
        if (prev === undefined && minUrlReqs > 1 && Number(r.n) === 1) {
          urlMap.set(u, Number(r.lat_min));
          return;
        }
        const entry = typeof prev === "object" ? prev : { requests: 0, digest: new TDigest() };
        if (typeof prev === "number") {
          entry.digest.add(prev);
          entry.requests++;
        }
        entry.requests += intOrZero(r.n);
        addSummaryToDigest(entry.digest, r, "lat", "n");
        urlMap.set(u, entry);
      }, signal);
    }

    if (want("status_codes") && actualCols.has("ost")) {
      const rows = await executor.query(`
        SELECT CASE WHEN "ost" BETWEEN 100 AND 599 THEN "ost" ELSE -1 END AS status, COUNT(*) AS count
        FROM ${table} WHERE ${where} AND "ost" IS NOT NULL GROUP BY 1
      `, signal);
      for (const r of rows) {
        const s = intOrZero(r.status);
        statusMap.set(s, (statusMap.get(s) ?? 0) + intOrZero(r.count));
      }
    }

    if (want("path_breakdown") && actualCols.has("edge")) {
      const rows = await executor.query(`
        SELECT "edge", COUNT(*) AS n,
          MIN(${latVal}) / 1000.0 AS lat_min,
          QUANTILE_CONT((${latVal}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS lat_qs,
          MAX(${latVal}) / 1000.0 AS lat_max
        FROM ${table} WHERE ${where} AND (${latVal} IS NOT NULL) GROUP BY "edge"
      `, signal);
      for (const r of rows) {
        const eVal = r.edge == null ? null : Boolean(r.edge);
        const k = String(eVal);
        let entry = pathMap.get(k);
        if (!entry) {
          entry = { edge: eVal, requests: 0, digest: new TDigest() };
          pathMap.set(k, entry);
        }
        entry.requests += intOrZero(r.n);
        addSummaryToDigest(entry.digest, r, "lat", "n");
      }
    }

    if (want("pop_latency") && actualCols.has("pop")) {
      const rows = await executor.query(`
        SELECT "pop", COUNT(*) AS n,
          MIN(${latVal}) / 1000.0 AS lat_min,
          QUANTILE_CONT((${latVal}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS lat_qs,
          MAX(${latVal}) / 1000.0 AS lat_max
        FROM ${table} WHERE ${where} AND (${latVal} IS NOT NULL) AND "pop" IS NOT NULL AND "pop" != '' GROUP BY "pop"
      `, signal);
      for (const r of rows) {
        const p = String(r.pop ?? "");
        let entry = popMap.get(p);
        if (!entry) {
          entry = { requests: 0, digest: new TDigest() };
          popMap.set(p, entry);
        }
        entry.requests += intOrZero(r.n);
        addSummaryToDigest(entry.digest, r, "lat", "n");
      }
    }

    if (want("ip_health") && actualCols.has("oip") && actualCols.has("ost")) {
      await read.forEachRow(`
        SELECT "oip", COUNT(*) AS n,
          COUNT(*) FILTER (WHERE "ost" >= 500 AND "ost" < 600) AS ost_5xx,
          COUNT(${latVal}) AS lat_n,
          MIN(${latVal}) / 1000.0 AS lat_min,
          QUANTILE_CONT((${latVal}) / 1000.0, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS lat_qs,
          MAX(${latVal}) / 1000.0 AS lat_max
        FROM ${table}
        WHERE ${where} AND "oip" IS NOT NULL AND "oip" != '' AND "oip" != '-' AND "ost" IS NOT NULL
        GROUP BY "oip"
      `, r => {
        const ip = String(r.oip ?? "");
        let entry = ipMap.get(ip);
        if (!entry) {
          entry = { requests: 0, ost5xx: 0, ostTotal: 0, digest: new TDigest() };
          ipMap.set(ip, entry);
        }
        entry.requests += intOrZero(r.n);
        entry.ost5xx += intOrZero(r.ost_5xx);
        entry.ostTotal += intOrZero(r.n);
        addSummaryToDigest(entry.digest, r, "lat");
      }, signal);
    }
  });

  const out = emptyOriginAggregates();
  if (want("summary") && anySummaryRows > 0 && ottfbDigest.count() > 0) {
    out.summary = {
      has_data: true,
      total_misses: totalMisses,
      total_passes: totalPasses,
      ottfb_p50_ms: optFloat(ottfbDigest.quantile(0.5), 2),
      ottfb_p75_ms: optFloat(ottfbDigest.quantile(0.75), 2),
      ottfb_p95_ms: optFloat(ottfbDigest.quantile(0.95), 2),
      ottfb_p99_ms: optFloat(ottfbDigest.quantile(0.99), 2),
      ottlb_p50_ms: optFloat(ottlbDigest.quantile(0.5), 2),
      ottlb_p95_ms: optFloat(ottlbDigest.quantile(0.95), 2),
      cdn_overhead_p50_ms: optFloat(overheadDigest.quantile(0.5), 2),
      origin_error_rate: ostTotal > 0 ? optFloat(ost5xx / ostTotal, 4) : null,
      obytes_p50: optFloat(obytesDigest.quantile(0.5), 1),
    };
  }
  if (want("timeseries") && tsMap.size > 0) {
    const pctVal = percentile === "p50" ? 0.5 : percentile === "p99" ? 0.99 : 0.95;
    const series = [...tsMap.values()]
      .sort((a, b) => a.ts.localeCompare(b.ts))
      .map((entry) => {
        const pt: OriginTimeseriesPoint = {
          time: entry.ts,
          miss_count: entry.missCount,
          value: optFloat(entry.digest.quantile(pctVal), 2),
        };
        if (entry.edge !== undefined) pt.edge = entry.edge;
        return pt;
      });
    out.timeseries = { has_data: series.length > 0, series };
  }
  if (want("slow_urls")) {
    const rows: OriginSlowUrlsSection["rows"] = [];
    for (const [url, entry] of urlMap) {
      if (typeof entry === "number" || entry.requests < minUrlReqs) continue;
      const { requests, digest } = entry;
      rows.push({
        url,
        requests,
        p50_ms: optFloat(digest.quantile(0.5), 2),
        p95_ms: optFloat(digest.quantile(0.95), 2),
        p99_ms: optFloat(digest.quantile(0.99), 2),
      });
    }
    rows.sort((a, b) => (b.p50_ms ?? -Infinity) - (a.p50_ms ?? -Infinity) || b.requests - a.requests || (a.url < b.url ? -1 : a.url > b.url ? 1 : 0));
    rows.splice(slowUrlsLimit);
    out.slow_urls = { has_data: rows.length > 0, rows };
  }
  if (want("status_codes") && statusMap.size > 0) {
    const total = [...statusMap.values()].reduce((a, b) => a + b, 0);
    const rows = [...statusMap.entries()]
      .sort((a, b) => b[1] - a[1])
      .map(([status, count]) => ({ status, count, pct: total > 0 ? optFloat((count * 100) / total, 2) : 0 }));
    out.status_codes = { has_data: rows.length > 0, rows };
  }
  if (want("path_breakdown") && pathMap.size > 0) {
    const rows = [...pathMap.values()].map((entry) => ({
      edge: entry.edge,
      requests: entry.requests,
      p50_ms: optFloat(entry.digest.quantile(0.5), 2),
      p95_ms: optFloat(entry.digest.quantile(0.95), 2),
    }));
    out.path_breakdown = {
      has_data: rows.length > 0,
      shielding_detected: rows.some((r) => r.edge === false),
      rows,
    };
  }
  if (want("pop_latency")) {
    if (popMap.size === 0) {
      out.pop_latency = { has_data: false, requires_group_c: requiresGroupC, median_p95_ms: 0, rows: [] };
    } else {
      const rows = [...popMap.entries()]
        .map(([pop, entry]) => ({
          pop,
          requests: entry.requests,
          p50_ms: optFloat(entry.digest.quantile(0.5), 2),
          p95_ms: optFloat(entry.digest.quantile(0.95), 2),
        }))
        .sort((a, b) => (b.p95_ms ?? -Infinity) - (a.p95_ms ?? -Infinity))
        .slice(0, popLimit);
      out.pop_latency = shapeOriginPopLatencyRows(rows, { requiresGroupC });
    }
  }
  if (want("ip_health")) {
    const rows = [...ipMap.entries()]
      .filter(([, entry]) => entry.requests >= ipMinReqs)
      .map(([oip, entry]) => ({
        oip,
        requests: entry.requests,
        p50_ms: optFloat(entry.digest.quantile(0.5), 2),
        p95_ms: optFloat(entry.digest.quantile(0.95), 2),
        error_pct: entry.ostTotal > 0 ? optFloat((entry.ost5xx * 100) / entry.ostTotal, 1) : 0,
      }))
      .sort((a, b) => (b.p95_ms ?? -Infinity) - (a.p95_ms ?? -Infinity) || (b.error_pct ?? 0) - (a.error_pct ?? 0))
      .slice(0, ipLimit);
    out.ip_health = { has_data: rows.length > 0, rows };
  }
  return applyOriginCoverage(out, coverage.has, body);
}

export async function handleOriginRequestChunked(
  request: Request,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  pathArg?: string,
  urlArg?: URL,
): Promise<Response | null> {
  const url = urlArg ?? new URL(request.url, "http://localhost");
  const pathname = pathArg ?? url.pathname;
  const method = (request.method || "GET").toUpperCase();
  if (!pathname.startsWith("/api/origin/") || (method !== "POST" && method !== "GET")) return null;
  const body =
    method === "POST"
      ? ((await request.clone().json().catch(() => ({}))) as Record<string, unknown>)
      : {};
  if (pathname === "/api/origin/aggregates") {
    return jsonResp(await queryOriginAggregatesChunked(body, streamChunks, request.signal));
  }
  return null;
}

export async function handleOriginRequest(
  request: Request,
  pathArg?: string,
  urlArg?: URL,
  context?: DuckDBReadContext,
): Promise<Response | null> {
  const url = urlArg ?? new URL(request.url, "http://localhost");
  const pathname = pathArg ?? url.pathname;
  const method = (request.method || "GET").toUpperCase();

  if (pathname !== "/api/origin/aggregates") {
    return null;
  }
  if (method !== "POST" && method !== "GET") {
    return null;
  }

  const executor = customOriginExecutor ?? createDefaultOriginExecutor(context);
  const body =
    method === "POST"
      ? ((await request.clone().json().catch(() => ({}))) as Record<string, unknown>)
      : {};

  const res = await queryOriginAggregates(body, request.signal, executor);
  return jsonResp(res);
}
