import { asciiUpper, asciiUpperSql, cacheOutcome, cacheOutcomeInSql, cacheRatio } from "./cache-state";
import {
  duckSqlString,
  FIELD_DUCKDB_TYPES,
  getDuckDBEngine,
  type DuckDBAnalyticalEngine,
  type DuckDBReadContext,
} from "./dashboard/duckdb";
import type { FiltersPayload } from "@/types/api";
import type { AssetsSection } from "./rollup-sections";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { GENERATED_WIDGET_PREREQS } from "../generated/catalogMeta.generated";
import { rangeSources } from "./source-coverage";
import { roundTo } from "./engine-utils";
import { analyticsFiltersToSql, extractFilterFieldNames, rangeServiceSql } from "./query-params";

export const LARGE_UNCOMPRESSED_THRESHOLD_BYTES = 10240;
export const LOW_TTL_THRESHOLD_SECONDS = 3600;
export const ASSET_SOURCES = GENERATED_WIDGET_PREREQS.assets_shield_panels.required_fields ?? [];
export const ASSET_KEY_VERSION = 2;

export function missingAssetFields(
  active: ReadonlySet<string> | null,
  captured: (field: string) => boolean,
) {
  return ASSET_SOURCES.filter(field => !captured(field) ||
    (active && !active.has(field) && !(field === "resp_header_content_encoding" && active.has("content_encoding"))));
}

export interface AssetFilterClause {
  column: string;
  operator: string;
  value: string;
}

export interface AssetsQueryParams {
  start_time?: string | number;
  end_time?: string | number;
  service_id?: string;
  filters?: readonly AssetFilterClause[] | FiltersPayload;
  custom_filters?: FiltersPayload;
  engine?: Pick<DuckDBAnalyticalEngine, "executeSql" | "getPresentColumns"> & Partial<Pick<DuckDBReadContext, "getCustomColumnTypes">>;
  customColumnTypes?: ReturnType<DuckDBReadContext["getCustomColumnTypes"]>;
  /** Cloud only: answer just these sections (all when absent or empty). */
  sections?: readonly AssetsSection[] | null;
  signal?: AbortSignal;
}

export interface DimRowInput {
  asset_type?: string | null;
  cache_status?: string | null;
  content_encoding?: string | null;
  requests?: number;
  total_bytes?: number;
  bytes?: number;
  sum_ttfb?: number;
  sum_origin_ms?: number;
  origin_Count?: number;
  origin_count?: number;
  /** High-Scale's flags: the encoding is exactly gzip/br/deflate/zstd; the URL is compressible text. */
  is_compressed?: number | boolean;
  is_compressible?: number | boolean;
}

export function emptyAssetsAggregates(missingFields: string[] = []) {
  return {
    missing_fields: missingFields,
    summary: {
      total_requests: 0,
      total_bytes: 0,
      overall_hit_ratio: 0,
      overall_hit_ratio_pct: 0,
      avg_ttfb_ms: 0,
      avg_origin_ms: 0,
    },
    asset_type_breakdown: [] as Record<string, unknown>[],
    cache_performance: [] as Record<string, unknown>[],
    compression_performance: [] as Record<string, unknown>[],
    large_uncompressed_assets: [] as Record<string, unknown>[],
    low_ttl_assets: [] as Record<string, unknown>[],
  };
}

const SECTION_KEYS: Record<AssetsSection, readonly string[]> = {
  summary: ["missing_fields", "summary", "asset_type_breakdown", "cache_performance", "compression_performance"],
  large_uncompressed_assets: ["large_uncompressed_assets"],
  low_ttl_assets: ["low_ttl_assets"],
};

/** The response keys of the requested sections, every key when none are named; typed whole, as a caller naming sections reads only those. */
export function selectAssetsSections<T extends ReturnType<typeof emptyAssetsAggregates>>(out: T, sections?: readonly AssetsSection[] | null): T {
  if (out.missing_fields.includes("ttl")) out.low_ttl_assets = [];
  if (out.missing_fields.includes("resp_header_content_encoding")) {
    out.large_uncompressed_assets = [];
    out.compression_performance = [];
    for (const row of out.asset_type_breakdown) row.compression_rate = null;
  }
  if (!sections?.length) return out;
  const keys = new Set(sections.flatMap((section) => SECTION_KEYS[section] ?? []));
  if (out.missing_fields.length) keys.add("missing_fields");
  return Object.fromEntries(Object.entries(out).filter(([key]) => keys.has(key))) as T;
}

/**
 * Computes summary metrics and breakdowns (asset_type_breakdown,
 * cache_performance, compression_performance) from dimension rows.
 * Supports both object rows and 7-element tuples.
 */
export function computeSummaryFromDims(
  dimRows: readonly (DimRowInput | readonly unknown[])[],
) {
  if (!dimRows || dimRows.length === 0) {
    return {
      total_requests: 0,
      total_bytes: 0,
      overall_hit_ratio: 0,
      overall_hit_ratio_pct: 0,
      avg_ttfb_ms: 0,
      avg_origin_ms: 0,
      asset_type_breakdown: [] as Record<string, unknown>[],
      cache_performance: [] as Record<string, unknown>[],
      compression_performance: [] as Record<string, unknown>[],
    };
  }

  let totalRequests = 0;
  let totalBytes = 0;
  let hitRequests = 0;
  let missRequests = 0;
  let totalTtfbWeighted = 0;
  let totalOriginWeighted = 0;
  let totalOriginCount = 0;

  const byAsset = new Map<
    string,
    {
      requests: number; bytes: number; hits: number; misses: number;
      compressed: number; compressible: number; ttfbSum: number;
    }
  >();
  const byCache = new Map<
    string,
    { asset_type: string; cache_status: string; requests: number; bytes: number; ttfbSum: number }
  >();
  const byCompression = new Map<
    string,
    { asset_type: string; content_encoding: string; requests: number; bytes: number; ttfbSum: number }
  >();

  for (const raw of dimRows) {
    let assetType: string;
    let cacheStatus: string;
    let encoding: string;
    let reqs: number;
    let bytesVal: number;
    let sumTtfb: number;
    let sumOriginMs: number;
    let origCount: number;
    let compressed = false;
    let compressible = false;

    if (Array.isArray(raw)) {
      assetType = String(raw[0] ?? "API/Dynamic");
      cacheStatus = asciiUpper(String(raw[1] ?? "UNKNOWN"));
      reqs = Number(raw[2] ?? 0);
      bytesVal = Number(raw[3] ?? 0);
      sumTtfb = Number(raw[4] ?? 0);
      sumOriginMs = Number(raw[5] ?? 0);
      origCount = Number(raw[6] ?? 0);
      encoding = String(raw[7] ?? "uncompressed");
      compressed = Boolean(Number(raw[8] ?? 0));
      compressible = Boolean(Number(raw[9] ?? 0));
    } else {
      const obj = raw as DimRowInput;
      assetType = String(obj.asset_type ?? "API/Dynamic");
      cacheStatus = asciiUpper(String(obj.cache_status ?? "UNKNOWN"));
      encoding = String(obj.content_encoding ?? "uncompressed");
      compressed = Boolean(Number(obj.is_compressed ?? 0));
      compressible = Boolean(Number(obj.is_compressible ?? 0));
      reqs = Number(obj.requests ?? 0);
      bytesVal = Number(obj.total_bytes ?? obj.bytes ?? 0);
      sumTtfb = Number(obj.sum_ttfb ?? 0);
      sumOriginMs = Number(obj.sum_origin_ms ?? 0);
      origCount = Number(obj.origin_Count ?? obj.origin_count ?? 0);
    }

    totalRequests += reqs;
    totalBytes += bytesVal;
    const outcome = cacheOutcome(cacheStatus);
    const isHit = outcome === "hit";
    const isMiss = outcome === "miss";
    if (isHit) hitRequests += reqs;
    if (isMiss) missRequests += reqs;
    totalTtfbWeighted += sumTtfb;
    totalOriginWeighted += sumOriginMs;
    totalOriginCount += origCount;

    const aBucket = byAsset.get(assetType) ?? {
      requests: 0,
      bytes: 0,
      hits: 0,
      misses: 0,
      compressed: 0,
      compressible: 0,
      ttfbSum: 0,
    };
    aBucket.requests += reqs;
    aBucket.bytes += bytesVal;
    if (isHit) aBucket.hits += reqs;
    if (isMiss) aBucket.misses += reqs;
    if (compressible) {
      aBucket.compressible += reqs;
      if (compressed) aBucket.compressed += reqs;
    }
    aBucket.ttfbSum += sumTtfb;
    byAsset.set(assetType, aBucket);

    const cacheKey = JSON.stringify([assetType, cacheStatus]);
    const cBucket = byCache.get(cacheKey) ?? {
      asset_type: assetType,
      cache_status: cacheStatus,
      requests: 0,
      bytes: 0,
      ttfbSum: 0,
    };
    cBucket.requests += reqs;
    cBucket.bytes += bytesVal;
    cBucket.ttfbSum += sumTtfb;
    byCache.set(cacheKey, cBucket);

    const encodingKey = JSON.stringify([assetType, encoding]);
    const encBucket = byCompression.get(encodingKey) ?? {
      asset_type: assetType,
      content_encoding: encoding,
      requests: 0,
      bytes: 0,
      ttfbSum: 0,
    };
    encBucket.requests += reqs;
    encBucket.bytes += bytesVal;
    encBucket.ttfbSum += sumTtfb;
    byCompression.set(encodingKey, encBucket);
  }

  const hitRatioPct = roundTo(cacheRatio({ hit: hitRequests, miss: missRequests }, "hit_ratio", 100) ?? 0, 2);
  const avgTtfbMs =
    totalRequests > 0 ? roundTo(totalTtfbWeighted / totalRequests, 2) : 0;
  const avgOriginMs =
    totalOriginCount > 0 ? roundTo(totalOriginWeighted / totalOriginCount, 2) : 0;

  const asset_type_breakdown = [...byAsset.entries()]
    .sort((a, b) => b[1].requests - a[1].requests)
    .map(([asset_type, b]) => ({
      asset_type,
      requests: b.requests,
      total_bytes: b.bytes,
      egress_bytes: b.bytes,
      cache_hit_ratio: cacheRatio({ hit: b.hits, miss: b.misses }) ?? 0,
      compression_rate: b.compressible > 0 ? b.compressed / b.compressible : 0,
      bytes: b.bytes,
      pct_requests:
        totalRequests > 0 ? roundTo((b.requests * 100) / totalRequests, 2) : 0,
      hit_ratio_pct: roundTo(cacheRatio({ hit: b.hits, miss: b.misses }, "hit_ratio", 100) ?? 0, 2),
      avg_ttfb_ms:
        b.requests > 0 ? roundTo(b.ttfbSum / b.requests, 2) : 0,
    }));

  const cache_performance = [...byCache.entries()]
    .sort((a, b) => b[1].requests - a[1].requests)
    .map(([, b]) => ({
      asset_type: b.asset_type,
      cache_status: b.cache_status,
      requests: b.requests,
      total_bytes: b.bytes,
      bytes: b.bytes,
      pct_requests:
        totalRequests > 0 ? roundTo((b.requests * 100) / totalRequests, 2) : 0,
      avg_ttfb_ms:
        b.requests > 0 ? roundTo(b.ttfbSum / b.requests, 2) : 0,
    }));

  const compression_performance = [...byCompression.entries()]
    .sort((a, b) => b[1].requests - a[1].requests)
    .map(([, b]) => ({
      asset_type: b.asset_type,
      content_encoding: b.content_encoding,
      requests: b.requests,
      total_bytes: b.bytes,
      bytes: b.bytes,
      pct_requests:
        totalRequests > 0 ? roundTo((b.requests * 100) / totalRequests, 2) : 0,
      avg_size_bytes:
        b.requests > 0 ? roundTo(b.bytes / b.requests, 1) : 0,
    }));

  return {
    total_requests: totalRequests,
    total_bytes: totalBytes,
    overall_hit_ratio: hitRatioPct,
    overall_hit_ratio_pct: hitRatioPct,
    avg_ttfb_ms: avgTtfbMs,
    avg_origin_ms: avgOriginMs,
    asset_type_breakdown,
    cache_performance,
    compression_performance,
  };
}

const ASSET_FILTER_IDENT_RE = /^[a-zA-Z_][a-zA-Z0-9_]{0,63}$/;
const LEGACY_ASSET_FILTER_COLS = new Set([
  "asset_type",
  "cache_status",
  "content_encoding",
  "path",
  "fastly_pop",
  "geo_country",
]);

export function isAllowedAssetFilterCol(
  column: string,
  customColumns?: ReadonlyMap<string, string> | ReadonlySet<string>,
): boolean {
  if (!ASSET_FILTER_IDENT_RE.test(column)) return false;
  return (
    LEGACY_ASSET_FILTER_COLS.has(column) ||
    Object.hasOwn(FIELD_DUCKDB_TYPES, column) ||
    Boolean(customColumns?.has(column))
  );
}

function buildAssetsWhere(params: AssetsQueryParams): string {
  const clauses: string[] = [rangeServiceSql(params)];
  if ((params.filters && !Array.isArray(params.filters)) || params.custom_filters) {
    clauses.push(
      analyticsFiltersToSql(
        (Array.isArray(params.filters) ? undefined : params.filters) as FiltersPayload | undefined,
        params.customColumnTypes,
        params.custom_filters,
      ),
    );
  }
  for (const f of Array.isArray(params.filters) ? params.filters : []) {
    if (!isAllowedAssetFilterCol(f.column, params.customColumnTypes)) continue;
    const rawVal = String(f.value ?? "");
    const colExpr =
      f.column === "cache_status"
        ? asciiUpperSql("COALESCE(cache_status, cache, 'OTHER')")
        : f.column === "asset_type"
          ? "derived_asset_type"
          : f.column;
    const op = String(f.operator ?? "=").toUpperCase();
    if (op === "=" || op === "EQ") {
      clauses.push(`${colExpr} = ${duckSqlString(rawVal)}`);
    } else if (op === "!=" || op === "NEQ") {
      clauses.push(`${colExpr} != ${duckSqlString(rawVal)}`);
    } else if (op === "CONTAINS" || op === "LIKE") {
      clauses.push(`${colExpr} ILIKE ${duckSqlString(`%${rawVal}%`)}`);
    }
  }
  return clauses.join(" AND ");
}

const LIKE_ANY = (column: string, exts: readonly string[]) =>
  exts.map((ext) => `${column} LIKE '%${ext}'`).join(" OR ");

/** High-Scale's `_ASSET_TYPE_CASE`: the asset type from the URL's extension. */
const ASSET_TYPE_SQL = `CASE
          WHEN ${LIKE_ANY("path_lower", [".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico"])} THEN 'Images'
          WHEN ${LIKE_ANY("path_lower", [".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".txt", ".csv", ".zip", ".tar", ".gz", ".tgz", ".rar", ".7z"])} THEN 'Documents'
          WHEN ${LIKE_ANY("path_lower", [".js", ".mjs", ".css"])} THEN 'JavaScript/CSS'
          WHEN ${LIKE_ANY("path_lower", [".woff", ".woff2", ".ttf", ".otf", ".eot"])} THEN 'Fonts'
          WHEN ${LIKE_ANY("path_lower", [".m3u8", ".ts", ".mp4", ".m4s", ".webm"])} THEN 'Video'
          ELSE 'API/Dynamic'
        END`;

/**
 * Assets & Shield over raw rows by High-Scale's rules (`backend/high_scale/ingest_controller/service.py`):
 * URL-extension asset types, an empty cache labelled UNKNOWN, `content_encoding_norm`, and compression
 * judged over compressible URLs only. The summary writer (`compute/cloud/src/ingest/summary.rs`) keys
 * its `assets` rows the same way.
 */
const DERIVED_ASSET_CTE = `
  WITH asset_base AS (
    SELECT
      *,
      LOWER(COALESCE(url, path, '')) AS url_lower,
      split_part(split_part(LOWER(COALESCE(url, path, '')), '?', 1), '#', 1) AS path_lower,
      COALESCE(NULLIF(content_encoding, ''), NULLIF(resp_header_content_encoding, ''), '') AS raw_encoding
    FROM requests
  ),
  enriched AS (
    SELECT
      *,
      ${ASSET_TYPE_SQL} AS derived_asset_type,
      ${asciiUpperSql("COALESCE(NULLIF(cache_status, ''), NULLIF(cache, ''), 'UNKNOWN')")} AS norm_cache_status,
      CASE
        WHEN LOWER(raw_encoding) LIKE '%br%' THEN 'br'
        WHEN LOWER(raw_encoding) LIKE '%gzip%' THEN 'gzip'
        WHEN LOWER(raw_encoding) LIKE '%zstd%' THEN 'zstd'
        WHEN raw_encoding != '' THEN raw_encoding
        ELSE 'uncompressed'
      END AS norm_encoding,
      (LOWER(raw_encoding) IN ('gzip', 'br', 'deflate', 'zstd'))::INTEGER AS is_compressed,
      (${LIKE_ANY("path_lower", [".js", ".mjs", ".css", ".svg", ".html", ".json"])})::INTEGER AS is_compressible,
      COALESCE(resp_body_size, resp_bytes, 0)::BIGINT AS body_bytes,
      COALESCE(ttfb_ms, ttfb * 1000.0, time_to_first_byte_ns / 1000000.0, time_elapsed_usec / 1000.0, elapsed / 1000.0, 0.0)::DOUBLE AS norm_ttfb_ms,
      COALESCE(origin_Whole_ms, origin_time_ms, 0.0)::DOUBLE AS norm_origin_ms,
      COALESCE(url, path, '/') AS norm_url
    FROM asset_base
  )
`;

function buildAssetsCombinedSql(
  where: string,
  want: (section: AssetsSection) => boolean,
  applyLimits: boolean,
): string {
  const arms: string[] = [];
  if (want("summary")) {
    arms.push(`SELECT
      'dim'::VARCHAR AS kind,
      derived_asset_type AS asset_type,
      norm_cache_status AS cache_status,
      norm_encoding AS content_encoding,
      is_compressed,
      is_compressible,
      COUNT(*)::BIGINT AS requests,
      COALESCE(SUM(body_bytes), 0)::BIGINT AS total_bytes,
      COALESCE(SUM(norm_ttfb_ms), 0)::DOUBLE AS sum_ttfb,
      COALESCE(SUM(norm_origin_ms), 0)::DOUBLE AS sum_origin_ms,
      (COUNT(*) FILTER (WHERE norm_origin_ms > 0))::BIGINT AS origin_Count,
      NULL::VARCHAR AS url,
      NULL::INTEGER AS status,
      NULL::DOUBLE AS avg_size_bytes,
      NULL::DOUBLE AS ttl_sum,
      NULL::DOUBLE AS avg_ttl_seconds
    FROM scoped
    GROUP BY derived_asset_type, norm_cache_status, norm_encoding, is_compressed, is_compressible`);
  }
  if (want("large_uncompressed_assets")) {
    const havingLimit = applyLimits ? " HAVING AVG(body_bytes) >= 10240 ORDER BY total_bytes DESC LIMIT 20" : "";
    const avgExpr = applyLimits ? "AVG(body_bytes)::DOUBLE" : "NULL::DOUBLE";
    arms.push(`SELECT * FROM (
      SELECT
        'large'::VARCHAR AS kind,
        ANY_VALUE(derived_asset_type) AS asset_type,
        NULL::VARCHAR AS cache_status,
        ANY_VALUE(norm_encoding) AS content_encoding,
        NULL::INTEGER AS is_compressed,
        NULL::INTEGER AS is_compressible,
        COUNT(*)::BIGINT AS requests,
        SUM(body_bytes)::BIGINT AS total_bytes,
        NULL::DOUBLE AS sum_ttfb,
        NULL::DOUBLE AS sum_origin_ms,
        NULL::BIGINT AS origin_Count,
        norm_url AS url,
        COALESCE(status, 200)::INTEGER AS status,
        ${avgExpr} AS avg_size_bytes,
        NULL::DOUBLE AS ttl_sum,
        NULL::DOUBLE AS avg_ttl_seconds
      FROM scoped
      WHERE is_compressed = 0
        AND is_compressible = 1
        AND (${LIKE_ANY("split_part(split_part(url_lower, '?', 1), '#', 1)", [".js", ".mjs", ".css", ".svg", ".html", ".json"])})
        AND COALESCE(status, 200) NOT IN (304, 204)
      GROUP BY norm_url, COALESCE(status, 200)${havingLimit}
    )`);
  }
  if (want("low_ttl_assets")) {
    const havingLimit = applyLimits ? " HAVING AVG(ttl) < 3600 ORDER BY requests DESC LIMIT 20" : "";
    const ttlSumExpr = applyLimits ? "NULL::DOUBLE" : "SUM(ttl)::DOUBLE";
    const avgTtlExpr = applyLimits ? "AVG(ttl)::DOUBLE" : "NULL::DOUBLE";
    arms.push(`SELECT * FROM (
      SELECT
        'low_ttl'::VARCHAR AS kind,
        derived_asset_type AS asset_type,
        NULL::VARCHAR AS cache_status,
        NULL::VARCHAR AS content_encoding,
        NULL::INTEGER AS is_compressed,
        NULL::INTEGER AS is_compressible,
        COUNT(*)::BIGINT AS requests,
        NULL::BIGINT AS total_bytes,
        NULL::DOUBLE AS sum_ttfb,
        NULL::DOUBLE AS sum_origin_ms,
        NULL::BIGINT AS origin_Count,
        norm_url AS url,
        NULL::INTEGER AS status,
        NULL::DOUBLE AS avg_size_bytes,
        ${ttlSumExpr} AS ttl_sum,
        COUNT(ttl)::BIGINT AS ttl_count,
        ${avgTtlExpr} AS avg_ttl_seconds
      FROM scoped
      WHERE ${cacheOutcomeInSql("norm_cache_status", ["miss"])}
        AND derived_asset_type != 'API/Dynamic'
      GROUP BY norm_url, derived_asset_type${havingLimit}
    )`);
  }
  const materialize = arms.length > 1 ? " MATERIALIZED" : " NOT MATERIALIZED";
  return `${DERIVED_ASSET_CTE},
  scoped AS${materialize} (
    SELECT
      _fla_source_fields_v1,
      derived_asset_type,
      norm_cache_status,
      norm_encoding,
      is_compressed,
      is_compressible,
      body_bytes,
      norm_ttfb_ms,
      norm_origin_ms,
      url_lower,
      norm_url,
      status,
      ttl
    FROM enriched
    WHERE ${where}
  )
  ${arms.join("\n  UNION ALL BY NAME\n  ")}
  UNION ALL BY NAME
  (SELECT DISTINCT 'coverage' AS kind, _fla_source_fields_v1 AS marker FROM scoped LIMIT 257)`;
}

export async function queryAssetsAggregates(params: AssetsQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const where = buildAssetsWhere(params);

  const sections = Array.isArray(params.sections) && params.sections.length ? params.sections : null;
  const want = (section: AssetsSection) => !sections || sections.includes(section);
  const activeFields = await cloudActiveLogFieldIds(params.service_id, params.signal ?? new AbortController().signal);
  const combinedRows = await engine.executeSql<Record<string, unknown>>(
    buildAssetsCombinedSql(where, want, true),
    [],
    params.signal,
  );
  const coverage = rangeSources(ASSET_SOURCES);
  observeAssetSources(coverage, combinedRows);
  const missingFields = missingAssetFields(activeFields, coverage.has);

  const dimRows: DimRowInput[] = [];
  const largeUncompressedRows: Record<string, unknown>[] = [];
  const lowTtlRows: Record<string, unknown>[] = [];
  for (const r of combinedRows) {
    if (r.kind === "dim") dimRows.push(r as unknown as DimRowInput);
    else if (r.kind === "large") largeUncompressedRows.push(r);
    else if (r.kind === "low_ttl") lowTtlRows.push(r);
  }

  if (want("summary") && dimRows.length === 0) {
    return selectAssetsSections(emptyAssetsAggregates(missingFields), sections);
  }

  const computed = computeSummaryFromDims(dimRows);

  return selectAssetsSections({
    missing_fields: missingFields,
    summary: {
      total_requests: computed.total_requests,
      total_bytes: computed.total_bytes,
      overall_hit_ratio: computed.overall_hit_ratio,
      overall_hit_ratio_pct: computed.overall_hit_ratio_pct,
      avg_ttfb_ms: computed.avg_ttfb_ms,
      avg_origin_ms: computed.avg_origin_ms,
    },
    asset_type_breakdown: computed.asset_type_breakdown,
    cache_performance: computed.cache_performance,
    compression_performance: computed.compression_performance,
    large_uncompressed_assets: largeUncompressedRows.map((r) => ({
      url: String(r.url ?? "/"),
      asset_type: String(r.asset_type ?? "API/Dynamic"),
      content_encoding: String(r.content_encoding ?? "uncompressed"),
      requests: Number(r.requests ?? 0),
      avg_size_bytes: roundTo(Number(r.avg_size_bytes ?? 0), 1),
      avg_bytes: roundTo(Number(r.avg_size_bytes ?? 0), 1),
      status: Number(r.status ?? 0),
      total_bytes: Number(r.total_bytes ?? 0),
    })),
    low_ttl_assets: lowTtlRows.map((r) => ({
      url: String(r.url ?? "/"),
      asset_type: String(r.asset_type ?? "API/Dynamic"),
      cache_status: "MISS",
      requests: Number(r.requests ?? 0),
      avg_ttl_seconds: roundTo(Number(r.avg_ttl_seconds ?? 0), 1),
      avg_ttl: roundTo(Number(r.avg_ttl_seconds ?? 0), 1),
      hit_ratio_pct: 0,
    })),
  }, sections);
}

/** Every request column the /api/assets/aggregates scans read, physical Cloud names and their aliases alike. */
export const ASSETS_SCAN_COLUMNS = [
  "_fla_source_fields_v1",
  "timestamp", "ts_ms", "service_id", "status", "ttl", "url", "path", "cache_status",
  "cache", "content_encoding", "resp_header_content_encoding", "resp_body_size", "resp_bytes", "ttfb_ms", "ttfb",
  "time_to_first_byte_ns", "time_elapsed_usec", "elapsed", "origin_Whole_ms", "origin_time_ms",
] as const;

const ASSETS_LATENCY_COLUMNS = new Set<string>([
  "ttfb_ms", "ttfb", "time_to_first_byte_ns", "time_elapsed_usec", "elapsed", "origin_Whole_ms", "origin_time_ms",
]);

/**
 * The columns a projected /api/assets/aggregates load needs: ASSETS_SCAN_COLUMNS
 * (omitting the 7 latency columns when `sections` explicitly targets only
 * non-summary URL-table sections) plus any filter columns.
 * Null when the filters can't name theirs.
 */
export function assetsScanColumns(
  filters: unknown,
  sections?: unknown,
  customFilters?: unknown,
  customColumns?: ReadonlyMap<string, string> | ReadonlySet<string> | Iterable<string>,
): string[] | null {
  const omitLatency =
    Array.isArray(sections) &&
    sections.length > 0 &&
    !sections.includes("summary") &&
    sections.some((section) => section === "large_uncompressed_assets" || section === "low_ttl_assets");
  const columns: string[] = omitLatency
    ? ASSETS_SCAN_COLUMNS.filter((col) => !ASSETS_LATENCY_COLUMNS.has(col))
    : [...ASSETS_SCAN_COLUMNS];
  if (filters != null && filters !== "" && typeof filters !== "object") return null;
  const customCols = extractFilterFieldNames(undefined, customFilters);
  if (customCols === null) return null;
  columns.push(...customCols);
  if (filters == null || filters === "") return [...new Set(columns)];
  if (!Array.isArray(filters)) {
    const filterCols = extractFilterFieldNames(filters);
    return filterCols === null ? null : [...new Set([...columns, ...filterCols])];
  }
  const customColLookup =
    customColumns && "has" in customColumns
      ? customColumns
      : customColumns
        ? new Set(customColumns)
        : undefined;
  const fields: string[] = [];
  for (const clause of filters as unknown[]) {
    if (!clause || typeof clause !== "object") return null;
    const column = (clause as { column?: unknown }).column;
    // `buildAssetsWhere` reads a `cache_status` filter through `COALESCE(cache_status, cache, ...)`.
    // An `asset_type` filter matches the URL-derived type, so it reads no column of its own.
    if (typeof column === "string" && isAllowedAssetFilterCol(column, customColLookup) && column !== "asset_type") {
      fields.push(column, ...column === "cache_status" ? ["cache"] : []);
    }
  }
  return [...new Set([...columns, ...fields])];
}

function observeAssetSources(coverage: ReturnType<typeof rangeSources>, rows: Record<string, unknown>[]) {
  let count = 0;
  for (const row of rows) {
    if (row.kind === "coverage") coverage.observe(++count > 256 ? null : row.marker);
  }
}

export async function queryAssetsAggregatesChunked(
  params: AssetsQueryParams,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
) {
  const sections = Array.isArray(params.sections) && params.sections.length ? params.sections : null;
  const want = (section: AssetsSection) => !sections || sections.includes(section);
  const dimMap = new Map<string, DimRowInput>();
  const coverage = rangeSources(ASSET_SOURCES);
  const largeMap = new Map<string, {
    url: string; asset_type: string; content_encoding: string;
    requests: number; status: number; total_bytes: number;
  }>();
  const lowTtlMap = new Map<string, {
    url: string; asset_type: string; requests: number; ttl_sum: number; ttl_count: number;
  }>();

  const activeFields = await cloudActiveLogFieldIds(params.service_id, params.signal ?? new AbortController().signal);

  await streamChunks(async (read) => {
    const chunkParams: AssetsQueryParams = {
      ...params,
      engine: read,
      customColumnTypes: read.getCustomColumnTypes?.(),
    };
    const where = buildAssetsWhere(chunkParams);
    let coverageCount = 0;
    await read.forEachRow(buildAssetsCombinedSql(where, want, false), (r) => {
      if (r.kind === "coverage") {
        coverage.observe(++coverageCount > 256 ? null : r.marker);
        return;
      }
      if (r.kind === "dim") {
        const key = JSON.stringify([
          r.asset_type ?? null, r.cache_status ?? null, r.content_encoding ?? null,
          r.is_compressed ?? 0, r.is_compressible ?? 0,
        ]);
        const cur = dimMap.get(key);
        if (!cur) {
          dimMap.set(key, r as unknown as DimRowInput);
        } else {
          cur.requests = Number(cur.requests ?? 0) + Number(r.requests ?? 0);
          cur.total_bytes = Number(cur.total_bytes ?? 0) + Number(r.total_bytes ?? 0);
          cur.sum_ttfb = Number(cur.sum_ttfb ?? 0) + Number(r.sum_ttfb ?? 0);
          cur.sum_origin_ms = Number(cur.sum_origin_ms ?? 0) + Number(r.sum_origin_ms ?? 0);
          cur.origin_Count = Number(cur.origin_Count ?? 0) + Number(r.origin_Count ?? 0);
        }
      } else if (r.kind === "large") {
        const url = String(r.url ?? "/");
        const status = Number(r.status ?? 0);
        const key = `${url}\0${status}`;
        const cur = largeMap.get(key);
        const reqs = Number(r.requests ?? 0);
        const bytes = Number(r.total_bytes ?? 0);
        if (!cur) {
          largeMap.set(key, {
            url,
            asset_type: String(r.asset_type ?? "API/Dynamic"),
            content_encoding: String(r.content_encoding ?? "uncompressed"),
            requests: reqs,
            status,
            total_bytes: bytes,
          });
        } else {
          cur.requests += reqs;
          cur.total_bytes += bytes;
        }
      } else if (r.kind === "low_ttl") {
        const url = String(r.url ?? "/");
        const asset_type = String(r.asset_type ?? "API/Dynamic");
        const key = `${url}\0${asset_type}`;
        const cur = lowTtlMap.get(key);
        const reqs = Number(r.requests ?? 0);
        const ttlSum = Number(r.ttl_sum ?? 0);
        const ttlCount = Number(r.ttl_count);
        if (!cur) {
          lowTtlMap.set(key, { url, asset_type, requests: reqs, ttl_sum: ttlSum, ttl_count: ttlCount });
        } else {
          cur.requests += reqs;
          cur.ttl_sum += ttlSum;
          cur.ttl_count += ttlCount;
        }
      }
    }, params.signal);
  });

  const missingFields = missingAssetFields(activeFields, coverage.has);

  const dimRows = [...dimMap.values()];
  if (want("summary") && dimRows.length === 0) {
    return selectAssetsSections(emptyAssetsAggregates(missingFields), sections);
  }
  const computed = computeSummaryFromDims(dimRows);

  const large_uncompressed_assets = [...largeMap.values()]
    .filter((r) => r.requests > 0 && r.total_bytes / r.requests >= 10240)
    .sort((a, b) => b.total_bytes - a.total_bytes)
    .slice(0, 20)
    .map((r) => ({
      url: r.url,
      asset_type: r.asset_type,
      content_encoding: r.content_encoding,
      requests: r.requests,
      avg_size_bytes: roundTo(r.total_bytes / r.requests, 1),
      avg_bytes: roundTo(r.total_bytes / r.requests, 1),
      status: r.status,
      total_bytes: r.total_bytes,
    }));

  const low_ttl_assets = [...lowTtlMap.values()]
    .filter((r) => r.ttl_count > 0 && r.ttl_sum / r.ttl_count < LOW_TTL_THRESHOLD_SECONDS)
    .sort((a, b) => b.requests - a.requests)
    .slice(0, 20)
    .map((r) => ({
      url: r.url,
      asset_type: r.asset_type,
      cache_status: "MISS",
      requests: r.requests,
      avg_ttl_seconds: roundTo(r.ttl_sum / r.ttl_count, 1),
      avg_ttl: roundTo(r.ttl_sum / r.ttl_count, 1),
      hit_ratio_pct: 0,
    }));

  return selectAssetsSections({
    missing_fields: missingFields,
    summary: {
      total_requests: computed.total_requests,
      total_bytes: computed.total_bytes,
      overall_hit_ratio: computed.overall_hit_ratio,
      overall_hit_ratio_pct: computed.overall_hit_ratio_pct,
      avg_ttfb_ms: computed.avg_ttfb_ms,
      avg_origin_ms: computed.avg_origin_ms,
    },
    asset_type_breakdown: computed.asset_type_breakdown,
    cache_performance: computed.cache_performance,
    compression_performance: computed.compression_performance,
    large_uncompressed_assets,
    low_ttl_assets,
  }, sections);
}

export async function handleAssetsRequest(
  path: string,
  params: AssetsQueryParams = {},
) {
  if (path.includes("/api/assets/aggregates")) {
    return queryAssetsAggregates(params);
  }
  return queryAssetsAggregates(params);
}
