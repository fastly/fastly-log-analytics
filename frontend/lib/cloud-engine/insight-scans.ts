import { GENERATED_INSIGHT_SUMMARY_CONTRACT, GENERATED_VIRTUAL_CSV_COLUMNS } from "../generated/catalogMeta.generated";
import { cacheOutcomeInSql } from "./cache-state";
import { compileFiltersToSql, duckSqlString, getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import type { DashboardFilter } from "./dashboard/filters";
import { mapLimit } from "./dashboard/sources";
import {
  _coalesced_url_aggregates,
  _coalesced_ip_security_aggregates,
  _coalesced_fp_aggregates,
  _coalesced_waf_signal_aggregates,
  _coalesced_origin_status_aggregates,
  _coalesced_origin_ip_aggregates,
  _coalesced_shield_route_aggregates,
  _coalesced_city_aggregates,
  _coalesced_dim_aggregates,
  _coalesced_asn_aggregates,
  _coalesced_geo_latency_aggregates,
  _coalesced_scalar_aggregates,
  _coalesced_asn_metro_aggregates,
  _coalesced_stale_browser_aggregates,
  _coalesced_crawler_disparity_aggregates,
  _coalesced_impossible_distance_aggregates,
  _coalesced_cadence_aggregates,
  _coalesced_vary_fragmentation_aggregates,
  _coalesced_ddos_events_aggregates,
  _coalesced_fastly_error_aggregates,
  handleInsights,
  handleInsightAvailability,
  handleCacheCollapseDetail,
  CURRENT_WINDOW_INSIGHT_DETECTORS,
  fingerprintInputForInsight,
  insightSourceFields,
  INSIGHT_DEFINITIONS,
  SELECTABLE_FINGERPRINT_INPUT_DETECTORS,
  build_insights_envelope,
  min_Baseline,
  resolveInsightWindow,
  type InsightCard,
  type InsightsRequest,
  type CacheCollapseDetailRequest,
} from "./insights";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { formatBudgetAmount, formatBudgetNeed, type CloudBudgetDetail } from "./range-loader";
import { INSIGHTS_DEFERRED, SAMPLED_UNEVALUATED, insightsDeferredDetectors, insightsSchemaUnevaluatedDetectors, isExactWeightedRollup, rollupInsightsBaseline } from "./insights-rollup";
import { rollupGroup, type Rollup, type RollupResult } from "./dashboard/rollup-query";
import { POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import { sourceFieldsFromMarker, sourceMarkerCompleteProbabilityV2 } from "./source-coverage";

export { CLOUD_INSIGHT_DETECTORS } from "./insights";

export function weightInsightAggregateSql(sql: string): string {
  return sql
    .replace(
      /(\n\s*)(\((?:[A-Za-z_][A-Za-z0-9_]*\.)?timestamp\s*[<>]=?)/i,
      "$1_sample_weight,$1$2",
    )
    .replace(/\bCOUNT\s*\(\s*\*\s*\)/gi, "SUM(_sample_weight)")
    .replace(
      /\bCOUNT\s*\(\s*("[A-Za-z_][A-Za-z0-9_]*"|[A-Za-z_][A-Za-z0-9_.]*)\s*\)/gi,
      "SUM(CASE WHEN $1 IS NOT NULL THEN _sample_weight ELSE 0 END)",
    )
    .replace(
      /\bSUM\s*\(\s*CASE\s+WHEN\s+([\s\S]*?)\s+THEN\s+1(?:\.0)?\s+ELSE\s+0(?:\.0)?\s+END\s*\)/gi,
      "SUM(CASE WHEN $1 THEN _sample_weight ELSE 0 END)",
    )
    .replace(
      /\bSUM\s*\(\s*("[A-Za-z_][A-Za-z0-9_]*"|(?!_sample_weight\b)[A-Za-z_][A-Za-z0-9_]*)\s*\)(?=\s*FILTER\s*\()/gi,
      "SUM($1 * _sample_weight)",
    )
    .replace(
      /\bAVG\s*\(\s*("[A-Za-z_][A-Za-z0-9_]*"|[A-Za-z_][A-Za-z0-9_]*)\s*\)\s*FILTER\s*\(\s*WHERE\s+([^()]*)\)/gi,
      "(SUM($1 * _sample_weight) FILTER (WHERE $2) / NULLIF(SUM(_sample_weight) FILTER (WHERE ($2) AND $1 IS NOT NULL), 0))",
    );
}

const INSIGHT_SCAN_CONCURRENCY = 4;

/** Every request column `/api/insights/cache-collapse-detail` reads (`P3-8`). */
export const CACHE_COLLAPSE_COLUMNS = [
  "ts_ms",
  "timestamp",
  "url",
  "cache",
  "pop",
  "ip",
  "status",
] as const;

/** Every request column the Insights scans read. */
export const INSIGHT_SCAN_COLUMNS = [
  "timestamp", "ts_ms", "url", "status", "cache", "elapsed", "resp_bytes", "ip", "city", "region",
  "country", "p_type", "method", "referer", "ua", "pop", "server_region", "metro", "asn", "transport",
  "ja4", "ja3", "tls_ciphers_sha", "waf_sig", "ost", "oip", "rid", "prid", "edge", "ottfb",
  "ttl", "hits", "age", "oretries", "resp_header_content_encoding", "req_header_bytes", "req_bytes",
  "oconnect_ms", "ploss", "rtt_var", "retrans", "ttfb",
  "conn_requests", "edge_sid", "delivery_rate", "c_type", "c_speed", "tcp_rtt", "lat", "lon", "is_shield",
  "resp_vary", "ddos_detected", "fastly_error",
  "_fla_source_fields_v1",
] as const;

/**
 * What an availability read loads: it needs only the files' schemas, which a
 * column-projected load keeps whole, so no column beyond the timestamps.
 */
export const INSIGHT_AVAILABILITY_COLUMNS: readonly string[] = ["timestamp", "ts_ms"];

const INSIGHT_SCANS = {
  url: {
    build: _coalesced_url_aggregates,
    columns: ["url", "status", "cache", "elapsed", "resp_bytes", "ttl", "hits", "age", "oretries", "resp_header_content_encoding", "ua"],
    ids: [
      "error_spikes", "cache_collapse", "cacheability_regression", "latency_regression",
      "tail_latency", "cache_ttl_mismatch", "origin_retries", "payload_compression_regression",
      "new_probe_urls", "image_optimization_opportunities",
    ],
  },
  ip: {
    build: _coalesced_ip_security_aggregates,
    columns: ["ip", "url", "status", "req_header_bytes", "req_bytes", "referer", "conn_requests", "edge_sid"],
    ids: [
      "credential_enumeration", "content_discovery", "request_size_anomaly",
      "low_and_slow", "orphaned_deep_crawl", "session_harvesting", "connection_abuse",
    ],
  },
  fp: { build: _coalesced_fp_aggregates, columns: ["ja4", "ja3", "tls_ciphers_sha", "ip", "asn", "p_type"],
    ids: ["botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"] },
  waf: { build: _coalesced_waf_signal_aggregates, columns: ["waf_sig"],
    ids: ["waf_signal_spikes"] },
  ost: { build: _coalesced_origin_status_aggregates, columns: ["ost"],
    ids: ["origin_error_rate"] },
  oip: { build: _coalesced_origin_ip_aggregates, columns: ["oip", "ost"],
    ids: ["origin_ip_failure"] },
  shield: { build: _coalesced_shield_route_aggregates, columns: ["rid", "prid", "edge", "pop", "ottfb"],
    ids: ["shield_path_degradation"] },
  city: { build: _coalesced_city_aggregates, columns: ["city", "region", "country", "status", "elapsed"],
    ids: ["city_surges", "city_error_spikes", "city_latency_regressions", "new_city_traffic"] },
  dimension: { build: _coalesced_dim_aggregates, columns: ["country", "p_type", "method", "referer", "ua", "c_type", "c_speed"],
    ids: ["new_country_traffic", "ua_monoculture", "referer_monoculture", "method_drift", "proxy_surge", "connection_type_mix"] },
  asn: {
    build: _coalesced_asn_aggregates,
    columns: ["asn", "p_type", "ploss", "rtt_var", "retrans"],
    ids: ["asn_concentration", "new_asn_traffic", "asn_hosting_shift", "network_asn_health"],
  },
  geo: {
    build: _coalesced_geo_latency_aggregates,
    columns: ["pop", "server_region", "metro", "elapsed", "ottfb", "ttfb", "delivery_rate"],
    ids: ["pop_latency_regression", "region_latency", "metro_delivery_degradation"],
  },
  scalar: {
    build: _coalesced_scalar_aggregates,
    columns: ["transport", "cache", "ottfb", "oconnect_ms"],
    ids: ["cache_hit_cliff", "http3_fallback", "origin_latency_spike", "timeout_split"],
  },
  asnMetro: {
    build: _coalesced_asn_metro_aggregates,
    columns: ["asn", "metro", "tcp_rtt", "country"],
    ids: ["asn_metro_performance"],
  },
  staleBrowser: {
    build: _coalesced_stale_browser_aggregates,
    columns: ["ua", "ip"],
    ids: ["stale_browser_version"],
  },
  crawlerDisparity: {
    build: _coalesced_crawler_disparity_aggregates,
    columns: ["ua", "referer", "ip", "resp_bytes"],
    ids: ["crawler_disparity"],
  },
  impossibleDistance: {
    build: (t: string, s: string, c?: ReadonlySet<string>) =>
      _coalesced_impossible_distance_aggregates(t, s, "ja4", c),
    columns: ["ja4", "ja3", "ip", "pop", "lat", "lon", "tcp_rtt", "country", "city", "is_shield", "edge"],
    ids: ["impossible_distance"],
  },
  repeatedPatterns: {
    build: (t: string, s: string, c?: ReadonlySet<string>) =>
      _coalesced_cadence_aggregates(t, s, "ip", c),
    columns: ["ip", "ua"],
    ids: ["repeated_patterns"],
  },
  repeatedPatternsFp: {
    build: (t: string, s: string, c?: ReadonlySet<string>) =>
      _coalesced_cadence_aggregates(t, s, "ja4", c),
    columns: ["ja4", "ja3", "ip", "ua"],
    ids: ["repeated_patterns_fp"],
  },
  varyFragmentation: {
    build: (t: string, s: string) => _coalesced_vary_fragmentation_aggregates(t, s),
    columns: ["url", "resp_vary", "cache"],
    ids: ["vary_fragmentation"],
  },
  ddosDetectionEvents: {
    build: (t: string, s: string) => _coalesced_ddos_events_aggregates(t, s),
    columns: ["ddos_detected"],
    ids: ["ddos_detection_events"],
  },
  fastlyErrorSpike: {
    build: (t: string, s: string) => _coalesced_fastly_error_aggregates(t, s),
    columns: ["fastly_error"],
    ids: ["fastly_error_spike"],
  },
} as const;

/** Per-detector column sets so follow-ups project only the columns their detectors read. */
export const DETECTOR_SCAN_COLUMNS: Record<string, readonly string[]> = {
  error_spikes: ["url", "status"],
  cache_collapse: ["url", "cache"],
  cacheability_regression: ["url", "cache"],
  latency_regression: ["url", "elapsed"],
  tail_latency: ["url", "elapsed"],
  cache_ttl_mismatch: ["url", "ttl", "hits", "age"],
  origin_retries: ["url", "oretries"],
  payload_compression_regression: ["url", "status", "resp_bytes", "resp_header_content_encoding"],
  new_probe_urls: ["url", "status"],
  image_optimization_opportunities: ["url", "status", "resp_bytes", "ua"],
  credential_enumeration: ["ip", "url", "status"],
  content_discovery: ["ip", "url", "status"],
  request_size_anomaly: ["ip", "req_header_bytes"],
  low_and_slow: ["ip", "url"],
  orphaned_deep_crawl: ["ip", "url", "referer"],
  session_harvesting: ["ip", "edge_sid"],
  connection_abuse: ["ip", "conn_requests"],
  botnet_grouping: ["ja4", "ja3", "ip"],
  cipher_spread: ["tls_ciphers_sha", "ip"],
  residential_fingerprint_dispersion: ["ja4", "ja3", "ip", "asn", "p_type"],
  waf_signal_spikes: ["waf_sig"],
  origin_error_rate: ["ost"],
  origin_ip_failure: ["oip", "ost"],
  shield_path_degradation: ["rid", "prid", "edge", "pop", "ottfb"],
  city_surges: ["city", "region", "country", "status", "elapsed"],
  city_error_spikes: ["city", "region", "country", "status", "elapsed"],
  city_latency_regressions: ["city", "region", "country", "status", "elapsed"],
  new_city_traffic: ["city", "region", "country", "status", "elapsed"],
  new_country_traffic: ["country"],
  ua_monoculture: ["ua"],
  referer_monoculture: ["referer"],
  method_drift: ["method"],
  proxy_surge: ["p_type"],
  connection_type_mix: ["c_type", "c_speed"],
  asn_concentration: ["asn"],
  new_asn_traffic: ["asn"],
  asn_hosting_shift: ["asn", "p_type"],
  network_asn_health: ["asn", "ploss", "rtt_var", "retrans"],
  pop_latency_regression: ["pop", "elapsed"],
  region_latency: ["server_region", "elapsed"],
  metro_delivery_degradation: ["metro", "delivery_rate"],
  cache_hit_cliff: ["cache"],
  http3_fallback: ["transport"],
  origin_latency_spike: ["ottfb"],
  timeout_split: ["ottfb", "oconnect_ms"],
  asn_metro_performance: ["asn", "metro", "tcp_rtt", "country"],
  stale_browser_version: ["ua", "ip"],
  crawler_disparity: ["ua", "referer", "ip", "resp_bytes"],
  impossible_distance: ["ja4", "ja3", "ip", "pop", "lat", "lon", "tcp_rtt", "country", "city", "is_shield", "edge"],
  repeated_patterns: ["ip", "ua"],
  repeated_patterns_fp: ["ja4", "ja3", "ip", "ua"],
  vary_fragmentation: ["url", "resp_vary", "cache"],
  ddos_detection_events: ["ddos_detected"],
  fastly_error_spike: ["fastly_error"],
};

/** Whether a baseline rollup carries valid, untruncated `fp_cov` and HLL sketches for a fingerprint detector. */
export function hasBaselineFingerprintCoverage(
  rollup: Rollup,
  id: string,
  fpCol: "ja3" | "ja4",
): boolean {
  const fpCov = rollupGroup(rollup, "ins_ip", "fp_cov");
  if ((fpCov?.get(fpCol)?.requests ?? 0) <= 0) return false;
  if (!rollup.present?.has(`ins_source/${fpCol}`)) return false;
  if (rollup.truncated.has("ins_ip/fp_cov")) return false;
  if (id === "botnet_grouping") {
    return (
      !rollup.truncated.has(`all_fields_ip/${fpCol}`) &&
      !rollup.truncated.has(`all_fields/${fpCol}`) &&
      rollup.present?.has(`all_fields_ip/${fpCol}`) === true
    );
  }
  if (id === "residential_fingerprint_dispersion") {
    const rfdField = fpCol === "ja4" ? "rfd_ja4" : "rfd_ja3";
    return (
      !rollup.truncated.has(`ins_ip/${rfdField}`) &&
      rollupGroup(rollup, "ins_ip", rfdField) !== null
    );
  }
  return false;
}

/**
 * Splits a follow-up by coalesced scan and baseline need so an expensive
 * or raw-only detector does not poison summary-backed siblings into scanning
 * raw history. Emits window-only scans first, summary-backed scans second,
 * and raw-only/uncovered scans last.
 */
export function insightFollowUpChunks(
  detectors: readonly string[],
  options?: {
    deferred?: ReadonlySet<string>;
    schemaUnevaluated?: ReadonlySet<string>;
    hasBaseline?: boolean;
    rawFingerprintBaseline?: ReadonlySet<string>;
  },
): { ids: string[]; windowOnly: boolean; summaryCovered: boolean }[] {
  const windowIds = detectors.filter((id) => CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery");
  const baselineIds = detectors.filter((id) => !CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery");
  const chunks: { ids: string[]; windowOnly: boolean; summaryCovered: boolean }[] = [];
  for (const scan of Object.values(INSIGHT_SCANS)) {
    const ids = windowIds.filter((id) => (scan.ids as readonly string[]).includes(id));
    if (ids.length) chunks.push({ ids, windowOnly: true, summaryCovered: false });
  }
  const hasCoverageFilter = options?.deferred !== undefined || options?.schemaUnevaluated !== undefined || options?.rawFingerprintBaseline !== undefined;
  const hasBaseline = options?.hasBaseline ?? true;
  const isSummaryDetector = (id: string): boolean => {
    if (!hasBaseline || id === "shield_path_degradation" || options?.rawFingerprintBaseline?.has(id)) return false;
    if (GENERATED_INSIGHT_SUMMARY_CONTRACT[id]?.raw_only) return false;
    if (options?.deferred?.has(id) || options?.schemaUnevaluated?.has(id)) return false;
    return true;
  };
  const summaryGroups: string[][] = [];
  const rawGroups: string[][] = [];
  for (const scan of Object.values(INSIGHT_SCANS)) {
    const ids = baselineIds.filter((id) => (scan.ids as readonly string[]).includes(id));
    if (!ids.length) continue;
    const summaryIds = hasCoverageFilter || ids.some((id) => !isSummaryDetector(id))
      ? ids.filter(isSummaryDetector)
      : ids;
    const rawIds = ids.filter((id) => !summaryIds.includes(id));
    if (summaryIds.length) summaryGroups.push(summaryIds);
    if (rawIds.length) rawGroups.push(rawIds);
  }
  for (const ids of summaryGroups) chunks.push({ ids, windowOnly: false, summaryCovered: true });
  for (const ids of rawGroups) chunks.push({ ids, windowOnly: false, summaryCovered: false });
  return chunks;
}

/**
 * The columns a column-projected Insights load needs, including filtered
 * fields; with `detectors`, only those the requested detectors read.
 */
export function insightScanColumns(filters: readonly DashboardFilter[], detectors?: readonly string[]): string[] {
  const columns = detectors
    ? ["timestamp", "ts_ms", "sample_prob", ...detectors.flatMap((id) =>
      DETECTOR_SCAN_COLUMNS[id] ?? Object.values(INSIGHT_SCANS)
        .filter((scan) => (scan.ids as readonly string[]).includes(id)).flatMap((scan) => scan.columns),
    )]
    : INSIGHT_SCAN_COLUMNS;
  return [...new Set([
    ...columns,
    "sample_prob",
    "_fla_source_fields_v1",
    ...filters.map((filter) => GENERATED_VIRTUAL_CSV_COLUMNS[filter.field] ?? filter.field),
  ])];
}

/**
 * Evaluates the Cloud detectors over local Parquet. With `baseline` (summaries
 * of the unfiltered baseline), only the window is scanned raw and the baseline
 * columns come from the summaries; detectors the summaries can't answer come
 * back as placeholders listed in `deferred_detectors`, for a follow-up request
 * with `detectors` to evaluate raw.
 */
export async function queryCloudInsights(
  body: InsightsRequest,
  options: {
    signal: AbortSignal;
    maskIps: boolean;
    filters: DashboardFilter[];
    engine?: DuckDBReadContext;
    baseline?: RollupResult;
    earliestLogAtMs?: number | null;
    windowOnly?: boolean;
    edgeOnly?: boolean;
  },
) {
  const engine = options.engine ?? getDuckDBEngine().readContext();
  const { end, start, baselineHours, windowStart: windowStartMs } = resolveInsightWindow(body);
  const windowStart = new Date(windowStartMs).toISOString();
  const filters = compileFiltersToSql(options.filters, false, [], engine.getCustomColumnTypes());
  const windowOnly = Boolean(
    options.windowOnly ||
    (body.detectors && body.detectors.length > 0 &&
      body.detectors.every((id) => CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery")),
  );
  const scanFrom = (options.baseline || windowOnly) ? windowStartMs : start;
  const validProb = `isfinite(try_cast(sample_prob AS DOUBLE))
    AND try_cast(sample_prob AS DOUBLE) > 0 AND try_cast(sample_prob AS DOUBLE) <= 1
    AND isfinite(1.0 / try_cast(sample_prob AS DOUBLE))
    AND 1.0 / try_cast(sample_prob AS DOUBLE) <= 9007199254740991`;
  const sampleProb = `CASE WHEN ${validProb} THEN try_cast(sample_prob AS DOUBLE) ELSE 1.0 END`;
  // The log field settings decide which detectors run; every built-in column exists in the files.
  const [enabledFields, presentCols] = await Promise.all([
    cloudActiveLogFieldIds(body.service_id, options.signal ?? new AbortController().signal),
    typeof engine.getPresentColumns === "function"
      ? engine.getPresentColumns().catch(() => undefined)
      : Promise.resolve(undefined),
  ]);
  const baseScope = `WITH cloud_insight_scope AS NOT MATERIALIZED (
    SELECT *
    FROM requests WHERE ts_ms >= ${scanFrom} AND ts_ms < ${end} AND (${filters || "TRUE"})
  )`;
  const availability = handleInsightAvailability(body.service_id, enabledFields, { edgeOnly: options.edgeOnly });
  const availableIds = new Set(availability.insights.filter((d) => d.available).map((d) => d.id));
  const fpCol: "ja4" | "ja3" = enabledFields.has("ja4") ? "ja4" : "ja3";
  const fingerprintDefs = INSIGHT_DEFINITIONS.filter((definition) =>
    (!body.detectors || body.detectors.includes(definition.id))
    && availableIds.has(definition.id)
    && fingerprintInputForInsight(definition, fpCol) !== null,
  );
  const alternativeDefs = fingerprintDefs.filter((definition) =>
    (!options.baseline || CURRENT_WINDOW_INSIGHT_DETECTORS.has(definition.id))
    && SELECTABLE_FINGERPRINT_INPUT_DETECTORS.has(definition.id)
    && definition.required_any_fields?.includes("ja3")
    && definition.required_any_fields.includes("ja4")
    && enabledFields.has("ja3") && enabledFields.has("ja4"),
  );
  const filtersStatus = options.filters.some((filter) => filter.field === "status" && filter.value.length > 0);
  const statusScope = filtersStatus
    ? compileFiltersToSql(options.filters.filter((filter) => filter.field !== "status"), false, [], engine.getCustomColumnTypes())
    : "TRUE";
  const needsStatus = filtersStatus || !body.detectors || body.detectors.some(
    (id) => GENERATED_INSIGHT_SUMMARY_CONTRACT[id]?.required_fields.includes("status"),
  );
  const totalsSelect = `SUM(1.0 / (${sampleProb})) FILTER (WHERE ts_ms >= ${windowStartMs}) AS requests,
      SUM(1.0 / (${sampleProb})) FILTER (WHERE ts_ms < ${windowStartMs}) AS baseline_requests,
      COUNT(*) FILTER (WHERE ts_ms >= ${windowStartMs}) AS observed_requests,
      COUNT(*) FILTER (WHERE ts_ms < ${windowStartMs}) AS baseline_observed_requests,
      MIN(${sampleProb}) FILTER (WHERE ts_ms >= ${windowStartMs}) AS window_min_sample_prob,
      MIN(${sampleProb}) FILTER (WHERE ts_ms < ${windowStartMs}) AS baseline_min_sample_prob,
      MIN(ts_ms) FILTER (WHERE ts_ms < ${windowStartMs}) AS first_ms`;
  const markerSelect = `COUNT(*) FILTER (WHERE sample_prob IS NULL) AS null_probs,
      COUNT(*) FILTER (WHERE sample_prob IS NOT NULL) AS non_null_probs,
      COUNT(*) FILTER (WHERE sample_prob IS NOT NULL AND COALESCE((${validProb}), FALSE) = FALSE) AS invalid_probs,
      ${needsStatus ? `COUNT(*) FILTER (WHERE (${statusScope}) AND (status IS NULL OR status <= 0))` : "0"} AS invalid_statuses,
      ${alternativeDefs.length ? `COUNT(*) FILTER (WHERE (${filters || "TRUE"}) AND (ja3 IS NULL OR trim(ja3) = ''))` : "0"} AS invalid_ja3,
      ${fingerprintDefs.length ? `COUNT(*) FILTER (WHERE (${filters || "TRUE"}) AND ja3 IS NOT NULL AND trim(ja3) <> '')` : "0"} AS valid_ja3,
      ${fingerprintDefs.length ? `COUNT(*) FILTER (WHERE (${filters || "TRUE"}) AND ja4 IS NOT NULL AND trim(ja4) <> '')` : "0"} AS valid_ja4,
      ${fingerprintDefs.length ? `COUNT(*) FILTER (WHERE (${filters || "TRUE"}))` : "0"} AS filtered_count`;
  const totalsSql = `${baseScope} SELECT ${totalsSelect} FROM cloud_insight_scope`;
  const markersSql = `SELECT _fla_source_fields_v1 AS marker, ts_ms >= ${windowStartMs} AS is_window,
      ${markerSelect}
      FROM requests WHERE ts_ms >= ${scanFrom} AND ts_ms < ${end} GROUP BY 1, 2 LIMIT 257`;
  type InsightScanMetadata = {
    summary_row?: number | null;
    marker?: unknown;
    is_window?: boolean | null;
    requests?: number | null;
    baseline_requests?: number | null;
    observed_requests?: number | null;
    baseline_observed_requests?: number | null;
    window_min_sample_prob?: number | null;
    baseline_min_sample_prob?: number | null;
    first_ms?: number | null;
    null_probs?: number | null;
    non_null_probs?: number | null;
    invalid_probs?: number | null;
    invalid_statuses?: number | null;
    invalid_ja3?: number | null;
    valid_ja3?: number | null;
    valid_ja4?: number | null;
    filtered_count?: number | null;
  };
  let totals: InsightScanMetadata[];
  let markers: InsightScanMetadata[];
  if (options.filters.length === 0) {
    const metadata = await engine.executeSql<InsightScanMetadata>(
      `SELECT GROUPING(_fla_source_fields_v1) AS summary_row,
        _fla_source_fields_v1 AS marker,
        MIN(ts_ms >= ${windowStartMs}) AS is_window,
        ${totalsSelect},
        ${markerSelect}
        FROM requests WHERE ts_ms >= ${scanFrom} AND ts_ms < ${end}
        GROUP BY GROUPING SETS ((_fla_source_fields_v1, ts_ms >= ${windowStartMs}), ())
        ORDER BY summary_row DESC LIMIT 258`,
      [], options.signal,
    );
    totals = metadata.filter((row) => Number(row.summary_row) === 1);
    markers = metadata.filter((row) => Number(row.summary_row) === 0);
  } else {
    totals = await engine.executeSql<InsightScanMetadata>(totalsSql, [], options.signal);
    markers = await engine.executeSql<InsightScanMetadata>(markersSql, [], options.signal);
  }
  const requestedCols = body.detectors
    ? new Set(insightScanColumns([], body.detectors))
    : null;
  const colArg = presentCols && presentCols.size > 0
    ? (requestedCols ? new Set([...presentCols].filter((c) => requestedCols.has(c))) : presentCols)
    : requestedCols ?? undefined;
  const baselineReqs = options.baseline ? null : Number(totals[0]?.baseline_observed_requests ?? 0);
  const firstMs = options.baseline ? options.baseline.dataFromMs : totals[0]?.first_ms;
  const hasBaselineEvidence = options.baseline ? firstMs != null : (baselineReqs ?? 0) > 0 && firstMs != null;
  const effectiveFirstMs = !hasBaselineEvidence
    ? null
    : options.earliestLogAtMs != null && Number.isFinite(options.earliestLogAtMs)
      ? Math.min(Number(firstMs), options.earliestLogAtMs)
      : Number(firstMs);
  const historyHours = effectiveFirstMs == null ? 0 : Math.max(0, (windowStartMs - effectiveFirstMs) / 3_600_000);
  const sourceRequirements = new Set(Object.values(GENERATED_INSIGHT_SUMMARY_CONTRACT).flatMap((requirement) => [
    ...requirement.required_fields,
    ...requirement.any?.map(({ field }) => field) ?? [],
  ]));
  sourceRequirements.add(fpCol);
  for (const filter of options.filters) sourceRequirements.add(GENERATED_VIRTUAL_CSV_COLUMNS[filter.field] ?? filter.field);
  const hasReqs = Number(totals[0]?.observed_requests ?? 0) > 0;
  const windowSources = new Set(sourceRequirements);
  const baselineSources = new Set(sourceRequirements);
  const baselineRollup = options.baseline?.rollup;
  const baselineUnsampled = baselineRollup?.present?.has(UNSAMPLED_INSIGHT_COVERAGE) === true;
  const baselineExact = baselineRollup ? isExactWeightedRollup(baselineRollup) : false;
  let windowSamplingUnknown = false;
  let baselineSamplingUnknown = options.baseline ? !(baselineUnsampled || baselineExact) : false;
  let windowStatusUnknown = false;
  let baselineStatusUnknown = options.baseline ? !options.baseline.rollup.present?.has(POSITIVE_STATUS_COVERAGE) : false;
  const invalidJa3 = { window: false, baseline: false };
  const seenFingerprint = { window: false, baseline: false };
  const validFingerprint = {
    window: { ja3: false, ja4: false },
    baseline: { ja3: false, ja4: false },
  };
  if (markers.length > 256) {
    windowSources.clear();
    baselineSources.clear();
    windowSamplingUnknown = true;
    baselineSamplingUnknown = true;
    windowStatusUnknown = true;
    baselineStatusUnknown = true;
    invalidJa3.window = true;
    invalidJa3.baseline = true;
  } else {
    for (const { marker, is_window, null_probs, non_null_probs, invalid_probs, invalid_statuses, invalid_ja3, valid_ja3, valid_ja4, filtered_count } of markers) {
      const enabled = sourceMarkerCompleteProbabilityV2(marker);
      const unknown = enabled == null || (enabled
        ? Number(null_probs) > 0 || Number(invalid_probs) > 0
        : Number(non_null_probs) > 0);
      if (unknown && is_window) windowSamplingUnknown = true;
      if (unknown && !is_window) baselineSamplingUnknown = true;
      if (Number(invalid_statuses) > 0 && is_window) windowStatusUnknown = true;
      if (Number(invalid_statuses) > 0 && !is_window) baselineStatusUnknown = true;
      const covered = sourceFieldsFromMarker(marker, sourceRequirements);
      const target = is_window ? windowSources : baselineSources;
      for (const field of target) if (!covered.has(field)) target.delete(field);
      const period = is_window ? "window" : "baseline";
      invalidJa3[period] ||= Number(invalid_ja3) > 0;
      seenFingerprint[period] ||= Number(filtered_count) > 0;
      validFingerprint[period].ja3 ||= Number(valid_ja3) > 0;
      validFingerprint[period].ja4 ||= Number(valid_ja4) > 0;
    }
  }
  const selectedInputs: Record<string, "ja3" | "ja4"> = {};
  const coveredInputs: Record<string, "ja3" | "ja4"> = {};
  const missingFingerprintValues = new Set<string>();
  for (const definition of alternativeDefs) {
    const needsBaseline = !CURRENT_WINDOW_INSIGHT_DETECTORS.has(definition.id) || definition.id === "content_discovery";
    const covered = (["ja4", "ja3"] as const).filter((field) =>
      windowSources.has(field) && (!needsBaseline || baselineSources.has(field)),
    );
    const selected = covered.includes("ja4")
      && (!seenFingerprint.window || validFingerprint.window.ja4)
      && (!needsBaseline || !seenFingerprint.baseline || validFingerprint.baseline.ja4)
      ? "ja4"
      : covered.includes("ja3") && !invalidJa3.window
        && (!needsBaseline || !invalidJa3.baseline) ? "ja3" : undefined;
    if (selected) selectedInputs[definition.id] = selected;
    else if (covered.length) {
      coveredInputs[definition.id] = covered[0];
      missingFingerprintValues.add(definition.id);
    }
  }
  for (const definition of fingerprintDefs) {
    if (alternativeDefs.includes(definition)) continue;
    const field = fingerprintInputForInsight(definition, fpCol)!;
    const needsBaseline = !options.baseline
      && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(definition.id) || definition.id === "content_discovery");
    if ((seenFingerprint.window && !validFingerprint.window[field])
      || (needsBaseline && seenFingerprint.baseline && !validFingerprint.baseline[field])) {
      missingFingerprintValues.add(definition.id);
    }
  }
  if (Number(totals[0]?.observed_requests ?? 0) > 0
    && (!Number.isFinite(Number(totals[0]?.requests)) || Number(totals[0]?.requests) > Number.MAX_SAFE_INTEGER)) {
    windowSamplingUnknown = true;
  }
  if (Number(totals[0]?.baseline_observed_requests ?? 0) > 0
    && (!Number.isFinite(Number(totals[0]?.baseline_requests)) || Number(totals[0]?.baseline_requests) > Number.MAX_SAFE_INTEGER)) {
    baselineSamplingUnknown = true;
  }
  const windowMin = Number(totals[0]?.window_min_sample_prob ?? 1);
  const baselineMin = options.baseline
    ? (baselineUnsampled ? 1 : baselineExact ? baselineRollup!.minSampleProb! : 1)
    : Number(totals[0]?.baseline_min_sample_prob ?? 1);
  const sampled = !windowSamplingUnknown && (
    windowMin < 1 || (!baselineSamplingUnknown && baselineMin < 1)
  );
  const scope = sampled ? `WITH cloud_insight_scope AS NOT MATERIALIZED (
    SELECT *, 1.0 / (${sampleProb}) AS _sample_weight
    FROM requests WHERE ts_ms >= ${scanFrom} AND ts_ms < ${end} AND (${filters || "TRUE"})
  )` : baseScope;
  const samplingUnknownFor = (id: string) => windowSamplingUnknown || (
    baselineSamplingUnknown && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")
  );
  const sampledFor = (id: string) => windowMin < 1 || (
    baselineMin < 1 && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")
  );
  const weightedSql = (sql: string, ids?: readonly string[]) =>
    sampled && (!ids || ids.some(sampledFor)) ? weightInsightAggregateSql(sql) : sql;
  const statusUnknownFor = (id: string) => (filtersStatus || GENERATED_INSIGHT_SUMMARY_CONTRACT[id]?.required_fields.includes("status"))
    && (windowStatusUnknown || (baselineStatusUnknown
      && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")));
  const missingCoverage = new Set<string>();
  const filterFields = options.filters.map((filter) => GENERATED_VIRTUAL_CSV_COLUMNS[filter.field] ?? filter.field);
  for (const [id, requirement] of Object.entries(GENERATED_INSIGHT_SUMMARY_CONTRACT)) {
    const fields = [...insightSourceFields(id), ...filterFields];
    if (requirement.any?.length || SELECTABLE_FINGERPRINT_INPUT_DETECTORS.has(id)) {
      fields.push(selectedInputs[id] ?? coveredInputs[id] ?? fpCol);
    }
    const windowCovered = fields.every((field) => windowSources.has(field));
    const baselineCovered = options.baseline || (CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery")
      || fields.every((field) => baselineSources.has(field));
    if (!windowCovered || !baselineCovered) missingCoverage.add(id);
  }
  const deferred = options.baseline ? insightsDeferredDetectors(options.baseline.rollup, "baseline", fpCol) : INSIGHTS_DEFERRED;
  const notEvaluated = options.baseline ? insightsSchemaUnevaluatedDetectors(options.baseline.rollup, fpCol) : new Set<string>();
  const rawBaselineDeferred = new Set(options.baseline ? fingerprintDefs.filter((definition) => {
    if (CURRENT_WINDOW_INSIGHT_DETECTORS.has(definition.id) && definition.id !== "content_discovery") return false;
    const chosenFp = selectedInputs[definition.id] ?? fpCol;
    return (
      deferred.has(definition.id) ||
      notEvaluated.has(definition.id) ||
      !hasBaselineFingerprintCoverage(options.baseline!.rollup, definition.id, chosenFp)
    );
  }).map((definition) => definition.id) : []);
  // A window-only join can miss shield legs across the baseline boundary.
  if (options.baseline && (body.detectors || !notEvaluated.has("shield_path_degradation"))) {
    rawBaselineDeferred.add("shield_path_degradation");
  }
  const wanted = (id: string) => !statusUnknownFor(id) && (!samplingUnknownFor(id) || id === "impossible_distance" || id === "origin_retries")
    && !(sampled && sampledFor(id) && SAMPLED_UNEVALUATED.has(id)) && !missingCoverage.has(id)
    && !missingFingerprintValues.has(id) && !rawBaselineDeferred.has(id) && (body.detectors ? body.detectors.includes(id)
    : !(options.baseline && (deferred.has(id) || notEvaluated.has(id))));
  const needsRun = (ids: readonly string[]) =>
    hasReqs && ids.some((id) => wanted(id) && availableIds.has(id) &&
      (historyHours >= Math.min(min_Baseline, baselineHours) || CURRENT_WINDOW_INSIGHT_DETECTORS.has(id)));
  const scan = (
    entry: { build: (t: string, s: string, c?: ReadonlySet<string>) => string; ids: readonly string[] },
    useCols = true,
  ) =>
    needsRun(entry.ids)
      ? engine.executeSql(
        `${scope} SELECT * FROM (${weightedSql(entry.build("cloud_insight_scope", windowStart, useCols ? colArg : undefined), entry.ids)})`,
        [],
        options.signal,
      )
      : Promise.resolve([]);
  const scanTasks: readonly (() => Promise<Record<string, unknown>[]>)[] = [
    () => scan(INSIGHT_SCANS.url),
    () => needsRun(INSIGHT_SCANS.ip.ids)
      ? engine.executeSql(`${scope} SELECT * FROM (${weightedSql(_coalesced_ip_security_aggregates("cloud_insight_scope", windowStart, colArg, Boolean(options.baseline)))})`, [], options.signal)
      : Promise.resolve([]),
    () => INSIGHT_SCANS.fp.ids.some((id) => selectedInputs[id] !== "ja3" && needsRun([id]))
      ? engine.executeSql(`${scope} SELECT * FROM (${weightedSql(_coalesced_fp_aggregates("cloud_insight_scope", windowStart, fpCol, colArg))})`, [], options.signal)
      : Promise.resolve([]),
    () => scan(INSIGHT_SCANS.waf, false),
    () => scan(INSIGHT_SCANS.ost, false),
    () => scan(INSIGHT_SCANS.oip, false),
    () => scan(INSIGHT_SCANS.shield, false),
    () => scan(INSIGHT_SCANS.city, false),
    () => scan(INSIGHT_SCANS.dimension),
    () => scan(INSIGHT_SCANS.asn),
    () => scan(INSIGHT_SCANS.geo),
    () => scan(INSIGHT_SCANS.scalar),
    () => needsRun(INSIGHT_SCANS.asnMetro.ids)
      ? engine.executeSql(`${scope} SELECT * FROM (${weightedSql(_coalesced_asn_metro_aggregates("cloud_insight_scope", windowStart, colArg, Boolean(options.baseline)))})`, [], options.signal)
      : Promise.resolve([]),
    () => scan(INSIGHT_SCANS.staleBrowser),
    () => scan(INSIGHT_SCANS.crawlerDisparity),
    () => needsRun(INSIGHT_SCANS.impossibleDistance.ids)
      ? engine.executeSql(`${baseScope} SELECT * FROM (${_coalesced_impossible_distance_aggregates("cloud_insight_scope", windowStart, selectedInputs.impossible_distance ?? fpCol, colArg)})`, [], options.signal)
      : Promise.resolve([]),
    () => scan(INSIGHT_SCANS.repeatedPatterns),
    () => needsRun(INSIGHT_SCANS.repeatedPatternsFp.ids)
      ? engine.executeSql(`${scope} SELECT * FROM (${weightedSql(_coalesced_cadence_aggregates("cloud_insight_scope", windowStart, selectedInputs.repeated_patterns_fp ?? fpCol, colArg), INSIGHT_SCANS.repeatedPatternsFp.ids)})`, [], options.signal)
      : Promise.resolve([]),
    () => scan(INSIGHT_SCANS.varyFragmentation, false),
    () => scan(INSIGHT_SCANS.ddosDetectionEvents, false),
    () => scan(INSIGHT_SCANS.fastlyErrorSpike, false),
    () => INSIGHT_SCANS.fp.ids.some((id) => selectedInputs[id] && selectedInputs[id] !== fpCol && needsRun([id]))
      ? engine.executeSql(`${scope} SELECT * FROM (${weightedSql(_coalesced_fp_aggregates("cloud_insight_scope", windowStart, "ja3", colArg))})`, [], options.signal)
      : Promise.resolve([]),
  ];
  let scanFailed = false;
  const [
    urlRows, ipRows, fpRows, wafRows, ostRows, oipRows, shieldRows, cityRows, dimensionRows, asnRows, geoRows, scalarRows,
    asnMetroRows, staleBrowserRows, crawlerDisparityRows, impossibleDistanceRows, repeatedPatternsRows, repeatedPatternsFpRows,
    varyFragmentationRows, ddosDetectionEventsRows, fastlyErrorRows,
    alternativeFpRows,
  ] = await mapLimit(scanTasks, INSIGHT_SCAN_CONCURRENCY, async (run) => {
    if (scanFailed) return [];
    try {
      return await run();
    } catch (error) {
      scanFailed = true;
      throw error;
    }
  });
  const summarized = options.baseline && rollupInsightsBaseline(options.baseline, {
    url: urlRows, ip: ipRows, fp: fpRows, waf: wafRows, ost: ostRows, oip: oipRows, shield: shieldRows,
    city: cityRows, dimension: dimensionRows, asn: asnRows, geo: geoRows, scalar: scalarRows,
    asnMetro: asnMetroRows, staleBrowser: staleBrowserRows, crawlerDisparity: crawlerDisparityRows,
    fastlyError: fastlyErrorRows,
  }, fpCol);
  const baselineSource = summarized ? {
    ...summarized.source,
    deferred: new Set([...summarized.source.deferred, ...rawBaselineDeferred]),
    notEvaluated: new Set([...(summarized.source.notEvaluated ?? [])].filter((id) => !rawBaselineDeferred.has(id))),
  } : undefined;
  const envelope = await handleInsights(body, {
    now: new Date(end),
    maskIps: options.maskIps,
    edgeOnly: options.edgeOnly,
    availableColumns: enabledFields,
    availableHistoryHours: historyHours,
    urlAggregateRows: summarized?.rows.url ?? urlRows,
    ipSecurityRows: summarized?.rows.ip ?? ipRows,
    fpAggregateRows: summarized?.rows.fp ?? fpRows,
    fpAggregateRowsByDetector: Object.fromEntries(
      INSIGHT_SCANS.fp.ids.filter((id) => selectedInputs[id] && selectedInputs[id] !== fpCol).map((id) => [id, alternativeFpRows]),
    ),
    selectedInputByDetector: selectedInputs,
    wafSignalRows: summarized?.rows.waf ?? wafRows,
    originStatusRows: summarized?.rows.ost ?? ostRows,
    originIpRows: summarized?.rows.oip ?? oipRows,
    shieldRouteRows: summarized?.rows.shield ?? shieldRows,
    cityAggregateRows: summarized?.rows.city ?? cityRows,
    dimensionAggregateRows: summarized?.rows.dimension ?? dimensionRows,
    asnAggregateRows: summarized?.rows.asn ?? asnRows,
    geoLatencyRows: summarized?.rows.geo ?? geoRows,
    scalarAggregateRows: summarized?.rows.scalar ?? scalarRows,
    asnMetroRows: summarized?.rows.asnMetro ?? asnMetroRows,
    staleBrowserRows: summarized?.rows.staleBrowser ?? staleBrowserRows,
    crawlerDisparityRows: summarized?.rows.crawlerDisparity ?? crawlerDisparityRows,
    impossibleDistanceRows,
    repeatedPatternsRows,
    repeatedPatternsFpRows,
    varyFragmentationRows,
    ddosDetectionEventsRows,
    fastlyErrorRows: summarized?.rows.fastlyError ?? fastlyErrorRows,
    windowTotalRequests: Number(totals[0]?.[sampled && !windowSamplingUnknown ? "requests" : "observed_requests"] ?? 0),
    baselineTotalRequests: summarized?.baselineRequests ?? Number(totals[0]?.[sampled && !baselineSamplingUnknown ? "baseline_requests" : "baseline_observed_requests"] ?? 0),
    ...(sampled ? { sampling: { weighted: true, min_sample_prob: Math.min(windowMin, baselineSamplingUnknown ? 1 : baselineMin) } } : {}),
    baselineSource,
  });
  // A follow-up's projection hides the columns other detectors need; only its own count.
  const unavailable = availability.unavailable.filter((d) => !body.detectors || body.detectors.includes(d.id));
  envelope.insights = envelope.insights.map((card) => rawBaselineDeferred.has(card.id) && card.placeholder ? card
    : missingCoverage.has(card.id) ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: source field coverage is unknown for this range.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "source_coverage" as const },
  } : missingFingerprintValues.has(card.id) ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: fingerprint input values are missing or invalid for this range.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "value_coverage" as const },
  } : statusUnknownFor(card.id) && (windowStatusUnknown || !options.baseline || body.detectors) ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: response status values are missing, invalid, or not verifiable for this range.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "value_coverage" as const },
  } : card.id === "origin_retries" && windowSamplingUnknown && card.items.length > 0 ? {
    ...card,
    summary: "Origin retries were observed; counts are lower bounds because capture sampling is unknown.",
    items: card.items.map((item) => ({
      ...item,
      current_val: Number(item.meta.samples),
      unit: "observed requests with retries",
    })),
  } : (samplingUnknownFor(card.id) || (card.id === "impossible_distance" && windowMin < 1))
    && (card.id !== "impossible_distance" || card.items.length === 0) ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: capture sampling is unknown for this range.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "sampling" as const },
  } : sampled && sampledFor(card.id) && SAMPLED_UNEVALUATED.has(card.id) ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: this detector requires statistics that are not weighted for sampled requests.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "sampling" as const },
  } : sampled && sampledFor(card.id) && card.severity === "clean" ? {
    ...card,
    severity: "info" as const,
    summary: "Not evaluated: sampled observations cannot rule out this detector.",
    items: [],
    placeholder: false,
    not_evaluated: { reason: "sampling" as const },
  } : card);
  const unevaluated = envelope.insights
    .filter((card): card is InsightCard & { not_evaluated: NonNullable<InsightCard["not_evaluated"]> } =>
      card.not_evaluated !== undefined)
    .map((card) => ({ id: card.id, ...card.not_evaluated }));
  const observedDistance = (windowSamplingUnknown || windowMin < 1)
    && envelope.insights.some((card) => card.id === "impossible_distance" && card.items.length > 0);
  const observedRetries = windowSamplingUnknown
    && envelope.insights.some((card) => card.id === "origin_retries" && card.items.length > 0);
  return {
    ...envelope,
    window_total_requests: Math.round(envelope.window_total_requests),
    ...(windowSamplingUnknown ? {
      _approx: true,
      _approx_note: "Request totals cover observed logs only; capture sampling is unknown.",
    } : {}),
    ...(observedDistance || observedRetries ? {
      _approx: true,
      _approx_note: windowSamplingUnknown
        ? "Findings and counts cover observed requests only; capture sampling is unknown."
        : "Impossible-distance findings and counts cover observed requests only.",
      estimates: {
        approximate: envelope.estimates?.approximate ?? [],
        deferred: envelope.estimates?.deferred ?? [],
        lower_bound: [...new Set([
          ...(envelope.estimates?.lower_bound ?? []),
          ...(observedDistance ? ["impossible_distance"] : []),
          ...(observedRetries ? ["origin_retries"] : []),
        ])],
      },
    } : {}),
    ...(summarized ? {
      rollup: summarized.meta,
      deferred_detectors: envelope.insights.filter((card) => card.placeholder).map((card) => card.id),
    } : {}),
    ...(unevaluated.length ? { unevaluated_detectors: unevaluated } : {}),
    unsupported_detectors: unavailable.filter((d) => d.reason === "cloud_detector_unsupported")
      .map(({ id, reason }) => ({ id, reason })),
    unavailable_detectors: unavailable,
  };
}

/**
 * The envelope of a detector follow-up whose raw scan exceeds the browser
 * budget: each requested detector comes back as a finished card
 * saying it was not evaluated and why, so the rest of the page still renders.
 */
export function insightsOverBudget(
  body: InsightsRequest & { end_time?: string },
  detail: CloudBudgetDetail,
  options?: { budgetExhausted?: boolean; remaining?: boolean; totalBudgetBytes?: number },
) {
  const { windowHours, baselineHours, end, windowStart, start } = resolveInsightWindow({
    ...body, clamp_end: body.clamp_end ?? body.end_time,
  });
  const ids = body.detectors ?? [];
  const summary = options?.budgetExhausted
    ? `Not evaluated: the ${formatBudgetAmount("bytes", options.totalBudgetBytes ?? detail.limit)
      } browser scan budget was exhausted by earlier scans; choose a shorter window or baseline.`
    : `Not evaluated: this range needs ${formatBudgetNeed(detail)
      } of raw logs but the ${options?.remaining ? "remaining " : ""}browser scan budget is ${
      formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter window or baseline.`;
  const notEvaluated = { reason: "scan_budget" as const, ...detail };
  const cards: InsightCard[] = INSIGHT_DEFINITIONS.filter((d) => ids.includes(d.id)).map((d) => ({
    id: d.id, title: d.title, description: d.description, category: d.category,
    severity: "info", summary, items: [], placeholder: false, not_evaluated: notEvaluated,
  }));
  return {
    ...build_insights_envelope(cards, new Date(windowStart).toISOString(), new Date(end).toISOString(),
      new Date(start).toISOString(), new Date(windowStart).toISOString(), windowHours, baselineHours),
    unevaluated_detectors: cards.map(({ id }) => ({ id, ...notEvaluated })),
  };
}

function selectInsightBucketMs(totalHours: number): number {
  if (totalHours <= 2) return 60_000;
  if (totalHours <= 12) return 300_000;
  if (totalHours <= 48) return 900_000;
  if (totalHours <= 168) return 3_600_000;
  if (totalHours <= 720) return 14_400_000;
  return 86_400_000;
}

export async function queryCloudCacheCollapse(
  body: CacheCollapseDetailRequest,
  options: { signal: AbortSignal; maskIps: boolean; engine?: DuckDBReadContext },
) {
  const engine = options.engine ?? getDuckDBEngine().readContext();
  const { end, start, windowStart } = resolveInsightWindow(body);
  const bucketMs = selectInsightBucketMs((end - start) / 3_600_000);
  const where = `url = ${duckSqlString(body.url)} AND ts_ms >= ${start} AND ts_ms < ${end}`;
  const [rates, timelineRows, missRows] = await Promise.all([
    engine.executeSql(`SELECT
      COUNT(*) FILTER (WHERE ts_ms >= ${windowStart}) AS w_total,
      COUNT(*) FILTER (WHERE ts_ms < ${windowStart}) AS b_total,
      ${["w", "b"].flatMap((side) => (["hit", "miss", "pass"] as const).map((outcome) =>
        `COUNT(*) FILTER (WHERE ts_ms ${side === "w" ? ">=" : "<"} ${windowStart} AND ${cacheOutcomeInSql("cache", [outcome])}) AS ${side}_${outcome === "hit" ? "hits" : outcome}`,
      )).join(", ")} FROM requests WHERE ${where}`, [], options.signal),
    engine.executeSql(`SELECT epoch_ms((ts_ms // ${bucketMs}) * ${bucketMs})::VARCHAR AS bucket,
      COUNT(*) AS total_requests, COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["hit"])}) AS real_hits,
      COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["miss"])}) AS misses
      FROM requests WHERE ${where} GROUP BY 1 ORDER BY 1`, [], options.signal),
    engine.executeSql(`SELECT timestamp::VARCHAR AS timestamp, cache, pop, ip, status FROM requests
      WHERE ${where} AND ${cacheOutcomeInSql("cache", ["miss"])}
      ORDER BY ts_ms DESC LIMIT 50`, [], options.signal),
  ]);
  type Context = NonNullable<Parameters<typeof handleCacheCollapseDetail>[1]>;
  return handleCacheCollapseDetail(body, {
    maskIps: options.maskIps,
    rates: rates[0] as Context["rates"],
    timelineRows: timelineRows as Context["timelineRows"],
    missRows: missRows as Context["missRows"],
  });
}
