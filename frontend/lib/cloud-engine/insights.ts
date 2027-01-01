/**
 * Cloud Engine handlers for Page 15 Automated Anomaly Insights (`/insights`):
 * - `POST /api/insights`
 * - `GET /api/insight-availability` (`/api/insight-availability/{service_id}`)
 * - `POST /api/insights/cache-collapse-detail`
 *
 * The complete catalog is not a claim of Cloud implementation support.
 * Availability requires both a local detector and its actual Parquet columns.
 */

import { escapeSqlLiteral, requireSafeIdent } from "./sql-validator";
import type { InsightsBaselineSource } from "./insights-rollup";
import type { Schema } from "@/types/api";
import type { ProductRole } from "@/types/product-role";
import { formatAsnDisplayLabel, loadAsnNames } from "./asn-names";
import { loadWellKnownBots } from "./bots/classify";
import { createBotDisplayResolver } from "./bots/summarize";
import { maskIp } from "./pii-mask";
import { cacheOutcomeInSql, cacheRatio, cacheRatioCounts } from "./cache-state";
import { GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../generated/catalogMeta.generated";
import popCoordinates from "../../../catalog_data/pop_locations.json";
import catalogData from "../../../catalog_data/catalogs.json";

export const INSIGHTS_ROLLUP_MIN_COVERAGE = 0.8;
export const min_Baseline = 24;

export const COALESCED_SCAN_NAMES = [
  "_coalesced_city_aggregates",
  "_coalesced_url_aggregates",
  "_coalesced_ip_security_aggregates",
  "_coalesced_fp_aggregates",
  "_coalesced_dim_aggregates",
  "_coalesced_geo_latency_aggregates",
  "_coalesced_asn_aggregates",
  "_coalesced_scalar_aggregates",
] as const;

export type CoalescedScanName = (typeof COALESCED_SCAN_NAMES)[number];

export type InsightCategory =
  | "origin"
  | "security"
  | "traffic"
  | "edge"
  | "network";

export interface InsightDefinitionMeta {
  id: string;
  category: InsightCategory;
  title: string;
  description: string;
  required_fields: string[];
  required_any_fields?: string[];
  required_groups: string[];
  result_limit?: number;
}

/** Complete catalog of anomaly insight detectors shared with the backend. */
export const INSIGHT_DEFINITIONS =
  catalogData.insight_definitions.map(({ cloud_rollup: _rollup, ...definition }) => definition) as readonly InsightDefinitionMeta[];

export const INSIGHT_CARDS = INSIGHT_DEFINITIONS;

export const CLOUD_INSIGHT_DETECTORS: ReadonlySet<string> = new Set([
  "error_spikes", "credential_enumeration", "content_discovery",
  "botnet_grouping", "cipher_spread", "waf_signal_spikes",
  "origin_error_rate", "origin_ip_failure", "shield_path_degradation",
  "city_surges", "city_error_spikes", "city_latency_regressions", "new_city_traffic",
  "new_country_traffic", "latency_regression", "asn_concentration", "proxy_surge",
  "ua_monoculture", "cache_collapse", "cacheability_regression", "tail_latency",
  "referer_monoculture", "method_drift", "new_asn_traffic", "asn_hosting_shift",
  "pop_latency_regression", "http3_fallback", "cache_hit_cliff", "cache_ttl_mismatch",
  "origin_retries", "region_latency", "origin_latency_spike", "request_size_anomaly",
  "timeout_split", "payload_compression_regression", "network_asn_health",
  "asn_metro_performance", "connection_type_mix", "image_optimization_opportunities",
  "metro_delivery_degradation", "new_probe_urls", "stale_browser_version",
  "connection_abuse", "crawler_disparity", "impossible_distance",
  "low_and_slow", "orphaned_deep_crawl", "repeated_patterns",
  "repeated_patterns_fp", "residential_fingerprint_dispersion", "session_harvesting",
  "vary_fragmentation", "ddos_detection_events", "fastly_error_spike",
]);

export const SELECTABLE_FINGERPRINT_INPUT_DETECTORS: ReadonlySet<string> = new Set([
  "botnet_grouping", "impossible_distance", "repeated_patterns_fp",
]);

export function fingerprintInputForInsight(
  definition: InsightDefinitionMeta, preferred: "ja3" | "ja4",
): "ja3" | "ja4" | null {
  const required = definition.required_fields.find((field): field is "ja3" | "ja4" => field === "ja3" || field === "ja4");
  return required ?? (SELECTABLE_FINGERPRINT_INPUT_DETECTORS.has(definition.id) ? preferred : null);
}

export function insightSourceFields(id: string): string[] {
  const fields = GENERATED_INSIGHT_SUMMARY_CONTRACT[id].required_fields;
  return id === "impossible_distance" ? fields.filter((field) => field !== "is_shield") : fields;
}

export const CURRENT_WINDOW_INSIGHT_DETECTORS: ReadonlySet<string> = new Set([
  "content_discovery",
  "tail_latency",
  "origin_ip_failure",
  "cache_ttl_mismatch",
  "origin_retries",
  "image_optimization_opportunities",
  "impossible_distance",
  "repeated_patterns",
  "repeated_patterns_fp",
  "vary_fragmentation",
  "ddos_detection_events",
]);

export function _coalesced_city_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT "city", "region", "country", status, elapsed,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE "city" IS NOT NULL AND "city" != ''
    )
    SELECT "city", "region", "country",
      COUNT(*) FILTER (WHERE is_w) AS w_cnt,
      COUNT(*) FILTER (WHERE is_b) AS b_cnt,
      COUNT(elapsed) FILTER (WHERE is_w) AS w_lat_total,
      COUNT(elapsed) FILTER (WHERE is_b) AS b_lat_total,
      SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END) FILTER (WHERE is_w) AS w_errors_4xx,
      SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END) FILTER (WHERE is_b) AS b_errors_4xx,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0 AS w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_b AND elapsed IS NOT NULL) / 1000.0 AS b_p95
    FROM base
    GROUP BY "city", "region", "country"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 5
  `;
}

function optNumCol(columns: ReadonlySet<string> | undefined, col: string): string {
  return !columns || columns.has(col) ? `"${col}"` : `CAST(NULL AS DOUBLE) AS "${col}"`;
}

function optStrCol(columns: ReadonlySet<string> | undefined, col: string): string {
  return !columns || columns.has(col) ? `"${col}"` : `'' AS "${col}"`;
}

export function _coalesced_url_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  const compUrlsQuery = !columns || (columns.has("url") && columns.has("resp_header_content_encoding"))
    ? `regexp_matches(base."url", '\\.js|\\.css|\\.html|\\.json|\\.svg|\\.xml|\\.txt', 'i')`
    : `FALSE`;
  const urlWhere = !columns || columns.has("url") ? `"url" IS NOT NULL AND "url" != ''` : "TRUE";
  return `
    WITH base AS (
      SELECT ${optStrCol(columns, "url")}, ${optNumCol(columns, "status")}, ${optStrCol(columns, "cache")},
        ${optNumCol(columns, "elapsed")}, ${optNumCol(columns, "resp_bytes")}, ${optStrCol(columns, "ua")},
        ${optNumCol(columns, "ttl")}, ${optNumCol(columns, "hits")}, ${optNumCol(columns, "age")}, ${optNumCol(columns, "oretries")},
        (NOT regexp_matches(lower(COALESCE(${!columns || columns.has("resp_header_content_encoding") ? `"resp_header_content_encoding"` : "NULL::VARCHAR"}, '')), 'gzip|br|zstd|deflate') AND ${!columns || columns.has("resp_header_content_encoding") ? "TRUE" : "FALSE"}) AS uncompressed,
        CASE WHEN regexp_matches(lower(COALESCE(${!columns || columns.has("ua") ? `"ua"` : "''"}, '')), 'mobile|android|iphone|ipad') THEN 1.0 ELSE 0.0 END AS is_mobile,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE ${urlWhere}
    )
    SELECT base."url",
      COUNT(*) FILTER (WHERE is_w) AS w_total,
      COUNT(*) FILTER (WHERE is_b) AS b_total,
      COUNT(elapsed) FILTER (WHERE is_w) AS w_lat_total,
      COUNT(elapsed) FILTER (WHERE is_b) AS b_lat_total,
      SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) FILTER (WHERE is_w) AS w_5xx,
      SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) FILTER (WHERE is_b) AS b_5xx,
      SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END) FILTER (WHERE is_w) AS w_4xx,
      regexp_matches(base."url", '${NEW_PROBE_PATTERN}') AS is_probe,
      ((lower(base."url") LIKE '%.jpg%' OR lower(base."url") LIKE '%.jpeg%' OR lower(base."url") LIKE '%.png%' OR lower(base."url") LIKE '%.gif%')
        AND lower(base."url") NOT LIKE '%auto=webp%' AND lower(base."url") NOT LIKE '%format=auto%'
        AND lower(base."url") NOT LIKE '%format=webp%' AND lower(base."url") NOT LIKE '%format=avif%') AS is_img,
      COUNT(*) FILTER (WHERE is_w AND status = 200) AS img_w_cnt,
      SUM(resp_bytes) FILTER (WHERE is_w AND status = 200) AS img_w_bytes,
      AVG(resp_bytes) FILTER (WHERE is_w AND status = 200) AS img_w_avg_bytes,
      SUM(is_mobile) FILTER (WHERE is_w AND status = 200) AS img_w_mobile,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["hit"])}) AS w_hits,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["hit"])}) AS b_hits,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["miss"])}) AS w_miss,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["miss"])}) AS b_miss,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql("cache", ["pass"])}) AS w_pass,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql("cache", ["pass"])}) AS b_pass,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0 AS w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_b AND elapsed IS NOT NULL) / 1000.0 AS b_p95,
      ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0, 0) AS w_p99,
      ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0, 0) AS w_p50,
      ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / NULLIF(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL), 0), 1) AS w_tail_ratio,
      CASE WHEN ${compUrlsQuery} THEN COUNT(*) FILTER (WHERE is_w AND status = 200 AND resp_bytes >= 1024 AND uncompressed) ELSE 0 END AS pcr_w_uncomp,
      CASE WHEN ${compUrlsQuery} THEN COUNT(*) FILTER (WHERE is_w AND status = 200 AND resp_bytes >= 1024) ELSE 0 END AS pcr_w_total,
      CASE WHEN ${compUrlsQuery} THEN COUNT(*) FILTER (WHERE is_b AND status = 200 AND resp_bytes >= 1024 AND uncompressed) ELSE 0 END AS pcr_b_uncomp,
      CASE WHEN ${compUrlsQuery} THEN COUNT(*) FILTER (WHERE is_b AND status = 200 AND resp_bytes >= 1024) ELSE 0 END AS pcr_b_total,
      COUNT(*) FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_cnt,
      AVG("ttl") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_ttl,
      AVG("hits") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_hits,
      AVG("age") FILTER (WHERE is_w AND "ttl" IS NOT NULL AND "ttl" > 0 AND "hits" IS NOT NULL AND "age" IS NOT NULL) AS ttl_w_avg_age,
      COUNT(*) FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_cnt,
      AVG("oretries") FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_avg,
      MAX("oretries") FILTER (WHERE is_w AND "oretries" > 0) AS oret_w_max
    FROM base
    GROUP BY base."url"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 3
      OR (regexp_matches(base."url", '${NEW_PROBE_PATTERN}') AND COUNT(*) FILTER (WHERE is_w) > 0 AND COUNT(*) FILTER (WHERE is_b) = 0)
      OR (
        (lower(base."url") LIKE '%.jpg%' OR lower(base."url") LIKE '%.jpeg%' OR lower(base."url") LIKE '%.png%' OR lower(base."url") LIKE '%.gif%')
        AND lower(base."url") NOT LIKE '%auto=webp%' AND lower(base."url") NOT LIKE '%format=auto%'
        AND lower(base."url") NOT LIKE '%format=webp%' AND lower(base."url") NOT LIKE '%format=avif%'
        AND COALESCE(SUM(resp_bytes) FILTER (WHERE is_w AND status = 200), 0) > 524288
      )
  `;
}

/** The minimum distinct window IPs `botnet_grouping` needs to fire. */
export const BOTNET_MIN_WINDOW_IPS = 5;

/** The window denials (credential_enumeration) or 404s (content_discovery) an IP needs to fire. */
export const IP_DETECTOR_MIN_HITS = 20;

/**
 * Authentication-path tokens, matched ASCII case-insensitively like the summaries' `ins_ip`
 * (RE2's `i` flag would also fold U+212A to `k` and U+017F to `s`).
 */
const AUTH_PATH_PATTERN = "login|signin|sign-in|log-in|auth|oauth|openid|token|sso|saml|session|account|password|passwd|passwrd|credential|xmlrpc|mfa|otp|2fa|verify"
  .replace(/[a-z]/g, (c) => `[${c}${c.toUpperCase()}]`);

export const NEW_PROBE_PATTERN = [
  "admin", "\\.env", "\\.git", "wp-", "phpmyadmin", "config", "backup", "shell",
  "passwd", "xmlrpc", "actuator", "console", "cgi-bin", "\\.php", "\\.asp",
  "\\.\\./\\.\\./", "swagger", "api-docs", "graphql", "debug",
].join("|").replace(/[a-z]/g, (c) => `[${c}${c.toUpperCase()}]`);

const REPEATED_BOT_UA_PATTERN = [
  "googlebot", "bingbot", "slurp", "duckduckbot", "baiduspider", "yandexbot", "applebot",
  "uptimerobot", "pingdom", "statuscake", "datadoghq", "newrelic", "ahrefsbot", "semrushbot",
  "gptbot", "claudebot", "ccbot", "facebookexternalhit", "bot", "crawler", "spider", "monitor",
].join("|").replace(/[a-z]/g, (c) => `[${c}${c.toUpperCase()}]`);

export function _coalesced_ip_security_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
  windowOnly = false,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  const hasEdgeSid = !columns || columns.has("edge_sid");
  const csExpr = hasEdgeSid ? `NULLIF("edge_sid", '') AS cs` : `CAST(NULL AS VARCHAR) AS cs`;
  const hasIp = !columns || columns.has("ip");
  const hasUrl = !columns || columns.has("url");
  const ipWhere = hasIp ? `"ip" IS NOT NULL AND "ip" != ''` : "TRUE";
  const baseBody = hasUrl
    ? `
    WITH distinct_urls AS (
      SELECT "url",
        regexp_matches("url", '${NEW_PROBE_PATTERN}') AS is_sensitive,
        regexp_matches("url", '${AUTH_PATH_PATTERN}') AS is_auth,
        ("url" LIKE '/%/%/%' AND "url" NOT LIKE '%.%') AS is_deep
      FROM (SELECT DISTINCT "url" FROM ${tbl} WHERE "url" IS NOT NULL AND "url" != '')
    ),
    base AS (
      SELECT ${hasIp ? 't."ip"' : "'' AS \"ip\""}, t."url", ${optNumCol(columns, "status")},
        ${optStrCol(columns, "referer")},
        ${optNumCol(columns, "req_header_bytes")},
        ${optNumCol(columns, "conn_requests")},
        ${csExpr.replace(/"edge_sid"/g, 't."edge_sid"')},
        (epoch_ms(t."timestamp") // 1000)::BIGINT AS sec,
        COALESCE(u.is_sensitive, FALSE) AS is_sensitive,
        COALESCE(u.is_auth, FALSE) AS is_auth,
        COALESCE(u.is_deep, FALSE) AS is_deep,
        (t.timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (t.timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl} t
      LEFT JOIN distinct_urls u ON t."url" = u."url"
      WHERE ${hasIp ? 't."ip" IS NOT NULL AND t."ip" != \'\'' : "TRUE"}
    )`
    : `
    WITH base AS (
      SELECT ${optStrCol(columns, "ip")}, '' AS "url", ${optNumCol(columns, "status")},
        ${optStrCol(columns, "referer")},
        ${optNumCol(columns, "req_header_bytes")},
        ${optNumCol(columns, "conn_requests")},
        ${csExpr},
        (epoch_ms("timestamp") // 1000)::BIGINT AS sec,
        FALSE AS is_sensitive,
        FALSE AS is_auth,
        FALSE AS is_deep,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE ${ipWhere}
    )`;
  return `${baseBody}
    SELECT "ip",
      COUNT(*) FILTER (WHERE is_sensitive) AS ls_hits,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_sensitive) AS ls_distinct,
      MIN(sec) FILTER (WHERE is_sensitive) AS ls_min_sec,
      MAX(sec) FILTER (WHERE is_sensitive) AS ls_max_sec,
      COUNT(*) FILTER (WHERE is_w AND is_auth AND status IN (401, 403)) AS ce_w_denied,
      COUNT(*) FILTER (WHERE is_b AND is_auth AND status IN (401, 403)) AS ce_b_denied,
      COUNT(*) FILTER (WHERE is_w AND is_auth) AS ce_w_attempts,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND is_auth) AS ce_w_paths,
      COUNT(*) FILTER (WHERE is_w) AS w_total,
      COUNT(*) FILTER (WHERE is_b) AS b_total,
      COUNT(*) FILTER (WHERE is_w AND status = 404) AS cd_w_404,
      COUNT(*) FILTER (WHERE is_b AND status = 404) AS cd_b_404,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND status = 404) AS cd_distinct_404,
      AVG("req_header_bytes") FILTER (WHERE is_w) AS rsa_w_avg,
      AVG("req_header_bytes") FILTER (WHERE is_b) AS rsa_b_avg,
      COUNT(*) FILTER (WHERE is_w AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_w_reqs,
      COUNT(DISTINCT NULLIF("url", '')) FILTER (WHERE is_w AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_w_urls,
      COUNT(*) FILTER (WHERE is_b AND is_deep AND ("referer" IS NULL OR "referer" = '' OR "referer" = '-')) AS odc_b_reqs,
      COUNT(DISTINCT cs) FILTER (WHERE is_w AND cs IS NOT NULL AND cs != '') AS sh_w_sessions,
      COUNT(*) FILTER (WHERE is_w AND cs IS NOT NULL AND cs != '') AS sh_w_reqs,
      COUNT(DISTINCT cs) FILTER (WHERE is_b AND cs IS NOT NULL AND cs != '') AS sh_b_sessions,
      COUNT(*) FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_cnt,
      MAX("conn_requests") FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_max,
      AVG("conn_requests") FILTER (WHERE is_w AND "conn_requests" > 0) AS ca_w_avg,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "conn_requests") FILTER (WHERE is_b AND "conn_requests" > 0) AS ca_b_p95
    FROM base
    GROUP BY "ip"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 5 OR COUNT(*) FILTER (WHERE is_sensitive) >= ${windowOnly ? 1 : 5}
  `;
}

export function _coalesced_fp_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  fpCol: "ja4" | "ja3" = "ja4",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const fpIdent = fpCol === "ja3" ? '"ja3"' : '"ja4"';
  const fpExpr = !columns || columns.has(fpCol) ? `${fpIdent} AS fp` : `'' AS fp`;
  const hasIp = !columns || columns.has("ip");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT ${fpExpr},
        ${!columns || columns.has("tls_ciphers_sha") ? '"tls_ciphers_sha" AS cipher' : `'' AS cipher`},
        ${hasIp ? '"ip"' : `'' AS "ip"`},
        ${optNumCol(columns, "asn")},
        ${optStrCol(columns, "p_type")},
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
    )
    SELECT fp, cipher,
      COUNT(DISTINCT "ip") FILTER (WHERE is_w) AS w_ips,
      COUNT(*) FILTER (WHERE is_w) AS w_reqs,
      COUNT(DISTINCT "ip") FILTER (WHERE is_b) AS b_ips,
      COUNT(DISTINCT "ip") FILTER (WHERE is_w AND fp IS NOT NULL AND fp != '' AND ("p_type" IS NULL OR "p_type" != 'hosting')) AS rfd_w_ips,
      COUNT(DISTINCT "asn") FILTER (WHERE is_w AND fp IS NOT NULL AND fp != '' AND ("p_type" IS NULL OR "p_type" != 'hosting')) AS rfd_w_asns,
      COUNT(*) FILTER (WHERE is_w AND fp IS NOT NULL AND fp != '' AND ("p_type" IS NULL OR "p_type" != 'hosting')) AS rfd_w_reqs,
      COUNT(DISTINCT "ip") FILTER (WHERE is_b AND fp IS NOT NULL AND fp != '' AND ("p_type" IS NULL OR "p_type" != 'hosting')) AS rfd_b_ips,
      COUNT(DISTINCT "asn") FILTER (WHERE is_b AND fp IS NOT NULL AND fp != '' AND ("p_type" IS NULL OR "p_type" != 'hosting')) AS rfd_b_asns
    FROM base
    GROUP BY GROUPING SETS ((fp), (cipher))
  `;
}

export function _coalesced_waf_signal_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH waf_combos AS (
      SELECT "waf_sig",
        COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS w_cnt,
        COUNT(*) FILTER (WHERE timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS b_cnt
      FROM ${tbl}
      WHERE "waf_sig" IS NOT NULL AND "waf_sig" != ''
      GROUP BY "waf_sig"
    ),
    unrolled AS (
      SELECT trim(unnest(string_split("waf_sig", ','))) AS signal, w_cnt, b_cnt
      FROM waf_combos
    )
    SELECT signal,
      CAST(SUM(w_cnt) AS BIGINT) AS w_cnt,
      CAST(SUM(b_cnt) AS BIGINT) AS b_cnt
    FROM unrolled
    WHERE signal != ''
      AND upper(signal) NOT IN ('BOT-ANALYSIS', 'DATACENTER', 'SITE-FLAGGED-IP', 'TOR-EXIT', 'CORPORATE-PROXY', 'RESIDENTIAL-PROXY', 'PUBLIC-PROXY', 'VPN')
      AND NOT starts_with(upper(signal), 'VERIFIED-BOT')
      AND NOT starts_with(upper(signal), 'SUSPECTED-')
      AND NOT starts_with(upper(signal), 'SITE.')
    GROUP BY signal
  `;
}

const EXCLUDED_WAF_SIGNAL_EXACT = new Set([
  "BOT-ANALYSIS",
  "DATACENTER",
  "SITE-FLAGGED-IP",
  "TOR-EXIT",
  "CORPORATE-PROXY",
  "RESIDENTIAL-PROXY",
  "PUBLIC-PROXY",
  "VPN",
]);

const EXCLUDED_WAF_SIGNAL_PREFIXES = [
  "VERIFIED-BOT",
  "SUSPECTED-",
  "SITE.",
] as const;

export function isExcludedWafSignal(raw: string): boolean {
  const signal = raw.trim().toUpperCase();
  return !signal
    || EXCLUDED_WAF_SIGNAL_EXACT.has(signal)
    || EXCLUDED_WAF_SIGNAL_PREFIXES.some((prefix) => signal.startsWith(prefix));
}

export function filterWafAttackSignals(rawTags: string): string[] {
  return rawTags
    .split(",")
    .map((tag) => tag.trim())
    .filter((tag) => !isExcludedWafSignal(tag));
}

export function _coalesced_vary_fragmentation_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    SELECT
      "url",
      "resp_vary",
      COUNT(*) AS total,
      COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["hit"])}) AS hits,
      COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache", ["hit", "miss"])}) AS cacheable
    FROM ${tbl}
    WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)
      AND "resp_vary" IS NOT NULL AND "resp_vary" != ''
      AND (
        "resp_vary" = '*'
        OR LOWER("resp_vary") LIKE '%cookie%'
        OR LOWER("resp_vary") LIKE '%user-agent%'
      )
    GROUP BY "url", "resp_vary"
    HAVING COUNT(*) >= 20
    ORDER BY total DESC
    LIMIT 15
  `;
}

export function _coalesced_ddos_events_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    SELECT
      strftime(epoch_ms(CAST(FLOOR(epoch_ms(timestamp) / 300000) * 300000 AS BIGINT)), '%Y-%m-%dT%H:%M:%SZ') AS bucket,
      COUNT(*) FILTER (WHERE "ddos_detected" = TRUE) AS ddos_reqs,
      COUNT(*) AS total
    FROM ${tbl}
    WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)
    GROUP BY bucket
    HAVING COUNT(*) FILTER (WHERE "ddos_detected" = TRUE) >= 1
    ORDER BY ddos_reqs DESC
    LIMIT 15
  `;
}

export function _coalesced_fastly_error_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    SELECT
      "fastly_error",
      COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS w_cnt,
      COUNT(*) FILTER (WHERE timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS b_cnt
    FROM ${tbl}
    WHERE "fastly_error" IS NOT NULL AND "fastly_error" != ''
    GROUP BY "fastly_error"
    HAVING COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) >= 5
    ORDER BY w_cnt DESC
    LIMIT 15
  `;
}

export function _coalesced_origin_status_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    SELECT "ost" AS status,
      COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS w_cnt,
      COUNT(*) FILTER (WHERE timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS b_cnt
    FROM ${tbl}
    WHERE "ost" IS NOT NULL
    GROUP BY "ost"
  `;
}

export function _coalesced_origin_ip_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    SELECT "oip",
      COUNT(*) AS requests,
      COUNT(*) FILTER (WHERE "ost" >= 500) AS ost_5xx
    FROM ${tbl}
    WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)
      AND "oip" IS NOT NULL AND "oip" != '' AND "oip" != '-' AND "ost" IS NOT NULL
    GROUP BY "oip"
    HAVING COUNT(*) >= 10
  `;
}

export function _coalesced_shield_route_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH logs AS (
      SELECT "rid", "prid", "pop", "ottfb", "edge", timestamp
      FROM ${tbl}
      WHERE ottfb IS NOT NULL
    ),
    edge_logs AS (
      SELECT rid, pop, ottfb, timestamp
      FROM logs
      WHERE edge = true AND rid IS NOT NULL AND rid != ''
    ),
    shield_logs AS (
      SELECT prid, pop, ottfb
      FROM logs
      WHERE edge = false AND prid IS NOT NULL AND prid != ''
    ),
    joined AS (
      SELECT e.pop AS edge_pop, s.pop AS shield_pop,
        (e.ottfb - s.ottfb) / 1000.0 AS transit_ms,
        e.timestamp
      FROM edge_logs e
      INNER JOIN shield_logs s ON s.prid = e.rid
    )
    SELECT edge_pop, shield_pop,
      COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS w_cnt,
      PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY transit_ms) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS w_p50,
      PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY transit_ms) FILTER (WHERE timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS b_p50
    FROM joined
    GROUP BY edge_pop, shield_pop
    HAVING COUNT(*) FILTER (WHERE timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) >= 5
  `;
}

export function _coalesced_dim_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT ${optStrCol(columns, "country")}, ${optStrCol(columns, "p_type")},
        ${optStrCol(columns, "method")}, ${optStrCol(columns, "referer")},
        ${optStrCol(columns, "ua")}, ${optStrCol(columns, "c_type")},
        ${optStrCol(columns, "c_speed")},
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
    )
    SELECT "country", "p_type", "method", "referer", "ua", "c_type", "c_speed",
      CASE WHEN GROUPING("country") = 0 THEN 'country'
        WHEN GROUPING("p_type") = 0 THEN 'p_type'
        WHEN GROUPING("method") = 0 THEN 'method'
        WHEN GROUPING("referer") = 0 THEN 'referer'
        WHEN GROUPING("c_type") = 0 OR GROUPING("c_speed") = 0 THEN 'connection_type'
        ELSE 'ua' END AS dimension,
      COUNT(*) FILTER (WHERE is_w) AS w_cnt,
      COUNT(*) FILTER (WHERE is_b) AS b_cnt
    FROM base
    GROUP BY GROUPING SETS (("country"), ("p_type"), ("method"), ("referer"), ("ua"), ("c_type", "c_speed"))
  `;
}

export function _coalesced_geo_latency_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT ${optStrCol(columns, "pop")}, ${optStrCol(columns, "server_region")},
        ${optNumCol(columns, "metro")}, ${optNumCol(columns, "elapsed")},
        ${optNumCol(columns, "delivery_rate")},
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
    )
    SELECT "pop", "server_region", "metro",
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_w AND elapsed IS NOT NULL) / 1000.0 AS w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY elapsed) FILTER (WHERE is_b AND elapsed IS NOT NULL) / 1000.0 AS b_p95,
      COUNT(*) FILTER (WHERE is_w AND elapsed IS NOT NULL) AS w_lat_total,
      COUNT(*) FILTER (WHERE is_b AND elapsed IS NOT NULL) AS b_lat_total,
      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY "delivery_rate") FILTER (WHERE is_w AND "delivery_rate" > 0) AS w_med_dr,
      PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY "delivery_rate") FILTER (WHERE is_b AND "delivery_rate" > 0) AS b_med_dr,
      COUNT(*) FILTER (WHERE is_w AND "delivery_rate" > 0) AS w_dr_total,
      COUNT(*) FILTER (WHERE is_b AND "delivery_rate" > 0) AS b_dr_total
    FROM base
    GROUP BY GROUPING SETS (("pop"), ("server_region"), ("metro"))
  `;
}

export function _coalesced_asn_metro_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
  windowOnly = false,
): string {
  if (columns && (!columns.has("asn") || !columns.has("metro") || !columns.has("tcp_rtt") || !columns.has("country"))) {
    return "SELECT NULL::BIGINT AS asn WHERE FALSE";
  }
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  if (windowOnly) {
    return `
    WITH base AS (
      SELECT "asn", "metro", "tcp_rtt",
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE "asn" IS NOT NULL AND "metro" IS NOT NULL AND "tcp_rtt" > 0 AND "country" = 'US'
    )
    SELECT "asn", "metro",
      PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_w) / 1000.0 AS w_med,
      0.0 AS b_med,
      COUNT(*) FILTER (WHERE is_w) AS w_total,
      0::BIGINT AS b_total
    FROM base
    GROUP BY "asn", "metro"
    HAVING COUNT(*) FILTER (WHERE is_w) >= 20 ORDER BY w_med DESC
  `;
  }
  return `
    WITH base AS (
      SELECT "asn", "metro", "tcp_rtt",
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE "asn" IS NOT NULL AND "metro" IS NOT NULL AND "tcp_rtt" > 0 AND "country" = 'US'
    ),
    grouped AS (
      SELECT "asn", "metro",
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_w) / 1000.0 AS w_med,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "tcp_rtt") FILTER (WHERE is_b) / 1000.0 AS b_med,
        COUNT(*) FILTER (WHERE is_w) AS w_total,
        COUNT(*) FILTER (WHERE is_b) AS b_total
      FROM base
      GROUP BY "asn", "metro"
      HAVING COUNT(*) FILTER (WHERE is_w) >= 20
        AND COUNT(*) FILTER (WHERE is_b) >= 50
    )
    SELECT "asn", "metro", w_med, b_med, w_total, b_total
    FROM grouped
    WHERE w_med >= b_med * 1.5
      AND w_med - b_med >= 20
    ORDER BY (w_med - b_med) DESC
    LIMIT 15
  `;
}

export function _coalesced_stale_browser_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  if (columns && (!columns.has("ua") || !columns.has("ip"))) {
    return "SELECT NULL::VARCHAR AS label WHERE FALSE";
  }
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS MATERIALIZED (
      SELECT "ua", "ip",
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
      WHERE "ua" IS NOT NULL AND contains("ua", 'Chrome/')
    ),
    stale_uas AS MATERIALIZED (
      SELECT "ua", chrome_version
      FROM (
        SELECT "ua", regexp_extract("ua", 'Chrome/([0-9]+)\\.', 1) AS chrome_version
        FROM (SELECT "ua", lower("ua") AS l_ua FROM (SELECT DISTINCT "ua" FROM base))
        WHERE NOT contains(l_ua, 'bot')
          AND NOT contains(l_ua, 'crawler')
          AND NOT contains(l_ua, 'spider')
      )
      WHERE chrome_version IS NOT NULL AND chrome_version != '' AND CAST(chrome_version AS INTEGER) < 131
    )
    SELECT 'Chrome ' || s.chrome_version AS label,
      COUNT(*) FILTER (WHERE b.is_w) AS w_reqs,
      COUNT(DISTINCT b."ip") FILTER (WHERE b.is_w) AS w_ips,
      COALESCE(COUNT(*) FILTER (WHERE b.is_b), 0) AS b_reqs
    FROM base b
    JOIN stale_uas s ON b."ua" = s."ua"
    GROUP BY s.chrome_version
    HAVING COUNT(*) FILTER (WHERE b.is_w) >= 500
    ORDER BY w_reqs DESC
  `;
}

export function _coalesced_crawler_disparity_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  if (columns && (!columns.has("ua") || !columns.has("referer") || !columns.has("ip") || !columns.has("resp_bytes"))) {
    return "SELECT NULL::VARCHAR AS label WHERE FALSE";
  }
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH ua_agg AS (
      SELECT "ua",
        COUNT(*) FILTER (WHERE is_w) AS w_cnt,
        COUNT(*) FILTER (WHERE is_b) AS b_cnt,
        CAST(COALESCE(SUM(COALESCE("resp_bytes", 0)) FILTER (WHERE is_w), 0) AS BIGINT) AS w_bytes,
        CAST(COALESCE(SUM(COALESCE("resp_bytes", 0)) FILTER (WHERE is_b), 0) AS BIGINT) AS b_bytes
      FROM (
        SELECT "ua", "resp_bytes",
          (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w,
          (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b
        FROM ${tbl}
      )
      GROUP BY "ua"
    ),
    site_win AS (
      SELECT GREATEST(CAST(COALESCE(SUM(w_bytes), 0) AS BIGINT), 1) AS total_site_bytes
      FROM ua_agg
    ),
    ua_extracted AS (
      SELECT "ua", l_ua, w_cnt, b_cnt, w_bytes, b_bytes,
        regexp_extract(
          l_ua,
          '([a-z0-9_.-]*(bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|other|preview)[a-z0-9_.-]*|headless[a-z0-9_.-]*|python-[a-z0-9_.-]+|go-http-client|curl|wget|scrapy|aiohttp|httpx|okhttp|axios)',
          1
        ) AS raw_tok,
        regexp_extract(l_ua, 'http[s]*://(www\\.)*([^/.:;\\s)]+)', 2) AS ua_dom,
        regexp_extract(l_ua, '([a-z0-9]+)-(user|externalfetcher)', 1) AS user_fetcher_stem
      FROM (
        SELECT "ua", lower("ua") AS l_ua, w_cnt, b_cnt, w_bytes, b_bytes
        FROM ua_agg
        WHERE "ua" IS NOT NULL
      )
    ),
    ua_info AS (
      SELECT "ua", w_cnt, b_cnt, w_bytes, b_bytes, raw_tok, ua_dom, user_fetcher_stem,
        (raw_tok != '') AS is_crawler,
        (raw_tok = '') AS is_human,
        NULLIF(
          regexp_replace(
            raw_tok,
            '(-searchbot|-assistbot|-externalagent|-extended|-user|searchbot|assistbot|externalagent|extended|crawler|spider|slurp|archiver|scraper|preview|other|bot).*$',
            ''
          ),
          ''
        ) AS stem
      FROM ua_extracted
    ),
    crawler_traffic AS (
      SELECT COALESCE(stem, raw_tok) AS bot_stem,
        regexp_replace(COALESCE(stem, raw_tok), '[aeiou]', '', 'g') AS consonant_stem,
        MIN(raw_tok) FILTER (WHERE w_cnt > 0) AS raw_tok,
        ANY_VALUE("ua") FILTER (WHERE w_cnt > 0) AS sample_ua,
        MAX(ua_dom) FILTER (WHERE w_cnt > 0) AS ua_dom,
        CAST(COALESCE(SUM(w_cnt), 0) AS BIGINT) AS w_crawls,
        CAST(COALESCE(SUM(w_bytes), 0) AS BIGINT) AS w_bytes,
        CAST(COALESCE(SUM(b_cnt), 0) AS BIGINT) AS b_crawls,
        CAST(COALESCE(SUM(b_bytes), 0) AS BIGINT) AS b_bytes
      FROM ua_info
      WHERE is_crawler
      GROUP BY COALESCE(stem, raw_tok)
      HAVING SUM(w_cnt) >= 50
    ),
    ref_info AS (
      SELECT "referer",
        NULLIF(regexp_extract(l_ref, 'http[s]*://(www\\.)*([^/.:;\\s]+)', 2), '') AS ref_dom
      FROM (
        SELECT "referer", lower("referer") AS l_ref
        FROM (
          SELECT DISTINCT "referer"
          FROM ${tbl}
          WHERE "referer" IS NOT NULL AND EXISTS (SELECT 1 FROM crawler_traffic)
        )
      )
    ),
    all_ref_stems AS (
      SELECT ref_stem,
        regexp_replace(ref_stem, '[aeiou]', '', 'g') AS consonant_stem
      FROM (
        SELECT DISTINCT ref_stem
        FROM (
          SELECT user_fetcher_stem AS ref_stem FROM ua_info WHERE is_human AND user_fetcher_stem != ''
          UNION
          SELECT ref_dom AS ref_stem FROM ref_info WHERE ref_dom IS NOT NULL AND ref_dom != ''
        )
        WHERE ref_stem IS NOT NULL AND ref_stem != ''
      )
    ),
    stem_matches AS (
      SELECT c.bot_stem, rs.ref_stem
      FROM crawler_traffic c
      JOIN all_ref_stems rs ON c.bot_stem = rs.ref_stem
      UNION
      SELECT c.bot_stem, rs.ref_stem
      FROM crawler_traffic c
      JOIN all_ref_stems rs
        ON length(c.consonant_stem) >= 3
        AND c.consonant_stem = rs.consonant_stem
      UNION
      SELECT c.bot_stem, rs.ref_stem
      FROM crawler_traffic c
      JOIN all_ref_stems rs
        ON c.ua_dom != '' AND c.ua_dom = rs.ref_stem
      UNION
      SELECT c.bot_stem, rs.ref_stem
      FROM crawler_traffic c
      JOIN all_ref_stems rs
        ON length(c.bot_stem) >= 3 AND length(rs.ref_stem) >= 3
        AND (contains(rs.ref_stem, c.bot_stem) OR contains(c.bot_stem, rs.ref_stem))
    ),
    referred_raw AS (
      SELECT
        COALESCE(NULLIF(u.user_fetcher_stem, ''), r.ref_dom) AS ref_stem,
        t."ip",
        BOOL_OR(t.timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w,
        BOOL_OR(t.timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b
      FROM ${tbl} t
      JOIN ua_info u ON t."ua" = u."ua"
      LEFT JOIN ref_info r ON t."referer" = r."referer"
      WHERE u.is_human
        AND t."ip" IS NOT NULL
        AND t.timestamp IS NOT NULL
        AND COALESCE(NULLIF(u.user_fetcher_stem, ''), r.ref_dom) IS NOT NULL
        AND EXISTS (SELECT 1 FROM crawler_traffic)
      GROUP BY 1, 2
    ),
    referred_traffic AS (
      SELECT sm.bot_stem,
        COUNT(DISTINCT rr."ip") FILTER (WHERE rr.is_w) AS w_referrals,
        COUNT(DISTINCT rr."ip") FILTER (WHERE rr.is_b) AS b_referrals
      FROM referred_raw rr
      JOIN stem_matches sm ON rr.ref_stem = sm.ref_stem
      GROUP BY sm.bot_stem
    )
    SELECT c.raw_tok AS label,
      c.sample_ua,
      c.w_crawls,
      COALESCE(r.w_referrals, 0) AS w_referrals,
      c.w_bytes,
      c.w_crawls * 1.0 / GREATEST(COALESCE(r.w_referrals, 0), 1) AS crawls_per_referral,
      c.b_crawls * 1.0 / GREATEST(COALESCE(r.b_referrals, 0), 1) AS baseline_crawls_per_referral,
      c.w_bytes * 1.0 / GREATEST(COALESCE(r.w_referrals, 0), 1) AS bytes_per_referral,
      c.b_bytes * 1.0 / GREATEST(COALESCE(r.b_referrals, 0), 1) AS baseline_bytes_per_referral,
      ROUND(c.w_bytes * 100.0 / s.total_site_bytes, 2) AS bandwidth_share_pct
    FROM crawler_traffic c
    CROSS JOIN site_win s
    LEFT JOIN referred_traffic r ON c.bot_stem = r.bot_stem
    WHERE c.w_crawls >= 50
      AND (
        r.w_referrals IS NULL
        OR r.w_referrals = 0
        OR c.w_crawls * 1.0 / GREATEST(r.w_referrals, 1) >= 100.0
        OR c.w_bytes * 1.0 / GREATEST(r.w_referrals, 1) >= 1048576.0
      )
    ORDER BY crawls_per_referral DESC, c.w_bytes DESC
    LIMIT 10
  `;
}

export function _coalesced_impossible_distance_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  fpCol: "ja4" | "ja3" = "ja4",
  columns?: ReadonlySet<string>,
): string {
  if (columns && (!columns.has("pop") || !columns.has("lat") || !columns.has("lon") || !columns.has("tcp_rtt") || !columns.has(fpCol))) {
    return "SELECT NULL::VARCHAR AS fp WHERE FALSE";
  }
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  const fpIdent = fpCol === "ja3" ? '"ja3"' : '"ja4"';
  const tStrCol = (col: string) => (!columns || columns.has(col) ? `t."${col}"` : `'' AS "${col}"`);
  const popValues = Object.entries(popCoordinates)
    .filter(([, coords]) => Array.isArray(coords) && coords.length === 2 && Number.isFinite(coords[0]) && Number.isFinite(coords[1]))
    .map(([code, [lat, lon]]) => `('${escapeSqlLiteral(code)}', ${lat}, ${lon})`)
    .join(", ");
  if (!popValues) {
    return "SELECT NULL::VARCHAR AS fp WHERE FALSE";
  }
  const edge = !columns || columns.has("edge") ? `t."edge"` : "NULL";
  const edgeFilter = !columns || columns.has("is_shield")
    ? `AND COALESCE(NOT t."is_shield", ${edge}, TRUE)`
    : columns.has("edge") ? `AND COALESCE(${edge}, TRUE)`
    : "";
  return `
    WITH pop_coords(pop_code, pop_lat, pop_lon) AS (VALUES ${popValues}),
    flagged AS (
      SELECT t.${fpIdent} AS fp,
        ${tStrCol("ip")},
        t."pop",
        ROUND(t."lat"::DOUBLE, 3) AS client_lat,
        ROUND(t."lon"::DOUBLE, 3) AS client_lon,
        pc.pop_lat,
        pc.pop_lon,
        t."tcp_rtt",
        ${tStrCol("country")},
        ${tStrCol("city")},
        ROUND(2 * 6371 * ASIN(SQRT(
          POWER(SIN(RADIANS(t."lat"::DOUBLE - pc.pop_lat) / 2), 2)
          + COS(RADIANS(t."lat"::DOUBLE)) * COS(RADIANS(pc.pop_lat)) * POWER(SIN(RADIANS(t."lon"::DOUBLE - pc.pop_lon) / 2), 2)
        )), 1) AS distance_km,
        ROUND((t."tcp_rtt"::DOUBLE / 2.0 / 1e6) * 200000 * 2, 1) AS max_km
      FROM ${tbl} t
      JOIN pop_coords pc ON t."pop" = pc.pop_code
      WHERE t.timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)
        AND t."lat" IS NOT NULL AND t."lon" IS NOT NULL
        AND t."tcp_rtt" IS NOT NULL AND t."tcp_rtt" > 0
        AND t.${fpIdent} IS NOT NULL AND t.${fpIdent} != ''
        ${edgeFilter}
    )
    SELECT fp,
      COUNT(*) AS hits,
      MAX(distance_km - max_km) AS worst_excess_km,
      MAX(distance_km) AS max_dist_km,
      MIN(max_km) AS min_allowed_km,
      ANY_VALUE("pop") AS pop,
      ANY_VALUE("ip") AS sample_ip,
      ANY_VALUE(client_lat) AS client_lat,
      ANY_VALUE(client_lon) AS client_lon,
      ANY_VALUE(pop_lat) AS pop_lat,
      ANY_VALUE(pop_lon) AS pop_lon,
      ANY_VALUE("tcp_rtt") AS tcp_rtt,
      ANY_VALUE("country") AS country,
      ANY_VALUE("city") AS city
    FROM flagged
    WHERE distance_km > max_km
    GROUP BY fp
    HAVING COUNT(*) >= 2
    ORDER BY worst_excess_km DESC
    LIMIT 15
  `;
}

export function _coalesced_cadence_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  mode: "ip" | "ja4" | "ja3" = "ip",
  columns?: ReadonlySet<string>,
): string {
  const isIp = mode === "ip";
  if (columns && (isIp ? !columns.has("ip") : (!columns.has(mode) || !columns.has("ip")))) {
    return "SELECT NULL::VARCHAR AS entity WHERE FALSE";
  }
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  const fpIdent = mode === "ja3" ? '"ja3"' : '"ja4"';
  const keySelect = isIp ? 'r."ip"' : `COALESCE(r.${fpIdent}, '')`;
  const keyWhere = isIp
    ? `r."ip" IS NOT NULL AND r."ip" != ''`
    : `r.${fpIdent} IS NOT NULL AND r.${fpIdent} != ''`;
  const hasUa = !columns || columns.has("ua");
  const uaVal = hasUa ? 'COALESCE(r."ua", \'\')' : "''";
  const metaDiv = isIp ? "COUNT(DISTINCT b.ua_val) AS distinct_ua," : "";
  const secsCtes = isIp
    ? `secs AS (
      SELECT ${keySelect} AS entity,
        (epoch_ms(r."timestamp") // 1000)::BIGINT AS sec
      FROM ${tbl} r
      JOIN meta m ON ${keySelect} = m.entity
      JOIN human_ua h ON ${uaVal} = h.ua_val
      WHERE r."timestamp" >= CAST('${wEsc}' AS TIMESTAMPTZ)
        AND ${keyWhere}
      GROUP BY 1, 2
    )`
    : `secs_raw AS MATERIALIZED (
      SELECT ${keySelect} AS entity,
        (epoch_ms(r."timestamp") // 1000)::BIGINT AS sec,
        COALESCE(r."ip", '') AS ip_val
      FROM ${tbl} r
      JOIN meta m ON ${keySelect} = m.entity
      JOIN human_ua h ON ${uaVal} = h.ua_val
      WHERE r."timestamp" >= CAST('${wEsc}' AS TIMESTAMPTZ)
        AND ${keyWhere}
      GROUP BY 1, 2, 3
    ),
    div AS (
      SELECT entity,
        COUNT(DISTINCT ip_val) AS distinct_ip
      FROM secs_raw
      GROUP BY entity
    ),
    secs AS (
      SELECT entity, sec
      FROM secs_raw
      GROUP BY entity, sec
    )`;
  const divCol = isIp ? "d.distinct_ua" : "v.distinct_ip";
  const divJoin = isIp ? "" : "\n    JOIN div v USING(entity)";
  return `
    WITH by_ua AS MATERIALIZED (
      SELECT ${keySelect} AS entity,
        ${uaVal} AS ua_val,
        COUNT(*) AS cnt,
        MIN((epoch_ms(r."timestamp") // 1000)::BIGINT) AS min_sec,
        MAX((epoch_ms(r."timestamp") // 1000)::BIGINT) AS max_sec
      FROM ${tbl} r
      WHERE r."timestamp" >= CAST('${wEsc}' AS TIMESTAMPTZ)
        AND ${keyWhere}
      GROUP BY 1, 2
    ),
    human_ua AS MATERIALIZED (
      SELECT ua_val
      FROM (SELECT DISTINCT CAST(ua_val AS VARCHAR) AS ua_val FROM by_ua)
      WHERE NOT regexp_matches(ua_val, '${REPEATED_BOT_UA_PATTERN}')
    ),
    meta AS MATERIALIZED (
      SELECT b.entity,
        ${metaDiv}
        SUM(b.cnt)::BIGINT AS n_events,
        (MAX(b.max_sec) - MIN(b.min_sec)) AS span_s
      FROM by_ua b
      JOIN human_ua h ON b.ua_val = h.ua_val
      GROUP BY b.entity
      HAVING SUM(b.cnt)::BIGINT >= 13
        AND (SUM(b.cnt)::BIGINT * 1.0 / NULLIF(MAX(b.max_sec) - MIN(b.min_sec), 0)) < 2.0
    ),
    ${secsCtes},
    gaps AS (
      SELECT entity, sec - LAG(sec) OVER (PARTITION BY entity ORDER BY sec) AS gap
      FROM secs
    ),
    g AS (
      SELECT entity, gap FROM gaps WHERE gap IS NOT NULL
    ),
    agg AS (
      SELECT entity,
        COUNT(*) AS n_gaps,
        AVG(gap) AS mean_gap,
        VAR_SAMP(gap) AS var_gap,
        STDDEV_SAMP(gap) AS sd_gap,
        MODE(gap) AS mode_gap
      FROM g
      GROUP BY entity
      HAVING COUNT(*) >= 12
    ),
    modal AS (
      SELECT g.entity, AVG(CASE WHEN abs(g.gap - a.mode_gap) <= 1 THEN 1.0 ELSE 0.0 END) AS modal_frac
      FROM g
      JOIN agg a USING(entity)
      GROUP BY g.entity
    )
    SELECT a.entity,
      a.n_gaps,
      d.n_events,
      ROUND(a.mean_gap, 2) AS avg_interval,
      ROUND(a.sd_gap, 2) AS stddev_interval,
      ROUND(sqrt(GREATEST(a.var_gap - 1.0/12.0, 0)) / NULLIF(a.mean_gap, 0), 3) AS cv_corr,
      ROUND(m.modal_frac, 3) AS modal_frac,
      ${divCol},
      d.span_s,
      a.mode_gap
    FROM agg a
    JOIN modal m USING(entity)
    JOIN meta d USING(entity)${divJoin}
    WHERE a.n_gaps >= 12
      AND (d.n_events * 1.0 / NULLIF(d.span_s, 0)) < 2.0
      AND (
        (a.mean_gap >= 5 AND sqrt(GREATEST(a.var_gap - 1.0/12.0, 0)) / NULLIF(a.mean_gap, 0) < 0.3 AND m.modal_frac >= 0.6)
        OR (a.mean_gap >= 1 AND a.mean_gap < 5 AND m.modal_frac >= 0.85)
      )
    ORDER BY m.modal_frac DESC, a.n_gaps DESC
    LIMIT 15
  `;
}

export function _coalesced_asn_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT "asn", ${optStrCol(columns, "p_type")}, ${optNumCol(columns, "ploss")}, ${optNumCol(columns, "rtt_var")}, ${optNumCol(columns, "retrans")},
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
    )
    SELECT "asn",
      COUNT(*) FILTER (WHERE is_w) AS w_cnt,
      COUNT(*) FILTER (WHERE is_b) AS b_cnt,
      COUNT(*) FILTER (WHERE is_w AND "p_type" IS NOT NULL AND "p_type" != '') AS w_proxy_total,
      COUNT(*) FILTER (WHERE is_b AND "p_type" IS NOT NULL AND "p_type" != '') AS b_proxy_total,
      COUNT(*) FILTER (WHERE is_w AND "p_type" = 'hosting') AS w_hosting,
      COUNT(*) FILTER (WHERE is_b AND "p_type" = 'hosting') AS b_hosting,
      SUM("ploss") FILTER (WHERE is_w) AS w_ploss_sum,
      COUNT("ploss") FILTER (WHERE is_w) AS w_ploss_count,
      SUM("ploss") FILTER (WHERE is_b) AS b_ploss_sum,
      COUNT("ploss") FILTER (WHERE is_b) AS b_ploss_count,
      SUM("rtt_var") FILTER (WHERE is_w) AS w_rttvar_sum,
      COUNT("rtt_var") FILTER (WHERE is_w) AS w_rttvar_count,
      SUM("rtt_var") FILTER (WHERE is_b) AS b_rttvar_sum,
      COUNT("rtt_var") FILTER (WHERE is_b) AS b_rttvar_count,
      SUM("retrans") FILTER (WHERE is_w) AS w_retrans_sum,
      COUNT("retrans") FILTER (WHERE is_w) AS w_retrans_count,
      SUM("retrans") FILTER (WHERE is_b) AS b_retrans_sum,
      COUNT("retrans") FILTER (WHERE is_b) AS b_retrans_count
    FROM base
    GROUP BY "asn"
  `;
}

export function _coalesced_scalar_aggregates(
  tableName = "requests",
  windowStartIso = "1970-01-01T00:00:00Z",
  columns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  const wEsc = escapeSqlLiteral(windowStartIso);
  return `
    WITH base AS (
      SELECT ${optStrCol(columns, "transport")}, "cache", ${optNumCol(columns, "ottfb")},
        CAST(${!columns || columns.has("oconnect_ms") ? '"oconnect_ms"' : "NULL"} AS DOUBLE) * 1000 AS connect_us,
        (timestamp < CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_b,
        (timestamp >= CAST('${wEsc}' AS TIMESTAMPTZ)) AS is_w
      FROM ${tbl}
    )
    SELECT
      COUNT(*) FILTER (WHERE is_w AND lower("transport") = 'quic') AS w_quic,
      COUNT(*) FILTER (WHERE is_w AND "transport" IS NOT NULL AND "transport" != '') AS w_tr_total,
      COUNT(*) FILTER (WHERE is_b AND lower("transport") = 'quic') AS b_quic,
      COUNT(*) FILTER (WHERE is_b AND "transport" IS NOT NULL AND "transport" != '') AS b_tr_total,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql('"cache"', ["hit"])}) AS w_hits,
      COUNT(*) FILTER (WHERE is_w AND ${cacheOutcomeInSql('"cache"', ["miss"])}) AS w_miss,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql('"cache"', ["hit"])}) AS b_hits,
      COUNT(*) FILTER (WHERE is_b AND ${cacheOutcomeInSql('"cache"', ["miss"])}) AS b_miss,
      COUNT("ottfb") FILTER (WHERE is_w AND "ottfb" IS NOT NULL) AS ottfb_w_cnt,
      COUNT("ottfb") FILTER (WHERE is_b AND "ottfb" IS NOT NULL) AS ottfb_b_cnt,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "ottfb") FILTER (WHERE is_w AND "ottfb" IS NOT NULL) AS ottfb_w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "ottfb") FILTER (WHERE is_b AND "ottfb" IS NOT NULL) AS ottfb_b_p95,
      COUNT(connect_us) FILTER (WHERE is_w AND "ottfb" IS NOT NULL) AS oconnect_w_cnt,
      COUNT(connect_us) FILTER (WHERE is_b AND "ottfb" IS NOT NULL) AS oconnect_b_cnt,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY connect_us) FILTER (WHERE is_w AND connect_us IS NOT NULL) AS oconnect_ms_w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY connect_us) FILTER (WHERE is_b AND connect_us IS NOT NULL) AS oconnect_ms_b_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY GREATEST("ottfb" - connect_us, 0)) FILTER (WHERE is_w AND connect_us IS NOT NULL AND "ottfb" IS NOT NULL) AS read_ms_w_p95,
      PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY GREATEST("ottfb" - connect_us, 0)) FILTER (WHERE is_b AND connect_us IS NOT NULL AND "ottfb" IS NOT NULL) AS read_ms_b_p95
    FROM base
  `;
}

export function zscore(value: number, mean: number, stddev: number): number {
  if (!Number.isFinite(stddev) || stddev <= 0) return 0;
  return (value - mean) / stddev;
}

export function threshold_checks(params: {
  windowValue: number;
  baselineValue: number;
  minWindowCount?: number;
  windowCount?: number;
  multiplier?: number;
  minDelta?: number;
}): boolean {
  const {
    windowValue,
    baselineValue,
    minWindowCount = 10,
    windowCount = 10,
    multiplier = 2.0,
    minDelta = 0.05,
  } = params;
  if (windowCount < minWindowCount) return false;
  return (
    windowValue >= baselineValue * multiplier &&
    windowValue - baselineValue >= minDelta
  );
}

export interface InsightItem {
  label: string;
  current_val: number;
  baseline_val: number | null;
  /** Set when the baseline is estimated (`≈`) or a lower bound (`≥`). */
  baseline_label?: string;
  unit: string;
  meta: Record<string, unknown>;
  severity: "critical" | "warning" | "info";
  investigate_url?: string;
}

export type InsightNotEvaluated =
  | { reason: "scan_budget"; unit: "bytes" | "files"; needed: number; limit: number }
  | { reason: "summary_schema" }
  | { reason: "source_coverage" }
  | { reason: "value_coverage" }
  | { reason: "sampling" };

export interface InsightCard {
  id: string;
  title: string;
  description: string;
  category: string;
  severity: "critical" | "warning" | "info" | "clean" | "error";
  summary: string;
  items: InsightItem[];
  /** Not evaluated yet: a follow-up request (`detectors`) computes it. */
  placeholder?: boolean;
  /** Not evaluated: its raw scan exceeds the browser budget or older summaries lack its rollup fields. */
  not_evaluated?: InsightNotEvaluated;
}

export interface InsightsEnvelope {
  insights: InsightCard[];
  window_start: string;
  window_end: string;
  baseline_start: string;
  baseline_end: string;
  computed_at: string;
  window_hours: number;
  baseline_hours: number;
  window_total_requests: number;
  pending: boolean;
  refreshing: boolean;
  _approx?: boolean;
  _approx_note?: string;
  sampling?: { weighted: boolean; min_sample_prob: number };
  estimates?: {
    approximate: string[];
    lower_bound: string[];
    deferred: string[];
  };
}

export function build_insights_envelope(
  insights: InsightCard[] = [],
  window_start = "",
  window_end = "",
  baseline_start = "",
  baseline_end = "",
  window_hours = 24,
  baseline_hours = 168,
  window_total_requests = 0,
  metadata: Pick<InsightsEnvelope, "sampling" | "estimates"> = {},
): InsightsEnvelope {
  const approximate = metadata.sampling?.weighted === true;
  return {
    insights,
    window_start,
    window_end,
    baseline_start,
    baseline_end,
    computed_at: window_end || new Date().toISOString(),
    window_hours,
    baseline_hours,
    window_total_requests,
    pending: false,
    refreshing: false,
    ...(approximate
      ? {
          _approx: true,
          _approx_note: "Request counts are inverse-probability estimates from sample_prob. Distinct counts cover observed samples only and may use approximate sketches.",
        }
      : {}),
    ...metadata,
  };
}

export interface InsightAvailabilityEntry extends InsightDefinitionMeta {
  available: boolean;
  missing_fields: string[] | null;
  reason?: "cloud_detector_unsupported" | "missing_fields" | "edge_only";
}

export interface InsightAvailabilityResponse {
  insights: InsightAvailabilityEntry[];
  unavailable: InsightAvailabilityEntry[];
  available: boolean;
}

/**
 * Evaluate which of the 51 insight detectors are supported by the service's
 * enabled Parquet schema columns (`GET /api/insight-availability`).
 */
export function handleInsightAvailability(
  _serviceId?: string,
  actualColumns?: Iterable<string>,
  options?: { edgeOnly?: boolean },
): InsightAvailabilityResponse {
  const colSet = new Set(actualColumns);

  const insights: InsightAvailabilityEntry[] = INSIGHT_DEFINITIONS.map((d) => {
    const requiredFields = ["repeated_patterns", "repeated_patterns_fp", "origin_retries", "cache_ttl_mismatch"].includes(d.id)
      ? insightSourceFields(d.id)
      : d.required_fields;
    const missing = requiredFields.filter((f) => !colSet.has(f));
    if (d.required_any_fields?.length && !d.required_any_fields.some((field) => colSet.has(field))) {
      missing.push(...d.required_any_fields);
    }
    const supported = CLOUD_INSIGHT_DETECTORS.has(d.id);
    const edgeBlocked = Boolean(options?.edgeOnly) && d.id === "shield_path_degradation";
    const available = supported && !edgeBlocked && missing.length === 0;
    return {
      ...d,
      required_fields: requiredFields,
      available,
      missing_fields: available || (edgeBlocked && missing.length === 0) ? null : missing,
      ...(!available
        ? {
            reason: !supported
              ? ("cloud_detector_unsupported" as const)
              : edgeBlocked
                ? ("edge_only" as const)
                : ("missing_fields" as const),
          }
        : {}),
    };
  });

  return {
    insights,
    unavailable: insights.filter((i) => !i.available),
    available: insights.some((i) => i.available),
  };
}

export interface InsightsRequest {
  service_id?: string;
  window_size_hrs?: number;
  baseline_hours?: number;
  clamp_start?: string | null;
  clamp_end?: string | null;
  end_time?: string | null;
  filters?: Record<string, unknown>;
  /** Evaluate only these detectors (a follow-up for deferred ones). */
  detectors?: string[];
}

export interface CloudInsightsContext {
  serviceId?: string;
  tableName?: string;
  maskIps?: boolean;
  edgeOnly?: boolean;
  role?: ProductRole;
  availableColumns?: ReadonlySet<string>;
  availableHistoryHours?: number;
  hourlyRollupCoverage?: number;
  now?: Date;
  urlAggregateRows?: Record<string, unknown>[];
  ipSecurityRows?: Record<string, unknown>[];
  fpAggregateRows?: Record<string, unknown>[];
  fpAggregateRowsByDetector?: Readonly<Record<string, Record<string, unknown>[]>>;
  selectedInputByDetector?: Readonly<Record<string, "ja3" | "ja4">>;
  wafSignalRows?: Record<string, unknown>[];
  originStatusRows?: Record<string, unknown>[];
  originIpRows?: Record<string, unknown>[];
  shieldRouteRows?: Record<string, unknown>[];
  cityAggregateRows?: Record<string, unknown>[];
  dimensionAggregateRows?: Record<string, unknown>[];
  asnAggregateRows?: Record<string, unknown>[];
  geoLatencyRows?: Record<string, unknown>[];
  scalarAggregateRows?: Record<string, unknown>[];
  asnMetroRows?: Record<string, unknown>[];
  staleBrowserRows?: Record<string, unknown>[];
  crawlerDisparityRows?: Record<string, unknown>[];
  impossibleDistanceRows?: Record<string, unknown>[];
  repeatedPatternsRows?: Record<string, unknown>[];
  repeatedPatternsFpRows?: Record<string, unknown>[];
  varyFragmentationRows?: Record<string, unknown>[];
  ddosDetectionEventsRows?: Record<string, unknown>[];
  fastlyErrorRows?: Record<string, unknown>[];
  windowTotalRequests?: number;
  baselineTotalRequests?: number;
  sampling?: InsightsEnvelope["sampling"];
  /** Set when the baseline rows came from summaries rather than raw rows. */
  baselineSource?: InsightsBaselineSource;
}

export function resolveInsightWindow(body: InsightsRequest, now = new Date()) {
  const windowHours = Number(body.window_size_hrs ?? 24);
  const baselineHours = Number(body.baseline_hours ?? 168);
  const endParam = body.clamp_end ?? body.end_time;
  const requestedEnd = endParam == null ? now.getTime() : Date.parse(endParam);
  if (!Number.isFinite(windowHours) || windowHours <= 0 ||
      !Number.isFinite(baselineHours) || baselineHours <= 0 || !Number.isFinite(requestedEnd)) {
    throw new Error("Invalid insight analysis window");
  }
  const end = Math.min(now.getTime(), requestedEnd);
  const windowStart = end - windowHours * 3_600_000;
  const start = windowStart - baselineHours * 3_600_000;
  return { windowHours, baselineHours, end, windowStart, start };
}

export async function handleInsights(
  body: InsightsRequest = {},
  ctx: CloudInsightsContext = {},
): Promise<InsightsEnvelope> {
  const [, wellKnownBots] = await Promise.all([
    loadAsnNames(),
    ctx.crawlerDisparityRows?.length ? loadWellKnownBots() : Promise.resolve(null),
  ]);
  const resolveBot = wellKnownBots ? createBotDisplayResolver(wellKnownBots) : null;
  const { windowHours, baselineHours, end, windowStart: windowStartMs, start } = resolveInsightWindow(body, ctx.now);
  const windowEnd = new Date(end).toISOString();
  const windowStart = new Date(windowStartMs).toISOString();
  const baselineStart = new Date(start).toISOString();
  const baselineEnd = windowStart;
  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  const serviceId = body.service_id ?? ctx.serviceId ?? "default";

  const availability = handleInsightAvailability(
    serviceId,
    ctx.availableColumns,
    { edgeOnly: ctx.edgeOnly },
  );
  const availableDefs = availability.insights.filter((i) => i.available &&
    (!body.detectors || body.detectors.includes(i.id)));
  const historyHours = ctx.availableHistoryHours ?? 0;
  const n = (r: Record<string, unknown>, key: string) => Number(r[key] ?? 0);
  const pct = (value: number, total: number) => total > 0 ? value * 100 / total : 0;
  const scaled = (count: number) => count * windowHours / baselineHours;

  const cards: InsightCard[] = availableDefs.map((d) => {
    if (ctx.baselineSource?.samplingDeferred?.has(d.id)) {
      return {
        id: d.id, title: d.title, description: d.description, category: d.category,
        severity: "info", summary: "Computing baseline…", items: [], placeholder: true,
      };
    }
    if (ctx.windowTotalRequests === 0) {
      return { id: d.id, title: d.title, description: d.description, category: d.category,
        severity: "info", summary: "No matching requests in the analysis window. Not evaluated.", items: [] };
    }
    const requiredHistory = Math.min(min_Baseline, baselineHours);
    if (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(d.id) && historyHours < requiredHistory) {
      return {
        id: d.id,
        title: d.title,
        description: d.description,
        category: d.category,
        severity: "info",
        summary: `Requires at least ${requiredHistory}h of baseline history; ${Math.round(historyHours * 10) / 10}h available. Not evaluated.`,
        items: [],
      };
    }
    const source = ctx.baselineSource;
    if (!body.detectors && source?.notEvaluated?.has(d.id)) {
      return {
        id: d.id,
        title: d.title,
        description: d.description,
        category: d.category,
        severity: "info",
        summary: "Not evaluated: older summary bundles in this range predate this detector's rollup fields.",
        items: [],
        placeholder: false,
        not_evaluated: { reason: "summary_schema" },
      };
    }
    if (source?.deferred.has(d.id)) {
      return {
        id: d.id,
        title: d.title,
        description: d.description,
        category: d.category,
        severity: "info",
        summary: "Computing baseline…",
        items: [],
        placeholder: true,
      };
    }
    const baselineLabel = source?.lowerBound.has(d.id) ? "≥ baseline"
      : source?.approximate.has(d.id) ? "≈ baseline" : undefined;

    const items: InsightItem[] = [];
    const add = (label: string, current: number, baseline: number | null, unit: string,
      meta: Record<string, unknown>, severity: InsightItem["severity"] = "warning", itemBaselineLabel?: string,
      precision = 1) => {
      const effectiveLabel = itemBaselineLabel ?? baselineLabel;
      const factor = 10 ** precision;
      const scaledCurrent = current * factor;
      const floor = Math.floor(scaledCurrent);
      const rounded = precision === 2 && scaledCurrent - floor === 0.5
        ? floor + (floor % 2)
        : Math.round(scaledCurrent);
      items.push({ label, current_val: rounded / factor,
        baseline_val: baseline === null ? null : Math.round(baseline * 10) / 10,
        ...(baseline !== null && effectiveLabel ? { baseline_label: effectiveLabel } : {}), unit, meta, severity });
    };
    const scan = (rows: Record<string, unknown>[] | undefined) => {
      if (!rows) throw new Error("Missing local aggregate input");
      return rows;
    };
    const latency = (r: Record<string, unknown>, label: string, filters: Record<string, unknown>,
      minW: number, minB: number, multiplier: number, delta: number, reqsKey: "window_requests" | "requests" = "window_requests") => {
      const w = n(r, "w_p95"), b = n(r, "b_p95");
      if (n(r, "w_lat_total") >= minW && n(r, "b_lat_total") >= minB && b > 0 && w >= b * multiplier && w - b >= delta) {
        add(label, w, b, "ms P95", { regression_ratio: w / b, [reqsKey]: n(r, "w_lat_total"), filters },
          w >= b * 5 ? "critical" : "warning");
      }
    };
    switch (d.id) {
      case "error_spikes":
      case "cache_collapse":
      case "cacheability_regression":
      case "latency_regression":
      case "cache_ttl_mismatch":
      case "origin_retries":
      case "payload_compression_regression":
      case "tail_latency":
      case "new_probe_urls":
      case "image_optimization_opportunities": {
        const urlRows = scan(ctx.urlAggregateRows);
        const candidateRows = d.id === "image_optimization_opportunities"
          ? urlRows.filter((r) => Boolean(r.is_img) && n(r, "img_w_cnt") > 0 && n(r, "img_w_bytes") > 512 * 1024)
            .sort((a, b) => n(b, "img_w_bytes") - n(a, "img_w_bytes"))
          : urlRows;
        for (const r of candidateRows) {
          const label = String(r.url ?? "(empty)");
          const wTotal = n(r, "w_total"), bTotal = n(r, "b_total");
          const meta = { window_requests: wTotal, baseline_requests: bTotal, filters: { url: r.url } };
          if (d.id === "error_spikes") {
            if (r.b_ins_url_absent) continue;
            const w = pct(n(r, "w_5xx"), wTotal), b = pct(n(r, "b_5xx"), bTotal);
            if (wTotal >= 3 && w >= 5 && (bTotal < 10 || w >= b * 2 + 5)) {
              add(label, w, b, "% 5xx", { requests: wTotal, errors: n(r, "w_5xx"), filters: { url: r.url } }, w >= 20 ? "critical" : "warning");
            }
          } else if (d.id === "cache_collapse") {
            const wCount = cacheRatioCounts({ hit: n(r, "w_hits"), miss: n(r, "w_miss") }).denominator;
            const bCount = cacheRatioCounts({ hit: n(r, "b_hits"), miss: n(r, "b_miss") }).denominator;
            const w = cacheRatio({ hit: n(r, "w_hits"), miss: n(r, "w_miss") }, "hit_ratio", 100) ?? 0;
            const b = cacheRatio({ hit: n(r, "b_hits"), miss: n(r, "b_miss") }, "hit_ratio", 100) ?? 0;
            if (wCount >= 5 && bCount >= 20 && b >= 40 && w <= b - 20 && w <= b * 0.6) {
              add(label, w, b, "% hit rate", { ...meta, window_requests: wCount, baseline_requests: bCount }, w < 20 ? "critical" : "warning");
            }
          } else if (d.id === "cacheability_regression") {
            const w = pct(n(r, "w_pass"), wTotal), b = pct(n(r, "b_pass"), bTotal);
            if (wTotal >= 10 && bTotal >= 50 && b <= 20 && w >= 50 && w >= b + 30) {
              add(label, w, b, "% PASS", meta, w >= 90 ? "critical" : "warning");
            }
          } else if (d.id === "cache_ttl_mismatch") {
            const wCount = n(r, "ttl_w_cnt");
            const avgHits = n(r, "ttl_w_avg_hits"), avgTtl = n(r, "ttl_w_avg_ttl"), avgAge = n(r, "ttl_w_avg_age");
            if (wCount >= 10 && avgHits < 2 && avgTtl > 60) {
              add(label, avgHits, null, "avg hits", { avg_ttl_s: avgTtl, avg_hits: avgHits, avg_age_s: avgAge, samples: wCount, filters: { url: r.url } }, "warning");
            }
          } else if (d.id === "origin_retries") {
            const wCount = n(r, "oret_w_cnt");
            const avg = n(r, "oret_w_avg"), max = n(r, "oret_w_max");
            if (wCount >= 5) {
              add(String(r.url || "(unknown)"), avg, null, "avg retries", { samples: wCount, max_retries: max, filters: { url: r.url } }, "warning", undefined, 2);
            }
          } else if (d.id === "payload_compression_regression") {
            const wTotal = n(r, "pcr_w_total"), bTotal = n(r, "pcr_b_total");
            const w = pct(n(r, "pcr_w_uncomp"), wTotal), b = pct(n(r, "pcr_b_uncomp"), bTotal);
            if (wTotal >= 10 && bTotal >= 50 && b <= 20 && w >= 50 && w >= b + 30) {
              add(label, w, b, "% uncompressed", { window_requests: wTotal, baseline_requests: bTotal, filters: { url: r.url } }, w >= 90 ? "critical" : "warning");
            }
          } else if (d.id === "latency_regression") {
            latency(r, label, { url: r.url }, 5, 20, 2, 200);
          } else if (d.id === "new_probe_urls") {
            if (Boolean(r.is_probe) && wTotal > 0 && bTotal === 0) {
              const errorPct = Math.round(pct(n(r, "w_4xx"), wTotal) * 10) / 10;
              add(label, wTotal, 0, "requests", { error_pct: errorPct, filters: { url: r.url } }, wTotal >= 5 ? "critical" : "warning");
            }
          } else if (d.id === "image_optimization_opportunities") {
            if (Boolean(r.is_img)) {
              const reqCount = n(r, "img_w_cnt"), totalBytes = n(r, "img_w_bytes");
              if (reqCount > 0 && totalBytes > 512 * 1024) {
                const avgKb = Math.round((n(r, "img_w_avg_bytes") / 1024) * 10) / 10;
                const mobRatio = n(r, "img_w_mobile") / reqCount;
                const sev = totalBytes > 10 * 1024 * 1024 || avgKb > 1024
                  ? "critical"
                  : (totalBytes > 2 * 1024 * 1024 || mobRatio > 0.5 ? "warning" : "info");
                add(label, avgKb, null, "KB avg", {
                  requests: reqCount,
                  total_mb: Math.round((totalBytes / (1024 * 1024)) * 100) / 100,
                  mobile_ratio: Math.round(mobRatio * 100) / 100,
                  filters: { url: r.url },
                }, sev);
              }
            }
          } else if (n(r, "w_lat_total") >= 20 && n(r, "w_p50") > 0) {
            const rawRatio = r.w_tail_ratio != null
              ? n(r, "w_tail_ratio")
              : r.w_p99_raw != null && n(r, "w_p50_raw") > 0
                ? Math.round((n(r, "w_p99_raw") / n(r, "w_p50_raw")) * 10) / 10
                : Math.round((n(r, "w_p99") / n(r, "w_p50")) * 10) / 10;
            if (rawRatio > 5) {
              add(label, n(r, "w_p99"), n(r, "w_p50"), "ms (P99 vs P50)",
                { p99_ms: n(r, "w_p99"), p50_ms: n(r, "w_p50"), ratio: rawRatio, requests: n(r, "w_lat_total"), filters: { url: r.url } },
                rawRatio > 10 ? "critical" : "warning",
                source?.approximate.has("tail_latency") ? "≈ P50" : "P50");
            }
          }
        }
        break;
      }
      case "request_size_anomaly":
      case "credential_enumeration":
      case "content_discovery":
      case "low_and_slow":
      case "orphaned_deep_crawl":
      case "session_harvesting":
      case "connection_abuse":
        for (const r of scan(ctx.ipSecurityRows)) {
          const label = maskIps ? maskIp(r.ip == null ? "" : String(r.ip)) : String(r.ip);
          if (d.id === "request_size_anomaly") {
            const wTotal = n(r, "w_total"), bTotal = n(r, "b_total");
            const wAvg = n(r, "rsa_w_avg"), bAvg = n(r, "rsa_b_avg");
            if (wTotal >= 10 && bTotal >= 50 && bAvg > 0 && wAvg >= bAvg * 5 && wAvg - bAvg >= 2048) {
              add(label, Math.round(wAvg), Math.round(bAvg), "bytes avg",
                { window_requests: wTotal, baseline_requests: bTotal, filters: { ip: label } },
                wAvg >= bAvg * 10 ? "critical" : "warning");
            }
          } else if (d.id === "credential_enumeration") {
            const denied = n(r, "ce_w_denied"), attempts = n(r, "ce_w_attempts");
            if (denied >= IP_DETECTOR_MIN_HITS && pct(denied, attempts) >= 50 && denied > scaled(n(r, "ce_b_denied")) * 3 + 5) {
              add(label, denied, scaled(n(r, "ce_b_denied")), "denied requests",
                { attempts, denied, fail_rate_pct: pct(denied, attempts), distinct_paths: n(r, "ce_w_paths"), filters: { ip: label } },
                denied >= 100 ? "critical" : "warning");
            }
          } else if (d.id === "low_and_slow") {
            const hits = n(r, "ls_hits"), distinctPaths = n(r, "ls_distinct");
            const spanS = Math.max(0, n(r, "ls_max_sec") - n(r, "ls_min_sec"));
            const rps = spanS > 0 ? Math.round((hits / spanS) * 100000) / 100000 : 0;
            if (hits >= 5 && distinctPaths >= 3 && spanS >= 600 && hits / spanS < 0.2) {
              add(label || "(unknown)", distinctPaths, 0, "sensitive paths",
                { hits, distinct_paths: distinctPaths, span_s: spanS, rps, filters: { ip: label } },
                distinctPaths >= 10 ? "critical" : "warning");
            }
          } else if (d.id === "orphaned_deep_crawl") {
            const wReqs = n(r, "odc_w_reqs"), wUrls = n(r, "odc_w_urls"), bReqs = n(r, "odc_b_reqs");
            if (wReqs >= 50 && wUrls >= 10) {
              const reqsPerUrl = Math.round((wReqs / Math.max(wUrls, 1)) * 10) / 10;
              const surgeRatio = Math.round((wReqs / Math.max(scaled(bReqs), 1)) * 10) / 10;
              add(label || "(unknown)", wReqs, bReqs, "requests",
                { requests: wReqs, distinct_urls: wUrls, requests_per_url: reqsPerUrl, surge_ratio: surgeRatio, filters: { ip: label } },
                reqsPerUrl >= 20 ? "critical" : "warning");
            }
          } else if (d.id === "session_harvesting") {
            const wSess = n(r, "sh_w_sessions"), wReqs = n(r, "sh_w_reqs"), bSess = n(r, "sh_b_sessions");
            if (wSess >= 20 && wSess > bSess * 2 + 10) {
              add(label || "(unknown)", wSess, bSess, "distinct sessions",
                { requests: wReqs, distinct_sessions: wSess, baseline_distinct_sessions: bSess, filters: { ip: label } },
                wSess >= 100 ? "critical" : "warning", "baseline sessions");
            }
          } else if (d.id === "connection_abuse") {
            const wCnt = n(r, "ca_w_cnt"), wMax = n(r, "ca_w_max"), wAvg = n(r, "ca_w_avg");
            const bP95 = r.ca_b_p95 == null ? null : Number(r.ca_b_p95);
            if (wCnt >= 5 && wMax >= 50 && bP95 != null && bP95 > 0 && wMax > bP95 * 3) {
              add(label || "(unknown)", wMax, Math.round(bP95 * 10) / 10, "reqs/conn (max)",
                { max_conn_reqs: wMax, avg_conn_reqs: Math.round(wAvg * 10) / 10, requests: wCnt, baseline_p95: Math.round(bP95 * 10) / 10, filters: { ip: label } },
                wMax >= 500 ? "critical" : "warning", "baseline P95");
            }
          } else if (n(r, "cd_w_404") >= IP_DETECTOR_MIN_HITS && pct(n(r, "cd_w_404"), n(r, "w_total")) >= 70 && n(r, "cd_distinct_404") >= 15) {
            const w404 = n(r, "cd_w_404"), reqTotal = n(r, "w_total");
            add(label, w404, scaled(n(r, "cd_b_404")), "404 requests",
              { requests: reqTotal, not_found: w404, not_found_rate_pct: pct(w404, reqTotal), distinct_404_urls: n(r, "cd_distinct_404"), filters: { ip: label } });
          }
        }
        break;
      case "region_latency":
        for (const r of scan(ctx.geoLatencyRows)) {
          if (r.server_region) {
            latency(r, String(r.server_region), { server_region: r.server_region }, 5, 20, 2, 200);
          }
        }
        break;
      case "city_surges":
      case "city_error_spikes":
      case "city_latency_regressions":
      case "new_city_traffic":
        for (const r of scan(ctx.cityAggregateRows)) {
          const label = [r.city, r.region, r.country].filter(Boolean).join(", ");
          const w = n(r, "w_cnt"), b = n(r, "b_cnt");
          const filters = Object.fromEntries(["city", "region", "country"].filter((key) => r[key] != null).map((key) => [key, r[key]]));
          if (d.id === "city_latency_regressions") {
            latency(r, label, filters, 10, 50, 3, 500, "requests");
          } else if (d.id === "city_error_spikes") {
            const wErrors = n(r, "w_errors_4xx");
            const wRate = pct(wErrors, w), bRate = pct(n(r, "b_errors_4xx"), b);
            if (w >= 10 && wRate >= 10 && (b < 50 || wRate >= bRate * 3 + 5)) {
              add(label, wRate, bRate, "% errors", { requests: w, errors: wErrors, filters },
                wRate >= 50 ? "critical" : "warning");
            }
          } else if (d.id === "new_city_traffic") {
            if (w >= 5 && b === 0) {
              add(label, w, 0, "requests", { filters }, w >= 50 ? "warning" : "info");
            }
          } else if (w >= 20 && w > scaled(b) * 3) {
            const spikeRatio = w / Math.max(scaled(b), 1);
            add(label, w, scaled(b), "requests", { spike_ratio: Math.round(spikeRatio * 10) / 10, filters }, spikeRatio < 10 ? "info" : "warning");
          }
        }
        break;
      case "new_country_traffic":
      case "ua_monoculture":
      case "referer_monoculture":
      case "method_drift":
      case "proxy_surge": {
        const key = ({ new_country_traffic: "country", ua_monoculture: "ua", referer_monoculture: "referer", method_drift: "method", proxy_surge: "p_type" } as const)[d.id];
        const rows = scan(ctx.dimensionAggregateRows).filter((r) => r.dimension === key);
        const wTotal = rows.reduce((sum, r) => sum + n(r, "w_cnt"), 0);
        const bTotal = rows.reduce((sum, r) => sum + n(r, "b_cnt"), 0);
        for (const r of rows) {
          const label = r[key] == null ? "" : String(r[key]);
          if (!label || (d.id === "method_drift" && ["GET", "HEAD", "OPTIONS"].includes(label.toUpperCase()))) continue;
          const w = n(r, "w_cnt"), b = n(r, "b_cnt");
          const wShare = pct(w, wTotal), bShare = pct(b, bTotal);
          if (d.id === "new_country_traffic") {
            if (w >= 3 && b === 0) add(label, w, 0, "requests", { filters: { [key]: label } }, w >= 10 ? "warning" : "info");
          } else if (d.id === "proxy_surge") {
            const wProxy = pct(rows.filter((r) => r[key] != null && r[key] !== "").reduce((s, r) => s + n(r, "w_cnt"), 0), wTotal);
            const bProxy = pct(rows.filter((r) => r[key] != null && r[key] !== "").reduce((s, r) => s + n(r, "b_cnt"), 0), bTotal);
            if (w > 0 && wProxy >= 5 && wProxy >= bProxy * 2 + 5) add(label, wShare, bShare, "% traffic", { requests: w, filters: { [key]: label } });
          } else if (d.id === "method_drift") {
            if (w >= 20 && wShare >= 10 && (bTotal === 0 || wShare >= bShare * 2 + 5)) {
              const sev = wShare >= 25 ? "critical" : "warning";
              add(label, wShare, bShare, "% traffic", { requests: w, method: label, filters: { method: label } }, sev);
            }
          } else {
            const floor = d.id === "ua_monoculture" ? 25 : 20;
            if (wShare >= floor && (bTotal === 0 || wShare >= bShare * 3 + 10)) {
              const sev = wShare >= 50 ? "critical" : "warning";
              add(label, wShare, bShare, "% traffic", { requests: w, filters: { [key]: label } }, sev);
            }
          }
        }
        break;
      }
      case "connection_type_mix": {
        const rows = scan(ctx.dimensionAggregateRows).filter(
          (r) => r.dimension === "connection_type" && r.c_type != null && String(r.c_type) !== "",
        );
        const wTotal = rows.reduce((sum, r) => sum + n(r, "w_cnt"), 0);
        const bTotal = rows.reduce((sum, r) => sum + n(r, "b_cnt"), 0);
        for (const r of rows) {
          const w = n(r, "w_cnt"), b = n(r, "b_cnt");
          if (w < 20 || wTotal <= 0) continue;
          const wRate = Math.round(pct(w, wTotal) * 10) / 10;
          const bRate = Math.round(pct(b, bTotal) * 10) / 10;
          const wFrac = w / wTotal;
          const bFrac = bTotal > 0 ? b / bTotal : 0;
          if (wFrac >= 0.15 && (bTotal === 0 || wFrac >= bFrac * 2 + 0.05)) {
            const cType = String(r.c_type);
            const cSpeed = r.c_speed == null || String(r.c_speed) === "" ? "?" : String(r.c_speed);
            add(
              `${cType} / ${cSpeed}`,
              wRate,
              bRate,
              "% of typed traffic",
              {
                requests: w,
                c_type: r.c_type,
                c_speed: r.c_speed,
                filters: { c_type: r.c_type, ...(r.c_speed ? { c_speed: r.c_speed } : {}) },
              },
              "warning",
            );
          }
        }
        break;
      }
      case "new_asn_traffic":
      case "network_asn_health":
      case "asn_concentration":
      case "asn_hosting_shift":
        for (const r of scan(ctx.asnAggregateRows)) {
          if (r.asn == null) continue;
          const label = formatAsnDisplayLabel(r.asn as string | number), w = n(r, "w_cnt"), b = n(r, "b_cnt");
          const meta = { requests: w, asn: r.asn, filters: { asn: r.asn } };
          if (d.id === "new_asn_traffic") {
            if (w >= 20 && b === 0) add(label, w, 0, "requests", meta, w >= 100 ? "warning" : "info");
          } else if (d.id === "network_asn_health") {
            const wPlossCnt = n(r, "w_ploss_count"), bPlossCnt = n(r, "b_ploss_count");
            if (wPlossCnt >= 10 && bPlossCnt >= 50) {
              const wPlossPct = pct(n(r, "w_ploss_sum"), wPlossCnt);
              const bPlossPct = pct(n(r, "b_ploss_sum"), bPlossCnt);
              if (wPlossPct >= 5 && (bPlossPct <= 0 || wPlossPct >= bPlossPct * 3)) {
                add(label, wPlossPct, bPlossPct, "% packet loss",
                  { ...meta, ploss_samples: wPlossCnt }, wPlossPct >= 20 ? "critical" : "warning");
                continue;
              }
            }
            const wRttVarCnt = n(r, "w_rttvar_count"), bRttVarCnt = n(r, "b_rttvar_count");
            if (wRttVarCnt >= 10 && bRttVarCnt >= 50) {
              const wRttVar = n(r, "w_rttvar_sum") / wRttVarCnt / 1000;
              const bRttVar = n(r, "b_rttvar_sum") / bRttVarCnt / 1000;
              if (wRttVar >= 50 && bRttVar > 0 && wRttVar >= bRttVar * 3) {
                add(label, wRttVar, bRttVar, "ms RTT variance",
                  { ...meta, rttvar_samples: wRttVarCnt }, "warning");
                continue;
              }
            }
            const wRetCnt = n(r, "w_retrans_count"), bRetCnt = n(r, "b_retrans_count");
            if (wRetCnt >= 10 && bRetCnt >= 50) {
              const wRet = n(r, "w_retrans_sum") / wRetCnt;
              const bRet = n(r, "b_retrans_sum") / bRetCnt;
              if (wRet >= 5 && (bRet <= 0 || wRet >= bRet * 3)) {
                add(label, wRet, bRet, "retrans/req", { ...meta, retrans_samples: wRetCnt }, "warning");
              }
            }
          } else if (d.id === "asn_hosting_shift") {
            const wProxy = n(r, "w_proxy_total"), bProxy = n(r, "b_proxy_total"), wHosting = n(r, "w_hosting");
            const wShare = pct(wHosting, wProxy), bShare = pct(n(r, "b_hosting"), bProxy);
            if (wProxy >= 50 && wShare >= 30 && (bProxy === 0 || wShare >= bShare * 3 + 10)) {
              add(label, wShare, bShare, "% hosting", { window_hosting: wHosting, window_total: wProxy, asn: r.asn, filters: { asn: r.asn } }, wShare >= 60 ? "critical" : "warning");
            }
          } else {
            const wShare = pct(w, ctx.windowTotalRequests ?? 0), bShare = pct(b, ctx.baselineTotalRequests ?? 0);
            if (wShare >= 20 && ((ctx.baselineTotalRequests ?? 0) === 0 || wShare >= bShare * 3 + 10)) {
              add(label, wShare, bShare, "% traffic", meta, wShare >= 50 ? "critical" : "warning");
            }
          }
        }
        break;
      case "pop_latency_regression":
        for (const r of scan(ctx.geoLatencyRows)) {
          if (r.pop) latency(r, String(r.pop), { pop: r.pop }, 20, 50, 1.5, 100);
        }
        break;
      case "metro_delivery_degradation":
        for (const r of scan(ctx.geoLatencyRows)) {
          if (r.metro == null || r.pop != null || r.server_region != null) continue;
          const wTotal = n(r, "w_dr_total"), bTotal = n(r, "b_dr_total");
          const wMed = n(r, "w_med_dr"), bMed = n(r, "b_med_dr");
          if (wTotal >= 20 && bTotal >= 50 && wMed > 0 && bMed > 0 && wMed <= bMed * 0.5) {
            const wMbps = Math.round((wMed * 8 / 1e6) * 10) / 10;
            const bMbps = Math.round((bMed * 8 / 1e6) * 10) / 10;
            add(`CBSA ${r.metro}`, wMbps, bMbps, "Mbps (median)",
              { window_requests: wTotal, window_mbps: wMbps, baseline_mbps: bMbps, filters: { metro: r.metro } },
              bMbps > 0 && wMbps <= bMbps * 0.25 ? "critical" : "warning");
          }
        }
        break;
      case "asn_metro_performance":
        for (const r of scan(ctx.asnMetroRows)) {
          if (r.asn == null || r.metro == null) continue;
          const wMed = n(r, "w_med"), bMed = n(r, "b_med");
          const wTotal = n(r, "w_total"), bTotal = n(r, "b_total");
          if (wTotal >= 20 && bTotal >= 50 && bMed > 0 && wMed >= bMed * 1.5 && wMed - bMed >= 20) {
            add(`${formatAsnDisplayLabel(r.asn as string | number)} in CBSA ${r.metro}`, wMed, bMed, "ms RTT",
              { regression_ratio: wMed / bMed, requests: wTotal, filters: { asn: r.asn, country: "US" } },
              wMed >= bMed + 100 ? "critical" : "warning");
          }
        }
        break;
      case "botnet_grouping":
      case "cipher_spread": {
        const isBotnet = d.id === "botnet_grouping";
        const fpCol = ctx.selectedInputByDetector?.[d.id] ?? (ctx.availableColumns?.has("ja4") ? "ja4" : "ja3");
        for (const r of scan(ctx.fpAggregateRowsByDetector?.[d.id] ?? ctx.fpAggregateRows)) {
          const val = r[isBotnet ? "fp" : "cipher"];
          if (typeof val !== "string" || !val) continue;
          const wIps = n(r, "w_ips"), wReqs = n(r, "w_reqs"), bIps = n(r, "b_ips");
          const expected = bIps * windowHours / Math.max(baselineHours, 1);
          if (wIps < BOTNET_MIN_WINDOW_IPS || wIps <= expected * 3) continue;
          const sev = wIps >= 50 ? "critical" : "warning";
          if (isBotnet) {
            const ipRatio = wIps / Math.max(expected, 1);
            add(val, wIps, bIps, "distinct IPs",
              { requests: wReqs, ip_ratio: Math.round(ipRatio * 10) / 10, filters: { [fpCol]: val } }, sev);
          } else {
            const label = val.length > 12 ? `${val.slice(0, 12)}…` : val;
            add(label, wIps, scaled(bIps), "distinct IPs",
              { requests: wReqs, baseline_total_ips: bIps, sha: val, filters: { tls_ciphers_sha: val } }, sev);
          }
        }
        break;
      }
      case "residential_fingerprint_dispersion": {
        const fpCol = ctx.selectedInputByDetector?.[d.id] ?? (ctx.availableColumns?.has("ja4") ? "ja4" : "ja3");
        for (const r of scan(ctx.fpAggregateRowsByDetector?.[d.id] ?? ctx.fpAggregateRows)) {
          if (typeof r.fp !== "string" || !r.fp || r.cipher != null) continue;
          const wIps = n(r, "rfd_w_ips"), wAsns = n(r, "rfd_w_asns"), wReqs = n(r, "rfd_w_reqs");
          const bIps = n(r, "rfd_b_ips"), bAsns = n(r, "rfd_b_asns");
          if (wIps >= 30 && wAsns >= 5) {
            const asnExp = wAsns / Math.max(bAsns, 1);
            add(r.fp, wAsns, bIps, "ASNs",
              { [fpCol]: r.fp, ips: wIps, asns: wAsns, requests: wReqs, asn_expansion_ratio: Math.round(asnExp * 10) / 10, filters: { [fpCol]: r.fp } },
              asnExp >= 3 ? "critical" : "warning", "baseline IPs");
          }
        }
        break;
      }
      case "stale_browser_version":
        for (const r of scan(ctx.staleBrowserRows)) {
          const wReqs = n(r, "w_reqs"), wIps = n(r, "w_ips"), bReqs = n(r, "b_reqs");
          const surge = wReqs / Math.max(scaled(bReqs), 1);
          if (wReqs >= 500 && wReqs > scaled(bReqs) * 2.5) {
            add(String(r.label || "Unknown Chrome"), wReqs, wIps, "requests",
              { requests: wReqs, ips: wIps, surge_ratio: Math.round(surge * 10) / 10 },
              surge >= 5 ? "critical" : "warning", "distinct IPs");
          }
        }
        break;
      case "crawler_disparity":
        for (const r of scan(ctx.crawlerDisparityRows)) {
          const rawTok = r.label == null ? "" : String(r.label);
          const sampleUa = typeof r.sample_ua === "string" ? r.sample_ua : rawTok;
          const resolved = resolveBot ? (resolveBot(sampleUa) ?? resolveBot(rawTok)) : null;
          const brand = resolved?.botName ?? (rawTok
            ? rawTok.replace(/^[/._-\s]+|[/._-\s]+$/g, "").replace(/[_-]+/g, " ").replace(/\b\w/g, (c) => c.toUpperCase())
            : "Other Bot");
          const wCrawls = n(r, "w_crawls"), wRefs = n(r, "w_referrals"), wBytes = n(r, "w_bytes");
          const cPerR = n(r, "crawls_per_referral"), bCPerR = n(r, "baseline_crawls_per_referral");
          const bytesPerR = n(r, "bytes_per_referral"), bBytesPerR = n(r, "baseline_bytes_per_referral");
          const bwPct = Math.round(n(r, "bandwidth_share_pct") * 100) / 100;
          if (wCrawls >= 50 && (wRefs === 0 || cPerR >= 100 || bytesPerR >= 1_048_576)) {
            const isCrit = cPerR >= 5000 || wBytes >= 500_000_000 || (bwPct >= 10 && wRefs === 0);
            add(brand, cPerR, bCPerR, "crawls/referral", {
              crawls: wCrawls,
              referrals: wRefs,
              w_bytes: wBytes,
              bandwidth_share_pct: bwPct,
              crawls_per_referral: cPerR,
              baseline_crawls_per_referral: bCPerR,
              bytes_per_referral: bytesPerR,
              baseline_bytes_per_referral: bBytesPerR,
              ...(rawTok ? { filters: { ua: rawTok } } : {}),
            }, isCrit ? "critical" : "warning");
          }
        }
        break;
      case "impossible_distance": {
        const fpCol = ctx.selectedInputByDetector?.[d.id] ?? (ctx.availableColumns?.has("ja4") ? "ja4" : "ja3");
        for (const r of scan(ctx.impossibleDistanceRows)) {
          const fp = r.fp == null ? "" : String(r.fp);
          const hits = n(r, "hits");
          if (!fp || hits < 2) continue;
          const excessKm = Math.round(n(r, "worst_excess_km"));
          const distKm = Math.round(n(r, "max_dist_km"));
          const allowedKm = Math.round(n(r, "min_allowed_km"));
          const rawIp = r.sample_ip == null ? null : String(r.sample_ip);
          const sampleIp = rawIp && maskIps ? maskIp(rawIp) : rawIp;
          add(fp, distKm, allowedKm, "km", {
            hits,
            excess_km: excessKm,
            pop: r.pop ?? null,
            sample_ip: sampleIp,
            client_lat: n(r, "client_lat"),
            client_lon: n(r, "client_lon"),
            pop_lat: n(r, "pop_lat"),
            pop_lon: n(r, "pop_lon"),
            tcp_rtt: n(r, "tcp_rtt"),
            country: r.country ?? null,
            city: r.city ?? null,
            filters: { [fpCol]: fp },
          }, excessKm > 5000 ? "critical" : "warning", "max allowed");
        }
        break;
      }
      case "repeated_patterns":
      case "repeated_patterns_fp": {
        const isIp = d.id === "repeated_patterns";
        const fpCol = ctx.selectedInputByDetector?.[d.id] ?? (ctx.availableColumns?.has("ja4") ? "ja4" : "ja3");
        const rows = scan(isIp ? ctx.repeatedPatternsRows : ctx.repeatedPatternsFpRows);
        for (const r of rows) {
          const rawEntity = r.entity == null ? "" : String(r.entity);
          const entity = isIp && maskIps && rawEntity ? maskIp(rawEntity) : rawEntity;
          const nGaps = n(r, "n_gaps"), nEvents = n(r, "n_events");
          const meanInterval = n(r, "avg_interval"), stddev = n(r, "stddev_interval");
          const cv = n(r, "cv_corr"), modalFrac = n(r, "modal_frac");
          const spanS = n(r, "span_s"), modeGap = r.mode_gap == null ? null : Number(r.mode_gap);
          const divVal = n(r, isIp ? "distinct_ua" : "distinct_ip");
          const rps = spanS > 0 ? Math.round((nEvents / spanS) * 10000) / 10000 : 0;
          const score = Math.round(100 * (0.625 * (1 - Math.min(cv, 1)) + 0.375 * modalFrac));
          if (
            nGaps >= 12 && spanS > 0 && (nEvents / spanS) < 2 &&
            ((meanInterval >= 5 && cv < 0.3 && modalFrac >= 0.6) || (meanInterval >= 1 && meanInterval < 5 && modalFrac >= 0.85))
          ) {
            const sev = score >= 90 && nEvents >= 30 ? "critical" : (score >= 70 ? "warning" : "info");
            add(entity || "(unknown)", meanInterval, stddev, "s interval", {
              score,
              cv,
              modal_frac: modalFrac,
              mean_interval_s: meanInterval,
              stddev_s: stddev,
              mode_gap_s: modeGap,
              n_gaps: nGaps,
              n_events: nEvents,
              span_s: spanS,
              rps,
              [isIp ? "distinct_ua" : "distinct_ip"]: divVal,
              filters: { [isIp ? "ip" : fpCol]: entity },
            }, sev, "jitter (σ)");
          }
        }
        break;
      }
      case "vary_fragmentation":
        for (const r of scan(ctx.varyFragmentationRows)) {
          const url = String(r.url ?? "(unknown)");
          const vary = String(r.resp_vary ?? "");
          const total = n(r, "total"), hits = n(r, "hits"), cacheable = n(r, "cacheable");
          if (total < 20) continue;
          const hitPct = cacheable > 0 ? Math.round((hits * 1000) / cacheable) / 10 : 0;
          const sev = vary.trim() === "*" || (cacheable > 0 && hitPct < 20) ? "critical" : "warning";
          add(url, hitPct, null, "% HIT", { vary, requests: total, hits, cacheable, filters: { url, resp_vary: vary } }, sev);
        }
        break;
      case "ddos_detection_events":
        for (const r of scan(ctx.ddosDetectionEventsRows)) {
          const bucket = String(r.bucket ?? "(unknown)");
          const ddosReqs = n(r, "ddos_reqs"), total = n(r, "total");
          if (ddosReqs < 1) continue;
          const ddosPct = total > 0 ? Math.round((ddosReqs * 1000) / total) / 10 : 0;
          const sev = ddosPct >= 10 || ddosReqs >= 100 ? "critical" : "warning";
          add(bucket, ddosReqs, null, "reqs", { requests: total, ddos_pct: ddosPct, filters: { ddos_detected: "true" } }, sev);
        }
        break;
      case "fastly_error_spike":
        for (const r of scan(ctx.fastlyErrorRows)) {
          const code = String(r.fastly_error ?? "");
          const wCnt = n(r, "w_cnt"), bCnt = n(r, "b_cnt");
          const bScaled = scaled(bCnt);
          if (!code || wCnt < 5 || (bCnt > 0 && wCnt <= bScaled * 2)) continue;
          const sev = wCnt >= 50 || (bCnt === 0 && wCnt >= 20) ? "critical" : "warning";
          add(code, wCnt, bScaled, "errors", { baseline_errors: bCnt, filters: { fastly_error: code } }, sev);
        }
        break;
      case "waf_signal_spikes": {
        for (const r of scan(ctx.wafSignalRows)) {
          const signal = typeof r.signal === "string" ? r.signal.trim() : "";
          if (isExcludedWafSignal(signal)) continue;
          const wCnt = n(r, "w_cnt"), bCnt = n(r, "b_cnt");
          const expected = scaled(bCnt);
          if (wCnt >= 3 && wCnt > expected * 2 + 2) {
            const spikeRatio = wCnt / Math.max(expected, 0.5);
            add(signal, wCnt, expected, "hits",
              { spike_ratio: Math.round(spikeRatio * 10) / 10, filters: { waf_sig_ind: signal } },
              spikeRatio >= 10 ? "critical" : "warning");
          }
        }
        break;
      }
      case "origin_error_rate": {
        const rows = scan(ctx.originStatusRows);
        let wTotal = 0, bTotal = 0, w5xx = 0, b5xx = 0;
        for (const r of rows) {
          const st = n(r, "status");
          const wc = n(r, "w_cnt"), bc = n(r, "b_cnt");
          wTotal += wc;
          bTotal += bc;
          if (st >= 500) {
            w5xx += wc;
            b5xx += bc;
          }
        }
        const wRate = pct(w5xx, wTotal);
        const bRate = pct(b5xx, bTotal);
        if (wTotal > 0 && wRate >= 1.0 && wRate > bRate * 2) {
          for (const r of rows) {
            const st = n(r, "status"), wc = n(r, "w_cnt");
            if (st >= 500 && wc > 0) {
              add(`HTTP ${st}`, pct(wc, wTotal), 0, "%",
                { filters: { ost: st } }, wRate > 5 ? "critical" : "warning");
            }
          }
        }
        break;
      }
      case "origin_ip_failure": {
        const stats = scan(ctx.originIpRows)
          .map((r) => {
            const reqs = n(r, "requests");
            const o5 = n(r, "ost_5xx");
            return {
              oip: r.oip == null ? "" : String(r.oip),
              requests: reqs,
              errorPct: reqs > 0 ? Math.round((o5 * 1000) / reqs) / 10 : 0,
            };
          })
          .filter((r) => r.oip !== "" && r.oip !== "-" && r.requests >= 10);
        if (!stats.length) break;
        const sortedRates = stats.map((s) => s.errorPct).sort((a, b) => a - b);
        const mid = (sortedRates.length - 1) / 2;
        const lo = Math.floor(mid), hi = Math.ceil(mid);
        const medianRate = sortedRates[lo] + (sortedRates[hi] - sortedRates[lo]) * (mid - lo);
        for (const s of stats) {
          if (s.errorPct > medianRate * 3 && s.errorPct > 5) {
            add(s.oip, s.errorPct, Math.round(medianRate * 10) / 10, "% errors",
              { requests: s.requests, filters: { oip: s.oip } },
              s.errorPct > 20 ? "critical" : "warning",
              "peer median");
          }
        }
        break;
      }
      case "shield_path_degradation": {
        for (const r of scan(ctx.shieldRouteRows)) {
          const wCnt = n(r, "w_cnt"), wP50 = n(r, "w_p50"), bP50 = n(r, "b_p50");
          if (wCnt >= 5 && bP50 > 0 && wP50 > bP50 * 1.5 && r.edge_pop && r.shield_pop) {
            const ratio = wP50 / bP50;
            add(`${String(r.edge_pop)} → ${String(r.shield_pop)}`, wP50, bP50, "ms P50",
              { ratio: Math.round(ratio * 100) / 100, requests: wCnt },
              ratio >= 3.0 ? "critical" : "warning");
          }
        }
        break;
      }
      case "cache_hit_cliff":
            case "origin_latency_spike":
      case "timeout_split":
      case "http3_fallback":
        for (const r of scan(ctx.scalarAggregateRows)) {
          const cache = d.id === "cache_hit_cliff";
          const wCache = { hit: n(r, "w_hits"), miss: n(r, "w_miss") };
          const bCache = { hit: n(r, "b_hits"), miss: n(r, "b_miss") };
          const wTotal = cache ? cacheRatioCounts(wCache).denominator : n(r, "w_tr_total");
          const bTotal = cache ? cacheRatioCounts(bCache).denominator : n(r, "b_tr_total");
          const wQuic = n(r, "w_quic");
          const w = cache ? cacheRatio(wCache, "hit_ratio", 100) ?? 0 : pct(wQuic, wTotal);
          const b = cache ? cacheRatio(bCache, "hit_ratio", 100) ?? 0 : pct(n(r, "b_quic"), bTotal);
          if (d.id === "origin_latency_spike") {
            const wCount = n(r, "ottfb_w_cnt"), bCount = n(r, "ottfb_b_cnt");
            const wP95 = n(r, "ottfb_w_p95") / 1000.0, bP95 = n(r, "ottfb_b_p95") / 1000.0;
            if (wCount >= 10 && bCount >= 50 && bP95 > 0 && wP95 >= bP95 * 2 && wP95 - bP95 >= 1.0) {
               add("All origins", wP95, bP95, "ms P95", { regression_ratio: wP95 / bP95, requests: wCount }, wP95 >= bP95 * 5 ? "critical" : "warning");
            }
          } else if (d.id === "timeout_split") {
            const wCount = n(r, "oconnect_w_cnt"), bCount = n(r, "oconnect_b_cnt");
            const wc = n(r, "oconnect_ms_w_p95") / 1000.0, bc = n(r, "oconnect_ms_b_p95") / 1000.0;
            const wr = n(r, "read_ms_w_p95") / 1000.0, br = n(r, "read_ms_b_p95") / 1000.0;
            const connRegressed = wc >= bc * 2 && wc - bc >= 50;
            const readRegressed = wr >= br * 2 && wr - br >= 100;
            if (wCount >= 50 && bCount >= 100 && (connRegressed || readRegressed)) {
              const phase = connRegressed && (!readRegressed || wc - bc >= wr - br) ? "connect" : "read";
              const round1 = (value: number) => Math.round(value * 10) / 10;
              const cur = round1(phase === "connect" ? wc : wr);
              const base = round1(phase === "connect" ? bc : br);
              add(`Origin ${phase} P95`, cur, base, "ms (P95)", {
                phase,
                connect_p95_ms: round1(wc),
                baseline_connect_p95_ms: round1(bc),
                read_p95_ms: round1(wr),
                baseline_read_p95_ms: round1(br),
                window_requests: wCount,
              }, base > 0 && cur >= base * 3 ? "critical" : "warning");
            }
          } else if (wTotal >= 100 && bTotal >= (cache ? 200 : 100) && b >= (cache ? 40 : 30) && w <= b - (cache ? 15 : 20)) {
            const dropPts = Math.round((b - w) * 10) / 10;
            add(
              cache ? "Service-wide cache HIT ratio" : "Service-wide HTTP/3 share",
              w,
              b,
              cache ? "% HIT" : "% QUIC",
              cache
                ? { window_cacheable: wTotal, baseline_cacheable: bTotal, drop_pts: dropPts }
                : { window_quic: wQuic, window_total: wTotal, share_drop_pts: dropPts, filters: { transport: "tcp" } },
              b - w >= 30 ? "critical" : "warning",
            );
          }
        }
        break;
      default:
        throw new Error(`Cloud detector ${d.id} is advertised without an implementation`);
    }
    if (d.id === "cache_ttl_mismatch") {
      items.sort((a, b) => Math.round(Number(b.meta.avg_ttl_s)) - Math.round(Number(a.meta.avg_ttl_s)));
    } else if (d.id === "botnet_grouping") {
      items.sort((a, b) => Number(b.meta.ip_ratio) - Number(a.meta.ip_ratio));
    } else if (d.id === "residential_fingerprint_dispersion") {
      items.sort((a, b) => Number(b.meta.asn_expansion_ratio) - Number(a.meta.asn_expansion_ratio));
    } else if (d.id === "origin_retries") {
      items.sort((a, b) => {
        const diff = b.current_val - a.current_val;
        if (diff) return diff;
        const url = (item: InsightItem) => String((item.meta.filters as { url?: unknown })?.url ?? "");
        const left = Array.from(url(a), (char) => char.codePointAt(0)!);
        const right = Array.from(url(b), (char) => char.codePointAt(0)!);
        for (let i = 0; i < Math.min(left.length, right.length); i++) {
          if (left[i] !== right[i]) return left[i] - right[i];
        }
        const lengthDiff = left.length - right.length;
        if (lengthDiff) return lengthDiff;
        const isNull = (item: InsightItem) => (item.meta.filters as { url?: unknown })?.url == null;
        return Number(isNull(a)) - Number(isNull(b));
      });
    } else if (!["repeated_patterns", "repeated_patterns_fp", "low_and_slow", "impossible_distance", "crawler_disparity", "image_optimization_opportunities", "asn_metro_performance", "stale_browser_version", "orphaned_deep_crawl", "session_harvesting"].includes(d.id)) {
      items.sort((a, b) => Math.abs(b.current_val - (b.baseline_val ?? 0)) - Math.abs(a.current_val - (a.baseline_val ?? 0)));
    }
    const findings = items.slice(0, d.result_limit ?? 15);
    for (const item of findings) {
      const filters = item.meta.filters as Record<string, unknown> | undefined;
      const params = new URLSearchParams({ service: serviceId, start: windowStart, end: windowEnd });
      for (const [key, value] of Object.entries(filters ?? {})) {
        if (value != null && !(maskIps && key === "ip")) params.set(`filter_${key}`, String(value));
      }
      item.investigate_url = `/dashboard?${params}`;
    }
    return {
      id: d.id,
      title: d.title,
      description: d.description,
      category: d.category,
      severity: findings.some((i) => i.severity === "critical") ? "critical"
        : findings.some((i) => i.severity === "warning") ? "warning" : findings.length ? "info" : "clean",
      summary: (findings.length ? `${items.length} anomalies detected${items.length > findings.length ? `; showing ${findings.length}` : ""}` : `No ${d.title.toLowerCase()} detected`)
        + (ctx.selectedInputByDetector?.[d.id] ? ` (using ${ctx.selectedInputByDetector[d.id].toUpperCase()})` : ""),
      items: findings,
    };
  });

  return build_insights_envelope(
    cards,
    windowStart,
    windowEnd,
    baselineStart,
    baselineEnd,
    windowHours,
    baselineHours,
    ctx.windowTotalRequests ?? 0,
    {
      ...(ctx.sampling ? { sampling: ctx.sampling } : {}),
      ...((ctx.sampling || ctx.baselineSource) ? {
        estimates: {
          approximate: [...new Set([
            ...(ctx.sampling ? cards.map((card) => card.id) : []),
            ...(ctx.baselineSource?.approximate ?? []),
          ])],
          lower_bound: [...(ctx.baselineSource?.lowerBound ?? [])],
          deferred: [...(ctx.baselineSource?.deferred ?? [])],
        },
      } : {}),
    },
  );
}

export interface CacheCollapseDetailRequest {
  service_id?: string;
  url: string;
  window_size_hrs?: number;
  baseline_hours?: number;
}

export type CacheCollapseTimelinePoint = Schema<"CacheCollapseTimelinePoint">;

export interface CacheCollapseRecentMiss {
  timestamp: string;
  cache: string;
  pop: string | null;
  ip: string | null;
  status: number | null;
}

export interface CacheCollapseDetailResponse {
  url: string;
  window_hit_rate: number;
  baseline_hit_rate: number;
  baseline_hit_rate_defined: boolean;
  window_pass_rate: number;
  baseline_pass_rate: number;
  breakdown: {
    hits: number;
    misses: number;
    passes: number;
    other: number;
  };
  timeline: CacheCollapseTimelinePoint[];
  recent_misses: CacheCollapseRecentMiss[];
  clusters: unknown[];
  has_data: boolean;
}

export async function handleCacheCollapseDetail(
  body: CacheCollapseDetailRequest,
  ctx: {
    maskIps?: boolean;
    role?: ProductRole;
    rates?: {
      w_hits: number;
      w_miss: number;
      w_pass: number;
      w_total: number;
      b_hits: number;
      b_miss: number;
      b_pass: number;
      b_total: number;
    };
    timelineRows?: {
      bucket: string;
      total_requests: number;
      real_hits: number;
      misses: number;
    }[];
    missRows?: {
      timestamp: string;
      cache?: string | null;
      pop?: string | null;
      ip?: string | null;
      status?: number | null;
    }[];
  } = {},
): Promise<CacheCollapseDetailResponse> {
  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  const r = ctx.rates ?? {
    w_hits: 0,
    w_miss: 0,
    w_pass: 0,
    w_total: 0,
    b_hits: 0,
    b_miss: 0,
    b_pass: 0,
    b_total: 0,
  };

  const bCacheable = cacheRatioCounts({ hit: r.b_hits, miss: r.b_miss }).denominator;
  const wHitRateRatio = cacheRatio({ hit: r.w_hits, miss: r.w_miss }) ?? 0;
  const bHitRateRatio = cacheRatio({ hit: r.b_hits, miss: r.b_miss }) ?? 0;
  const wPassRateRatio = r.w_total > 0 ? r.w_pass / r.w_total : 0;
  const bPassRateRatio = r.b_total > 0 ? r.b_pass / r.b_total : 0;

  const timeline: CacheCollapseTimelinePoint[] = (ctx.timelineRows ?? []).map(
    (pt) => {
      const cacheable = cacheRatioCounts({ hit: pt.real_hits, miss: pt.misses }).denominator;
      return {
        bucket: pt.bucket,
        total_requests: pt.total_requests,
        real_hits: pt.real_hits,
        misses: pt.misses,
        expected_hits: Math.round(cacheable * bHitRateRatio),
        expected_hits_defined: bCacheable > 0,
        hit_rate: cacheRatio({ hit: pt.real_hits, miss: pt.misses }) ?? 0,
        hit_rate_defined: cacheable > 0,
      };
    },
  );

  const recentMisses: CacheCollapseRecentMiss[] = (ctx.missRows ?? []).map(
    (m) => ({
      timestamp: m.timestamp,
      cache: m.cache || "UNKNOWN",
      pop: m.pop ?? null,
      ip: m.ip ? (maskIps ? maskIp(m.ip) : m.ip) : null,
      status: m.status != null ? Number(m.status) : null,
    }),
  );

  return {
    url: body.url,
    window_hit_rate: wHitRateRatio * 100,
    baseline_hit_rate: bHitRateRatio * 100,
    baseline_hit_rate_defined: bCacheable > 0,
    window_pass_rate: wPassRateRatio * 100,
    baseline_pass_rate: bPassRateRatio * 100,
    breakdown: {
      hits: r.w_hits,
      misses: r.w_miss,
      passes: r.w_pass,
      other: Math.max(0, r.w_total - r.w_hits - r.w_miss - r.w_pass),
    },
    timeline,
    recent_misses: recentMisses,
    clusters: [],
    has_data: r.w_total + r.b_total > 0,
  };
}
