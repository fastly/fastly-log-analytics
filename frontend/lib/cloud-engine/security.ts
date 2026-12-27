/**
 * Feature F20 — Page 10 `/security` (Security, Bots, Proxy Watchdog & Threat Intel) Cloud-Engine Module.
 *
 * Parity with `backend/routers/security.py`, `backend/high_scale/security.py`,
 * `backend/repositories/security/watchdog.py`, and `backend/repositories/utils/response_shaping/domains.py` + `asn.py`:
 * - POST `/api/security/aggregates` and POST/GET `/api/security/bundle`
 * - GET `/api/security/threat-intel`
 * - GET `/api/security/proxies/export` (`format=fastly-acl` with `"ip,comment"` and `format=plain`)
 */

import { sqlEscape } from "@/lib/sqlBuilder";
import { duckSqlString, getDuckDBEngine, interpolateSqlParams, type DuckDBReadContext, type DuckDBColumnType } from "./dashboard/duckdb";
import { QueryConsolidator } from "./dashboard/consolidator";
import { Hll } from "./dashboard/hll";
import {
  BOT_UA_CLASSIFY_LIMIT,
  classifyUserAgentCountsSync,
  loadWellKnownBots,
  matchWellKnownBots,
  type BotRow,
  type WellKnownBot,
} from "./bots/classify";
import {
  summarizeBotEfficiencyRows,
  summarizeWellKnownBotRows,
  type BotEfficiencyRow,
  type WellknownBotRow,
} from "./bots/summarize";
import { POP_COORDINATES, haversineKm } from "./origin";
import { buildBaseWhere, formatAsnLabel, type FilterSpec } from "./performance";
import type { components, Expect } from "@/types/api";
import { normalizeProductRole, productRoleMasksPii } from "@/types/product-role";
import { roundTo, toNum } from "./engine-utils";
import { loadAsnNames } from "./asn-names";
import { extractFilterFieldNames, resolveRangeTokenWindow } from "./query-params";
import {
  SECURITY_SHARED_BREAKDOWN_SPECS,
  type SecuritySharedBreakdownSection,
  type SharedSecurityBreakdownSpec,
} from "./security-breakdowns";
import {
  accumulateChunkedBreakdownRow,
  buildChunkedBreakdownSql,
  buildDimensionBreakdownSql,
  finalizeChunkedBreakdown,
  shapeDimensionBreakdownRows,
  type ChunkedDimensionEntry,
  type CloudDimensionBreakdownSpec,
} from "./breakdowns";

export type SecuritySectionName = NonNullable<
  components["schemas"]["SecurityAggregatesRequest"]["sections"]
>[number];

export const ALL_SECURITY_SECTIONS = [
  "tls_fingerprints",
  "tls_ciphers",
  "fingerprint_coverage",
  "req_size_dist",
  "top_ips_header",
  "ipv6_adoption",
  "proxy_dist",
  "conn_reuse_dist",
  "verified_bots_ts",
  "ngwaf_verified_bots",
  "ngwaf_verified_bots_ts",
  "wellknown_bots",
  "bot_efficiency",
  "top_bots",
  "proxies",
] as const satisfies readonly SecuritySectionName[];

type _AllSecuritySectionsComplete = Expect<
  Exclude<SecuritySectionName, (typeof ALL_SECURITY_SECTIONS)[number]> extends never
    ? true
    : false
>;

export const SECURITY_REQ_HEADER_BUCKETS: ReadonlyArray<readonly [number, string]> = [
  [256, "0-256B"],
  [1024, "256B-1KB"],
  [4096, "1KB-4KB"],
  [8192, "4KB-8KB"],
  [32768, "8KB-32KB"],
] as const;
export const SECURITY_REQ_HEADER_LAST = ">32KB";

export function bucketOf(
  value: number,
  bounds: ReadonlyArray<readonly [number, string]>,
  last: string,
): string {
  return bounds.find(([upTo]) => value <= upTo)?.[1] ?? last;
}

export const SECURITY_CONN_REUSE_BUCKETS: ReadonlyArray<readonly [number, string]> = [
  [1, "1 (New)"],
  [5, "2-5"],
  [20, "6-20"],
  [100, "21-100"],
] as const;
export const SECURITY_CONN_REUSE_LAST = ">100";

export const ACTIVE_CLIENTS_LIMIT = 100;
export const IMPOSSIBLE_DIST_SPEED_KM_PER_MS = 100.0;
export const IMPOSSIBLE_DIST_BUFFER_KM = 150.0;

export const SECURITY_ROLLUPS = {
  sec_tls_fingerprints: "sec_tls_fingerprints",
  sec_req_size_dist: "sec_req_size_dist",
  sec_conn_reuse_dist: "sec_conn_reuse_dist",
  sec_proxy_dist: "sec_proxy_dist",
  sec_ipv6_adoption: "sec_ipv6_adoption",
  sec_verified_bots_ts: "sec_verified_bots_ts",
} as const;

const WELLKNOWN_UA_CANDIDATES = 5000;
const WELLKNOWN_UA_MATCHES = 500;
const WELLKNOWN_PAIR_LIMIT = 10_000;
const BOT_EFFICIENCY_UA_LIMIT = 2000;

export interface SecurityAggregatesRequest {
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>;
  start_time?: string | null;
  end_time?: string | null;
  range_token?: string | null;
  anchor?: string | null;
  service_id?: string | null;
  bucket_seconds?: number | null;
  filters?: FilterSpec | null;
  custom_filters?: FilterSpec | null;
  sections?: SecuritySectionName[] | null;
  mask_ips?: boolean;
  signal?: AbortSignal;
}

export interface SecurityFingerprintItem {
  fingerprint: string;
  ip_count: number;
  request_count: number;
}

export interface SecurityCipherItem {
  cipher: string;
  ip_count: number;
  request_count: number;
  share_pct: number;
}

export interface SecurityBucketItem {
  bucket: string;
  count: number;
}

export interface SecurityTopIpHeaderItem {
  ip: string;
  max_header: number;
}

export interface SecurityIpv6Point {
  time: string;
  pct: number;
}

export interface SecurityProxyTypeItem {
  type: string;
  proxy_type?: string;
  count: number;
}

export interface SecurityVerifiedBotTsPoint {
  time: string;
  bot_type: string;
  count: number;
}

export interface SecurityNgwafBotItem {
  bot_name: string;
  wellknown_bot_name: string | null;
  bot_category: string | null;
  request_count: number;
}

export interface SecurityNgwafBotTsPoint {
  time: string;
  bot_name: string;
  count: number;
}

type ApiSecurityAggregates = components["schemas"]["SecurityAggregatesResponse"];
type ApiActiveClientItem = components["schemas"]["ActiveClientItem"];

export interface SecurityActiveClientItem extends ApiActiveClientItem {
  ip: string;
  asn_name: string;
  rtt_min_ms: number;
  tcp_rtt_ms: number | null;
  distance_km: number | null;
  pop: string | null;
  client_lat: number | null;
  client_lon: number | null;
  pop_lat: number;
  pop_lon: number;
  impossible_distance: boolean;
  impossible_dist?: boolean;
  risk_level: "High" | "Medium" | "Low";
  country: string | null;
  city: string | null;
}

/** The Proxy Watchdog slice of the shared `SecurityAggregatesResponse` wire contract (High-Scale's shape). */
export type SecurityProxiesData = Pick<
  ApiSecurityAggregates,
  "active_proxies_count" | "tunnel_requests_count" | "distance_mismatches_count" | "traffic_quality" | "suspicious_isps"
> & {
  active_clients: SecurityActiveClientItem[];
};

export interface SecurityAggregatesResponse extends Partial<SecurityProxiesData> {
  tls_fingerprints?: SecurityFingerprintItem[];
  tls_ciphers?: SecurityCipherItem[];
  fingerprint_coverage?: { tls_ciphers_sha: number };
  req_size_dist?: SecurityBucketItem[];
  top_ips_header?: SecurityTopIpHeaderItem[];
  ipv6_adoption?: SecurityIpv6Point[];
  proxy_dist?: SecurityProxyTypeItem[];
  conn_reuse_dist?: SecurityBucketItem[];
  verified_bots_ts?: SecurityVerifiedBotTsPoint[];
  ngwaf_configured?: boolean;
  ngwaf_verified_bots?: SecurityNgwafBotItem[];
  ngwaf_verified_bots_ts?: SecurityNgwafBotTsPoint[];
  wellknown_bots?: WellknownBotRow[];
  bot_efficiency?: BotEfficiencyRow[];
  bots?: BotRow[];
  ngwaf_bots?: Array<{ bot_name: string; name?: string; bot_category: string | null; requests: number }>;
  rdns_verification_available?: boolean;
  truncated?: boolean;
  _approx?: boolean;
  _approx_note?: string;
}

export type ThreatIntelRow = components["schemas"]["ThreatIntelItem"];

export interface ThreatIntelListResponse {
  data: ThreatIntelRow[];
}

export interface SecurityEngineClient {
  getAvailableColumns: () => Promise<ReadonlySet<string>>;
  tryRollup?: (
    name: string,
    opts: { startTime: string; endTime: string; serviceId: string },
  ) => Promise<Record<string, unknown>[] | null>;
  query: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
  forEachRow?: (sql: string, params: unknown[], visit: (row: Record<string, unknown>) => void, signal?: AbortSignal) => Promise<void>;
}

let customSecurityClient: SecurityEngineClient | null = null;

export function setSecurityEngineClient(client: SecurityEngineClient | null): void {
  customSecurityClient = client;
}

export async function getSecurityEngineClient(context?: DuckDBReadContext): Promise<SecurityEngineClient> {
  if (customSecurityClient) return customSecurityClient;
  const engine: DuckDBReadContext & {
    queryRollup?: (
      name: string,
      opts: { startTime: string; endTime: string; serviceId: string },
    ) => Promise<Record<string, unknown>[] | null>;
  } = context ?? getDuckDBEngine().readContext();
  const requestsSql = (sql: string) => sql.replace(/\bFROM\s+logs\b/gi, "FROM requests");
  return {
    async getAvailableColumns(): Promise<ReadonlySet<string>> {
      return engine.getPresentColumns();
    },
    tryRollup: engine.queryRollup ? (name, opts) => engine.queryRollup!(name, opts) : undefined,
    async query(sql: string, params?: unknown[], signal?: AbortSignal): Promise<Record<string, unknown>[]> {
      const rewritten = requestsSql(sql);
      if (typeof engine.querySql === "function") return engine.querySql(rewritten, params, signal);
      if (typeof engine.executeSql === "function") return engine.executeSql(rewritten, params, signal);
      return [];
    },
    forEachRow: (sql, params, visit, signal) => engine.forEachRow(interpolateSqlParams(requestsSql(sql), params), visit, signal),
  };
}

async function forEachSecurityRow(
  client: SecurityEngineClient,
  sql: string,
  params: unknown[],
  visit: (row: Record<string, unknown>) => void,
  signal?: AbortSignal,
): Promise<void> {
  if (client.forEachRow) return client.forEachRow(sql, params, visit, signal);
  for (const row of await client.query(sql, params, signal)) visit(row);
}

function toIsoTimestamp(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "number") return new Date(value).toISOString();
  return String(value ?? "");
}

import { maskIp } from "./pii-mask";

export function maskIpValue(ip: string, maskIps = false): string {
  if (!maskIps) return ip;
  return maskIp(ip);
}

/**
 * Mirrors `_expand_security_sections` in `backend/routers/security.py`:
 * - `{"ngwaf_verified_bots", "ngwaf_verified_bots_ts"}` union group
 * - `tls_fingerprints` implies `fingerprint_coverage`
 */
export function expandSecuritySections(
  sections?: readonly string[] | null,
): Set<SecuritySectionName> {
  if (!sections || sections.length === 0) {
    return new Set(ALL_SECURITY_SECTIONS);
  }
  const out = new Set<SecuritySectionName>();
  for (const s of sections) {
    if ((ALL_SECURITY_SECTIONS as readonly string[]).includes(s)) {
      out.add(s as SecuritySectionName);
    }
  }
  if (out.has("ngwaf_verified_bots") || out.has("ngwaf_verified_bots_ts")) {
    out.add("ngwaf_verified_bots");
    out.add("ngwaf_verified_bots_ts");
  }
  if (out.has("tls_fingerprints")) {
    out.add("fingerprint_coverage");
  }
  return out.size > 0 ? out : new Set(ALL_SECURITY_SECTIONS);
}

export function buildReqHeaderBucketCaseSql(colExpr = "h"): string {
  return `CASE
    WHEN ${colExpr} <= 256 THEN '0-256B'
    WHEN ${colExpr} <= 1024 THEN '256B-1KB'
    WHEN ${colExpr} <= 4096 THEN '1KB-4KB'
    WHEN ${colExpr} <= 8192 THEN '4KB-8KB'
    WHEN ${colExpr} <= 32768 THEN '8KB-32KB'
    ELSE '>32KB'
  END`;
}

export function buildConnReuseBucketCaseSql(colExpr = "c"): string {
  return `CASE
    WHEN ${colExpr} <= 1 THEN '1 (New)'
    WHEN ${colExpr} <= 5 THEN '2-5'
    WHEN ${colExpr} <= 20 THEN '6-20'
    WHEN ${colExpr} <= 100 THEN '21-100'
    ELSE '>100'
  END`;
}

function securityIpExpr(availableColumns?: ReadonlySet<string>): string {
  if (availableColumns?.has("client_ip")) {
    return availableColumns.has("ip")
      ? "COALESCE(NULLIF(CAST(client_ip AS VARCHAR), ''), ip)"
      : "client_ip";
  }
  return "ip";
}

function toCloudBreakdownSpec<
  S extends SharedSecurityBreakdownSpec["section"],
  R = Record<string, unknown>,
>(shared: SharedSecurityBreakdownSpec & { section: S }): CloudDimensionBreakdownSpec<S, R> {
  return {
    section: shared.section,
    field: shared.field,
    keyField: shared.keyField as keyof R & string,
    limit: shared.limit,
    includeUniqIp: shared.includeUniqIp,
    includeSharePct: shared.includeSharePct,
    tieBreakAsc: shared.tieBreakAsc,
    ...(shared.requireAvailableColumn !== undefined ? { requireAvailableColumn: shared.requireAvailableColumn } : {}),
    rejectOnCustomClientIp: shared.rejectOnCustomClientIp,
  };
}

export type SecurityDimensionBreakdownMap = {
  [S in SecuritySharedBreakdownSection]: CloudDimensionBreakdownSpec<
    S,
    NonNullable<SecurityAggregatesResponse[S]>[number]
  >;
};

export const SECURITY_DIMENSION_BREAKDOWNS: SecurityDimensionBreakdownMap = Object.fromEntries(
  (Object.values(SECURITY_SHARED_BREAKDOWN_SPECS) as readonly SharedSecurityBreakdownSpec[]).map(
    (shared) => [shared.section, toCloudBreakdownSpec(shared)],
  ),
) as SecurityDimensionBreakdownMap;

export function buildSecurityTlsFingerprintsSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  return buildDimensionBreakdownSql(SECURITY_DIMENSION_BREAKDOWNS.tls_fingerprints, {
    whereSql,
    params,
    ipCol,
    availableColumns,
  });
}

export function buildSecurityTlsCiphersSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  return buildDimensionBreakdownSql(SECURITY_DIMENSION_BREAKDOWNS.tls_ciphers, {
    whereSql,
    params,
    ipCol,
    availableColumns,
  });
}

export function buildSecurityFingerprintCoverageSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const sql = `
    SELECT
      COUNT(*) AS total_rows,
      COUNT(*) FILTER (WHERE tls_ciphers_sha IS NOT NULL AND CAST(tls_ciphers_sha AS VARCHAR) != '') AS populated
    FROM logs
    WHERE (${whereSql})
  `.trim();
  return { sql, params };
}

export function buildSecurityReqSizeDistSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const bucketCase = buildReqHeaderBucketCaseSql("h");
  const sql = `
    SELECT
      ${bucketCase} AS bucket,
      COUNT(*) AS count,
      MIN(h) AS min_val
    FROM (
      SELECT TRY_CAST(req_header_bytes AS BIGINT) AS h
      FROM logs
      WHERE (${whereSql})
    )
    WHERE h IS NOT NULL
    GROUP BY bucket
    ORDER BY min_val ASC
  `.trim();
  return { sql, params };
}

export function buildSecurityTopIpsHeaderSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  const sql = `
    SELECT
      CAST(${ipCol} AS VARCHAR) AS ip,
      MAX(TRY_CAST(req_header_bytes AS BIGINT)) AS max_header
    FROM logs
    WHERE (${whereSql})
      AND ${ipCol} IS NOT NULL
      AND CAST(${ipCol} AS VARCHAR) != ''
      AND TRY_CAST(req_header_bytes AS BIGINT) IS NOT NULL
    GROUP BY 1
    ORDER BY max_header DESC
    LIMIT 10
  `.trim();
  return { sql, params };
}

/** The user agents High-Scale classifies into known bots: the top 2,000 by count. */
export function buildSecurityTopUserAgentsSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
  limit = BOT_UA_CLASSIFY_LIMIT,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const sql = `
    SELECT CAST(ua AS VARCHAR) AS ua, COUNT(*) AS cnt
    FROM logs
    WHERE (${whereSql})
      AND ua IS NOT NULL
      AND CAST(ua AS VARCHAR) != ''
    GROUP BY 1
    ORDER BY cnt DESC, ua ASC
    LIMIT ${limit}
  `.trim();
  return { sql, params };
}

/** The busiest (ua, ip) pairs among the given known-bot user agents. */
export function buildSecurityWellKnownBotPairsSql(
  req: SecurityAggregatesRequest,
  botUserAgents: readonly string[],
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  const inList = botUserAgents.map((ua) => duckSqlString(ua)).join(", ");
  const sql = `
    SELECT CAST(ua AS VARCHAR) AS ua, CAST(${ipCol} AS VARCHAR) AS ip, COUNT(*) AS cnt
    FROM logs
    WHERE (${whereSql})
      AND CAST(ua AS VARCHAR) IN (${inList})
      AND COALESCE(CAST(${ipCol} AS VARCHAR), '') != ''
    GROUP BY 1, 2
    ORDER BY cnt DESC, ua ASC, ip ASC
    LIMIT ${WELLKNOWN_PAIR_LIMIT}
  `.trim();
  return { sql, params };
}

/**
 * Bot efficiency inputs, as in the High-Scale reader: the top user agents by bytes
 * with site totals, and unique referring IPs per referral stem from human traffic.
 */
export function buildSecurityBotEfficiencySql(
  req: SecurityAggregatesRequest,
  availableColumns: ReadonlySet<string>,
  topUaLimit = 0,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  const bytes = availableColumns.has("resp_bytes") ? "TRY_CAST(resp_bytes AS BIGINT)" : "0";
  const referer = availableColumns.has("referer") ? "COALESCE(CAST(referer AS VARCHAR), '')" : "''";
  const topUaCte = topUaLimit > 0
    ? `,
    top_ua AS (
      SELECT 'top_ua' AS kind, key, cnt, 0::BIGINT AS resp_bytes, 0::BIGINT AS site_cnt, 0::BIGINT AS site_resp_bytes
      FROM ua_all WHERE key != ''
      ORDER BY cnt DESC, key ASC
      LIMIT ${topUaLimit}
    )`
    : "";
  const topUaUnion = topUaLimit > 0
    ? "\n      UNION ALL SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes FROM top_ua"
    : "";
  const sql = `
    WITH scoped AS NOT MATERIALIZED (
      SELECT
        COALESCE(CAST(ua AS VARCHAR), '') AS key,
        ${bytes} AS resp_bytes,
        CAST(${ipCol} AS VARCHAR) AS ip,
        ${referer} AS ref
      FROM logs
      WHERE (${whereSql})
    ),
    ua_all AS (
      SELECT key, COUNT(*) AS cnt,
             COALESCE(SUM(resp_bytes), 0)::BIGINT AS resp_bytes,
             (SUM(COUNT(*)) OVER ())::BIGINT AS site_cnt,
             COALESCE(SUM(SUM(resp_bytes)) OVER (), 0)::BIGINT AS site_resp_bytes
      FROM scoped
      GROUP BY 1
    ),
    ua_agg AS (
      SELECT 'ua' AS kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes
      FROM ua_all WHERE key != ''
      ORDER BY resp_bytes DESC, cnt DESC, key ASC
      LIMIT ${BOT_EFFICIENCY_UA_LIMIT}
    )${topUaCte},
    ref_extracted AS (
      SELECT ip,
             COALESCE(
               NULLIF(
                 CASE WHEN contains(lower(key), '-user') OR contains(lower(key), '-externalfetcher')
                   THEN regexp_extract(lower(key), '([a-z0-9]+)-(?:user|externalfetcher)', 1) ELSE '' END,
                 ''),
               regexp_extract(lower(ref), 'https?://(?:www\\.)?([^/.:;\\s]+)', 1)) AS ref_stem
      FROM scoped
      WHERE COALESCE(ip, '') != ''
        AND ((ref != '' AND ref != '-') OR contains(lower(key), '-user') OR contains(lower(key), '-externalfetcher'))
        AND NOT regexp_matches(lower(key), '(bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|headless)')
    ),
    ref_agg AS (
      SELECT 'ref' AS kind, ref_stem AS key, COUNT(DISTINCT ip) AS cnt,
             0::BIGINT AS resp_bytes, 0::BIGINT AS site_cnt, 0::BIGINT AS site_resp_bytes
      FROM ref_extracted WHERE ref_stem != '' GROUP BY ref_stem
    )
    SELECT * FROM (
      SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes FROM ua_agg${topUaUnion}
      UNION ALL SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes FROM ref_agg
    )
    ORDER BY kind DESC, resp_bytes DESC, cnt DESC, key ASC
  `.trim();
  return { sql, params };
}

function createBotEfficiencyAccumulator() {
  const agents = new Map<string, { count: number; bytes: number }>();
  // A bot first seen in a later chunk can match an earlier referral stem.
  const referrals = new Map<string, number>();
  let siteCount = 0;
  let siteBytes = 0;
  return {
    async addChunk(
      client: SecurityEngineClient,
      req: SecurityAggregatesRequest,
      columns: ReadonlySet<string>,
      topUaOpts?: { topUaLimit: number; onTopUa: (ua: string, count: number) => void },
    ) {
      const { sql, params } = buildSecurityBotEfficiencySql(req, columns, topUaOpts?.topUaLimit ?? 0);
      let countedSite = false;
      await forEachSecurityRow(client, sql, params, (row) => {
        const key = String(row.key ?? "");
        const count = Math.trunc(toNum(row.cnt));
        if (row.kind === "ref") {
          referrals.set(key, (referrals.get(key) ?? 0) + count);
        } else if (row.kind === "top_ua") {
          topUaOpts?.onTopUa(key, count);
        } else if (row.kind === "ua") {
          if (!countedSite) {
            siteCount += Math.trunc(toNum(row.site_cnt));
            siteBytes += Math.trunc(toNum(row.site_resp_bytes));
            countedSite = true;
          }
          const agent = agents.get(key) ?? { count: 0, bytes: 0 };
          agent.count += count;
          agent.bytes += Math.trunc(toNum(row.resp_bytes));
          agents.set(key, agent);
        }
      }, req.signal);
    },
    *rows(): Iterable<[string, string, number, number]> {
      yield ["site", "", siteCount, siteBytes];
      for (const [key, agent] of agents) yield ["ua", key, agent.count, agent.bytes];
      for (const [key, count] of referrals) yield ["ref", key, count, 0];
    },
  };
}

export function buildSecurityConnReuseDistSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const bucketCase = buildConnReuseBucketCaseSql("c");
  const sql = `
    SELECT
      ${bucketCase} AS bucket,
      COUNT(*) AS count,
      MIN(c) AS min_val
    FROM (
      SELECT TRY_CAST(conn_requests AS BIGINT) AS c
      FROM logs
      WHERE (${whereSql})
    )
    WHERE c IS NOT NULL AND c > 0
    GROUP BY bucket
    ORDER BY min_val ASC
  `.trim();
  return { sql, params };
}

function observedFlagSql(field: "is_ipv6" | "is_bot", columns?: ReadonlySet<string>): string {
  if (!columns?.has(field)) return "CAST(NULL AS INTEGER)";
  const value = `LOWER(CAST(${field} AS VARCHAR))`;
  return `CASE WHEN ${value} IN ('1', 'true', 't', 'yes') THEN 1
               WHEN ${value} IN ('0', 'false', 'f', 'no') THEN 0 END`;
}

export function buildSecurityIpv6AdoptionSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const sql = `
    SELECT
      date_trunc('hour', EPOCH_MS(CAST(ts_ms AS BIGINT))) AS bucket_ts,
      AVG(${observedFlagSql("is_ipv6", availableColumns)}) * 100.0 AS pct
    FROM logs
    WHERE (${whereSql})
    GROUP BY bucket_ts
    ORDER BY bucket_ts ASC
  `.trim();
  return { sql, params };
}

export function buildSecurityProxyDistSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const col = availableColumns?.has("proxy_type") ? "proxy_type" : "p_type";
  const sql = `
    SELECT
      CAST(${col} AS VARCHAR) AS type,
      COUNT(*) AS count
    FROM logs
    WHERE (${whereSql})
      AND ${col} IS NOT NULL
      AND CAST(${col} AS VARCHAR) != ''
    GROUP BY type
    ORDER BY count DESC
  `.trim();
  return { sql, params };
}

export function buildSecurityVerifiedBotsTsSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const bucketSeconds = Math.max(60, Math.trunc(toNum(req.bucket_seconds, 300)));
  const sql = `
    SELECT
      time_bucket(INTERVAL '${bucketSeconds} seconds', EPOCH_MS(CAST(ts_ms AS BIGINT))) AS bucket_ts,
      SUBSTR(TRIM(tag), LENGTH('VERIFIED-BOT.') + 1) AS bot_type,
      COUNT(*) AS count
    FROM logs, UNNEST(STRING_SPLIT(CAST(waf_sig AS VARCHAR), ',')) AS tags(tag)
    WHERE (${whereSql})
      AND waf_sig IS NOT NULL
      AND CONTAINS(LOWER(CAST(waf_sig AS VARCHAR)), 'verified-bot.')
      AND STARTS_WITH(LOWER(TRIM(tag)), 'verified-bot.')
      AND LENGTH(TRIM(tag)) > LENGTH('VERIFIED-BOT.')
    GROUP BY bucket_ts, bot_type
    ORDER BY bucket_ts ASC, bot_type ASC
  `.trim();
  return { sql, params };
}

export function buildSecurityProxiesSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  const rttMinCol = availableColumns?.has("rtt_min")
    ? "COALESCE(rtt_min, tcpi_min_rtt)" : "tcpi_min_rtt";
  const tcpRttCol = availableColumns?.has("tcp_rtt")
    ? "COALESCE(tcp_rtt, tcpi_rtt)" : "tcpi_rtt";
  const sql = `
    SELECT
      CAST(${ipCol} AS VARCHAR) AS ip,
      TRY_CAST(asn AS BIGINT) AS asn,
      TRY_CAST(${rttMinCol} AS DOUBLE) AS rtt_min,
      TRY_CAST(${tcpRttCol} AS DOUBLE) AS tcp_rtt,
      TRY_CAST(lat AS DOUBLE) AS lat,
      TRY_CAST(lon AS DOUBLE) AS lon,
      CAST(pop AS VARCHAR) AS pop,
      CAST(country AS VARCHAR) AS country,
      CAST(city AS VARCHAR) AS city
    FROM logs
    WHERE (${whereSql})
      AND TRY_CAST(${rttMinCol} AS DOUBLE) > 0
    LIMIT 5000
  `.trim();
  return { sql, params };
}

function matchedWafRulesSql(columns?: ReadonlySet<string>): string {
  const fields = ["waf_logged_rules", "waf_blocked_rules"].filter((field) => !columns || columns.has(field));
  if (!fields.length) return "NULL";
  const matched = fields.map((field) => `CAST(${field} AS VARCHAR) != ''`).join(" OR ");
  const matches = `COUNT(*) FILTER (WHERE ${matched})`;
  if (fields.length < 2) return `NULLIF(${matches}, 0)`;
  const observed = fields.map((field) => `${field} IS NOT NULL`).join(" AND ");
  return `CASE WHEN BOOL_AND(${observed}) THEN ${matches} ELSE NULLIF(${matches}, 0) END`;
}

export function buildSecurityThreatIntelSql(
  req: SecurityAggregatesRequest,
  availableColumns?: ReadonlySet<string>,
  chunked = false,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const hasJa3 = !availableColumns || availableColumns.has("ja3");
  const hasJa4 = !availableColumns || availableColumns.has("ja4");
  const fpExpr =
    hasJa3 && hasJa4
      ? "COALESCE(NULLIF(CAST(ja3 AS VARCHAR), ''), NULLIF(CAST(ja4 AS VARCHAR), ''))"
      : hasJa3
        ? "NULLIF(CAST(ja3 AS VARCHAR), '')"
        : hasJa4
          ? "NULLIF(CAST(ja4 AS VARCHAR), '')"
          : "NULL";
  const flag = observedFlagSql("is_bot", availableColumns);
  const botCount = `CASE WHEN COUNT(${flag}) = COUNT(*) THEN SUM(${flag})::BIGINT END`;
  const pTypeExpr = !availableColumns || availableColumns.has("p_type")
    ? "CASE WHEN BOOL_OR(CAST(p_type AS VARCHAR) != '') THEN 1 WHEN COUNT(p_type) = COUNT(*) THEN 0 END"
    : "NULL";
  const sql = `
    SELECT
      ${fpExpr} AS tls_fingerprint,
      COUNT(*) AS requests,
      MODE(CAST(country AS VARCHAR)) AS top_country,
      ${matchedWafRulesSql(availableColumns)} AS matched_waf_rules_count,
      ${chunked ? `${botCount} AS bot_count` : `ROUND((${botCount}) * 100.0 / COUNT(*), 2) AS bot_percentage`},
      ${pTypeExpr} AS is_anonymized_proxy
    FROM logs
    WHERE (${whereSql})
      AND ${fpExpr} IS NOT NULL
    GROUP BY tls_fingerprint
    ${chunked ? "" : "ORDER BY requests DESC LIMIT 50"}
  `.trim();
  return { sql, params };
}

export function evaluateImpossibleDistance(params: {
  rttMinUs: number | null;
  tcpRttUs: number | null;
  clientLat: number | null;
  clientLon: number | null;
  pop: string | null;
}): {
  distanceKm: number | null;
  popLat: number;
  popLon: number;
  impossibleDist: boolean;
  isTunnel: boolean;
  isMed: boolean;
  riskLevel: "High" | "Medium" | "Low";
} {
  const cleanPop = (params.pop ?? "").trim().toUpperCase().split("-")[0] || "";
  const popCoord = POP_COORDINATES[cleanPop] ?? [38.0, -97.0];
  const popLat = popCoord[0];
  const popLon = popCoord[1];

  let distanceKm: number | null = null;
  if (
    params.clientLat !== null &&
    params.clientLon !== null &&
    Number.isFinite(params.clientLat) &&
    Number.isFinite(params.clientLon)
  ) {
    distanceKm = roundTo(haversineKm(params.clientLat, params.clientLon, popLat, popLon), 1);
  }

  const rttMin = params.rttMinUs;
  const tcpRtt = params.tcpRttUs;
  const impossibleDist =
    rttMin !== null &&
    rttMin > 0 &&
    rttMin < 200_000 &&
    distanceKm !== null &&
    distanceKm > (rttMin / 1000.0) * IMPOSSIBLE_DIST_SPEED_KM_PER_MS + IMPOSSIBLE_DIST_BUFFER_KM;

  const isTunnel =
    rttMin !== null && rttMin > 0 && tcpRtt !== null && tcpRtt > 0 && rttMin / tcpRtt < 0.1;
  const isMed =
    rttMin !== null && rttMin > 0 && tcpRtt !== null && tcpRtt > 0 && rttMin / tcpRtt < 0.2;

  const riskLevel: "High" | "Medium" | "Low" =
    impossibleDist || isTunnel ? "High" : isMed ? "Medium" : "Low";

  return {
    distanceKm,
    popLat,
    popLon,
    impossibleDist,
    isTunnel,
    isMed,
    riskLevel,
  };
}

export function shapeSecurityProxiesFromRawRows(
  rows: ReadonlyArray<Record<string, unknown>>,
  maskIps = false,
): SecurityProxiesData {
  const activeProxyIps = new Set<string>();
  const mismatchIps = new Set<string>();
  let totalProxyRequests = 0;
  let tunnelCount = 0;
  let wifiCount = 0;
  let directCount = 0;
  const ispCounts = new Map<number | null, number>();
  const clients: SecurityActiveClientItem[] = [];

  for (const row of rows) {
    const rawIp = String(row.ip ?? row.client_ip ?? "").trim();
    const rttMinUs = row.rtt_min != null ? toNum(row.rtt_min, NaN) : null;
    if (rttMinUs === null || !Number.isFinite(rttMinUs) || rttMinUs <= 0) continue;
    const tcpRttUs = row.tcp_rtt != null ? toNum(row.tcp_rtt, NaN) : null;
    const clientLat = row.lat != null ? toNum(row.lat, NaN) : null;
    const clientLon = row.lon != null ? toNum(row.lon, NaN) : null;
    const asn = row.asn != null && Number.isFinite(toNum(row.asn, NaN)) ? Math.trunc(toNum(row.asn)) : null;
    const pop = row.pop ? String(row.pop) : null;

    const evalRes = evaluateImpossibleDistance({
      rttMinUs,
      tcpRttUs: tcpRttUs !== null && Number.isFinite(tcpRttUs) ? tcpRttUs : null,
      clientLat: clientLat !== null && Number.isFinite(clientLat) ? clientLat : null,
      clientLon: clientLon !== null && Number.isFinite(clientLon) ? clientLon : null,
      pop,
    });

    if (evalRes.isTunnel) {
      tunnelCount++;
      ispCounts.set(asn, (ispCounts.get(asn) ?? 0) + 1);
    } else if (tcpRttUs !== null && Number.isFinite(tcpRttUs) && tcpRttUs > 0) {
      if (rttMinUs / tcpRttUs < 0.7) wifiCount++;
      else directCount++;
    }

    if (evalRes.isTunnel || evalRes.impossibleDist) {
      totalProxyRequests++;
      if (rawIp) activeProxyIps.add(rawIp);
    }
    if (evalRes.impossibleDist && rawIp) {
      mismatchIps.add(rawIp);
    }

    if (evalRes.impossibleDist || evalRes.isMed) {
      clients.push({
        ip: maskIpValue(rawIp, maskIps),
        asn_name: asn !== null ? formatAsnLabel(asn) : "Unknown ISP",
        rtt_min_ms: roundTo(rttMinUs / 1000.0, 2),
        tcp_rtt_ms: tcpRttUs !== null && Number.isFinite(tcpRttUs) ? roundTo(tcpRttUs / 1000.0, 2) : null,
        distance_km: evalRes.distanceKm,
        pop,
        client_lat: clientLat !== null && Number.isFinite(clientLat) ? roundTo(clientLat, 4) : null,
        client_lon: clientLon !== null && Number.isFinite(clientLon) ? roundTo(clientLon, 4) : null,
        pop_lat: evalRes.popLat,
        pop_lon: evalRes.popLon,
        impossible_distance: evalRes.impossibleDist,
        impossible_dist: evalRes.impossibleDist,
        risk_level: evalRes.riskLevel,
        country: row.country ? String(row.country) : null,
        city: row.city ? String(row.city) : null,
      });
    }
  }

  clients.sort((a, b) => {
    const rank = (r: "High" | "Medium" | "Low") => (r === "High" ? 0 : r === "Medium" ? 1 : 2);
    const diff = rank(a.risk_level) - rank(b.risk_level);
    if (diff !== 0) return diff;
    return (b.distance_km ?? -1) - (a.distance_km ?? -1);
  });

  const qualityTotal = directCount + wifiCount + tunnelCount;
  const trafficQuality = [
    { label: "Direct Connection", count: directCount },
    { label: "WiFi / Mobile", count: wifiCount },
    { label: "Active Tunnel / Proxy", count: tunnelCount },
  ]
    .filter((q) => q.count > 0)
    .sort((a, b) => b.count - a.count)
    .map(({ label, count }) => ({ label, value: roundTo((count / qualityTotal) * 100, 1) }));

  const suspiciousIsps = [...ispCounts.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 10)
    .map(([asn, count]) => ({
      asn,
      isp: asn !== null ? formatAsnLabel(asn) : "Unknown ISP",
      count,
    }));

  return {
    active_proxies_count: activeProxyIps.size,
    tunnel_requests_count: totalProxyRequests,
    distance_mismatches_count: mismatchIps.size,
    traffic_quality: trafficQuality,
    suspicious_isps: suspiciousIsps,
    active_clients: clients.slice(0, ACTIVE_CLIENTS_LIMIT),
  };
}

export function shapeSecurityThreatIntelRows(
  rows: ReadonlyArray<Record<string, unknown>>,
): ThreatIntelListResponse {
  return {
    data: rows.map((r) => ({
      tls_fingerprint: String(r.tls_fingerprint ?? ""),
      requests: Math.trunc(toNum(r.requests)),
      top_country: String(r.top_country || "Unknown"),
      matched_waf_rules_count: r.matched_waf_rules_count == null ? null : Math.trunc(toNum(r.matched_waf_rules_count)),
      bot_percentage: r.bot_percentage == null ? null : roundTo(toNum(r.bot_percentage), 2),
      is_anonymized_proxy: r.is_anonymized_proxy == null ? null : Boolean(r.is_anonymized_proxy),
    })),
  };
}

export const PROXY_TYPE_DECODE: Record<string, string> = {
  A: "anonymous",
  O: "aol",
  K: "blackberry",
  P: "consumer-privacy",
  C: "corporate",
  E: "edu",
  H: "hosting",
  U: "public",
  T: "transparent",
};

export function decodeProxyType(raw: string): string {
  return PROXY_TYPE_DECODE[raw] ?? raw;
}

const VALID_EXPORT_THRESHOLDS = new Set(["high", "medium", "low"]);
const VALID_EXPORT_FORMATS = new Set(["fastly-acl", "csv", "txt", "plain", "ip-list"]);

/**
 * Neutralizes spreadsheet formula prefixes (`=`, `+`, `-`, `@`, `\t`, `\r`, or
 * whitespace-leading variants) and applies RFC-4180 CSV quoting.
 */
export function escapeCsvCell(raw: string): string {
  const safe = /^[\t\r=+\-@]/.test(raw) || /^[=+\-@]/.test(raw.trimStart())
    ? `'${raw}`
    : raw;
  return /[,"\r\n]/.test(safe) ? `"${safe.replace(/"/g, '""')}"` : safe;
}

/**
 * Formats active proxy clients for `/api/security/proxies/export`:
 * - `format="fastly-acl"` | `"csv"` -> CSV with `"ip,comment"` header
 * - `format="plain"` | `"txt"` | `"ip-list"` -> newline-delimited IP list
 */
export function formatProxiesExportPayload(
  clients: ReadonlyArray<Partial<SecurityActiveClientItem>>,
  options: { threshold?: string; format?: string } = {},
): { body: string; mediaType: string; filename: string } {
  const threshold = (options.threshold ?? "High").trim().toLowerCase();
  const format = (options.format ?? "fastly-acl").trim().toLowerCase();

  const filtered = clients.filter((c) => {
    if (threshold === "high") return c.risk_level === "High";
    if (threshold === "medium") return c.risk_level === "High" || c.risk_level === "Medium";
    return c.risk_level === "High" || c.risk_level === "Medium" || c.risk_level === "Low";
  });

  const seen = new Set<string>();
  const unique: Array<{ ip: string; risk_level: string; impossible_distance: boolean; country: string; city: string; distance_km: number | null }> = [];
  for (const c of filtered) {
    const ip = String(c.ip ?? "").trim();
    if (!ip || seen.has(ip)) continue;
    seen.add(ip);
    unique.push({
      ip,
      risk_level: String(c.risk_level ?? ""),
      impossible_distance: Boolean(c.impossible_distance ?? c.impossible_dist),
      country: String(c.country ?? ""),
      city: String(c.city ?? ""),
      distance_km: c.distance_km == null ? null : Number(c.distance_km),
    });
  }

  if (format === "fastly-acl" || format === "csv") {
    const lines = ["ip,comment"];
    for (const item of unique) {
      const reason = item.impossible_distance
        ? "Impossible distance mismatch"
        : "Behavioral VPN/Proxy tunnel";
      const label = format === "csv" && item.risk_level ? `${item.risk_level}: ${reason}` : `Watchdog block: ${reason}`;
      lines.push(`${escapeCsvCell(item.ip)},${escapeCsvCell(label)}`);
    }
    return {
      body: `${lines.join("\n")}\n`,
      mediaType: "text/csv",
      filename: `watchdog_blocklist_${threshold}_${format}.csv`,
    };
  }

  const lines = unique.map((item) => item.ip);
  return {
    body: lines.length > 0 ? `${lines.join("\n")}\n` : "",
    mediaType: "text/plain",
    filename: `blocklist_${threshold}.txt`,
  };
}

const BREAKDOWN_SCAN_COLUMNS = Object.values(SECURITY_DIMENSION_BREAKDOWNS).flatMap((spec) => [
  ...(spec.includeUniqIp ? ["ip", "client_ip"] : []),
  spec.field,
]);

/** Every request column a /api/security/aggregates section scan reads. */
export const SECURITY_SCAN_COLUMNS = [
  ...new Set([
    "timestamp", "ts_ms", ...BREAKDOWN_SCAN_COLUMNS, "tls_ciphers_sha", "req_header_bytes", "conn_requests",
    "is_ipv6", "p_type", "waf_sig", "ua", "asn", "rtt_min", "tcpi_min_rtt", "tcp_rtt", "tcpi_rtt",
    "lat", "lon", "pop", "country", "city", "referer", "resp_bytes",
  ]),
] as const;

const BREAKDOWN_SECTION_COLUMNS: Partial<Record<SecuritySharedBreakdownSection, readonly string[]>> = Object.fromEntries(
  Object.values(SECURITY_DIMENSION_BREAKDOWNS).map((spec) => [
    spec.section,
    [...(spec.includeUniqIp ? ["ip", "client_ip"] : []), spec.field],
  ]),
);

const SECURITY_SECTION_COLUMNS: Record<SecuritySectionName, readonly string[]> = {
  tls_fingerprints: BREAKDOWN_SECTION_COLUMNS.tls_fingerprints ?? ["ip", "client_ip", "tls_ciphers_sha"],
  tls_ciphers: BREAKDOWN_SECTION_COLUMNS.tls_ciphers ?? ["ip", "client_ip", "tls_cipher"],
  fingerprint_coverage: ["tls_ciphers_sha"],
  req_size_dist: ["req_header_bytes"],
  conn_reuse_dist: ["conn_requests"],
  ipv6_adoption: ["is_ipv6"],
  proxy_dist: ["p_type"],
  verified_bots_ts: ["waf_sig"],
  ngwaf_verified_bots: [],
  ngwaf_verified_bots_ts: [],
  top_ips_header: ["ip", "client_ip", "req_header_bytes"],
  wellknown_bots: ["ip", "client_ip", "ua"],
  bot_efficiency: ["ip", "client_ip", "ua", "referer", "resp_bytes"],
  top_bots: ["ua"],
  proxies: ["ip", "client_ip", "asn", "rtt_min", "tcpi_min_rtt", "tcp_rtt", "tcpi_rtt", "lat", "lon", "pop", "country", "city"],
};

/** The columns a projected /api/security/aggregates load needs, or null when the filters can't name theirs. */
export function securityScanColumns(
  filters: unknown,
  sections?: readonly string[] | null,
  customFilters?: unknown,
): string[] | null {
  const base = sections && sections.length > 0
    ? ["timestamp", "ts_ms", ...[...expandSecuritySections(sections)].flatMap((s) => SECURITY_SECTION_COLUMNS[s] ?? [])]
    : [...SECURITY_SCAN_COLUMNS];
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  return [...new Set([...base, ...filterCols])];
}

export const THREAT_INTEL_SCAN_COLUMNS = [
  "timestamp", "ja3", "ja4", "is_bot", "p_type", "waf_logged_rules", "waf_blocked_rules", "country",
] as const;

/** The columns a projected /api/security/threat-intel load needs, or null when the filters can't name theirs. */
export function threatIntelScanColumns(filters: unknown, customFilters?: unknown): string[] | null {
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  return [...new Set([...THREAT_INTEL_SCAN_COLUMNS, ...filterCols])];
}

const COALESCE_DIST_SECTIONS = [
  "fingerprint_coverage",
  "req_size_dist",
  "conn_reuse_dist",
  "ipv6_adoption",
  "proxy_dist",
] as const;

const COALESCE_CHUNKED_DIST_SECTIONS = [
  ...COALESCE_DIST_SECTIONS,
  "top_ips_header",
] as const;

function buildCoalescedSecurityDistsSql(
  req: SecurityAggregatesRequest,
  availableColumns: ReadonlySet<string>,
  sections: ReadonlySet<SecuritySectionName>,
  opts: { chunked?: boolean; wantTopIps?: boolean } = {},
): {
  sql: string;
  params: unknown[];
  wantFp: boolean;
  wantReq: boolean;
  wantConn: boolean;
  wantIpv6: boolean;
  wantProxy: boolean;
  wantTopIps: boolean;
  groupFlagKeys: string[];
} {
  const wantFp = sections.has("fingerprint_coverage");
  const wantReq = sections.has("req_size_dist");
  const wantConn = sections.has("conn_reuse_dist");
  const wantIpv6 = sections.has("ipv6_adoption");
  const wantProxy = sections.has("proxy_dist");
  const wantTopIps = Boolean(opts.wantTopIps && sections.has("top_ips_header"));

  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const baseCols: string[] = [];
  const selectCols: string[] = ["COUNT(*) AS row_count"];
  const groupingSets: string[] = [];
  const groupFlagKeys: string[] = [];

  if (wantFp) {
    const fpCond = availableColumns.has("tls_ciphers_sha")
      ? "(tls_ciphers_sha IS NOT NULL AND CAST(tls_ciphers_sha AS VARCHAR) != '')"
      : "FALSE";
    baseCols.push(`${fpCond} AS has_tls_fp`);
    selectCols.push("COUNT(*) FILTER (WHERE has_tls_fp) AS fp_populated");
    groupingSets.push("()");
  }
  if (wantReq || wantTopIps) {
    if (availableColumns.has("req_header_bytes")) {
      baseCols.push("TRY_CAST(req_header_bytes AS BIGINT) AS h_val");
      if (wantReq) {
        baseCols.push(
          `CASE WHEN TRY_CAST(req_header_bytes AS BIGINT) IS NOT NULL THEN ${buildReqHeaderBucketCaseSql("TRY_CAST(req_header_bytes AS BIGINT)")} ELSE NULL END AS req_bucket`,
        );
      }
    } else {
      baseCols.push("CAST(NULL AS BIGINT) AS h_val");
      if (wantReq) baseCols.push("CAST(NULL AS VARCHAR) AS req_bucket");
    }
  }
  if (wantReq) {
    selectCols.push("req_bucket", "MIN(h_val) AS req_min_val", "GROUPING(req_bucket) AS g_req");
    groupingSets.push("(req_bucket)");
    groupFlagKeys.push("g_req");
  }
  if (wantConn) {
    if (availableColumns.has("conn_requests")) {
      baseCols.push(
        "CASE WHEN TRY_CAST(conn_requests AS BIGINT) > 0 THEN TRY_CAST(conn_requests AS BIGINT) ELSE NULL END AS c_val",
        `CASE WHEN TRY_CAST(conn_requests AS BIGINT) > 0 THEN ${buildConnReuseBucketCaseSql("TRY_CAST(conn_requests AS BIGINT)")} ELSE NULL END AS conn_bucket`,
      );
    } else {
      baseCols.push("CAST(NULL AS BIGINT) AS c_val", "CAST(NULL AS VARCHAR) AS conn_bucket");
    }
    selectCols.push("conn_bucket", "MIN(c_val) AS conn_min_val", "GROUPING(conn_bucket) AS g_conn");
    groupingSets.push("(conn_bucket)");
    groupFlagKeys.push("g_conn");
  }
  if (wantIpv6) {
    baseCols.push(
      "date_trunc('hour', EPOCH_MS(CAST(ts_ms AS BIGINT))) AS ipv6_ts",
      `${observedFlagSql("is_ipv6", availableColumns)} AS is_ipv6_flag`,
    );
    selectCols.push(
      "ipv6_ts",
      ...(opts.chunked
        ? ["COUNT(is_ipv6_flag) AS ipv6_total", "COUNT(*) FILTER (WHERE is_ipv6_flag = 1) AS ipv6_cnt"]
        : ["AVG(is_ipv6_flag) * 100.0 AS ipv6_pct"]),
      "GROUPING(ipv6_ts) AS g_ipv6",
    );
    groupingSets.push("(ipv6_ts)");
    groupFlagKeys.push("g_ipv6");
  }
  if (wantProxy) {
    const proxyCol = availableColumns.has("proxy_type")
      ? "proxy_type"
      : availableColumns.has("p_type")
        ? "p_type"
        : null;
    baseCols.push(
      proxyCol
        ? `NULLIF(CAST(${proxyCol} AS VARCHAR), '') AS proxy_raw`
        : "CAST(NULL AS VARCHAR) AS proxy_raw",
    );
    selectCols.push("proxy_raw", "GROUPING(proxy_raw) AS g_proxy");
    groupingSets.push("(proxy_raw)");
    groupFlagKeys.push("g_proxy");
  }
  if (wantTopIps) {
    const hasIp = availableColumns.has("ip") || availableColumns.has("client_ip");
    if (availableColumns.has("req_header_bytes") && hasIp) {
      const ipCol = securityIpExpr(availableColumns);
      baseCols.push(
        `CASE WHEN ${ipCol} IS NOT NULL AND CAST(${ipCol} AS VARCHAR) != '' AND TRY_CAST(req_header_bytes AS BIGINT) IS NOT NULL THEN CAST(${ipCol} AS VARCHAR) ELSE NULL END AS ip_header_ip`,
      );
    } else {
      baseCols.push("CAST(NULL AS VARCHAR) AS ip_header_ip");
    }
    selectCols.push("ip_header_ip", "MAX(h_val) AS ip_max_header", "GROUPING(ip_header_ip) AS g_top_ip");
    groupingSets.push("(ip_header_ip)");
    groupFlagKeys.push("g_top_ip");
  }

  const sql = wantTopIps
    ? `
    WITH base AS (
      SELECT ${baseCols.join(", ")}
      FROM logs
      WHERE (${whereSql})
    ),
    grouped AS (
      SELECT ${selectCols.join(", ")}
      FROM base
      GROUP BY GROUPING SETS (${groupingSets.join(", ")})
    )
    SELECT * FROM grouped
    WHERE g_top_ip = 1 OR (ip_header_ip IS NOT NULL AND ip_max_header IS NOT NULL)
    QUALIFY g_top_ip = 1 OR ROW_NUMBER() OVER (PARTITION BY g_top_ip ORDER BY ip_max_header DESC, ip_header_ip ASC) <= 10
  `.trim()
    : `
    WITH base AS (
      SELECT ${baseCols.join(", ")}
      FROM logs
      WHERE (${whereSql})
    )
    SELECT ${selectCols.join(", ")}
    FROM base
    GROUP BY GROUPING SETS (${groupingSets.join(", ")})
  `.trim();

  return { sql, params, wantFp, wantReq, wantConn, wantIpv6, wantProxy, wantTopIps, groupFlagKeys };
}

/**
 * Coalesces 2+ distribution scans in Cloud mode into one `GROUPING SETS` query
 * over `WHERE (${whereSql})` while preserving single-section output parity.
 */
async function runCoalescedSecurityDists(
  req: SecurityAggregatesRequest,
  client: SecurityEngineClient,
  availableColumns: ReadonlySet<string>,
  sections: ReadonlySet<SecuritySectionName>,
  response: SecurityAggregatesResponse,
): Promise<void> {
  const { sql, params, wantFp, wantReq, wantConn, wantIpv6, wantProxy, groupFlagKeys } =
    buildCoalescedSecurityDistsSql(req, availableColumns, sections);
  if (wantFp) {
    response.fingerprint_coverage = { tls_ciphers_sha: 0.0 };
  }

  const rows = await client.query(sql, params, req.signal);
  const reqRows: Array<{ bucket: string; count: number; minVal: number }> = [];
  const connRows: Array<{ bucket: string; count: number; minVal: number }> = [];
  const ipv6Rows: SecurityIpv6Point[] = [];
  const proxyMerged = new Map<string, number>();

  for (const r of rows) {
    if (wantReq && toNum(r.g_req) === 0) {
      if (r.req_bucket != null) {
        reqRows.push({
          bucket: String(r.req_bucket),
          count: Math.trunc(toNum(r.row_count)),
          minVal: toNum(r.req_min_val),
        });
      }
      continue;
    }
    if (wantConn && toNum(r.g_conn) === 0) {
      if (r.conn_bucket != null) {
        connRows.push({
          bucket: String(r.conn_bucket),
          count: Math.trunc(toNum(r.row_count)),
          minVal: toNum(r.conn_min_val),
        });
      }
      continue;
    }
    if (wantIpv6 && toNum(r.g_ipv6) === 0) {
      if (r.ipv6_ts != null && r.ipv6_pct != null) {
        ipv6Rows.push({
          time: toIsoTimestamp(r.ipv6_ts),
          pct: roundTo(toNum(r.ipv6_pct), 2),
        });
      }
      continue;
    }
    if (wantProxy && toNum(r.g_proxy) === 0) {
      if (r.proxy_raw != null) {
        const decoded = decodeProxyType(String(r.proxy_raw));
        proxyMerged.set(decoded, (proxyMerged.get(decoded) ?? 0) + Math.trunc(toNum(r.row_count)));
      }
      continue;
    }
    if (wantFp && groupFlagKeys.every((k) => toNum(r[k]) === 1)) {
      const total = toNum(r.row_count, 0);
      const pop = toNum(r.fp_populated, 0);
      response.fingerprint_coverage = { tls_ciphers_sha: total > 0 ? pop / total : 0.0 };
    }
  }

  if (wantReq) {
    response.req_size_dist = reqRows
      .sort((a, b) => a.minVal - b.minVal)
      .map(({ bucket, count }) => ({ bucket, count }));
  }
  if (wantConn) {
    response.conn_reuse_dist = connRows
      .sort((a, b) => a.minVal - b.minVal)
      .map(({ bucket, count }) => ({ bucket, count }));
  }
  if (wantIpv6) {
    response.ipv6_adoption = ipv6Rows.sort((a, b) => a.time.localeCompare(b.time));
  }
  if (wantProxy) {
    response.proxy_dist = [...proxyMerged.entries()]
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .map(([type, count]) => ({ type, count }));
  }
}

function withResolvedSecurityWindow(req: SecurityAggregatesRequest): SecurityAggregatesRequest {
  const tokenWindow = resolveRangeTokenWindow(req.range_token, req.anchor);
  return tokenWindow ? { ...req, start_time: tokenWindow.start, end_time: tokenWindow.end } : req;
}

export async function executeSecurityAggregates(
  req: SecurityAggregatesRequest,
  context?: DuckDBReadContext,
): Promise<SecurityAggregatesResponse> {
  req = withResolvedSecurityWindow(req);
  const read = context ?? getDuckDBEngine().readContext();
  req = { ...req, customColumnTypes: read.getCustomColumnTypes() };
  const client = await getSecurityEngineClient(read);
  const availableColumns = await client.getAvailableColumns();
  const sections = expandSecuritySections(req.sections);
  const maskIps = Boolean(req.mask_ips);

  const response: SecurityAggregatesResponse = {
    rdns_verification_available: false,
  };
  const tasks: Promise<void>[] = [];
  const coalesceDists =
    customSecurityClient === null &&
    COALESCE_DIST_SECTIONS.filter((s) => sections.has(s)).length >= 2;
  if (coalesceDists) {
    tasks.push(runCoalescedSecurityDists(req, client, availableColumns, sections, response));
  }

  const activeBreakdowns: CloudDimensionBreakdownSpec<SecuritySectionName, unknown>[] = [];
  for (const spec of Object.values(SECURITY_DIMENSION_BREAKDOWNS) as readonly CloudDimensionBreakdownSpec<SecuritySectionName, unknown>[]) {
    if (!sections.has(spec.section)) continue;
    if (spec.requireAvailableColumn && !availableColumns.has(spec.field)) {
      (response as Record<string, unknown>)[spec.section] = [];
      continue;
    }
    activeBreakdowns.push(spec);
  }
  if (customSecurityClient === null && activeBreakdowns.length >= 2) {
    tasks.push(
      (async () => {
        const { whereSql, params } = buildBaseWhere(req, availableColumns);
        const ipCol = securityIpExpr(availableColumns);
        const needsIp = activeBreakdowns.some((spec) => spec.includeUniqIp);
        const baseCols = [
          ...(needsIp ? [`${ipCol} AS __sec_ip`] : []),
          ...activeBreakdowns.map((spec) => `CAST(${spec.field} AS VARCHAR) AS __dim_${spec.section}`),
        ];
        const consolidator = new QueryConsolidator(client);
        const shareSpecs = activeBreakdowns.filter((spec) => spec.includeSharePct);
        if (shareSpecs.length > 0) {
          const metrics: Record<string, string> = {};
          for (const spec of shareSpecs) {
            metrics[`tot_${spec.section}`] =
              `COUNT(*) FILTER (WHERE __dim_${spec.section} IS NOT NULL AND __dim_${spec.section} != '')`;
          }
          consolidator.add({ key: "totals", dimensions: [], metrics });
        }
        for (const spec of activeBreakdowns) {
          const dim = `__dim_${spec.section}`;
          const metrics: Record<string, string> = { request_count: "COUNT(*)" };
          if (spec.includeUniqIp) {
            metrics.ip_count = "COUNT(DISTINCT __sec_ip)";
          }
          consolidator.add({
            key: spec.section,
            dimensions: [dim],
            metrics,
            having: `${dim} IS NOT NULL AND ${dim} != ''`,
            orderBy: spec.tieBreakAsc ? `request_count DESC, ${dim} ASC` : "request_count DESC",
            limit: spec.limit,
          });
        }
        const fromWhere = `FROM (SELECT ${baseCols.join(", ")} FROM logs WHERE (${whereSql})) AS __sec_base`;
        const grouped = await consolidator.execute(fromWhere, params, req.signal);
        const totalsRow = grouped.totals?.[0] ?? {};
        for (const spec of activeBreakdowns) {
          const dim = `__dim_${spec.section}`;
          const total = spec.includeSharePct ? toNum(totalsRow[`tot_${spec.section}`], 0) : 0;
          const rows = (grouped[spec.section] ?? []).map((r) => {
            const count = toNum(r.request_count, 0);
            return {
              [spec.keyField]: r[dim],
              request_count: count,
              ...(spec.includeUniqIp ? { ip_count: r.ip_count } : {}),
              ...(spec.includeSharePct
                ? { share_pct: total > 0 ? Math.round((count * 100.0 / total) * 100) / 100 : 0.0 }
                : {}),
            };
          });
          (response as Record<string, unknown>)[spec.section] = shapeDimensionBreakdownRows(spec, rows);
        }
      })(),
    );
  } else {
    for (const spec of activeBreakdowns) {
      tasks.push(
        (async () => {
          const { whereSql, params } = buildBaseWhere(req, availableColumns);
          const ipCol = securityIpExpr(availableColumns);
          const { sql, params: sqlParams } = buildDimensionBreakdownSql(spec, {
            whereSql,
            params,
            ipCol,
            availableColumns,
          });
          const rows = await client.query(sql, sqlParams, req.signal);
          (response as Record<string, unknown>)[spec.section] = shapeDimensionBreakdownRows(spec, rows);
        })(),
      );
    }
  }

  if (!coalesceDists && sections.has("fingerprint_coverage")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityFingerprintCoverageSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        const total = toNum(rows[0]?.total_rows, 0);
        const pop = toNum(rows[0]?.populated, 0);
        response.fingerprint_coverage = {
          tls_ciphers_sha: total > 0 ? pop / total : 0.0,
        };
      })(),
    );
  }

  if (!coalesceDists && sections.has("req_size_dist")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityReqSizeDistSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        response.req_size_dist = rows.map((r) => ({
          bucket: String(r.bucket ?? ""),
          count: Math.trunc(toNum(r.count)),
        }));
      })(),
    );
  }

  if (sections.has("top_ips_header")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityTopIpsHeaderSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        response.top_ips_header = rows.map((r) => ({
          ip: maskIpValue(String(r.ip ?? ""), maskIps),
          max_header: Math.trunc(toNum(r.max_header)),
        }));
      })(),
    );
  }

  if (!coalesceDists && sections.has("conn_reuse_dist")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityConnReuseDistSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        response.conn_reuse_dist = rows.map((r) => ({
          bucket: String(r.bucket ?? ""),
          count: Math.trunc(toNum(r.count)),
        }));
      })(),
    );
  }

  if (!coalesceDists && sections.has("ipv6_adoption")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityIpv6AdoptionSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        response.ipv6_adoption = rows.filter((r) => r.pct != null).map((r) => ({
          time: toIsoTimestamp(r.bucket_ts ?? r.time),
          pct: roundTo(toNum(r.pct), 2),
        }));
      })(),
    );
  }

  if (!coalesceDists && sections.has("proxy_dist")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityProxyDistSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        const merged = new Map<string, number>();
        for (const r of rows) {
          const decoded = decodeProxyType(String(r.type ?? r.proxy_type ?? ""));
          merged.set(decoded, (merged.get(decoded) ?? 0) + Math.trunc(toNum(r.count)));
        }
        response.proxy_dist = [...merged.entries()]
          .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
          .map(([type, count]) => ({ type, count }));
      })(),
    );
  }

  if (sections.has("verified_bots_ts")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityVerifiedBotsTsSql(req, availableColumns);
        const rows = await client.query(sql, params, req.signal);
        response.verified_bots_ts = rows.map((r) => ({
          time: toIsoTimestamp(r.bucket_ts ?? r.time),
          bot_type: String(r.bot_type ?? ""),
          count: Math.trunc(toNum(r.count)),
        }));
      })(),
    );
  }

  if (sections.has("ngwaf_verified_bots") || sections.has("ngwaf_verified_bots_ts")) {
    response.ngwaf_configured = false;
    response.ngwaf_verified_bots = [];
    response.ngwaf_verified_bots_ts = [];
  }

  const hasUa = availableColumns.has("ua");
  const hasIp = availableColumns.has("ip") || availableColumns.has("client_ip");
  let botsPromise: Promise<WellKnownBot[]> | undefined;
  const getBots = () => (botsPromise ??= loadWellKnownBots());

  if (sections.has("wellknown_bots")) {
    response.wellknown_bots = [];
    if (hasUa && hasIp) {
      tasks.push(
        (async () => {
          const top = buildSecurityTopUserAgentsSql(req, availableColumns, WELLKNOWN_UA_CANDIDATES);
          const all = await getBots();
          const botUas = (await client.query(top.sql, top.params, req.signal))
            .map((r) => String(r.ua ?? ""))
            .filter((ua) => matchWellKnownBots(all, ua).length > 0)
            .slice(0, WELLKNOWN_UA_MATCHES);
          if (botUas.length === 0) return;
          const { sql, params } = buildSecurityWellKnownBotPairsSql(req, botUas, availableColumns);
          const rows = await client.query(sql, params, req.signal);
          response.wellknown_bots = await summarizeWellKnownBotRows(
            rows.map((r) => [String(r.ua ?? ""), String(r.ip ?? ""), Math.trunc(toNum(r.cnt))] as const),
            all,
          );
        })(),
      );
    }
  }

  if (sections.has("bot_efficiency")) {
    response.bot_efficiency = [];
    if (hasUa) {
      tasks.push(
        (async () => {
          const acc = createBotEfficiencyAccumulator();
          const [, all] = await Promise.all([acc.addChunk(client, req, availableColumns), getBots()]);
          response.bot_efficiency = await summarizeBotEfficiencyRows(acc.rows(), all);
        })(),
      );
    }
  }

  if (sections.has("top_bots")) {
    response.bots = [];
    response.ngwaf_bots = [];
    if (availableColumns.has("ua")) {
      tasks.push(
        (async () => {
          const { sql, params } = buildSecurityTopUserAgentsSql(req, availableColumns);
          const [rows, all] = await Promise.all([client.query(sql, params, req.signal), getBots()]);
          response.bots = classifyUserAgentCountsSync(
            rows.map((r) => [String(r.ua ?? ""), Math.trunc(toNum(r.cnt))] as const),
            10,
            all,
          ).top;
        })(),
      );
    }
  }

  if (sections.has("proxies")) {
    tasks.push(
      (async () => {
        const { sql, params } = buildSecurityProxiesAggSql(req, availableColumns);
        const [rows] = await Promise.all([client.query(sql, params, req.signal), loadAsnNames()]);
        if (rows.some((r) => typeof r.kind === "string")) {
          const proxiesAcc = createSecurityProxiesAcc();
          mergeSecurityProxiesRows(proxiesAcc, rows, maskIps);
          Object.assign(response, finalizeSecurityProxiesAcc(proxiesAcc));
        } else {
          Object.assign(response, shapeSecurityProxiesFromRawRows(rows, maskIps));
        }
      })(),
    );
  }

  await Promise.all(tasks);
  return response;
}

type SecurityProxiesAcc = {
  activeProxyIps: Set<string>;
  mismatchIps: Set<string>;
  totalProxyRequests: number;
  tunnelCount: number;
  wifiCount: number;
  directCount: number;
  ispCounts: Map<number | null, number>;
  clients: SecurityActiveClientItem[];
};

function createSecurityProxiesAcc(): SecurityProxiesAcc {
  return {
    activeProxyIps: new Set(),
    mismatchIps: new Set(),
    totalProxyRequests: 0,
    tunnelCount: 0,
    wifiCount: 0,
    directCount: 0,
    ispCounts: new Map(),
    clients: [],
  };
}

function buildSecurityProxiesAggSql(
  req: SecurityAggregatesRequest,
  availableColumns: ReadonlySet<string>,
): { sql: string; params: unknown[] } {
  const { whereSql, params } = buildBaseWhere(req, availableColumns);
  const ipCol = securityIpExpr(availableColumns);
  const rttMinCol = availableColumns.has("rtt_min") && availableColumns.has("tcpi_min_rtt")
    ? "COALESCE(rtt_min, tcpi_min_rtt)"
    : availableColumns.has("rtt_min")
      ? "rtt_min"
      : availableColumns.has("tcpi_min_rtt")
        ? "tcpi_min_rtt"
        : "NULL";
  const tcpRttCol = availableColumns.has("tcp_rtt") && availableColumns.has("tcpi_rtt")
    ? "COALESCE(tcp_rtt, tcpi_rtt)"
    : availableColumns.has("tcp_rtt")
      ? "tcp_rtt"
      : availableColumns.has("tcpi_rtt")
        ? "tcpi_rtt"
        : "NULL";
  const asnExpr = availableColumns.has("asn") ? "TRY_CAST(asn AS BIGINT)" : "NULL::BIGINT";
  const latExpr = availableColumns.has("lat") ? "TRY_CAST(lat AS DOUBLE)" : "NULL::DOUBLE";
  const lonExpr = availableColumns.has("lon") ? "TRY_CAST(lon AS DOUBLE)" : "NULL::DOUBLE";
  const popExpr = availableColumns.has("pop") ? "NULLIF(TRIM(CAST(pop AS VARCHAR)), '')" : "NULL::VARCHAR";
  const countryExpr = availableColumns.has("country") ? "NULLIF(TRIM(CAST(country AS VARCHAR)), '')" : "NULL::VARCHAR";
  const cityExpr = availableColumns.has("city") ? "NULLIF(TRIM(CAST(city AS VARCHAR)), '')" : "NULL::VARCHAR";

  const popValues = Object.entries(POP_COORDINATES)
    .map(([pop, [lat, lon]]) => `('${sqlEscape(pop)}', ${lat}::DOUBLE, ${lon}::DOUBLE)`)
    .join(", ");

  const sql = `
    WITH pop_coords(pop_code, plat, plon) AS (
      VALUES ${popValues}
    ),
    scoped AS NOT MATERIALIZED (
      SELECT
        TRIM(COALESCE(CAST(${ipCol} AS VARCHAR), '')) AS ip,
        ${asnExpr} AS asn,
        TRY_CAST(${rttMinCol} AS DOUBLE) AS rtt_min_us,
        TRY_CAST(${tcpRttCol} AS DOUBLE) AS tcp_rtt_us,
        ${latExpr} AS lat,
        ${lonExpr} AS lon,
        ${popExpr} AS pop_raw,
        UPPER(SPLIT_PART(COALESCE(${popExpr}, ''), '-', 1)) AS pop_clean,
        ${countryExpr} AS country,
        ${cityExpr} AS city
      FROM logs
      WHERE (${whereSql})
        AND TRY_CAST(${rttMinCol} AS DOUBLE) > 0
    ),
    dist_calc AS NOT MATERIALIZED (
      SELECT
        s.*,
        COALESCE(pc.plat, 38.0) AS pop_lat,
        COALESCE(pc.plon, -97.0) AS pop_lon,
        CASE
          WHEN s.lat IS NOT NULL AND s.lon IS NOT NULL AND isfinite(s.lat) AND isfinite(s.lon)
            THEN ROUND(2.0 * 6371.0 * ASIN(LEAST(1.0, SQRT(
              POWER(SIN(RADIANS(COALESCE(pc.plat, 38.0) - s.lat) / 2.0), 2) +
              COS(RADIANS(s.lat)) * COS(RADIANS(COALESCE(pc.plat, 38.0))) *
              POWER(SIN(RADIANS(COALESCE(pc.plon, -97.0) - s.lon) / 2.0), 2)
            ))), 1)
          ELSE NULL::DOUBLE
        END AS distance_km
      FROM scoped s
      LEFT JOIN pop_coords pc ON pc.pop_code = s.pop_clean
    ),
    evaluated AS NOT MATERIALIZED (
      SELECT
        *,
        (rtt_min_us IS NOT NULL AND rtt_min_us > 0 AND rtt_min_us < 200000
          AND distance_km IS NOT NULL
          AND distance_km > (rtt_min_us / 1000.0) * ${IMPOSSIBLE_DIST_SPEED_KM_PER_MS} + ${IMPOSSIBLE_DIST_BUFFER_KM}
        ) AS impossible_dist,
        (rtt_min_us IS NOT NULL AND tcp_rtt_us IS NOT NULL AND tcp_rtt_us > 0 AND (rtt_min_us / tcp_rtt_us) < 0.1) AS is_tunnel,
        (rtt_min_us IS NOT NULL AND tcp_rtt_us IS NOT NULL AND tcp_rtt_us > 0 AND (rtt_min_us / tcp_rtt_us) < 0.2) AS is_med,
        (rtt_min_us IS NOT NULL AND tcp_rtt_us IS NOT NULL AND tcp_rtt_us > 0 AND (rtt_min_us / tcp_rtt_us) >= 0.1 AND (rtt_min_us / tcp_rtt_us) < 0.7) AS is_wifi
      FROM dist_calc
    )
    SELECT
      'stats'::VARCHAR AS kind,
      NULL::VARCHAR AS ip, NULL::BIGINT AS asn, NULL::VARCHAR AS pop, NULL::VARCHAR AS country, NULL::VARCHAR AS city,
      NULL::DOUBLE AS lat, NULL::DOUBLE AS lon, NULL::DOUBLE AS pop_lat, NULL::DOUBLE AS pop_lon,
      NULL::DOUBLE AS rtt_min_ms, NULL::DOUBLE AS tcp_rtt_ms, NULL::DOUBLE AS distance_km,
      FALSE AS impossible_dist, FALSE AS is_tunnel, FALSE AS is_med,
      (COUNT(*) FILTER (WHERE is_tunnel))::BIGINT AS c1,
      (COUNT(*) FILTER (WHERE is_wifi))::BIGINT AS c2,
      (COUNT(*) FILTER (WHERE tcp_rtt_us > 0 AND NOT is_tunnel AND NOT is_wifi))::BIGINT AS c3,
      (COUNT(*) FILTER (WHERE is_tunnel OR impossible_dist))::BIGINT AS c4
    FROM evaluated
    UNION ALL
    SELECT
      'isp'::VARCHAR, NULL, asn, NULL, NULL, NULL,
      NULL, NULL, NULL, NULL, NULL, NULL, NULL,
      FALSE, FALSE, FALSE,
      COUNT(*)::BIGINT, 0::BIGINT, 0::BIGINT, 0::BIGINT
    FROM evaluated
    WHERE is_tunnel
    GROUP BY asn
    UNION ALL
    SELECT
      'proxy_ip'::VARCHAR, ip, NULL, NULL, NULL, NULL,
      NULL, NULL, NULL, NULL, NULL, NULL, NULL,
      BOOL_OR(impossible_dist), FALSE, FALSE,
      0::BIGINT, 0::BIGINT, 0::BIGINT, 0::BIGINT
    FROM evaluated
    WHERE (is_tunnel OR impossible_dist) AND ip != ''
    GROUP BY ip
    UNION ALL
    SELECT * FROM (
      SELECT
        'client'::VARCHAR, ip, asn, pop_raw, country, city,
        lat, lon, pop_lat, pop_lon,
        ROUND(rtt_min_us / 1000.0, 2),
        ROUND(tcp_rtt_us / 1000.0, 2),
        distance_km,
        impossible_dist, is_tunnel, is_med,
        0::BIGINT, 0::BIGINT, 0::BIGINT, 0::BIGINT
      FROM evaluated
      WHERE rtt_min_us IS NOT NULL AND (impossible_dist OR is_med)
      ORDER BY
        CASE WHEN impossible_dist OR is_tunnel THEN 0 ELSE 1 END ASC,
        distance_km DESC NULLS LAST
      LIMIT ${ACTIVE_CLIENTS_LIMIT}
    )
  `.trim();
  return { sql, params };
}

function mergeSecurityProxiesRows(acc: SecurityProxiesAcc, rows: ReadonlyArray<Record<string, unknown>>, maskIps: boolean): void {
  for (const r of rows) {
    const kind = String(r.kind ?? "");
    if (kind === "stats") {
      acc.tunnelCount += Math.trunc(toNum(r.c1));
      acc.wifiCount += Math.trunc(toNum(r.c2));
      acc.directCount += Math.trunc(toNum(r.c3));
      acc.totalProxyRequests += Math.trunc(toNum(r.c4));
    } else if (kind === "isp") {
      const asn = r.asn != null && Number.isFinite(toNum(r.asn, NaN)) ? Math.trunc(toNum(r.asn)) : null;
      acc.ispCounts.set(asn, (acc.ispCounts.get(asn) ?? 0) + Math.trunc(toNum(r.c1)));
    } else if (kind === "proxy_ip") {
      const ip = String(r.ip ?? "").trim();
      if (ip) {
        acc.activeProxyIps.add(ip);
        if (Boolean(r.impossible_dist)) acc.mismatchIps.add(ip);
      }
    } else if (kind === "client") {
      const rawIp = String(r.ip ?? "").trim();
      const asn = r.asn != null && Number.isFinite(toNum(r.asn, NaN)) ? Math.trunc(toNum(r.asn)) : null;
      const pop = r.pop ? String(r.pop) : null;
      const country = r.country ? String(r.country) : null;
      const city = r.city ? String(r.city) : null;
      const impossibleDist = Boolean(r.impossible_dist);
      const isTunnel = Boolean(r.is_tunnel);
      const riskLevel: "High" | "Medium" | "Low" =
        impossibleDist || isTunnel ? "High" : Boolean(r.is_med) ? "Medium" : "Low";
      const distanceKm = r.distance_km != null && Number.isFinite(toNum(r.distance_km, NaN)) ? toNum(r.distance_km) : null;
      acc.clients.push({
        ip: maskIpValue(rawIp, maskIps),
        asn_name: asn !== null ? formatAsnLabel(asn) : "Unknown ISP",
        rtt_min_ms: toNum(r.rtt_min_ms),
        tcp_rtt_ms: r.tcp_rtt_ms != null && Number.isFinite(toNum(r.tcp_rtt_ms, NaN)) ? toNum(r.tcp_rtt_ms) : null,
        distance_km: distanceKm,
        pop,
        client_lat: r.lat != null && Number.isFinite(toNum(r.lat, NaN)) ? roundTo(toNum(r.lat), 4) : null,
        client_lon: r.lon != null && Number.isFinite(toNum(r.lon, NaN)) ? roundTo(toNum(r.lon), 4) : null,
        pop_lat: toNum(r.pop_lat, 38.0),
        pop_lon: toNum(r.pop_lon, -97.0),
        impossible_distance: impossibleDist,
        impossible_dist: impossibleDist,
        risk_level: riskLevel,
        country,
        city,
      });
    }
  }
}

function finalizeSecurityProxiesAcc(acc: SecurityProxiesAcc): SecurityProxiesData {
  const qualityTotal = acc.directCount + acc.wifiCount + acc.tunnelCount;
  const trafficQuality = qualityTotal === 0
    ? []
    : [
        { label: "Direct Connection", count: acc.directCount },
        { label: "WiFi / Mobile", count: acc.wifiCount },
        { label: "Active Tunnel / Proxy", count: acc.tunnelCount },
      ]
        .filter((q) => q.count > 0)
        .sort((a, b) => b.count - a.count)
        .map(({ label, count }) => ({ label, value: roundTo((count / qualityTotal) * 100, 1) }));

  const suspiciousIsps = [...acc.ispCounts.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 10)
    .map(([asn, count]) => ({
      asn,
      isp: asn !== null ? formatAsnLabel(asn) : "Unknown ISP",
      count,
    }));

  const clients = [...acc.clients]
    .sort((a, b) => {
      const rank = (r: "High" | "Medium" | "Low") => (r === "High" ? 0 : r === "Medium" ? 1 : 2);
      const diff = rank(a.risk_level) - rank(b.risk_level);
      if (diff !== 0) return diff;
      return (b.distance_km ?? -1) - (a.distance_km ?? -1);
    })
    .slice(0, ACTIVE_CLIENTS_LIMIT);

  return {
    active_proxies_count: acc.activeProxyIps.size,
    tunnel_requests_count: acc.totalProxyRequests,
    distance_mismatches_count: acc.mismatchIps.size,
    traffic_quality: trafficQuality,
    suspicious_isps: suspiciousIsps,
    active_clients: clients,
  };
}

export async function executeSecurityAggregatesChunked(
  req: SecurityAggregatesRequest,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
): Promise<SecurityAggregatesResponse> {
  req = withResolvedSecurityWindow(req);
  const sections = expandSecuritySections(req.sections);
  const maskIps = Boolean(req.mask_ips);
  const response: SecurityAggregatesResponse = {
    rdns_verification_available: false,
  };

  const chunkedBreakdowns = new Map<string, Map<string, ChunkedDimensionEntry>>(
    Object.values(SECURITY_DIMENSION_BREAKDOWNS)
      .filter((spec) => sections.has(spec.section))
      .map((spec) => [spec.section, new Map<string, ChunkedDimensionEntry>()]),
  );
  let fpTotalRows = 0;
  let fpPopulated = 0;
  const reqDist = new Map<string, { count: number; minVal: number }>();
  const connDist = new Map<string, { count: number; minVal: number }>();
  const topIpsHeader = new Map<string, number>();
  const ipv6Buckets = new Map<string, { total: number; ipv6: number }>();
  const proxyDist = new Map<string, number>();
  const verifiedBotsTs = new Map<string, { time: string; bot_type: string; count: number }>();
  const wkPairs = new Map<string, { ua: string; ip: string; cnt: number }>();
  const botEfficiency = createBotEfficiencyAccumulator();
  const topUas = new Map<string, number>();
  const proxiesAcc = createSecurityProxiesAcc();
  let anyHasUa = false;
  let anyHasIp = false;
  const botsPromise = (sections.has("wellknown_bots") || sections.has("bot_efficiency") || sections.has("top_bots"))
    ? loadWellKnownBots()
    : undefined;

  await streamChunks(async (read) => {
    const chunkReq: SecurityAggregatesRequest = { ...req, customColumnTypes: read.getCustomColumnTypes() };
    const client = await getSecurityEngineClient(read);
    const availableColumns = await client.getAvailableColumns();
    const { whereSql, params } = buildBaseWhere(chunkReq, availableColumns);
    const ipCol = securityIpExpr(availableColumns);
    const hasUa = availableColumns.has("ua");
    const hasIp = availableColumns.has("ip") || availableColumns.has("client_ip");
    if (hasUa) anyHasUa = true;
    if (hasIp) anyHasIp = true;

    const tasks: Promise<void>[] = [];

    const activeBreakdowns = Object.values(SECURITY_DIMENSION_BREAKDOWNS).filter((spec) => {
      if (!chunkedBreakdowns.has(spec.section)) return false;
      return !(spec.requireAvailableColumn && !availableColumns.has(spec.field));
    });
    if (customSecurityClient === null && activeBreakdowns.length >= 2) {
      tasks.push(
        (async () => {
          const needsIp = activeBreakdowns.some((spec) => spec.includeUniqIp);
          const specs = activeBreakdowns.map((spec) => ({
            spec,
            dim: `__dim_${spec.section}`,
            nonEmpty: `(${spec.field} IS NOT NULL AND CAST(${spec.field} AS VARCHAR) != '')`,
          }));
          const bySection = new Map<string, (typeof specs)[number]>(specs.map((entry) => [entry.spec.section, entry]));
          const baseCols = [
            ...(needsIp ? [`CAST(${ipCol} AS VARCHAR) AS __sec_ip`] : []),
            ...specs.map((entry) => `NULLIF(CAST(${entry.spec.field} AS VARCHAR), '') AS ${entry.dim}`),
          ];
          const groupingCase = specs.map((entry) => `WHEN GROUPING(${entry.dim}) = 0 THEN '${entry.spec.section}'`);
          const groupingSets = specs.map((entry) =>
            entry.spec.includeUniqIp ? `(${entry.dim}, __sec_ip)` : `(${entry.dim})`,
          );
          const having = specs.map((entry) => `(GROUPING(${entry.dim}) = 0 AND ${entry.dim} IS NOT NULL)`).join(" OR ");
          const sql = `
            SELECT
              CASE ${groupingCase.join(" ")} END AS grouping_key,
              ${specs.map((entry) => entry.dim).join(", ")}${needsIp ? ", __sec_ip" : ""},
              COUNT(*) AS cnt
            FROM (
              SELECT ${baseCols.join(", ")}
              FROM logs
              WHERE (${whereSql})
                AND (${specs.map((entry) => entry.nonEmpty).join(" OR ")})
            ) AS __sec_base
            GROUP BY GROUPING SETS (${groupingSets.join(", ")})
            HAVING ${having}
          `.trim();
          await forEachSecurityRow(
            client,
            sql,
            params,
            (row) => {
              const entry = bySection.get(String(row.grouping_key ?? ""));
              if (!entry) return;
              const acc = chunkedBreakdowns.get(entry.spec.section)!;
              accumulateChunkedBreakdownRow(entry.spec, acc, {
                [entry.spec.keyField]: row[entry.dim],
                ...(entry.spec.includeUniqIp ? { ip: row.__sec_ip } : {}),
                cnt: row.cnt,
              });
            },
            req.signal,
          );
        })(),
      );
    } else {
      for (const spec of activeBreakdowns) {
        const acc = chunkedBreakdowns.get(spec.section)!;
        tasks.push(
          (async () => {
            const sql = buildChunkedBreakdownSql(spec, whereSql, ipCol);
            await forEachSecurityRow(
              client,
              sql,
              params,
              (row) => accumulateChunkedBreakdownRow(spec, acc, row),
              req.signal,
            );
          })(),
        );
      }
    }

    const coalesceDists =
      customSecurityClient === null &&
      COALESCE_CHUNKED_DIST_SECTIONS.filter((s) => sections.has(s)).length >= 2;
    if (coalesceDists) {
      tasks.push(
        (async () => {
          const { sql, params: p, wantFp, wantReq, wantConn, wantIpv6, wantProxy, wantTopIps, groupFlagKeys } =
            buildCoalescedSecurityDistsSql(chunkReq, availableColumns, sections, {
              chunked: true,
              wantTopIps: true,
            });
          const rows = await client.query(sql, p, req.signal);
          for (const r of rows) {
            if (wantReq && toNum(r.g_req) === 0) {
              if (r.req_bucket != null) {
                const b = String(r.req_bucket);
                const cur = reqDist.get(b);
                const cnt = Math.trunc(toNum(r.row_count));
                const mv = toNum(r.req_min_val, 0);
                if (!cur) reqDist.set(b, { count: cnt, minVal: mv });
                else { cur.count += cnt; cur.minVal = Math.min(cur.minVal, mv); }
              }
              continue;
            }
            if (wantConn && toNum(r.g_conn) === 0) {
              if (r.conn_bucket != null) {
                const b = String(r.conn_bucket);
                const cur = connDist.get(b);
                const cnt = Math.trunc(toNum(r.row_count));
                const mv = toNum(r.conn_min_val, 0);
                if (!cur) connDist.set(b, { count: cnt, minVal: mv });
                else { cur.count += cnt; cur.minVal = Math.min(cur.minVal, mv); }
              }
              continue;
            }
            if (wantIpv6 && toNum(r.g_ipv6) === 0) {
              if (r.ipv6_ts != null) {
                const t = toIsoTimestamp(r.ipv6_ts);
                const cur = ipv6Buckets.get(t) ?? { total: 0, ipv6: 0 };
                cur.total += Math.trunc(toNum(r.ipv6_total));
                cur.ipv6 += Math.trunc(toNum(r.ipv6_cnt));
                ipv6Buckets.set(t, cur);
              }
              continue;
            }
            if (wantProxy && toNum(r.g_proxy) === 0) {
              if (r.proxy_raw != null) {
                const decoded = decodeProxyType(String(r.proxy_raw));
                proxyDist.set(decoded, (proxyDist.get(decoded) ?? 0) + Math.trunc(toNum(r.row_count)));
              }
              continue;
            }
            if (wantTopIps && toNum(r.g_top_ip) === 0) {
              if (r.ip_header_ip != null && r.ip_max_header != null) {
                const ip = String(r.ip_header_ip);
                const maxH = Math.trunc(toNum(r.ip_max_header));
                topIpsHeader.set(ip, Math.max(topIpsHeader.get(ip) ?? -Infinity, maxH));
              }
              continue;
            }
            if (wantFp && groupFlagKeys.every((k) => toNum(r[k]) === 1)) {
              fpTotalRows += toNum(r.row_count, 0);
              fpPopulated += toNum(r.fp_populated, 0);
            }
          }
        })(),
      );
    } else {
      if (sections.has("fingerprint_coverage")) {
        tasks.push(
          (async () => {
            const { sql, params: p } = buildSecurityFingerprintCoverageSql(chunkReq, availableColumns);
            const rows = await client.query(sql, p, req.signal);
            fpTotalRows += toNum(rows[0]?.total_rows, 0);
            fpPopulated += toNum(rows[0]?.populated, 0);
          })(),
        );
      }

      if (sections.has("req_size_dist")) {
        tasks.push(
          (async () => {
            const { sql, params: p } = buildSecurityReqSizeDistSql(chunkReq, availableColumns);
            const rows = await client.query(sql, p, req.signal);
            for (const r of rows) {
              const b = String(r.bucket ?? "");
              const cur = reqDist.get(b);
              const cnt = Math.trunc(toNum(r.count));
              const mv = toNum(r.min_val, 0);
              if (!cur) reqDist.set(b, { count: cnt, minVal: mv });
              else { cur.count += cnt; cur.minVal = Math.min(cur.minVal, mv); }
            }
          })(),
        );
      }

      if (sections.has("top_ips_header")) {
        tasks.push(
          (async () => {
            const { sql, params: p } = buildSecurityTopIpsHeaderSql(chunkReq, availableColumns);
            const rows = await client.query(sql, p, req.signal);
            for (const r of rows) {
              const ip = String(r.ip ?? "");
              const maxH = Math.trunc(toNum(r.max_header));
              topIpsHeader.set(ip, Math.max(topIpsHeader.get(ip) ?? -Infinity, maxH));
            }
          })(),
        );
      }

      if (sections.has("conn_reuse_dist")) {
        tasks.push(
          (async () => {
            const { sql, params: p } = buildSecurityConnReuseDistSql(chunkReq, availableColumns);
            const rows = await client.query(sql, p, req.signal);
            for (const r of rows) {
              const b = String(r.bucket ?? "");
              const cur = connDist.get(b);
              const cnt = Math.trunc(toNum(r.count));
              const mv = toNum(r.min_val, 0);
              if (!cur) connDist.set(b, { count: cnt, minVal: mv });
              else { cur.count += cnt; cur.minVal = Math.min(cur.minVal, mv); }
            }
          })(),
        );
      }

      if (sections.has("ipv6_adoption")) {
        tasks.push(
          (async () => {
            const rows = await client.query(
              `SELECT date_trunc('hour', EPOCH_MS(CAST(ts_ms AS BIGINT))) AS bucket_ts,
                COUNT(is_ipv6_flag) AS total, COUNT(*) FILTER (WHERE is_ipv6_flag = 1) AS ipv6_cnt
               FROM (SELECT ts_ms, ${observedFlagSql("is_ipv6", availableColumns)} AS is_ipv6_flag FROM logs WHERE (${whereSql}))
               GROUP BY 1`,
              params,
              req.signal,
            );
            for (const r of rows) {
              const t = toIsoTimestamp(r.bucket_ts);
              const cur = ipv6Buckets.get(t) ?? { total: 0, ipv6: 0 };
              cur.total += Math.trunc(toNum(r.total));
              cur.ipv6 += Math.trunc(toNum(r.ipv6_cnt));
              ipv6Buckets.set(t, cur);
            }
          })(),
        );
      }

      if (sections.has("proxy_dist")) {
        tasks.push(
          (async () => {
            const { sql, params: p } = buildSecurityProxyDistSql(chunkReq, availableColumns);
            const rows = await client.query(sql, p, req.signal);
            for (const r of rows) {
              const decoded = decodeProxyType(String(r.type ?? r.proxy_type ?? ""));
              proxyDist.set(decoded, (proxyDist.get(decoded) ?? 0) + Math.trunc(toNum(r.count)));
            }
          })(),
        );
      }
    }

    if (sections.has("verified_bots_ts")) {
      tasks.push(
        (async () => {
          const { sql, params: p } = buildSecurityVerifiedBotsTsSql(chunkReq, availableColumns);
          const rows = await client.query(sql, p, req.signal);
          for (const r of rows) {
            const time = toIsoTimestamp(r.bucket_ts ?? r.time);
            const bot_type = String(r.bot_type ?? "");
            const k = `${time}\0${bot_type}`;
            const cur = verifiedBotsTs.get(k) ?? { time, bot_type, count: 0 };
            cur.count += Math.trunc(toNum(r.count));
            verifiedBotsTs.set(k, cur);
          }
        })(),
      );
    }

    const needWkTop = sections.has("wellknown_bots") && hasUa && hasIp;
    const needTopBots = sections.has("top_bots") && hasUa;
    const needBotEff = sections.has("bot_efficiency") && hasUa;
    const topUaLimit = needWkTop ? WELLKNOWN_UA_CANDIDATES : needTopBots ? BOT_UA_CLASSIFY_LIMIT : 0;

    const consumeTopUaRows = async (topUaRows: ReadonlyArray<readonly [string, number]>) => {
      if (needTopBots) {
        const limit = Math.min(topUaRows.length, BOT_UA_CLASSIFY_LIMIT);
        for (let i = 0; i < limit; i++) {
          const [ua, cnt] = topUaRows[i];
          topUas.set(ua, (topUas.get(ua) ?? 0) + cnt);
        }
      }
      if (needWkTop) {
        const all = await botsPromise!;
        const botUas = topUaRows
          .map(([ua]) => ua)
          .filter((ua) => matchWellKnownBots(all, ua).length > 0)
          .slice(0, WELLKNOWN_UA_MATCHES);
        if (botUas.length > 0) {
          const { sql, params: p } = buildSecurityWellKnownBotPairsSql(chunkReq, botUas, availableColumns);
          const rows = await client.query(sql, p, req.signal);
          for (const r of rows) {
            const ua = String(r.ua ?? "");
            const ip = String(r.ip ?? "");
            const k = `${ua}\0${ip}`;
            const cur = wkPairs.get(k) ?? { ua, ip, cnt: 0 };
            cur.cnt += Math.trunc(toNum(r.cnt));
            wkPairs.set(k, cur);
          }
        }
      }
    };

    if (needBotEff) {
      tasks.push(
        (async () => {
          const topUaRows: Array<[string, number]> = [];
          await botEfficiency.addChunk(
            client,
            chunkReq,
            availableColumns,
            customSecurityClient === null && topUaLimit > 0
              ? { topUaLimit, onTopUa: (ua, cnt) => topUaRows.push([ua, cnt]) }
              : undefined,
          );
          if (customSecurityClient === null && topUaLimit > 0) {
            await consumeTopUaRows(topUaRows);
          }
        })(),
      );
      if (customSecurityClient !== null && topUaLimit > 0) {
        tasks.push(
          (async () => {
            const top = buildSecurityTopUserAgentsSql(chunkReq, availableColumns, topUaLimit);
            const rows = await client.query(top.sql, top.params, req.signal);
            await consumeTopUaRows(rows.map((r) => [String(r.ua ?? ""), Math.trunc(toNum(r.cnt))] as const));
          })(),
        );
      }
    } else if (topUaLimit > 0) {
      tasks.push(
        (async () => {
          const top = buildSecurityTopUserAgentsSql(chunkReq, availableColumns, topUaLimit);
          const rows = await client.query(top.sql, top.params, req.signal);
          await consumeTopUaRows(rows.map((r) => [String(r.ua ?? ""), Math.trunc(toNum(r.cnt))] as const));
        })(),
      );
    }

    if (sections.has("proxies")) {
      tasks.push(
        (async () => {
          const { sql, params: p } = buildSecurityProxiesAggSql(chunkReq, availableColumns);
          const rows = await client.query(sql, p, req.signal);
          mergeSecurityProxiesRows(proxiesAcc, rows, maskIps);
        })(),
      );
    }

    await Promise.all(tasks);
  });

  for (const spec of Object.values(SECURITY_DIMENSION_BREAKDOWNS) as readonly CloudDimensionBreakdownSpec<SecuritySectionName, unknown>[]) {
    const acc = chunkedBreakdowns.get(spec.section);
    if (acc) (response as Record<string, unknown>)[spec.section] = finalizeChunkedBreakdown(spec, acc);
  }
  if (sections.has("fingerprint_coverage")) {
    response.fingerprint_coverage = { tls_ciphers_sha: fpTotalRows > 0 ? fpPopulated / fpTotalRows : 0.0 };
  }
  if (sections.has("req_size_dist")) {
    response.req_size_dist = [...reqDist.entries()]
      .sort((a, b) => a[1].minVal - b[1].minVal)
      .map(([bucket, v]) => ({ bucket, count: v.count }));
  }
  if (sections.has("top_ips_header")) {
    response.top_ips_header = [...topIpsHeader.entries()]
      .sort((a, b) => b[1] - a[1])
      .slice(0, 10)
      .map(([ip, max_header]) => ({ ip: maskIpValue(ip, maskIps), max_header }));
  }
  if (sections.has("conn_reuse_dist")) {
    response.conn_reuse_dist = [...connDist.entries()]
      .sort((a, b) => a[1].minVal - b[1].minVal)
      .map(([bucket, v]) => ({ bucket, count: v.count }));
  }
  if (sections.has("ipv6_adoption")) {
    response.ipv6_adoption = [...ipv6Buckets.entries()]
      .filter(([, v]) => v.total > 0)
      .sort((a, b) => a[0].localeCompare(b[0]))
      .map(([time, v]) => ({ time, pct: roundTo((v.ipv6 * 100) / v.total, 2) }));
  }
  if (sections.has("proxy_dist")) {
    response.proxy_dist = [...proxyDist.entries()]
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .map(([type, count]) => ({ type, count }));
  }
  if (sections.has("verified_bots_ts")) {
    response.verified_bots_ts = [...verifiedBotsTs.values()].sort((a, b) => a.time.localeCompare(b.time));
  }
  if (sections.has("ngwaf_verified_bots") || sections.has("ngwaf_verified_bots_ts")) {
    response.ngwaf_configured = false;
    response.ngwaf_verified_bots = [];
    response.ngwaf_verified_bots_ts = [];
  }
  if (sections.has("wellknown_bots")) {
    response.wellknown_bots = anyHasUa && anyHasIp && wkPairs.size > 0
      ? await summarizeWellKnownBotRows(
          [...wkPairs.values()].map((p) => [p.ua, p.ip, p.cnt] as const),
          await botsPromise!,
        )
      : [];
  }
  if (sections.has("bot_efficiency")) {
    response.bot_efficiency = anyHasUa ? await summarizeBotEfficiencyRows(botEfficiency.rows(), await botsPromise!) : [];
  }
  if (sections.has("top_bots")) {
    response.ngwaf_bots = [];
    response.bots = anyHasUa && topUas.size > 0
      ? classifyUserAgentCountsSync(
          [...topUas.entries()].sort((a, b) => b[1] - a[1]).slice(0, BOT_UA_CLASSIFY_LIMIT),
          10,
          await botsPromise!,
        ).top
      : [];
  }
  if (sections.has("proxies")) {
    await loadAsnNames();
    Object.assign(response, finalizeSecurityProxiesAcc(proxiesAcc));
  }
  return response;
}

export async function executeSecurityThreatIntelChunked(
  req: SecurityAggregatesRequest,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
): Promise<ThreatIntelListResponse> {
  req = withResolvedSecurityWindow(req);
  const byFp = new Map<string, {
    requests: number; countries: Map<string, number>; wafCount: number; wafUnknown: boolean;
    botCount: number | null; isProxy: boolean | null;
  }>();
  await streamChunks(async (read) => {
    const chunkReq: SecurityAggregatesRequest = { ...req, customColumnTypes: read.getCustomColumnTypes() };
    const client = await getSecurityEngineClient(read);
    const availableColumns = await client.getAvailableColumns();
    const { sql, params } = buildSecurityThreatIntelSql(chunkReq, availableColumns, true);
    const rows = await client.query(sql, params, req.signal);
    for (const r of rows) {
      const fp = String(r.tls_fingerprint ?? "");
      const reqs = Math.trunc(toNum(r.requests));
      const cur = byFp.get(fp) ?? { requests: 0, countries: new Map(), wafCount: 0, wafUnknown: false, botCount: 0, isProxy: false };
      cur.requests += reqs;
      if (r.top_country != null) {
        const c = String(r.top_country);
        cur.countries.set(c, (cur.countries.get(c) ?? 0) + reqs);
      }
      if (r.matched_waf_rules_count == null) cur.wafUnknown = true;
      else cur.wafCount += Math.trunc(toNum(r.matched_waf_rules_count));
      if (r.bot_count == null) cur.botCount = null;
      else if (cur.botCount !== null) cur.botCount += Math.trunc(toNum(r.bot_count));
      if (r.is_anonymized_proxy) cur.isProxy = true;
      else if (r.is_anonymized_proxy == null && !cur.isProxy) cur.isProxy = null;
      byFp.set(fp, cur);
    }
  });
  const mergedRows = [...byFp.entries()]
    .sort((a, b) => b[1].requests - a[1].requests)
    .slice(0, 50)
    .map(([tls_fingerprint, v]) => {
      const topCountry = [...v.countries.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] ?? null;
      return {
        tls_fingerprint,
        requests: v.requests,
        top_country: topCountry,
        matched_waf_rules_count: v.wafUnknown && v.wafCount === 0 ? null : v.wafCount,
        bot_percentage: v.botCount !== null && v.requests > 0 ? roundTo((v.botCount * 100) / v.requests, 2) : null,
        is_anonymized_proxy: v.isProxy,
      };
    });
  return shapeSecurityThreatIntelRows(mergedRows);
}

export async function executeSecurityThreatIntel(
  req: SecurityAggregatesRequest,
  context?: DuckDBReadContext,
): Promise<ThreatIntelListResponse> {
  req = withResolvedSecurityWindow(req);
  const read = context ?? getDuckDBEngine().readContext();
  req = { ...req, customColumnTypes: read.getCustomColumnTypes() };
  const client = await getSecurityEngineClient(read);
  const availableColumns = await client.getAvailableColumns();
  const { sql, params } = buildSecurityThreatIntelSql(req, availableColumns);
  const rows = await client.query(sql, params, req.signal);
  return shapeSecurityThreatIntelRows(rows);
}

async function readStrictSecurityJsonBody(req: Request): Promise<Record<string, unknown>> {
  if (req.method !== "POST" || req.body === null) return {};
  const cloned = req.clone();
  let parsed: unknown;
  try {
    parsed = await cloned.json();
  } catch (err) {
    if (err instanceof SyntaxError) {
      const raw = await req.clone().text().catch(() => "x");
      if (!raw.trim()) return {};
    }
    throw err;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new SyntaxError("request body must be a JSON object");
  }
  return parsed as Record<string, unknown>;
}

async function parseSecurityRequest(req: Request, url: URL): Promise<SecurityAggregatesRequest> {
  const body = await readStrictSecurityJsonBody(req);
  let filters = (body.filters as FilterSpec | undefined) ?? null;
  if (!filters) {
    const rawFilters = url.searchParams.get("filters");
    if (rawFilters && rawFilters.trim()) {
      const parsed = JSON.parse(rawFilters) as unknown;
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new SyntaxError("filters must be a JSON object");
      }
      filters = parsed as FilterSpec;
    }
  }
  const rangeToken = (body.range_token as string | undefined) ?? url.searchParams.get("range_token");
  const anchor = (body.anchor as string | undefined) ?? url.searchParams.get("anchor");
  const tokenWindow = resolveRangeTokenWindow(rangeToken, anchor);
  return {
    start_time: tokenWindow?.start ?? (body.start_time as string | undefined) ?? url.searchParams.get("start_time"),
    end_time: tokenWindow?.end ?? (body.end_time as string | undefined) ?? url.searchParams.get("end_time"),
    range_token: rangeToken,
    anchor,
    service_id: (body.service_id as string | undefined) ?? url.searchParams.get("service_id"),
    bucket_seconds:
      body.bucket_seconds != null
        ? Number(body.bucket_seconds)
        : url.searchParams.get("bucket_seconds")
          ? Number(url.searchParams.get("bucket_seconds"))
          : 300,
    filters,
    custom_filters: (body.custom_filters as FilterSpec | undefined) ?? null,
    sections: Array.isArray(body.sections) ? (body.sections as SecuritySectionName[]) : null,
    mask_ips: securityMaskIps(req, url, body),
    signal: req.signal,
  };
}

/** Whether a /security read requires or requests client-IP masking. */
export function securityMaskIps(req: Request, url: URL, body: Record<string, unknown>): boolean {
  const maskParam = url.searchParams.get("mask_ips");
  const headerRole = req.headers.get("x-session-role") ?? req.headers.get("x-analyst-role");
  return Boolean(
    body.mask_ips ||
      maskParam === "1" ||
      maskParam === "true" ||
      req.headers.get("x-mask-ips") === "1" ||
      (headerRole !== null && productRoleMasksPii(normalizeProductRole(headerRole))),
  );
}

function badSecurityJsonResponse(err: SyntaxError): Response {
  return Response.json(
    { detail: { error: "bad_request", message: err.message } },
    { status: 400 },
  );
}

export async function handleSecurityRequestChunked(
  req: Request,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  path?: string,
  url?: URL,
): Promise<Response | null> {
  const parsedUrl = url ?? new URL(req.url, "http://localhost");
  const pathname = (path ?? parsedUrl.pathname).replace(/\/+$/, "");

  if (pathname === "/api/security/aggregates" || pathname === "/api/security/bundle") {
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    const data = await executeSecurityAggregatesChunked(secReq, streamChunks);
    return Response.json(data, { status: 200 });
  }

  if (pathname === "/api/security/threat-intel") {
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    const data = await executeSecurityThreatIntelChunked(secReq, streamChunks);
    return Response.json(data, { status: 200 });
  }

  if (pathname === "/api/security/proxies/export") {
    const threshold = (parsedUrl.searchParams.get("threshold") ?? "High").trim().toLowerCase();
    if (!VALID_EXPORT_THRESHOLDS.has(threshold)) {
      return Response.json(
        { detail: { error: "bad_request", message: "threshold must be High, Medium, or Low" } },
        { status: 400 },
      );
    }
    const format = (parsedUrl.searchParams.get("format") ?? "fastly-acl").trim().toLowerCase();
    if (!VALID_EXPORT_FORMATS.has(format)) {
      return Response.json(
        { detail: { error: "bad_request", message: "Unsupported export format" } },
        { status: 400 },
      );
    }
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    secReq.sections = ["proxies"];
    const data = await executeSecurityAggregatesChunked(secReq, streamChunks);
    const exported = formatProxiesExportPayload(data.active_clients ?? [], { threshold, format });
    return new Response(exported.body, {
      status: 200,
      headers: {
        "Content-Type": exported.mediaType,
        "Content-Disposition": `attachment; filename=${exported.filename}`,
      },
    });
  }

  return null;
}

/**
 * Route dispatcher for `/api/security/*` endpoints.
 */
export async function handleSecurityRequest(
  req: Request,
  path?: string,
  url?: URL,
  context?: DuckDBReadContext,
): Promise<Response | null> {
  const parsedUrl = url ?? new URL(req.url, "http://localhost");
  const pathname = (path ?? parsedUrl.pathname).replace(/\/+$/, "");
  if (/^\/api\/security\/(?:aggregates|bundle|proxies\/export|threat-intel)$/.test(pathname)) {
    context ??= getDuckDBEngine().readContext();
  }

  if (pathname === "/api/security/aggregates" || pathname === "/api/security/bundle") {
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    const data = await executeSecurityAggregates(secReq, context);
    return Response.json(data, { status: 200 });
  }

  if (pathname === "/api/security/threat-intel") {
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    const data = await executeSecurityThreatIntel(secReq, context);
    return Response.json(data, { status: 200 });
  }

  if (pathname === "/api/security/proxies/export") {
    const threshold = (parsedUrl.searchParams.get("threshold") ?? "High").trim().toLowerCase();
    if (!VALID_EXPORT_THRESHOLDS.has(threshold)) {
      return Response.json(
        { detail: { error: "bad_request", message: "threshold must be High, Medium, or Low" } },
        { status: 400 },
      );
    }
    const format = (parsedUrl.searchParams.get("format") ?? "fastly-acl").trim().toLowerCase();
    if (!VALID_EXPORT_FORMATS.has(format)) {
      return Response.json(
        { detail: { error: "bad_request", message: "Unsupported export format" } },
        { status: 400 },
      );
    }
    let secReq: SecurityAggregatesRequest;
    try {
      secReq = await parseSecurityRequest(req, parsedUrl);
    } catch (err) {
      if (err instanceof SyntaxError) return badSecurityJsonResponse(err);
      throw err;
    }
    secReq.sections = ["proxies"];
    const data = await executeSecurityAggregates(secReq, context);
    const exported = formatProxiesExportPayload(data.active_clients ?? [], {
      threshold,
      format,
    });
    return new Response(exported.body, {
      status: 200,
      headers: {
        "Content-Type": exported.mediaType,
        "Content-Disposition": `attachment; filename=${exported.filename}`,
      },
    });
  }

  return null;
}
