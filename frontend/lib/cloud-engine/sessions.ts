/**
 * Cloud Engine handlers for Page 15 Sessions (`/sessions`, `/sessions/stream`)
 * and Session Scoring (`/admin/session-scoring`):
 * - `POST /api/sessions`
 * - `POST /api/sessions/detail`
 * - `GET|POST|PUT|PATCH|DELETE /api/services/{id}/scoring/*`
 */

import { GENERATED_SCORING_ATTACH_FIELDS } from "../generated/catalogMeta.generated";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { statusCoverageSql } from "./source-coverage";
import { requireSafeIdent } from "./sql-validator";
import { redactQueryRowsForPii } from "./query";
import { maskIp } from "./pii-mask";
import { CloudBudgetError } from "./dashboard/budget";
import { compileFiltersToSql, duckSqlString, type DuckDBColumnType, type DuckDBReadContext } from "./dashboard/duckdb";
import { normalizeFilterMode } from "./dashboard/filters";
import { analyticsFiltersToSql, extractFilterFieldNames, filtersPayloadToPredicates, rangeServiceSql, serviceScopeSql } from "./query-params";
import { GENERATED_VIRTUAL_CSV_COLUMNS } from "../generated/catalogMeta.generated";
import { TDigest } from "./dashboard/tdigest";
import {
  buildSessionsEnrichRttCountsSql,
  buildSessionsEnrichSql,
  buildSessionsEnrichUrlHashesSql,
  SESSIONS_ENRICH_COLUMNS,
  SESSIONS_FIRST_SLICE_MS,
  SESSIONS_PAGE_ONLY_COLUMNS,
  sessionsEnrichSpans,
  sessionsNewestFirst,
  sessionsSliceLoadFrom,
  type SessionsPageKey,
  type SessionsRangeLoader,
  type SessionsRangeStreamer,
  type SessionsRead,
} from "./sessions-window";
import type { Schema } from "@/types/api";
import type { ProductRole } from "@/types/product-role";
import { formatAsnDisplayLabel, getCachedAsnName, loadAsnNames } from "./asn-names";

export const SESSIONS_INACTIVITY_GAP_SECONDS = 1800; // 30 * 60 seconds (INTERVAL 30 MINUTES)
export const SESSIONS_MAX_WINDOW_DAYS = 7;
export const SESSIONS_DEFAULT_MIN_REQS_FLAG = 1000;
export const SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG = 20.0;

export const SESSIONS_SORTABLE_COLUMNS = new Set([
  "session_start",
  "session_end",
  "req_count",
  "edge_count",
  "shield_count",
  "unique_urls",
  "median_rtt_ms",
  "total_bytes",
]);

export interface SessionsListRequest {
  service_id?: string;
  start_time: string;
  end_time: string;
  page?: number;
  limit?: number;
  sort_by?: string;
  sort_dir?: "asc" | "desc";
  flagged_only?: boolean;
  streaming_only?: boolean;
  min_reqs_flag?: number;
  min_4xx_pct_flag?: number;
  filters?: Record<string, { mode?: string; values?: string[] } | string[]>;
  custom_filters?: Record<string, { mode?: string; values?: string[] } | string[]>;
}

export interface CloudSessionExtensions {
  streaming_reqs: number;
}

export type SessionSummaryRow = Schema<"Session"> & CloudSessionExtensions & {
  ip: string;
  ja4: string;
  session_start: string;
  session_end: string;
  req_count: number;
  is_streaming: boolean;
  edge_sid: string;
  edge_count: number;
  shield_count: number;
  asn: number | null;
  country: string;
  reqs_4xx: number | null;
  reqs_5xx: number | null;
  total_bytes: number;
  median_rtt_ms: number | null;
  ua: string;
  unique_urls: number;
  flagged: boolean | null;
  session_token: string;
};

type GeneratedSessionsResponse = Schema<"SessionsResponse">;

export interface CloudSessionsResponseExtensions {
  total_scope?: "full" | "loaded_slice";
}

export interface SessionsListEnvelopeOverrides {
  sessions: SessionSummaryRow[];
  _is_cached: false;
  _section_timings: NonNullable<GeneratedSessionsResponse["_section_timings"]>;
}

export type SessionsListResponse = Omit<
  GeneratedSessionsResponse,
  keyof SessionsListEnvelopeOverrides
> &
  SessionsListEnvelopeOverrides &
  CloudSessionsResponseExtensions;

export type SessionDetailRequest = Schema<"SessionDetailRequest">;

type GeneratedSessionDetailResponse = Schema<"SessionDetailResponse">;
type SessionDetailRow = GeneratedSessionDetailResponse["data"][number];

export type SessionDetailResponse = Omit<
  GeneratedSessionDetailResponse,
  "data" | "_is_cached"
> & {
  data: SessionDetailRow[];
  _is_cached: false;
};

export interface CloudSessionsContext {
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>;
  serviceId?: string;
  signal?: AbortSignal;
  tableName?: string;
  maskIps?: boolean;
  role?: ProductRole;
  availableColumns?: ReadonlySet<string>;
  rollupAvailable?: boolean;
  runSql?: (sql: string) => Promise<Record<string, unknown>[]>;
  /** Where the rows `runSql` reads begin; older rows aren't loaded. */
  loadedFromMs?: number;
  /** Loads other spans or columns: the list then ranks without `ua`/`url` and reads them for the page only. */
  loadRange?: SessionsRangeLoader;
  /** Chunked fallback for Pass 2 when a page session span exceeds the single-read scan budget. */
  streamRange?: SessionsRangeStreamer;
}

export interface CloudHttpResult<T = unknown> {
  status: number;
  body: T;
}

export interface SessionTokenPayload {
  ip: string;
  ja4: string | null;
  s: string;
  e: string;
  svc: string;
}

const SESSION_HMAC_KEY_STORAGE = "fla.cloud-session-hmac-key.v1";
const SESSION_TOKEN_TTL_SECONDS = 7 * 86_400;
const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

function generatePrimes(count: number): number[] {
  const primes: number[] = [];
  for (let n = 2; primes.length < count; n++) {
    let prime = true;
    for (let i = 0; i < primes.length && primes[i] * primes[i] <= n; i++) {
      if (n % primes[i] === 0) {
        prime = false;
        break;
      }
    }
    if (prime) primes.push(n);
  }
  return primes;
}

const SHA256_PRIMES = generatePrimes(64);
const SHA256_IV = Uint32Array.from(
  SHA256_PRIMES.slice(0, 8),
  (p) => Math.floor((Math.sqrt(p) % 1) * 0x100000000) >>> 0,
);
const SHA256_K = Uint32Array.from(
  SHA256_PRIMES,
  (p) => Math.floor((Math.cbrt(p) % 1) * 0x100000000) >>> 0,
);

function rotr32(x: number, n: number): number {
  return (x >>> n) | (x << (32 - n));
}

function sha256Bytes(data: Uint8Array): Uint8Array {
  const bitLen = data.length * 8;
  const paddedLen = Math.ceil((data.length + 9) / 64) * 64;
  const padded = new Uint8Array(paddedLen);
  padded.set(data);
  padded[data.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  const h = new Uint32Array(SHA256_IV);
  const w = new Uint32Array(64);
  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getUint32(offset + i * 4, false);
    for (let i = 16; i < 64; i++) {
      const s0 = rotr32(w[i - 15], 7) ^ rotr32(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr32(w[i - 2], 17) ^ rotr32(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, hh] = h;
    for (let i = 0; i < 64; i++) {
      const S1 = rotr32(e, 6) ^ rotr32(e, 11) ^ rotr32(e, 25);
      const ch = (e & f) ^ (~e & g);
      const temp1 = (hh + S1 + ch + SHA256_K[i] + w[i]) >>> 0;
      const S0 = rotr32(a, 2) ^ rotr32(a, 13) ^ rotr32(a, 22);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;
      hh = g;
      g = f;
      f = e;
      e = (d + temp1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) >>> 0;
    }
    h[0] = (h[0] + a) >>> 0;
    h[1] = (h[1] + b) >>> 0;
    h[2] = (h[2] + c) >>> 0;
    h[3] = (h[3] + d) >>> 0;
    h[4] = (h[4] + e) >>> 0;
    h[5] = (h[5] + f) >>> 0;
    h[6] = (h[6] + g) >>> 0;
    h[7] = (h[7] + hh) >>> 0;
  }

  const out = new Uint8Array(32);
  const outView = new DataView(out.buffer);
  for (let i = 0; i < 8; i++) outView.setUint32(i * 4, h[i], false);
  return out;
}

function concatBytes(...parts: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const part of parts) total += part.length;
  const out = new Uint8Array(total);
  let pos = 0;
  for (const part of parts) {
    out.set(part, pos);
    pos += part.length;
  }
  return out;
}

function hmacSha256(key: Uint8Array, message: Uint8Array): Uint8Array {
  const k = key.length > 64 ? sha256Bytes(key) : key;
  const ipad = new Uint8Array(64);
  const opad = new Uint8Array(64);
  for (let i = 0; i < 64; i++) {
    const b = i < k.length ? k[i] : 0;
    ipad[i] = b ^ 0x36;
    opad[i] = b ^ 0x5c;
  }
  return sha256Bytes(concatBytes(opad, sha256Bytes(concatBytes(ipad, message))));
}

function xorCtr(encKey: Uint8Array, iv: Uint8Array, input: Uint8Array): Uint8Array {
  const out = new Uint8Array(input.length);
  const counterBlock = new Uint8Array(encKey.length + iv.length + 4);
  counterBlock.set(encKey, 0);
  counterBlock.set(iv, encKey.length);
  const counterView = new DataView(counterBlock.buffer);
  for (let offset = 0, block = 0; offset < input.length; offset += 32, block++) {
    counterView.setUint32(encKey.length + iv.length, block, false);
    const pad = sha256Bytes(counterBlock);
    const end = Math.min(32, input.length - offset);
    for (let i = 0; i < end; i++) out[offset + i] = input[offset + i] ^ pad[i];
  }
  return out;
}

function toBase64Url(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromBase64Url(input: string): Uint8Array | null {
  if (!/^[A-Za-z0-9_-]+$/.test(input)) return null;
  const padLen = (4 - (input.length % 4)) % 4;
  const b64 = input.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat(padLen);
  try {
    const binary = atob(b64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    return bytes;
  } catch {
    return null;
  }
}

function randomBytes(length: number): Uint8Array {
  if (typeof crypto === "undefined" || typeof crypto.getRandomValues !== "function") {
    throw new Error("CSPRNG crypto.getRandomValues is required");
  }
  const bytes = new Uint8Array(length);
  crypto.getRandomValues(bytes);
  return bytes;
}

let _cachedSessionSecret: Uint8Array | null = null;

function readStorageKey(storage: Storage | undefined): Uint8Array | null {
  if (!storage) return null;
  try {
    const raw = storage.getItem(SESSION_HMAC_KEY_STORAGE);
    if (!raw) return null;
    const decoded = fromBase64Url(raw);
    return decoded && decoded.length === 32 ? decoded : null;
  } catch {
    return null;
  }
}

function writeStorageKey(storage: Storage | undefined, encoded: string): boolean {
  if (!storage) return false;
  try {
    storage.setItem(SESSION_HMAC_KEY_STORAGE, encoded);
    return true;
  } catch {
    return false;
  }
}

function getSessionSecret(): Uint8Array {
  if (_cachedSessionSecret) return _cachedSessionSecret;
  const local = typeof globalThis !== "undefined" ? (globalThis as { localStorage?: Storage }).localStorage : undefined;
  const session = typeof globalThis !== "undefined" ? (globalThis as { sessionStorage?: Storage }).sessionStorage : undefined;
  const existing = readStorageKey(local) ?? readStorageKey(session);
  if (existing) {
    _cachedSessionSecret = existing;
    return existing;
  }
  const secret = randomBytes(32);
  const encoded = toBase64Url(secret);
  if (!writeStorageKey(local, encoded)) {
    writeStorageKey(session, encoded);
  }
  _cachedSessionSecret = secret;
  return secret;
}

export function clearCloudSessionKeys(): void {
  _cachedSessionSecret = null;
  try {
    (globalThis as { localStorage?: Storage }).localStorage?.removeItem(SESSION_HMAC_KEY_STORAGE);
  } catch {
  }
  try {
    (globalThis as { sessionStorage?: Storage }).sessionStorage?.removeItem(SESSION_HMAC_KEY_STORAGE);
  } catch {
  }
}

export function clearSessionTokens(): void {
  clearCloudSessionKeys();
}

const SESSION_ENC_DOMAIN = textEncoder.encode("fla.session.enc.v1");
const SESSION_MAC_DOMAIN = textEncoder.encode("fla.session.mac.v1");

export function sealSessionToken(payload: SessionTokenPayload): string {
  const secret = getSessionSecret();
  const encKey = hmacSha256(secret, SESSION_ENC_DOMAIN);
  const iv = randomBytes(16);
  const exp = Math.floor(Date.now() / 1000) + SESSION_TOKEN_TTL_SECONDS;
  const wirePayload = {
    v: 1,
    svc: typeof payload.svc === "string" ? payload.svc : "",
    ip: payload.ip,
    ja4: typeof payload.ja4 === "string" ? payload.ja4 : null,
    s: payload.s,
    e: payload.e,
    exp,
  };
  const plainBytes = textEncoder.encode(JSON.stringify(wirePayload));
  const ciphertext = xorCtr(encKey, iv, plainBytes);
  const mac = hmacSha256(secret, concatBytes(SESSION_MAC_DOMAIN, iv, ciphertext));
  return `fls_${toBase64Url(concatBytes(iv, ciphertext, mac))}`;
}

export function openSessionToken(
  token: string,
  expectedServiceId?: string,
): SessionTokenPayload | null {
  if (typeof token !== "string" || !token.startsWith("fls_")) return null;
  const raw = fromBase64Url(token.slice(4));
  if (!raw || raw.length < 16 + 2 + 32) return null;
  const secret = getSessionSecret();
  const iv = raw.subarray(0, 16);
  const ciphertext = raw.subarray(16, raw.length - 32);
  const givenMac = raw.subarray(raw.length - 32);
  const expectedMac = hmacSha256(secret, concatBytes(SESSION_MAC_DOMAIN, iv, ciphertext));
  let diff = 0;
  for (let i = 0; i < 32; i++) diff |= givenMac[i] ^ expectedMac[i];
  if (diff !== 0) return null;

  const encKey = hmacSha256(secret, SESSION_ENC_DOMAIN);
  const plainBytes = xorCtr(encKey, iv, ciphertext);
  try {
    const parsed = JSON.parse(textDecoder.decode(plainBytes)) as Record<string, unknown>;
    if (
      parsed.v !== 1 ||
      typeof parsed.ip !== "string" ||
      typeof parsed.s !== "string" ||
      typeof parsed.e !== "string" ||
      typeof parsed.exp !== "number" ||
      parsed.exp <= Math.floor(Date.now() / 1000)
    ) {
      return null;
    }
    const svc = typeof parsed.svc === "string" ? parsed.svc : "";
    if (expectedServiceId && svc.length > 0 && svc !== expectedServiceId) {
      return null;
    }
    return {
      ip: parsed.ip,
      ja4: typeof parsed.ja4 === "string" ? parsed.ja4 : null,
      s: parsed.s,
      e: parsed.e,
      svc,
    };
  } catch {
    return null;
  }
}

/** Every request column the /api/sessions list reads, over both passes. */
export const SESSIONS_SCAN_COLUMNS = [
  "timestamp", "ts_ms", "ip", "ja4", "cmcd_sid", "edge_sid", "edge", "asn", "country", "status", "resp_bytes",
  "tcp_rtt", "ua", "url", "_fla_source_fields_v1",
] as const;

/** The columns `/api/sessions/detail` and `/sessions/stream` read. */
export const SESSIONS_DETAIL_COLUMNS = [
  "timestamp", "ts_ms", "host", "url", "method", "edge", "status", "cache", "ua", "pop",
  "elapsed", "tcp_rtt", "ip", "ja4", "country", "asn", "resp_bytes",
  "cmcd_ot", "cmcd_sid", "cmcd_cid", "cmcd_br", "cmcd_bl", "cmcd_tb", "cmcd_mtp", "cmcd_bs", "cmcd_su",
] as const;

/** The columns a projected `/api/sessions/detail` load needs. */
export function sessionsDetailColumns(): string[] {
  return [...SESSIONS_DETAIL_COLUMNS];
}

/** The columns a projected /api/sessions load needs, or null when the filters can't name theirs. */
export function sessionsScanColumns(filters: unknown, customFilters?: unknown): string[] | null {
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  return [...new Set([...SESSIONS_SCAN_COLUMNS, ...filterCols])];
}

/** The columns the ranking pass reads: `ua` only for the page; `url`/`tcp_rtt` only if ranking or filtering on them. */
export function sessionsListColumns(filters: unknown, sortBy?: unknown, customFilters?: unknown): string[] | null {
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  const filterSet = new Set(filterCols);
  return [...new Set([...SESSIONS_SCAN_COLUMNS, ...filterCols])].filter((column) =>
    column !== "ua" &&
    (column !== "url" || sortBy === "unique_urls") &&
    (column !== "tcp_rtt" || sortBy === "median_rtt_ms" || filterSet.has("tcp_rtt")));
}

function sessionsFilterSql(
  filters: SessionsListRequest["filters"],
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>,
  customFilters?: SessionsListRequest["custom_filters"],
) {
  const preds = filtersPayloadToPredicates(
    filters as Parameters<typeof filtersPayloadToPredicates>[0],
    customFilters as Parameters<typeof filtersPayloadToPredicates>[1],
  ).map((f) => ({
    ...f,
    field: GENERATED_VIRTUAL_CSV_COLUMNS[f.field] ?? f.field,
  }));
  return compileFiltersToSql(preds, false, [], customColumnTypes);
}

const sessionsMsSql = (cols: ReadonlySet<string>) => cols.has("ts_ms") ? 'CAST("ts_ms" AS BIGINT)' : 'EPOCH_MS("timestamp")';

/**
 * Build the 30-minute inactivity-gap sessionization CTE pipeline (`INTERVAL 30 MINUTES` / 1800s):
 * `base` -> `clients` -> `minutes` -> `minute_sessions` -> `sessions_agg` -> `page` (-> `page_stats`).
 *
 * With `sliceFromMs`, only sessions that start at or after it are listed. Every such session is
 * complete: its rows lie in [sliceFromMs, end), and the 30 minutes before the slice are read for
 * the slice's clients only, so its start is known to follow a full inactivity gap.
 */
export function buildSessionsCteSql(options: {
  tableName?: string;
  startTime: string;
  endTime: string;
  availableColumns?: ReadonlySet<string>;
  minReqsFlag?: number;
  min4xxPctFlag?: number;
  flaggedOnly?: boolean;
  streamingOnly?: boolean;
  sortBy?: string;
  sortDir?: "asc" | "desc";
  limit?: number;
  offset?: number;
  filters?: SessionsListRequest["filters"];
  customFilters?: SessionsListRequest["custom_filters"];
  customColumnTypes?: ReadonlyMap<string, DuckDBColumnType>;
  sliceFromMs?: number;
}): string {
  const tableName = requireSafeIdent(options.tableName ?? "requests", "tableName");
  const cols =
    options.availableColumns ??
    new Set([
      "timestamp",
      "ip",
      "ja4",
      "status",
      "url",
      "ua",
      "country",
      "asn",
      "resp_bytes",
      "tcp_rtt",
      "edge",
      "edge_sid",
      "cmcd_sid",
    ]);

  const hasJa4 = cols.has("ja4");
  const ja4Select = hasJa4 ? `"ja4"` : `NULL AS "ja4"`;

  const cmcdExpr = cols.has("cmcd_sid")
    ? `COUNT(*) FILTER (WHERE "cmcd_sid" IS NOT NULL AND "cmcd_sid" != '') AS streaming_reqs`
    : `0 AS streaming_reqs`;
  const edgeSidExpr = cols.has("edge_sid")
    ? `MAX("edge_sid") AS edge_sid`
    : `NULL AS edge_sid`;
  const edgeExpr = cols.has("edge")
    ? `SUM(CASE WHEN "edge" = 1 OR "edge" = TRUE THEN 1 ELSE 0 END) AS edge_count, SUM(CASE WHEN "edge" = 0 OR "edge" = FALSE THEN 1 ELSE 0 END) AS shield_count`
    : `0 AS edge_count, 0 AS shield_count`;
  const asnExpr = cols.has("asn") ? `MIN("asn") AS asn` : `NULL AS asn`;
  const countryExpr = cols.has("country")
    ? `MIN("country") AS country`
    : `NULL AS country`;
  const statusKnown = cols.has("status") ? `(${statusCoverageSql(cols)} AND "status" > 0)` : "FALSE";
  const statusExpr = cols.has("status")
    ? `COUNT(*) FILTER (WHERE status_known_row AND "status" >= 400 AND "status" < 500) AS observed_4xx, COUNT(*) FILTER (WHERE status_known_row AND "status" >= 500) AS observed_5xx, COUNT(*) FILTER (WHERE status_known_row) AS status_known`
    : `0 AS observed_4xx, 0 AS observed_5xx, COUNT(*) FILTER (WHERE status_known_row) AS status_known`;
  const bytesExpr = cols.has("resp_bytes")
    ? `SUM("resp_bytes") AS total_bytes`
    : `0 AS total_bytes`;
  const rttExpr = cols.has("tcp_rtt")
    ? `MEDIAN("tcp_rtt") / 1000.0 AS median_rtt_ms`
    : `NULL AS median_rtt_ms`;
  const uaExpr = cols.has("ua") ? `MIN("ua") AS ua` : `NULL AS ua`;
  const urlExpr = cols.has("url")
    ? `COUNT(DISTINCT "url") AS unique_urls`
    : `0 AS unique_urls`;

  const minReqsFlag = Math.max(
    1,
    Number(options.minReqsFlag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG),
  );
  const min4xxPctFlag = Math.max(
    0,
    Number(options.min4xxPctFlag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG),
  );
  const sortCol = SESSIONS_SORTABLE_COLUMNS.has(options.sortBy ?? "")
    ? (options.sortBy as string)
    : "session_start";
  const sortDir = options.sortDir === "asc" ? "ASC" : "DESC";
  const limit = Math.max(1, Math.min(Number(options.limit ?? 50), 500));
  const offset = Math.max(0, Number(options.offset ?? 0));

  const postFilters: string[] = [];
  const startMs = Date.parse(options.startTime);
  const endMs = Date.parse(options.endTime);
  const gapMs = SESSIONS_INACTIVITY_GAP_SECONDS * 1000;
  const sliceFromMs = options.sliceFromMs != null && options.sliceFromMs > startMs
    ? Math.trunc(options.sliceFromMs) : null;
  if (sliceFromMs != null) postFilters.push(`start_t >= ${sliceFromMs}`);
  if (options.flaggedOnly) postFilters.push("flagged = TRUE");
  if (options.streamingOnly) postFilters.push("streaming_reqs > 0");
  const whereClause =
    postFilters.length > 0 ? `WHERE ${postFilters.join(" AND ")}` : "";

  const msSql = sessionsMsSql(cols);
  const filterSql = sessionsFilterSql(options.filters, options.customColumnTypes, options.customFilters);
  const rawColumns = ["cmcd_sid", "edge_sid", "edge", "asn", "country", "status", "resp_bytes", "tcp_rtt", "ua", "url"]
    .filter((column) => cols.has(column)).map((column) => `"${column}"`);
  const order = `${sortCol} ${sortDir}, "ip" ASC, "ja4" ASC, session_start ASC, session_end ASC`;
  // Median RTT and distinct URLs don't combine across partial groups and are costly, so each is
  // computed for every session only when it ranks the page, and otherwise for the page's sessions.
  const rankStat = sortCol === "median_rtt_ms" ? rttExpr : sortCol === "unique_urls" ? urlExpr : null;
  const pageStatExprs = [
    ...(sortCol === "median_rtt_ms" ? [] : [{ expr: rttExpr, name: "median_rtt_ms", needs: "tcp_rtt" }]),
    ...(sortCol === "unique_urls" ? [] : [{ expr: urlExpr, name: "unique_urls", needs: "url" }]),
  ];
  const pageStats = pageStatExprs.some(({ needs }) => cols.has(needs));
  const baseSelect = `${msSql} AS t, "ip", ${ja4Select}${rawColumns.map((column) => `, ${column}`).join("")}, ${statusKnown} AS status_known_row`;
  const rowsBetween = (fromMs: number, toMs: number) => `
      SELECT ${baseSelect}
      FROM ${tableName}
      WHERE "ip" IS NOT NULL AND "ip" != ''
        AND ${msSql} >= ${fromMs}
        AND ${msSql} < ${toMs}
        AND (${filterSql})`;
  // An explicit semi-join streams the padding rows; a correlated EXISTS buffered them all.
  const sliceSql = sliceFromMs == null ? "" : `
    slice_clients AS MATERIALIZED (
      SELECT DISTINCT "ip"${hasJa4 ? `, "ja4"` : ""}
      FROM (${rowsBetween(sliceFromMs, endMs)})
    ),`;
  const baseSql = sliceFromMs == null ? rowsBetween(startMs, endMs) : `${rowsBetween(sliceFromMs, endMs)}
      UNION ALL
      SELECT p.*
      FROM (${rowsBetween(Math.max(startMs, sliceFromMs - gapMs), sliceFromMs)}) p
      SEMI JOIN slice_clients s ON s."ip" = p."ip"${hasJa4 ? ` AND s."ja4" IS NOT DISTINCT FROM p."ja4"` : ""}`;

  // DuckDB-WASM can't spill, and ordering every raw row by its string client key exhausted its
  // memory. Clients get a dense integer id, and since requests less than a minute apart can't
  // straddle a 30-minute gap, only per-client minutes are ordered to find session boundaries.
  return `
    WITH${sliceSql} base AS NOT MATERIALIZED (${baseSql}
    ),
    clients AS (
      SELECT "ip", "ja4", ROW_NUMBER() OVER () AS k
      FROM base
      GROUP BY "ip", "ja4"
    ),
    keyed AS NOT MATERIALIZED (
      SELECT c.k, b.* EXCLUDE ("ip", "ja4")
      FROM base b
      JOIN clients c ON b."ip" = c."ip" AND b."ja4" IS NOT DISTINCT FROM c."ja4"
    ),
    minutes AS (
      SELECT k, t // 60000 AS minute, MIN(t) AS first_t, MAX(t) AS last_t
      FROM keyed
      GROUP BY k, minute
    ),
    minute_sessions AS (
      SELECT k, minute,
        SUM(CASE WHEN gap IS NULL OR gap > ${gapMs} THEN 1 ELSE 0 END) OVER (
          PARTITION BY k ORDER BY minute ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS sid
      FROM (SELECT k, minute, first_t - LAG(last_t) OVER (PARTITION BY k ORDER BY minute) AS gap FROM minutes)
    ),
    sessions_agg AS (
      SELECT
        b.k,
        m.sid,
        MIN(b.t) AS start_t,
        MAX(b.t) AS end_t,
        COUNT(*) AS req_count,
        ${cmcdExpr},
        ${edgeSidExpr},
        ${edgeExpr},
        ${asnExpr},
        ${countryExpr},
        ${statusExpr},
        ${bytesExpr},
        ${uaExpr}${rankStat ? `,
        ${rankStat}` : ""}
      FROM keyed b
      JOIN minute_sessions m ON b.k = m.k AND b.t // 60000 = m.minute
      GROUP BY b.k, m.sid
    ),
    sessions_flagged AS (
      SELECT c."ip", c."ja4", EPOCH_MS(a.start_t) AS session_start, EPOCH_MS(a.end_t) AS session_end,
        a.* EXCLUDE (observed_4xx, observed_5xx, status_known),
        CASE WHEN status_known = req_count THEN observed_4xx ELSE NULL END AS reqs_4xx,
        CASE WHEN status_known = req_count THEN observed_5xx ELSE NULL END AS reqs_5xx,
        CASE WHEN req_count >= ${minReqsFlag}
          OR ((observed_4xx * 100.0 / NULLIF(req_count, 0)) >= ${min4xxPctFlag}) THEN TRUE
          WHEN status_known < req_count THEN NULL ELSE FALSE END AS flagged
      FROM sessions_agg a
      JOIN clients c ON a.k = c.k
    ),
    page AS (
      SELECT *, COUNT(*) OVER () AS _total_sessions
      FROM sessions_flagged
      ${whereClause}
      ORDER BY ${order}
      LIMIT ${limit} OFFSET ${offset}
    )${pageStats ? `,
    page_stats AS (
      SELECT p.k, p.sid, ${pageStatExprs.map(({ expr }) => expr).join(", ")}
      FROM keyed b
      JOIN page p ON b.k = p.k AND b.t BETWEEN p.start_t AND p.end_t
      GROUP BY p.k, p.sid
    )` : ""}
    SELECT p.* EXCLUDE (k, sid, start_t, end_t)${pageStatExprs
      .map(({ expr, name }) => (pageStats ? `, s.${name}` : `, ${expr}`)).join("")}
    FROM page p
    ${pageStats ? "LEFT JOIN page_stats s ON p.k = s.k AND p.sid = s.sid" : ""}
    ORDER BY ${order}
  `;
}

export function isDuckDbOomError(error: unknown): boolean {
  return error instanceof Error && /Out of Memory Error|could not allocate block/i.test(error.message);
}

function exactMedianFromCounts(counts: Map<number, number>): number | null {
  let total = 0;
  for (const c of counts.values()) total += c;
  if (total === 0) return null;
  const entries = [...counts.entries()].sort((a, b) => a[0] - b[0]);
  const loIdx = Math.floor((total - 1) / 2);
  const hiIdx = Math.ceil((total - 1) / 2);
  let seen = 0;
  let lo: number | null = null;
  let hi: number | null = null;
  for (const [val, c] of entries) {
    seen += c;
    if (lo === null && seen > loIdx) lo = val;
    if (hi === null && seen > hiIdx) { hi = val; break; }
  }
  return ((lo! + hi!) / 2) / 1000.0;
}

/**
 * Pass 2: each page session's smallest UA, distinct URL count (unless that ranked it), and exact
 * median RTT (unless that ranked it), read from only the files its span overlaps, one merged span
 * at a time.
 */
export async function enrichSessionsPage(
  rows: Record<string, unknown>[],
  body: SessionsListRequest,
  cols: ReadonlySet<string>,
  ctx: CloudSessionsContext,
  loadRange: SessionsRangeLoader,
  options?: { skipUa?: boolean },
): Promise<Record<string, unknown>[]> {
  const ua = !options?.skipUa && cols.has("ua");
  const urls = cols.has("url") && body.sort_by !== "unique_urls";
  const rtt = cols.has("tcp_rtt") && body.sort_by !== "median_rtt_ms";
  if (!rows.length || (!ua && !urls && !rtt)) return rows;
  const msOf = (value: unknown) =>
    typeof value === "number" ? value : value instanceof Date ? value.getTime() : Date.parse(String(value));
  const keys: SessionsPageKey[] = rows.map((row) => ({
    ip: String(row.ip ?? ""),
    ja4: row.ja4 == null ? null : String(row.ja4),
    startMs: msOf(row.session_start),
    endMs: msOf(row.session_end),
  }));
  const wanted = SESSIONS_ENRICH_COLUMNS.filter((column) =>
    !(SESSIONS_PAGE_ONLY_COLUMNS as readonly string[]).includes(column) ||
    (column === "ua" ? ua : column === "url" ? urls : rtt));
  const filterCols = extractFilterFieldNames(body.filters, body.custom_filters);
  const columns = filterCols === null ? null : [...new Set([...wanted, ...filterCols])];
  const stats = new Map<number, Record<string, unknown>>();
  for (const span of sessionsEnrichSpans(keys)) {
    const inSpan = keys.flatMap((key, i) => key.startMs >= span.startMs && key.endMs <= span.endMs ? [i] : []);
    try {
      const read = await loadRange(span.startMs, span.endMs + 1, columns);
      try {
        const found = await read.runSql(buildSessionsEnrichSql({
          tableName: ctx.tableName ?? "requests",
          keys: inSpan.map((i) => keys[i]),
          hasJa4: cols.has("ja4"),
          msSql: sessionsMsSql(cols),
          filterSql: sessionsFilterSql(body.filters, ctx.customColumnTypes, body.custom_filters),
          ua,
          urls,
          rtt,
        }));
        for (const row of found) stats.set(inSpan[Number(row.i)], row);
      } finally {
        read.release?.();
      }
    } catch (error) {
      if ((!(error instanceof CloudBudgetError) && !isDuckDbOomError(error)) || !ctx.streamRange) throw error;
      const oom = isDuckDbOomError(error);
      const merged = new Map<number, { ua: string | null; urls: Set<number>; rttCounts: Map<number, number> }>();
      for (const idx of inSpan) merged.set(idx, { ua: null, urls: new Set(), rttCounts: new Map() });
      try {
        await ctx.streamRange(span.startMs, span.endMs + 1, columns, async (read) => {
          try {
            const chunkCols = (await read.presentColumns?.()) ?? cols;
            const chunkUa = ua && chunkCols.has("ua");
            const chunkUrls = urls && chunkCols.has("url");
            const chunkRtt = rtt && chunkCols.has("tcp_rtt");
            if (!chunkUa && !chunkUrls && !chunkRtt) return;
            const spanKeys = inSpan.map((i) => keys[i]);
            const common = {
              tableName: ctx.tableName ?? "requests",
              keys: spanKeys,
              hasJa4: chunkCols.has("ja4"),
              msSql: sessionsMsSql(chunkCols),
              filterSql: sessionsFilterSql(body.filters, ctx.customColumnTypes, body.custom_filters),
            };
            if (chunkUa) {
              const foundUa = await read.runSql(buildSessionsEnrichSql({
                ...common,
                ua: true,
                urls: false,
              }));
              for (const row of foundUa) {
                const entry = merged.get(inSpan[Number(row.i)]);
                if (entry && row.ua != null) {
                  const s = String(row.ua);
                  if (entry.ua == null || s < entry.ua) entry.ua = s;
                }
              }
            }
            if (chunkUrls) {
              const foundUrls = await read.runSql(buildSessionsEnrichUrlHashesSql(common));
              for (const row of foundUrls) {
                const entry = merged.get(inSpan[Number(row.i)]);
                if (entry && row.h != null) entry.urls.add(Number(row.h));
              }
            }
            if (chunkRtt) {
              const foundRtt = await read.runSql(buildSessionsEnrichRttCountsSql(common));
              for (const row of foundRtt) {
                const entry = merged.get(inSpan[Number(row.i)]);
                if (entry && row.rtt != null && row.c != null) {
                  const val = Number(row.rtt);
                  entry.rttCounts.set(val, (entry.rttCounts.get(val) ?? 0) + Number(row.c));
                }
              }
            }
          } finally {
            read.release?.();
          }
        }, oom ? { initialSplit: true } : undefined);
      } catch (streamError) {
        if (oom && streamError instanceof CloudBudgetError) throw error;
        throw streamError;
      }
      for (const [idx, entry] of merged) {
        stats.set(idx, {
          ...ua ? { ua: entry.ua } : {},
          ...urls ? { unique_urls: entry.urls.size } : {},
          ...rtt ? { median_rtt_ms: exactMedianFromCounts(entry.rttCounts) } : {},
        });
      }
    }
  }
  return rows.map((row, i) => ({
    ...row,
    ...ua ? { ua: stats.get(i)?.ua ?? null } : {},
    ...urls
      ? {
          unique_urls: Math.min(
            Number(stats.get(i)?.unique_urls ?? 0),
            row.req_count != null ? Number(row.req_count) : Number.POSITIVE_INFINITY,
          ),
        }
      : {},
    ...rtt
      ? {
          median_rtt_ms: stats.get(i)?.median_rtt_ms ?? null,
        }
      : {},
  }));
}

export async function handleSessionsList(
  body: SessionsListRequest,
  ctx: CloudSessionsContext = {},
): Promise<
  CloudHttpResult<
    SessionsListResponse | { detail: { error: string; message: string } }
  >
> {
  const startMs = Date.parse(body.start_time);
  const endMs = Date.parse(body.end_time);
  if (
    !Number.isFinite(startMs) ||
    !Number.isFinite(endMs) ||
    endMs < startMs
  ) {
    return {
      status: 400,
      body: {
        detail: {
          error: "invalid_window",
          message: "Invalid start_time or end_time.",
        },
      },
    };
  }

  const maxSpanMs = SESSIONS_MAX_WINDOW_DAYS * 86_400_000;
  if (endMs - startMs > maxSpanMs) {
    return {
      status: 400,
      body: {
        detail: {
          error: "invalid_window",
          message:
            "Sessions view is limited to 7 days. Please narrow your date range.",
        },
      },
    };
  }

  const page = Math.max(1, Number(body.page ?? 1));
  const limit = Math.max(1, Math.min(Number(body.limit ?? 50), 500));
  const offset = (page - 1) * limit;
  const minReqsFlag = Number(
    body.min_reqs_flag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG,
  );
  const min4xxPctFlag = Number(
    body.min_4xx_pct_flag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG,
  );
  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  const serviceId = body.service_id ?? ctx.serviceId ?? "default";
  const activeFields = await cloudActiveLogFieldIds(
    body.service_id ?? ctx.serviceId,
    ctx.signal ?? new AbortController().signal,
  );
  let cols: ReadonlySet<string> =
    ctx.availableColumns ??
    new Set([
      "timestamp",
      "ip",
      "ja4",
      "status",
      "url",
      "ua",
      "country",
      "asn",
      "resp_bytes",
      "tcp_rtt",
      "edge",
      "edge_sid",
      "cmcd_sid",
    ]);

  const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
  const asnNamesReady = loadAsnNames();
  const loadRange = ctx.loadRange;
  const sqlFor = (sliceFromMs?: number) => buildSessionsCteSql({
    tableName: ctx.tableName ?? "requests",
    startTime: body.start_time,
    endTime: body.end_time,
    // With a loader, `ua`, `url`, and `tcp_rtt` are read only for the page unless ranking requires them.
    availableColumns: loadRange
      ? new Set([...cols].filter((column) =>
          column !== "ua" &&
          (column !== "url" || body.sort_by === "unique_urls") &&
          (column !== "tcp_rtt" || body.sort_by === "median_rtt_ms")))
      : cols,
    minReqsFlag,
    min4xxPctFlag,
    flaggedOnly: body.flagged_only,
    streamingOnly: body.streaming_only,
    sortBy: body.sort_by,
    sortDir: body.sort_dir,
    limit,
    offset,
    filters: body.filters,
    customFilters: body.custom_filters,
    customColumnTypes: ctx.customColumnTypes,
    sliceFromMs,
  });
  let rawRows: Record<string, unknown>[] = [];
  let totalScope: "full" | "loaded_slice" = "full";
  const held: { read?: SessionsRead } = {};
  try {
    let runSql = ctx.runSql;
    let loadedFromMs = ctx.loadedFromMs ?? startMs;
    // Rows from `fromMs` must be loaded; a wider read replaces the narrower one.
    const ensureFrom = async (fromMs: number) => {
      if (!loadRange || fromMs >= loadedFromMs) return;
      const next = await loadRange(fromMs, endMs, sessionsListColumns(body.filters, body.sort_by, body.custom_filters));
      held.read?.release?.();
      held.read = next;
      runSql = next.runSql;
      loadedFromMs = fromMs;
      // A first read with no files can't say which columns the data has; a wider one can.
      const present = ctx.availableColumns ? null : await next.presentColumns?.();
      if (present?.size) cols = present;
    };
    // The newest sessions only need the end of the range: widen a slice from the end until it holds
    // the requested page, so memory follows recent traffic rather than the range.
    if (ctx.runSql && sessionsNewestFirst(body)) {
      for (let sliceMs = SESSIONS_FIRST_SLICE_MS; ; sliceMs *= 4) {
        const sliceFromMs = endMs - sliceMs;
        await ensureFrom(sessionsSliceLoadFrom(sliceFromMs, startMs));
        rawRows = await runSql!(sqlFor(sliceFromMs > startMs ? sliceFromMs : undefined));
        if (sliceFromMs <= startMs) {
          totalScope = "full";
          break;
        }
        if (rawRows.length >= limit) {
          totalScope = "loaded_slice";
          break;
        }
      }
    } else if (ctx.runSql) {
      await ensureFrom(startMs);
      rawRows = await runSql!(sqlFor());
    }
    held.read?.release?.();
    held.read = undefined;
    if (loadRange) rawRows = await enrichSessionsPage(rawRows, body, cols, ctx, loadRange);
  } finally {
    held.read?.release?.();
  }

  const sessions: SessionSummaryRow[] = rawRows.map((r) => {
    const rawIp = String(r.ip ?? "");
    const rawJa4 = r.ja4 != null ? String(r.ja4) : "";
    const sessionStart = typeof r.session_start === "number"
      ? new Date(r.session_start).toISOString()
      : String(r.session_start ?? body.start_time);
    const sessionEnd = typeof r.session_end === "number"
      ? new Date(r.session_end).toISOString()
      : String(r.session_end ?? body.end_time);
    const reqCount = Number(r.req_count ?? 0);
    const reqs4xx = r.reqs_4xx == null ? null : Number(r.reqs_4xx);
    const reqs5xx = r.reqs_5xx == null ? null : Number(r.reqs_5xx);
    const flagged = r.flagged == null ? null : Boolean(r.flagged);

    // Seal token BEFORE masking IP so analyst_masked can still drill into `/api/sessions/detail`
    const token = sealSessionToken({
      ip: rawIp,
      ja4: rawJa4 || null,
      s: sessionStart,
      e: sessionEnd,
      svc: serviceId,
    });

    return {
      ip: maskIps ? maskIp(rawIp) : rawIp,
      ja4: rawJa4,
      session_start: sessionStart,
      session_end: sessionEnd,
      req_count: reqCount,
      streaming_reqs: Number(r.streaming_reqs ?? 0),
      is_streaming: Number(r.streaming_reqs ?? 0) > 0,
      edge_sid: maskIps
        ? "[redacted]"
        : r.edge_sid != null
          ? String(r.edge_sid)
          : "",
      edge_count: Number(r.edge_count ?? 0),
      shield_count: Number(r.shield_count ?? 0),
      asn: r.asn != null ? Number(r.asn) : null,
      country: r.country != null ? String(r.country) : "",
      reqs_4xx: reqs4xx,
      reqs_5xx: reqs5xx,
      total_bytes: Number(r.total_bytes ?? 0),
      median_rtt_ms:
        r.median_rtt_ms != null ? Number(r.median_rtt_ms) : null,
      ua: r.ua != null ? String(r.ua) : "",
      unique_urls: Number(r.unique_urls ?? 0),
      flagged,
      session_token: token,
    };
  });

  await asnNamesReady;
  const asnNames: Record<string, string> = {};
  for (const s of sessions) {
    if (s.asn != null && getCachedAsnName(s.asn)) {
      asnNames[String(s.asn)] = formatAsnDisplayLabel(s.asn);
    }
  }

  const elapsedMs = Math.max(
    0,
    Math.round(
      ((typeof performance !== "undefined" ? performance.now() : Date.now()) -
        t0) *
        100,
    ) / 100,
  );

  return {
    status: 200,
    body: {
      sessions,
      total: rawRows.length > 0 && rawRows[0]._total_sessions != null ? Number(rawRows[0]._total_sessions) : sessions.length,
      page,
      limit,
      has_rtt: activeFields.has("tcp_rtt") || activeFields.has("client_rtt_us"),
      has_ja4: activeFields.has("ja4"),
      has_edge: activeFields.has("edge"),
      has_edge_sid: activeFields.has("edge_sid"),
      has_cmcd: Array.from(activeFields).some((f) => f === "cmcd_sid" || f.startsWith("cmcd_")),
      min_reqs_flag: minReqsFlag,
      min_4xx_pct_flag: min4xxPctFlag,
      asn_names: asnNames,
      _is_cached: false,
      _section_timings: [{ name: "sessions", duration_ms: elapsedMs }],
      total_scope: totalScope,
    },
  };
}

export async function handleSessionsListChunked(
  body: SessionsListRequest,
  ctx: CloudSessionsContext,
  streamChunks: (
    onChunk: (read: DuckDBReadContext, chunk?: { fromMs: number; toMs: number }) => Promise<void>,
    extra?: { newestFirst?: boolean; shouldStop?: () => boolean },
  ) => Promise<void>,
): Promise<
  CloudHttpResult<
    SessionsListResponse | { detail: { error: string; message: string } }
  >
> {
  const startMs = Date.parse(body.start_time);
  const endMs = Date.parse(body.end_time);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs < startMs) {
    return {
      status: 400,
      body: { detail: { error: "invalid_window", message: "Invalid start_time or end_time." } },
    };
  }
  const maxSpanMs = SESSIONS_MAX_WINDOW_DAYS * 86_400_000;
  if (endMs - startMs > maxSpanMs) {
    return {
      status: 400,
      body: { detail: { error: "invalid_window", message: "Sessions view is limited to 7 days. Please narrow your date range." } },
    };
  }

  const page = Math.max(1, Number(body.page ?? 1));
  const limit = Math.max(1, Math.min(Number(body.limit ?? 50), 500));
  const offset = (page - 1) * limit;
  const minReqsFlag = Number(body.min_reqs_flag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG);
  const min4xxPctFlag = Number(body.min_4xx_pct_flag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG);
  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  const serviceId = body.service_id ?? ctx.serviceId ?? "default";
  const activeFields = await cloudActiveLogFieldIds(
    body.service_id ?? ctx.serviceId,
    ctx.signal ?? new AbortController().signal,
  );
  const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
  const asnNamesReady = loadAsnNames();
  const gapMs = SESSIONS_INACTIVITY_GAP_SECONDS * 1000;

  type PartialSess = {
    ip: string;
    ja4: string | null;
    startT: number;
    endT: number;
    reqCount: number;
    streamingReqs: number;
    edgeSid: string | null;
    edgeCount: number;
    shieldCount: number;
    asn: number | null;
    country: string | null;
    reqs4xx: number;
    reqs5xx: number;
    statusKnown: number;
    totalBytes: number;
    rttDigest: TDigest;
    ua: string | null;
    urls: Set<string>;
  };

  const byKey = new Map<string, PartialSess[]>();
  const wantUrls = body.sort_by === "unique_urls" || !ctx.loadRange;
  const wantRtt = body.sort_by === "median_rtt_ms" || !ctx.loadRange;
  const observedCols = new Set<string>(ctx.availableColumns ?? []);
  const newestFirst = sessionsNewestFirst(body);
  const targetCount = offset + limit;
  let lowestFromMs = Number.POSITIVE_INFINITY;
  let sawChunkBounds = false;
  let stopRequested = false;
  let stoppedEarly = false;

  const coalescePartialSessions = (list: PartialSess[]): PartialSess[] => {
    list.sort((a, b) => a.startT - b.startT || a.endT - b.endT);
    const coalesced: PartialSess[] = [];
    for (const s of list) {
      const prev = coalesced.at(-1);
      if (prev && s.startT - prev.endT <= gapMs) {
        prev.startT = Math.min(prev.startT, s.startT);
        prev.endT = Math.max(prev.endT, s.endT);
        prev.reqCount += s.reqCount;
        prev.streamingReqs += s.streamingReqs;
        if (s.edgeSid != null && (prev.edgeSid == null || s.edgeSid > prev.edgeSid)) prev.edgeSid = s.edgeSid;
        prev.edgeCount += s.edgeCount;
        prev.shieldCount += s.shieldCount;
        if (s.asn != null && (prev.asn == null || s.asn < prev.asn)) prev.asn = s.asn;
        if (s.country != null && (prev.country == null || s.country < prev.country)) prev.country = s.country;
        prev.reqs4xx += s.reqs4xx;
        prev.reqs5xx += s.reqs5xx;
        prev.statusKnown += s.statusKnown;
        prev.totalBytes += s.totalBytes;
        prev.rttDigest.merge(s.rttDigest);
        if (s.ua != null && (prev.ua == null || s.ua < prev.ua)) prev.ua = s.ua;
        for (const u of s.urls) prev.urls.add(u);
      } else {
        coalesced.push(s);
      }
    }
    return coalesced;
  };
  const isFlagged = (s: PartialSess): boolean | null =>
    s.reqCount >= minReqsFlag || (s.reqCount > 0 && (s.reqs4xx * 100.0) / s.reqCount >= min4xxPctFlag)
      ? true : s.statusKnown < s.reqCount ? null : false;
  const matchesPostFilters = (s: PartialSess): boolean => {
    if (body.flagged_only && !isFlagged(s)) return false;
    if (body.streaming_only && s.streamingReqs <= 0) return false;
    return true;
  };
  const updateStopFlag = (touchedKeys: ReadonlySet<string>) => {
    if (!newestFirst || !sawChunkBounds) return;
    for (const key of touchedKeys) {
      const list = byKey.get(key);
      if (list && list.length > 1) byKey.set(key, coalescePartialSessions(list));
    }
    if (lowestFromMs <= startMs) {
      stopRequested = false;
      return;
    }
    const safeCutoffMs = lowestFromMs + gapMs;
    let complete = 0;
    for (const list of byKey.values()) {
      for (const s of list) {
        if (s.startT > safeCutoffMs && matchesPostFilters(s)) {
          complete += 1;
          if (complete >= targetCount) {
            stopRequested = true;
            return;
          }
        }
      }
    }
  };

  await streamChunks(async (read, chunk) => {
    if (newestFirst && chunk && Number.isFinite(chunk.fromMs)) {
      sawChunkBounds = true;
      lowestFromMs = Math.min(lowestFromMs, chunk.fromMs);
    }
    const touchedKeys = new Set<string>();
    const chunkCols = ctx.availableColumns ?? await read.getPresentColumns(undefined);
    for (const c of chunkCols) observedCols.add(c);
    if (!chunkCols.has("ip")) {
      updateStopFlag(touchedKeys);
      return;
    }
    const msSql = sessionsMsSql(chunkCols);
    const hasJa4 = chunkCols.has("ja4");
    const hasCmcd = chunkCols.has("cmcd_sid");
    const hasEdgeSid = chunkCols.has("edge_sid");
    const hasEdge = chunkCols.has("edge");
    const hasAsn = chunkCols.has("asn");
    const hasCountry = chunkCols.has("country");
    const hasStatus = chunkCols.has("status");
    const statusKnown = hasStatus ? `(${statusCoverageSql(chunkCols)} AND "status" > 0)` : "FALSE";
    const hasBytes = chunkCols.has("resp_bytes");
    const hasRtt = chunkCols.has("tcp_rtt") && wantRtt;
    const hasUa = chunkCols.has("ua") && !ctx.loadRange;
    const hasUrl = chunkCols.has("url") && wantUrls;
    const filterSql = sessionsFilterSql(body.filters, read.getCustomColumnTypes?.() ?? ctx.customColumnTypes, body.custom_filters);
    const tableName = requireSafeIdent(ctx.tableName ?? "requests", "tableName");
    const ctesSql = `
      WITH base AS NOT MATERIALIZED (
        SELECT ${msSql} AS t, "ip", ${hasJa4 ? '"ja4"' : 'CAST(NULL AS VARCHAR) AS "ja4"'}
          ${hasCmcd ? ', "cmcd_sid"' : ""}
          ${hasEdgeSid ? ', "edge_sid"' : ""}
          ${hasEdge ? ', "edge"' : ""}
          ${hasAsn ? ', "asn"' : ""}
          ${hasCountry ? ', "country"' : ""}
          ${hasStatus ? ', "status"' : ""}
          , ${statusKnown} AS status_known_row
          ${hasBytes ? ', "resp_bytes"' : ""}
          ${hasRtt ? ', "tcp_rtt"' : ""}
          ${hasUa ? ', "ua"' : ""}
          ${hasUrl ? ', "url"' : ""}
        FROM ${tableName}
        WHERE "ip" IS NOT NULL AND "ip" != ''
          AND ${msSql} >= ${Math.trunc(startMs)}
          AND ${msSql} <= ${Math.trunc(endMs)}
          AND (${filterSql})
      ),
      clients AS (SELECT "ip", "ja4", ROW_NUMBER() OVER () AS k FROM base GROUP BY "ip", "ja4"),
      keyed AS NOT MATERIALIZED (
        SELECT c.k, b.* EXCLUDE ("ip", "ja4") FROM base b
        JOIN clients c ON b."ip" = c."ip" AND b."ja4" IS NOT DISTINCT FROM c."ja4"
      ),
      minutes AS (
        SELECT k, t // 60000 AS minute, MIN(t) AS first_t, MAX(t) AS last_t FROM keyed GROUP BY k, minute
      ),
      minute_sessions AS (
        SELECT k, minute,
          SUM(CASE WHEN gap IS NULL OR gap > ${gapMs} THEN 1 ELSE 0 END) OVER (
            PARTITION BY k ORDER BY minute ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS sid
        FROM (SELECT k, minute, first_t - LAG(last_t) OVER (PARTITION BY k ORDER BY minute) AS gap FROM minutes)
      )`;
    const combinedRows = await read.executeSql<Record<string, unknown>>(`
      ${ctesSql}
      SELECT ${hasUrl ? "0 AS _row_kind, " : ""}c."ip", c."ja4", m.sid,
        MIN(b.t)::BIGINT AS start_t, MAX(b.t)::BIGINT AS end_t, COUNT(*)::BIGINT AS req_count,
        ${hasCmcd ? `COUNT(*) FILTER (WHERE "cmcd_sid" IS NOT NULL AND "cmcd_sid" != '')::BIGINT` : "0::BIGINT"} AS streaming_reqs,
        ${hasEdgeSid ? 'MAX("edge_sid")' : "NULL::VARCHAR"} AS edge_sid,
        ${hasEdge ? 'COUNT(*) FILTER (WHERE "edge" = TRUE)::BIGINT' : "0::BIGINT"} AS edge_count,
        ${hasEdge ? 'COUNT(*) FILTER (WHERE "edge" = FALSE)::BIGINT' : "0::BIGINT"} AS shield_count,
        ${hasAsn ? 'MIN("asn")::BIGINT' : "NULL::BIGINT"} AS asn,
        ${hasCountry ? 'MIN("country")' : "NULL::VARCHAR"} AS country,
        ${hasStatus ? 'COUNT(*) FILTER (WHERE status_known_row AND "status" >= 400 AND "status" < 500)::BIGINT' : "0::BIGINT"} AS reqs_4xx,
        ${hasStatus ? 'COUNT(*) FILTER (WHERE status_known_row AND "status" >= 500)::BIGINT' : "0::BIGINT"} AS reqs_5xx,
        COUNT(*) FILTER (WHERE status_known_row)::BIGINT AS status_known,
        ${hasBytes ? 'COALESCE(SUM("resp_bytes"), 0)::BIGINT' : "0::BIGINT"} AS total_bytes,
        ${hasRtt ? 'COUNT("tcp_rtt")::BIGINT AS rtt_n, MIN("tcp_rtt")::DOUBLE AS rtt_min, QUANTILE_CONT("tcp_rtt", [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS rtt_qs, MAX("tcp_rtt")::DOUBLE AS rtt_max' : "0::BIGINT AS rtt_n"},
        ${hasUa ? 'MIN("ua")' : "NULL::VARCHAR"} AS ua${hasUrl ? ", NULL::BIGINT AS _url_h" : ""}
      FROM keyed b
      JOIN minute_sessions m ON b.k = m.k AND b.t // 60000 = m.minute
      JOIN clients c ON b.k = c.k
      GROUP BY c."ip", c."ja4", m.sid
      ${hasUrl ? `
      UNION ALL
      SELECT 1 AS _row_kind, c."ip", c."ja4", m.sid,
        NULL::BIGINT AS start_t, NULL::BIGINT AS end_t, NULL::BIGINT AS req_count,
        NULL::BIGINT AS streaming_reqs,
        NULL::VARCHAR AS edge_sid,
        NULL::BIGINT AS edge_count,
        NULL::BIGINT AS shield_count,
        NULL::BIGINT AS asn,
        NULL::VARCHAR AS country,
        NULL::BIGINT AS reqs_4xx,
        NULL::BIGINT AS reqs_5xx,
        NULL::BIGINT AS status_known,
        NULL::BIGINT AS total_bytes,
        ${hasRtt ? "NULL::BIGINT AS rtt_n, NULL::DOUBLE AS rtt_min, NULL::DOUBLE[] AS rtt_qs, NULL::DOUBLE AS rtt_max" : "NULL::BIGINT AS rtt_n"},
        NULL::VARCHAR AS ua,
        CAST(HASH(b."url") >> 12 AS BIGINT) AS _url_h
      FROM keyed b
      JOIN minute_sessions m ON b.k = m.k AND b.t // 60000 = m.minute
      JOIN clients c ON b.k = c.k
      WHERE b."url" IS NOT NULL
      GROUP BY c."ip", c."ja4", m.sid, _url_h` : ""}
    `, [], ctx.signal);

    const urlHashesBySess = new Map<string, Set<string>>();
    const rows: Record<string, unknown>[] = [];
    for (const r of combinedRows) {
      if (hasUrl && Number(r._row_kind) === 1) {
        if (r._url_h == null) continue;
        const sk = `${String(r.ip ?? "")}\0${r.ja4 == null ? "" : String(r.ja4)}\0${String(r.sid ?? "")}`;
        let set = urlHashesBySess.get(sk);
        if (!set) { set = new Set(); urlHashesBySess.set(sk, set); }
        set.add(String(r._url_h));
      } else {
        rows.push(r);
      }
    }

    for (const r of rows) {
      const ip = String(r.ip ?? "");
      const ja4 = r.ja4 == null ? null : String(r.ja4);
      const key = `${ip}\0${ja4 ?? ""}`;
      const list = byKey.get(key) ?? [];
      const digest = new TDigest();
      const rttN = Number(r.rtt_n ?? 0);
      if (rttN > 0) {
        const qs = r.rtt_qs as unknown[] | undefined;
        digest.addQuantileSummary({
          count: rttN,
          min: r.rtt_min != null ? Number(r.rtt_min) : null,
          p10: qs?.[0] != null ? Number(qs[0]) : null,
          p25: qs?.[1] != null ? Number(qs[1]) : null,
          p50: qs?.[2] != null ? Number(qs[2]) : null,
          p75: qs?.[3] != null ? Number(qs[3]) : null,
          p90: qs?.[4] != null ? Number(qs[4]) : null,
          p95: qs?.[5] != null ? Number(qs[5]) : null,
          p99: qs?.[6] != null ? Number(qs[6]) : null,
          max: r.rtt_max != null ? Number(r.rtt_max) : null,
        });
      }
      const urls = urlHashesBySess.get(`${key}\0${String(r.sid ?? "")}`) ?? new Set<string>();
      list.push({
        ip,
        ja4,
        startT: Number(r.start_t),
        endT: Number(r.end_t),
        reqCount: Number(r.req_count ?? 0),
        streamingReqs: Number(r.streaming_reqs ?? 0),
        edgeSid: r.edge_sid == null ? null : String(r.edge_sid),
        edgeCount: Number(r.edge_count ?? 0),
        shieldCount: Number(r.shield_count ?? 0),
        asn: r.asn == null ? null : Number(r.asn),
        country: r.country == null ? null : String(r.country),
        reqs4xx: Number(r.reqs_4xx ?? 0),
        reqs5xx: Number(r.reqs_5xx ?? 0),
        statusKnown: Number(r.status_known ?? 0),
        totalBytes: Number(r.total_bytes ?? 0),
        rttDigest: digest,
        ua: r.ua == null ? null : String(r.ua),
        urls,
      });
      byKey.set(key, list);
      touchedKeys.add(key);
    }
    updateStopFlag(touchedKeys);
  }, newestFirst ? {
    newestFirst: true,
    shouldStop: () => {
      if (!stopRequested) return false;
      stoppedEarly = true;
      return true;
    },
  } : undefined);

  const totalScope: "full" | "loaded_slice" =
    stoppedEarly && sawChunkBounds && lowestFromMs > startMs ? "loaded_slice" : "full";
  const safeCutoffMs = totalScope === "loaded_slice" ? lowestFromMs + gapMs : Number.NEGATIVE_INFINITY;

  // Merge adjacent sessions for the same (ip, ja4) across chunk boundaries within SESSIONS_GAP_MS.
  const mergedSessions: Array<{
    ip: string; ja4: string | null; session_start: string; session_end: string;
    req_count: number; streaming_reqs: number; edge_sid: string | null; edge_count: number; shield_count: number;
    asn: number | null; country: string | null; reqs_4xx: number | null; reqs_5xx: number | null; total_bytes: number;
    median_rtt_ms: number | null; ua: string | null; unique_urls: number; flagged: boolean | null;
  }> = [];

  for (const list of byKey.values()) {
    const coalesced = coalescePartialSessions(list);
    for (const s of coalesced) {
      if (s.startT <= safeCutoffMs) continue;
      const flagged = isFlagged(s);
      if (body.flagged_only && !flagged) continue;
      if (body.streaming_only && s.streamingReqs <= 0) continue;
      const medRttUs = s.rttDigest.quantile(0.5);
      mergedSessions.push({
        ip: s.ip,
        ja4: s.ja4,
        session_start: new Date(s.startT).toISOString(),
        session_end: new Date(s.endT).toISOString(),
        req_count: s.reqCount,
        streaming_reqs: s.streamingReqs,
        edge_sid: s.edgeSid,
        edge_count: s.edgeCount,
        shield_count: s.shieldCount,
        asn: s.asn,
        country: s.country,
        reqs_4xx: s.statusKnown === s.reqCount ? s.reqs4xx : null,
        reqs_5xx: s.statusKnown === s.reqCount ? s.reqs5xx : null,
        total_bytes: s.totalBytes,
        median_rtt_ms: medRttUs == null ? null : medRttUs / 1000.0,
        ua: s.ua,
        unique_urls: s.urls.size,
        flagged,
      });
    }
  }

  const sortCol = SESSIONS_SORTABLE_COLUMNS.has(body.sort_by ?? "") ? body.sort_by! : "session_start";
  const sortDir = body.sort_dir === "asc" ? 1 : -1;
  mergedSessions.sort((a, b) => {
    const av = a[sortCol as keyof typeof a];
    const bv = b[sortCol as keyof typeof b];
    if (av == null && bv != null) return 1;
    if (av != null && bv == null) return -1;
    if (av != null && bv != null && av !== bv) {
      return (av < bv ? -1 : 1) * sortDir;
    }
    return a.ip.localeCompare(b.ip)
      || String(a.ja4 ?? "").localeCompare(String(b.ja4 ?? ""))
      || a.session_start.localeCompare(b.session_start)
      || a.session_end.localeCompare(b.session_end);
  });

  const total = mergedSessions.length;
  let pageRows: Record<string, unknown>[] = mergedSessions.slice(offset, offset + limit);
  if (ctx.loadRange && pageRows.length > 0) {
    pageRows = await enrichSessionsPage(pageRows, body, observedCols, ctx, ctx.loadRange);
  }

  const sessions: SessionSummaryRow[] = pageRows.map((r) => {
    const rawIp = String(r.ip ?? "");
    const rawJa4 = r.ja4 != null ? String(r.ja4) : "";
    const sessionStart = String(r.session_start ?? body.start_time);
    const sessionEnd = String(r.session_end ?? body.end_time);
    const reqCount = Number(r.req_count ?? 0);
    const reqs4xx = r.reqs_4xx == null ? null : Number(r.reqs_4xx);
    const reqs5xx = r.reqs_5xx == null ? null : Number(r.reqs_5xx);
    const flagged = r.flagged == null ? null : Boolean(r.flagged);
    const token = sealSessionToken({ ip: rawIp, ja4: rawJa4 || null, s: sessionStart, e: sessionEnd, svc: serviceId });
    return {
      ip: maskIps ? maskIp(rawIp) : rawIp,
      ja4: rawJa4,
      session_start: sessionStart,
      session_end: sessionEnd,
      req_count: reqCount,
      streaming_reqs: Number(r.streaming_reqs ?? 0),
      is_streaming: Number(r.streaming_reqs ?? 0) > 0,
      edge_sid: maskIps ? "[redacted]" : r.edge_sid != null ? String(r.edge_sid) : "",
      edge_count: Number(r.edge_count ?? 0),
      shield_count: Number(r.shield_count ?? 0),
      asn: r.asn != null ? Number(r.asn) : null,
      country: r.country != null ? String(r.country) : "",
      reqs_4xx: reqs4xx,
      reqs_5xx: reqs5xx,
      total_bytes: Number(r.total_bytes ?? 0),
      median_rtt_ms: r.median_rtt_ms != null ? Number(r.median_rtt_ms) : null,
      ua: r.ua != null ? String(r.ua) : "",
      unique_urls: Number(r.unique_urls ?? 0),
      flagged,
      session_token: token,
    };
  });

  await asnNamesReady;
  const asnNames: Record<string, string> = {};
  for (const s of sessions) {
    if (s.asn != null && getCachedAsnName(s.asn)) asnNames[String(s.asn)] = formatAsnDisplayLabel(s.asn);
  }
  const elapsedMs = Math.max(0, Math.round(((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0) * 100) / 100);
  return {
    status: 200,
    body: {
      sessions,
      total,
      total_scope: totalScope,
      page,
      limit,
      has_rtt: activeFields.has("tcp_rtt") || activeFields.has("client_rtt_us"),
      has_ja4: activeFields.has("ja4"),
      has_edge: activeFields.has("edge"),
      has_edge_sid: activeFields.has("edge_sid"),
      has_cmcd: Array.from(activeFields).some((f) => f === "cmcd_sid" || f.startsWith("cmcd_")),
      min_reqs_flag: minReqsFlag,
      min_4xx_pct_flag: min4xxPctFlag,
      asn_names: asnNames,
      _is_cached: false,
      _section_timings: [{ name: "sessions", duration_ms: elapsedMs }],
    },
  };
}

export async function handleSessionsDetail(
  body: SessionDetailRequest,
  ctx: CloudSessionsContext = {},
): Promise<
  CloudHttpResult<
    SessionDetailResponse | { detail: { error: string; field?: string; message?: string } }
  >
> {
  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  let targetIp = body.ip ?? "";
  let targetJa4 = body.ja4 ?? null;
  let startTime = body.start_time ?? "";
  let endTime = body.end_time ?? "";

  if (body.session_token) {
    if (maskIps && body.ip && body.ip !== "0.0.0.0" && body.ip !== "[redacted]") {
      return {
        status: 403,
        body: {
          detail: {
            error: "pii_filter_forbidden",
            field: "ip",
          },
        },
      };
    }
    const opened = openSessionToken(body.session_token, ctx.serviceId);
    if (!opened) {
      return {
        status: 400,
        body: {
          detail: {
            error: "session_token_invalid",
            message: "Invalid or corrupted session_token.",
          },
        },
      };
    }
    targetIp = opened.ip;
    targetJa4 = opened.ja4;
    startTime = opened.s;
    endTime = opened.e;
  } else if (maskIps) {
    if (targetIp && targetIp !== "0.0.0.0" && targetIp !== "[redacted]") {
      return {
        status: 403,
        body: {
          detail: {
            error: "pii_policy_violation",
            field: "ip",
          },
        },
      };
    }
    if (!targetJa4) {
      return {
        status: 403,
        body: {
          detail: {
            error: "pii_policy_violation",
            field: "ip",
          },
        },
      };
    }
  }

  const startMs = Date.parse(startTime);
  const endMs = Date.parse(endTime);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs > endMs) {
    return {
      status: 400,
      body: {
        detail: {
          error: "invalid_time_range",
          message: "Invalid session detail time range.",
        },
      },
    };
  }

  const tableName = requireSafeIdent(ctx.tableName ?? "requests", "tableName");
  const useJa4Only = maskIps && !body.session_token && (!targetIp || targetIp === "0.0.0.0" || targetIp === "[redacted]") && Boolean(targetJa4);
  const ja4Clause =
    targetJa4 != null && targetJa4 !== ""
      ? `${useJa4Only ? "" : " AND "}"ja4" = ${duckSqlString(targetJa4)}`
      : "";
  const ipWherePrefix = useJa4Only ? "" : `"ip" = ${duckSqlString(targetIp)} AND `;
  const timestampSql = ctx.availableColumns?.has("ts_ms")
    ? 'EPOCH_MS(CAST("ts_ms" AS BIGINT))'
    : 'EPOCH_MS(EPOCH_MS("timestamp"))';
  const hasFullColumnList = Boolean(
    ctx.availableColumns && (ctx.availableColumns.has("ip") || ctx.availableColumns.has("url")),
  );
  const selectCols = hasFullColumnList
    ? SESSIONS_DETAIL_COLUMNS.filter((col) => ctx.availableColumns!.has(col))
    : null;
  const projectionSql = selectCols
    ? (selectCols.length > 0 ? selectCols.map((col) => `"${col}"`).join(", ") : '"timestamp"')
    : "*";
  const sql = `
    SELECT ${projectionSql}
    FROM ${tableName}
    WHERE ${ipWherePrefix}${timestampSql} >= EPOCH_MS(CAST(${Math.trunc(startMs)} AS BIGINT))
      AND ${timestampSql} <= EPOCH_MS(CAST(${Math.trunc(endMs)} AS BIGINT))${useJa4Only ? ` AND ${ja4Clause}` : ja4Clause}
    ORDER BY ${timestampSql} ASC
    LIMIT 500
  `;

  const rawRows = ctx.runSql ? await ctx.runSql(sql) : [];
  const normalizedRows = rawRows.map((r) => {
    const copy: Record<string, unknown> = { ...r };
    if (typeof copy.timestamp === "number") {
      copy.timestamp = new Date(copy.timestamp).toISOString();
    }
    return copy;
  });
  const data: SessionDetailRow[] = redactQueryRowsForPii(normalizedRows, maskIps).map(
    (row) =>
      Object.fromEntries(
        Object.entries(row).map(([key, value]) => {
          if (value == null || typeof value === "string" || typeof value === "boolean") {
            return [key, value ?? null];
          }
          if (typeof value === "number") {
            return [key, Number.isFinite(value) ? value : null];
          }
          if (typeof value === "bigint") {
            return [key, Number(value)];
          }
          if (value instanceof Date) {
            return [key, value.toISOString()];
          }
          return [key, String(value)];
        }),
      ),
  );
  const columns = data.length > 0 ? Object.keys(data[0]) : [];

  return {
    status: 200,
    body: {
      _is_cached: false,
      data,
      columns,
    },
  };
}

function scoringDuckDbColumnType(raw: string, name: string): string {
  const upper = raw.toUpperCase();
  if (upper === "BOOLEAN") return "BOOLEAN";
  if (upper === "INTEGER" && !name.endsWith("_us")) return "DOUBLE";
  if (["TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"].includes(upper)) {
    return "BIGINT";
  }
  if (upper === "FLOAT" || upper === "DOUBLE") return "DOUBLE";
  return "VARCHAR";
}

export const SCORING_OPTIONAL_COLUMNS: Record<string, string> = Object.fromEntries(
  GENERATED_SCORING_ATTACH_FIELDS.filter((f) => f.name !== "edge_matrix_version").map((f) => [
    f.name,
    scoringDuckDbColumnType(f.duckdb_type, f.name),
  ]),
);

/**
 * Synthesize NULL columns for any optional `edge_score*` fields not yet present
 * in the service's Parquet schema (`scoring_source(table, cols)`).
 */
export function buildScoringSourceSql(
  tableName = "requests",
  availableColumns?: ReadonlySet<string>,
): string {
  const tbl = requireSafeIdent(tableName, "tableName");
  if (!availableColumns) return tbl;
  const hasCompliance = availableColumns.has("edge_cookie_compliance");
  const missingSelects: string[] = [];
  for (const [col, sqlType] of Object.entries(SCORING_OPTIONAL_COLUMNS)) {
    if (!availableColumns.has(col)) {
      missingSelects.push(`CAST(NULL AS ${sqlType}) AS "${col}"`);
    }
  }
  const complianceExpr = hasCompliance
    ? `CASE lower(trim(CAST("edge_cookie_compliance" AS VARCHAR)))
      WHEN '' THEN CAST(NULL AS VARCHAR)
      WHEN 'missin' THEN 'missing'
      WHEN 'unknow' THEN 'unknown'
      WHEN 'tamper' THEN 'tampered'
      WHEN 'expire' THEN 'expired'
      ELSE lower(trim(CAST("edge_cookie_compliance" AS VARCHAR)))
    END AS "edge_cookie_compliance"`
    : null;
  if (!complianceExpr && missingSelects.length === 0) return tbl;
  const baseSelect = complianceExpr ? `* REPLACE (${complianceExpr})` : "*";
  const suffix = missingSelects.length > 0 ? `, ${missingSelects.join(", ")}` : "";
  return `(SELECT ${baseSelect}${suffix} FROM ${tbl})`;
}

export const TOP_FLAGGED_SQL = `
  SELECT
    edge_sid,
    MAX(edge_score) AS max_score,
    AVG(edge_score) AS avg_score,
    MAX(edge_score_l1) AS max_l1,
    MAX(edge_score_l2) AS max_l2,
    COUNT(*) AS requests,
    MIN(timestamp) AS first_seen,
    MAX(timestamp) AS last_seen,
    MODE(edge_score_reason) AS top_reason,
    MODE(edge_cookie_compliance) AS cookie_compliance
  FROM {source}
  WHERE edge_sid IS NOT NULL AND edge_sid != '' AND edge_score IS NOT NULL
  GROUP BY edge_sid
  ORDER BY max_score DESC, requests DESC
  LIMIT 50
`;

export const SCORE_DISTRIBUTION_SQL = `
  SELECT
    CAST(FLOOR(LEAST(GREATEST(edge_score, 0.0), 0.999) * 10) * 10 AS INTEGER) AS bucket_min,
    COUNT(*) AS requests,
    COUNT(DISTINCT edge_sid) AS sessions
  FROM {source}
  WHERE edge_score IS NOT NULL
  GROUP BY 1
  ORDER BY 1 ASC
`;

export const COMPLIANCE_BREAKDOWN_SQL = `
  SELECT
    COALESCE(NULLIF(edge_cookie_compliance, ''), 'unknown') AS compliance,
    COUNT(*) AS requests,
    COUNT(DISTINCT edge_sid) AS sessions,
    AVG(edge_score) AS avg_score
  FROM {source}
  WHERE edge_score IS NOT NULL
  GROUP BY 1
  ORDER BY requests DESC
`;
