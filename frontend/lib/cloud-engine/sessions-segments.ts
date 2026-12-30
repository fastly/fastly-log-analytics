/**
 * Lossless per-hour `session_segments` reader and cross-hour coalescer for unfiltered
 * Cloud `/api/sessions` across the 6 scalar sorts.
 *
 * Uses `session_segments` Parquet strictly for fully enclosed, closed UTC hours whose
 * filename digest16 and Parquet footer `flp_session_segments_source_digest` match the
 * exact active `dataset=request` files overlapping that hour. Boundary mid-hour slices,
 * the live open hour, and any missing/stale/skipped hour read raw `request_compact`.
 */

import { cloudActiveLogFieldIds } from "./active-log-fields";
import { formatAsnDisplayLabel, getCachedAsnName, loadAsnNames } from "./asn-names";
import { CloudBudgetError } from "./dashboard/budget";
import { fetchManifest, type ManifestFile } from "./dashboard/manifest";
import { readParquetRows } from "./dashboard/parquet";
import { readWholeParquetFooter } from "./dashboard/parquet-projection";
import { maskIp } from "./pii-mask";
import {
  enrichSessionsPage,
  isDuckDbOomError,
  sealSessionToken,
  SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG,
  SESSIONS_DEFAULT_MIN_REQS_FLAG,
  SESSIONS_MAX_WINDOW_DAYS,
  type CloudHttpResult,
  type CloudSessionsContext,
  type SessionsListRequest,
  type SessionsListResponse,
  type SessionSummaryRow,
} from "./sessions";
import { SESSIONS_FIRST_SLICE_MS, SESSIONS_GAP_MS } from "./sessions-window";
import { statusCoverageSql } from "./source-coverage";

const HOUR_S = 3_600;
const HOUR_MS = HOUR_S * 1_000;
const MINUTE_MS = 60_000;
const MAX_LIST_PAGES = 64;
const SESSION_SEGMENT_PAGE_HOURS = 20;
const SESSION_SEGMENT_LIST_CONCURRENCY = 4;
const SESSION_SEGMENT_FETCH_CONCURRENCY = 4;

export const SESSION_SEGMENT_SCALAR_SORTS = new Set([
  "session_start",
  "session_end",
  "req_count",
  "edge_count",
  "shield_count",
  "total_bytes",
]);

export interface SessionSegmentFile extends ManifestFile {
  hour?: number;
  digest16?: string;
}

export interface SessionSegmentRow {
  ip: string;
  ja4: string | null;
  first_ts: number;
  last_ts: number;
  req_count: number;
  streaming_reqs: number;
  edge_sid_max: string | null;
  edge_count: number;
  shield_count: number;
  asn_min: number | null;
  country_min: string | null;
  obs_4xx: number;
  obs_5xx: number;
  status_known: number;
  total_bytes: number;
  ua_min: string | null;
}

export interface SegmentCoveragePlan {
  segments: Array<{
    hourS: number;
    hourMs: number;
    fullDigest: string;
    file: SessionSegmentFile;
  }>;
  rawSpans: Array<{ fromMs: number; toMs: number }>;
}

export interface SessionSegmentsDeps {
  fetchJson: (path: string, signal?: AbortSignal) => Promise<unknown>;
  fetchFile: (key: string, signal?: AbortSignal) => Promise<{ bytes: ArrayBuffer; cached?: boolean }>;
  loadRawRange: (fromMs: number, toMs: number, columns: readonly string[] | null) => Promise<{
    runSql: (sql: string) => Promise<Record<string, unknown>[]>;
    release?: () => void;
    presentColumns?: () => Promise<ReadonlySet<string>>;
  }>;
  streamRawRange?: (
    fromMs: number,
    toMs: number,
    columns: readonly string[] | null,
    onChunk: (read: {
      runSql: (sql: string) => Promise<Record<string, unknown>[]>;
      presentColumns?: () => Promise<ReadonlySet<string>>;
      release?: () => void;
    }) => Promise<void>,
  ) => Promise<void>;
  nowMs?: () => number;
}

function isEmptyFilterPayload(value: unknown): boolean {
  if (value == null) return true;
  if (typeof value !== "object" || Array.isArray(value)) return false;
  for (const raw of Object.values(value as Record<string, unknown>)) {
    if (raw == null) continue;
    if (Array.isArray(raw)) {
      if (raw.length > 0) return false;
    } else if (typeof raw === "object") {
      const vals = (raw as { values?: unknown }).values;
      if (Array.isArray(vals) && vals.length > 0) return false;
      if (vals !== undefined && !Array.isArray(vals)) return false;
    } else {
      return false;
    }
  }
  return true;
}

export function isSessionSegmentsEligible(params: Record<string, unknown>): boolean {
  if (!isEmptyFilterPayload(params.filters) || !isEmptyFilterPayload(params.custom_filters)) {
    return false;
  }
  if (params.sort_by != null && params.sort_by !== "") {
    if (typeof params.sort_by !== "string" || !SESSION_SEGMENT_SCALAR_SORTS.has(params.sort_by)) {
      return false;
    }
  }
  if (params.sort_dir != null && params.sort_dir !== "asc" && params.sort_dir !== "desc") {
    return false;
  }
  return true;
}

export function parseSegmentName(key: string): { hourS: number; digest16: string; rows: number } | null {
  const file = key.split("/").pop();
  if (!file || !file.startsWith("seg-") || !file.endsWith(".parquet")) return null;
  const stem = file.slice(4, -8);
  const sep = stem.indexOf("-n");
  if (sep !== 16) return null;
  const digest16 = stem.slice(0, 16);
  if (!/^[0-9a-f]{16}$/.test(digest16)) return null;
  const rowsStr = stem.slice(sep + 2);
  if (!/^\d+$/.test(rowsStr)) return null;
  const rows = Number(rowsStr);
  const match = /(?:^|\/)year=(\d{4})\/month=(\d{2})\/day=(\d{2})\/hour=(\d{2})\//.exec(key);
  if (!match) return null;
  const hour = Number(match[4]);
  if (hour >= 24) return null;
  const hourMs = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]), hour, 0, 0);
  if (!Number.isFinite(hourMs)) return null;
  return { hourS: Math.floor(hourMs / 1_000), digest16, rows };
}

function compareUtf8(a: string, b: string): number {
  if (a === b) return 0;
  let ascii = true;
  for (let i = 0; i < a.length; i++) if (a.charCodeAt(i) > 0x7f) { ascii = false; break; }
  if (ascii) {
    for (let i = 0; i < b.length; i++) if (b.charCodeAt(i) > 0x7f) { ascii = false; break; }
  }
  if (ascii) return a < b ? -1 : 1;
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  const len = Math.min(ab.length, bb.length);
  for (let i = 0; i < len; i++) {
    if (ab[i] !== bb[i]) return ab[i] < bb[i] ? -1 : 1;
  }
  return ab.length < bb.length ? -1 : ab.length > bb.length ? 1 : 0;
}

/**
 * Canonical SHA-256 hex digest over sorted `(key, size)` pairs for an hour's request files.
 * Matches `compute/cloud/src/ingest/session_segments.rs::source_digest`.
 */
export async function computeHourSourceDigest(
  files: readonly Pick<ManifestFile, "key" | "size">[],
): Promise<string> {
  const sorted = [...files].sort((a, b) => compareUtf8(a.key, b.key) || (a.size - b.size));
  const payload = sorted.map((f) => `${f.key}\t${f.size}\n`).join("");
  const bytes = new TextEncoder().encode(payload);
  const hash = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(hash), (b) => b.toString(16).padStart(2, "0")).join("");
}

function mergeRawSpans(spans: readonly { fromMs: number; toMs: number }[]): Array<{ fromMs: number; toMs: number }> {
  if (spans.length === 0) return [];
  const sorted = [...spans].sort((a, b) => a.fromMs - b.fromMs || a.toMs - b.toMs);
  const out: Array<{ fromMs: number; toMs: number }> = [{ ...sorted[0] }];
  for (let i = 1; i < sorted.length; i++) {
    const prev = out[out.length - 1];
    if (sorted[i].fromMs <= prev.toMs) prev.toMs = Math.max(prev.toMs, sorted[i].toMs);
    else out.push({ ...sorted[i] });
  }
  return out;
}

export async function planSegmentCoverage(
  startMs: number,
  endMs: number,
  nowMs: number,
  requestFiles: readonly ManifestFile[],
  segmentFiles: readonly SessionSegmentFile[],
): Promise<SegmentCoveragePlan> {
  const closedCutoffMs = Math.floor(nowMs / HOUR_MS) * HOUR_MS;
  const segsByHour = new Map<number, SessionSegmentFile[]>();
  for (const file of segmentFiles) {
    const parsed = parseSegmentName(file.key);
    if (!parsed) continue;
    const hourS = file.hour ?? parsed.hourS;
    const digest16 = file.digest16 ?? parsed.digest16;
    if (hourS !== parsed.hourS || digest16 !== parsed.digest16) continue;
    const list = segsByHour.get(hourS) ?? [];
    list.push({ ...file, hour: hourS, digest16 });
    segsByHour.set(hourS, list);
  }
  const reqBounds = requestFiles.map((file) => ({
    file,
    startMs: Date.parse(file.start),
    endMs: Date.parse(file.end),
  }));
  const segments: SegmentCoveragePlan["segments"] = [];
  const rawSpans: Array<{ fromMs: number; toMs: number }> = [];
  const firstHourMs = Math.floor(startMs / HOUR_MS) * HOUR_MS;
  for (let hourMs = firstHourMs; hourMs < endMs; hourMs += HOUR_MS) {
    const sliceStart = Math.max(startMs, hourMs);
    const sliceEnd = Math.min(endMs, hourMs + HOUR_MS);
    if (sliceEnd <= sliceStart) continue;
    const overlapping = reqBounds
      .filter((r) => Number.isFinite(r.startMs) && Number.isFinite(r.endMs) && r.startMs < hourMs + HOUR_MS && r.endMs > hourMs)
      .map((r) => r.file);
    if (overlapping.length === 0) continue;
    const isFullClosedHour = sliceStart === hourMs && sliceEnd === hourMs + HOUR_MS && hourMs + HOUR_MS <= closedCutoffMs;
    if (!isFullClosedHour) {
      rawSpans.push({ fromMs: sliceStart, toMs: sliceEnd });
      continue;
    }
    const hourS = Math.floor(hourMs / 1_000);
    const candidates = segsByHour.get(hourS);
    if (!candidates || candidates.length === 0) {
      rawSpans.push({ fromMs: sliceStart, toMs: sliceEnd });
      continue;
    }
    const fullDigest = await computeHourSourceDigest(overlapping);
    const d16 = fullDigest.slice(0, 16);
    const matched = candidates.find((c) => c.digest16 === d16);
    if (matched) {
      segments.push({ hourS, hourMs, fullDigest, file: matched });
    } else {
      rawSpans.push({ fromMs: sliceStart, toMs: sliceEnd });
    }
  }
  return { segments, rawSpans: mergeRawSpans(rawSpans) };
}

export async function verifySegmentFooter(
  bytes: ArrayBuffer,
  expectedHourS: number,
  expectedFullDigest: string,
): Promise<{ ok: boolean; hasJa4: boolean }> {
  try {
    const footer = await readWholeParquetFooter(bytes);
    const kv = new Map<string, string>();
    for (const entry of footer.metadata.key_value_metadata ?? []) {
      if (typeof entry.key === "string" && typeof entry.value === "string") {
        kv.set(entry.key, entry.value);
      }
    }
    const ok =
      kv.get("flp_session_segments") === "1" &&
      kv.get("flp_session_segments_hour") === String(expectedHourS) &&
      kv.get("flp_session_segments_source_digest") === expectedFullDigest;
    return { ok, hasJa4: kv.get("flp_session_segments_has_ja4") === "1" };
  } catch {
    return { ok: false, hasJa4: false };
  }
}

export function coalesceSessionSegments(
  rows: readonly SessionSegmentRow[],
  gapMs = SESSIONS_GAP_MS,
): SessionSegmentRow[] {
  if (rows.length === 0) return [];
  const sorted = [...rows].sort((a, b) => {
    const ipCmp = compareUtf8(a.ip, b.ip);
    if (ipCmp !== 0) return ipCmp;
    if (a.ja4 !== b.ja4) {
      if (a.ja4 == null) return 1;
      if (b.ja4 == null) return -1;
      const ja4Cmp = compareUtf8(a.ja4, b.ja4);
      if (ja4Cmp !== 0) return ja4Cmp;
    }
    return a.first_ts - b.first_ts || a.last_ts - b.last_ts;
  });
  const out: SessionSegmentRow[] = [];
  for (const row of sorted) {
    const prev = out[out.length - 1];
    if (
      prev &&
      prev.ip === row.ip &&
      prev.ja4 === row.ja4 &&
      row.first_ts - prev.last_ts <= gapMs
    ) {
      prev.first_ts = Math.min(prev.first_ts, row.first_ts);
      prev.last_ts = Math.max(prev.last_ts, row.last_ts);
      prev.req_count += row.req_count;
      prev.streaming_reqs += row.streaming_reqs;
      if (row.edge_sid_max != null && (prev.edge_sid_max == null || compareUtf8(row.edge_sid_max, prev.edge_sid_max) > 0)) {
        prev.edge_sid_max = row.edge_sid_max;
      }
      prev.edge_count += row.edge_count;
      prev.shield_count += row.shield_count;
      if (row.asn_min != null && (prev.asn_min == null || row.asn_min < prev.asn_min)) {
        prev.asn_min = row.asn_min;
      }
      if (row.country_min != null && (prev.country_min == null || compareUtf8(row.country_min, prev.country_min) < 0)) {
        prev.country_min = row.country_min;
      }
      prev.obs_4xx += row.obs_4xx;
      prev.obs_5xx += row.obs_5xx;
      prev.status_known += row.status_known;
      prev.total_bytes += row.total_bytes;
      if (row.ua_min != null && (prev.ua_min == null || compareUtf8(row.ua_min, prev.ua_min) < 0)) {
        prev.ua_min = row.ua_min;
      }
    } else {
      out.push({ ...row });
    }
  }
  return out;
}

export function buildRawSegmentsSql(
  tableName: string,
  fromMs: number,
  toMs: number,
  cols: ReadonlySet<string>,
): string {
  const msSql = cols.has("ts_ms") ? 'CAST("ts_ms" AS BIGINT)' : 'EPOCH_MS("timestamp")';
  const hasJa4 = cols.has("ja4");
  const statusKnown = cols.has("status") ? `(${statusCoverageSql(cols)} AND "status" > 0)` : "FALSE";
  return `
    WITH base AS NOT MATERIALIZED (
      SELECT ${msSql} AS t, "ip", ${hasJa4 ? '"ja4"' : 'CAST(NULL AS VARCHAR) AS "ja4"'}
        ${cols.has("cmcd_sid") ? ', "cmcd_sid"' : ""}
        ${cols.has("edge_sid") ? ', "edge_sid"' : ""}
        ${cols.has("edge") ? ', "edge"' : ""}
        ${cols.has("asn") ? ', "asn"' : ""}
        ${cols.has("country") ? ', "country"' : ""}
        ${cols.has("status") ? ', "status"' : ""}
        , ${statusKnown} AS status_known_row
        ${cols.has("resp_bytes") ? ', "resp_bytes"' : ""}
        ${cols.has("ua") ? ', "ua"' : ""}
      FROM ${tableName}
      WHERE "ip" IS NOT NULL AND "ip" != ''
        AND ${msSql} >= ${Math.trunc(fromMs)}
        AND ${msSql} < ${Math.trunc(toMs)}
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
      SELECT k, t // ${MINUTE_MS} AS minute, MIN(t) AS first_t, MAX(t) AS last_t
      FROM keyed
      GROUP BY k, minute
    ),
    minute_sessions AS (
      SELECT k, minute,
        SUM(CASE WHEN gap IS NULL OR gap > ${SESSIONS_GAP_MS} THEN 1 ELSE 0 END) OVER (
          PARTITION BY k ORDER BY minute ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS sid
      FROM (SELECT k, minute, first_t - LAG(last_t) OVER (PARTITION BY k ORDER BY minute) AS gap FROM minutes)
    )
    SELECT
      c."ip",
      c."ja4",
      MIN(b.t)::BIGINT AS first_ts,
      MAX(b.t)::BIGINT AS last_ts,
      COUNT(*)::BIGINT AS req_count,
      ${cols.has("cmcd_sid") ? `COUNT(*) FILTER (WHERE "cmcd_sid" IS NOT NULL AND "cmcd_sid" != '')::BIGINT` : "0::BIGINT"} AS streaming_reqs,
      ${cols.has("edge_sid") ? 'MAX("edge_sid")' : "CAST(NULL AS VARCHAR)"} AS edge_sid_max,
      ${cols.has("edge") ? 'SUM(CASE WHEN "edge" = 1 OR "edge" = TRUE THEN 1 ELSE 0 END)::BIGINT' : "0::BIGINT"} AS edge_count,
      ${cols.has("edge") ? 'SUM(CASE WHEN "edge" = 0 OR "edge" = FALSE THEN 1 ELSE 0 END)::BIGINT' : "0::BIGINT"} AS shield_count,
      ${cols.has("asn") ? 'MIN("asn")::BIGINT' : "CAST(NULL AS BIGINT)"} AS asn_min,
      ${cols.has("country") ? 'MIN("country")' : "CAST(NULL AS VARCHAR)"} AS country_min,
      ${cols.has("status") ? 'COUNT(*) FILTER (WHERE status_known_row AND "status" >= 400 AND "status" < 500)::BIGINT' : "0::BIGINT"} AS obs_4xx,
      ${cols.has("status") ? 'COUNT(*) FILTER (WHERE status_known_row AND "status" >= 500)::BIGINT' : "0::BIGINT"} AS obs_5xx,
      COUNT(*) FILTER (WHERE status_known_row)::BIGINT AS status_known,
      ${cols.has("resp_bytes") ? 'COALESCE(SUM("resp_bytes"), 0)::BIGINT' : "0::BIGINT"} AS total_bytes,
      ${cols.has("ua") ? 'MIN("ua")' : "CAST(NULL AS VARCHAR)"} AS ua_min
    FROM keyed b
    JOIN minute_sessions m ON b.k = m.k AND b.t // ${MINUTE_MS} = m.minute
    JOIN clients c ON b.k = c.k
    GROUP BY c."ip", c."ja4", m.sid
  `;
}

function toSegmentRow(raw: Record<string, unknown>): SessionSegmentRow {
  return {
    ip: String(raw.ip ?? ""),
    ja4: raw.ja4 == null ? null : String(raw.ja4),
    first_ts: Number(raw.first_ts),
    last_ts: Number(raw.last_ts),
    req_count: Number(raw.req_count ?? 0),
    streaming_reqs: Number(raw.streaming_reqs ?? 0),
    edge_sid_max: raw.edge_sid_max == null ? null : String(raw.edge_sid_max),
    edge_count: Number(raw.edge_count ?? 0),
    shield_count: Number(raw.shield_count ?? 0),
    asn_min: raw.asn_min == null ? null : Number(raw.asn_min),
    country_min: raw.country_min == null ? null : String(raw.country_min),
    obs_4xx: Number(raw.obs_4xx ?? 0),
    obs_5xx: Number(raw.obs_5xx ?? 0),
    status_known: Number(raw.status_known ?? 0),
    total_bytes: Number(raw.total_bytes ?? 0),
    ua_min: raw.ua_min == null ? null : String(raw.ua_min),
  };
}

export type MaterializedSessionRow = {
  ip: string;
  ja4: string | null;
  session_start: string;
  session_end: string;
  req_count: number;
  streaming_reqs: number;
  edge_sid: string | null;
  edge_count: number;
  shield_count: number;
  asn: number | null;
  country: string | null;
  reqs_4xx: number | null;
  reqs_5xx: number | null;
  total_bytes: number;
  median_rtt_ms: number | null;
  ua: string | null;
  unique_urls: number;
  flagged: boolean | null;
};

function isSegmentFlagged(
  s: SessionSegmentRow,
  minReqsFlag: number,
  min4xxPctFlag: number,
): boolean | null {
  return s.req_count >= minReqsFlag || (s.req_count > 0 && (s.obs_4xx * 100.0) / s.req_count >= min4xxPctFlag)
    ? true
    : s.status_known < s.req_count
      ? null
      : false;
}

function isNewestFirstSort(body: SessionsListRequest): boolean {
  const sortCol = body.sort_by && SESSION_SEGMENT_SCALAR_SORTS.has(body.sort_by) ? body.sort_by : "session_start";
  const sortDir = body.sort_dir === "asc" ? 1 : -1;
  return sortCol === "session_start" && sortDir === -1;
}

function splitRawSpanByHour(span: { fromMs: number; toMs: number }): Array<{ fromMs: number; toMs: number }> {
  const out: Array<{ fromMs: number; toMs: number }> = [];
  let cursor = span.fromMs;
  while (cursor < span.toMs) {
    const nextHourMs = (Math.floor(cursor / HOUR_MS) + 1) * HOUR_MS;
    const end = Math.min(span.toMs, nextHourMs);
    out.push({ fromMs: cursor, toMs: end });
    cursor = end;
  }
  return out;
}

type SegmentFetchResult =
  | { ok: true; key: string; bytes: ArrayBuffer; hasJa4: boolean }
  | { ok: false };

async function fetchAndVerifySegments(
  items: SegmentCoveragePlan["segments"],
  deps: Pick<SessionSegmentsDeps, "fetchFile">,
  signal?: AbortSignal,
): Promise<SegmentFetchResult[]> {
  const results: SegmentFetchResult[] = new Array(items.length);
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const idx = next++;
      const seg = items[idx];
      try {
        const fetched = await deps.fetchFile(seg.file.key, signal);
        const check = await verifySegmentFooter(fetched.bytes, seg.hourS, seg.fullDigest);
        results[idx] = check.ok
          ? { ok: true, key: seg.file.key, bytes: fetched.bytes, hasJa4: check.hasJa4 }
          : { ok: false };
      } catch (error) {
        if (signal?.aborted) throw error;
        results[idx] = { ok: false };
      }
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(SESSION_SEGMENT_FETCH_CONCURRENCY, items.length) }, worker),
  );
  return results;
}

async function loadRawSpanWithFallback(
  span: { fromMs: number; toMs: number },
  deps: Pick<SessionSegmentsDeps, "loadRawRange" | "streamRawRange">,
  collected: SessionSegmentRow[],
  observedRawCols: Set<string>,
): Promise<void> {
  try {
    const rawRead = await deps.loadRawRange(span.fromMs, span.toMs, RAW_SEGMENT_COLUMNS);
    try {
      const cols = (await rawRead.presentColumns?.()) ?? new Set<string>();
      for (const c of cols) observedRawCols.add(c);
      if (!cols.has("ip")) return;
      const rows = await rawRead.runSql(buildRawSegmentsSql("requests", span.fromMs, span.toMs, cols));
      for (const r of rows) collected.push(toSegmentRow(r));
    } finally {
      rawRead.release?.();
    }
  } catch (error) {
    if ((!(error instanceof CloudBudgetError) && !isDuckDbOomError(error)) || !deps.streamRawRange) {
      throw error;
    }
    await deps.streamRawRange(span.fromMs, span.toMs, RAW_SEGMENT_COLUMNS, async (chunkRead) => {
      try {
        const cols = (await chunkRead.presentColumns?.()) ?? new Set<string>();
        for (const c of cols) observedRawCols.add(c);
        if (!cols.has("ip")) return;
        const rows = await chunkRead.runSql(buildRawSegmentsSql("requests", span.fromMs, span.toMs, cols));
        for (const r of rows) collected.push(toSegmentRow(r));
      } finally {
        chunkRead.release?.();
      }
    });
  }
}

export function finalizeSegmentSessions(
  segments: readonly SessionSegmentRow[],
  body: SessionsListRequest,
): { pageRows: MaterializedSessionRow[]; total: number } {
  const minReqsFlag = Math.max(1, Number(body.min_reqs_flag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG));
  const min4xxPctFlag = Math.max(0, Number(body.min_4xx_pct_flag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG));
  const sortCol = body.sort_by && SESSION_SEGMENT_SCALAR_SORTS.has(body.sort_by) ? body.sort_by : "session_start";
  const sortDir = body.sort_dir === "asc" ? 1 : -1;
  const page = Math.max(1, Number(body.page ?? 1));
  const limit = Math.max(1, Math.min(Number(body.limit ?? 50), 500));
  const offset = (page - 1) * limit;

  const filtered: MaterializedSessionRow[] = [];
  for (const s of segments) {
    const flagged = isSegmentFlagged(s, minReqsFlag, min4xxPctFlag);
    if (body.flagged_only && flagged !== true) continue;
    if (body.streaming_only && s.streaming_reqs <= 0) continue;
    filtered.push({
      ip: s.ip,
      ja4: s.ja4,
      session_start: new Date(s.first_ts).toISOString(),
      session_end: new Date(s.last_ts).toISOString(),
      req_count: s.req_count,
      streaming_reqs: s.streaming_reqs,
      edge_sid: s.edge_sid_max,
      edge_count: s.edge_count,
      shield_count: s.shield_count,
      asn: s.asn_min,
      country: s.country_min,
      reqs_4xx: s.status_known === s.req_count ? s.obs_4xx : null,
      reqs_5xx: s.status_known === s.req_count ? s.obs_5xx : null,
      total_bytes: s.total_bytes,
      median_rtt_ms: null,
      ua: s.ua_min,
      unique_urls: 0,
      flagged,
    });
  }

  filtered.sort((a, b) => {
    const av = a[sortCol as keyof MaterializedSessionRow];
    const bv = b[sortCol as keyof MaterializedSessionRow];
    if (av == null && bv != null) return 1;
    if (av != null && bv == null) return -1;
    if (av != null && bv != null && av !== bv) {
      if (typeof av === "string" && typeof bv === "string") return compareUtf8(av, bv) * sortDir;
      return (av < bv ? -1 : 1) * sortDir;
    }
    const ipCmp = compareUtf8(a.ip, b.ip);
    if (ipCmp !== 0) return ipCmp;
    if (a.ja4 !== b.ja4) {
      if (a.ja4 == null) return 1;
      if (b.ja4 == null) return -1;
      const ja4Cmp = compareUtf8(a.ja4, b.ja4);
      if (ja4Cmp !== 0) return ja4Cmp;
    }
    const sCmp = compareUtf8(a.session_start, b.session_start);
    if (sCmp !== 0) return sCmp;
    return compareUtf8(a.session_end, b.session_end);
  });

  return {
    pageRows: filtered.slice(offset, offset + limit),
    total: filtered.length,
  };
}

async function listAllPages<T extends ManifestFile>(
  dataset: string,
  fromIso: string,
  toIso: string,
  deps: Pick<SessionSegmentsDeps, "fetchJson">,
  signal?: AbortSignal,
): Promise<T[]> {
  const out: T[] = [];
  let cursor: string | null = null;
  for (let page = 0; page < MAX_LIST_PAGES; page++) {
    const params = new URLSearchParams({
      dataset,
      from: fromIso,
      to: toIso,
      view: "raw",
    });
    if (cursor) params.set("cursor", cursor);
    const raw = await deps.fetchJson(`/api/files?${params.toString()}`, signal) as {
      files?: T[];
      next_cursor?: string | null;
      complete?: boolean;
    };
    if (Array.isArray(raw?.files)) out.push(...raw.files);
    if (!raw?.next_cursor || raw.complete) return out;
    cursor = raw.next_cursor;
  }
  return out;
}

async function listSessionSegmentFiles(
  startMs: number,
  endMs: number,
  deps: Pick<SessionSegmentsDeps, "fetchJson">,
  signal?: AbortSignal,
): Promise<SessionSegmentFile[]> {
  if (endMs <= startMs) return [];
  const firstHourMs = Math.floor(startMs / HOUR_MS) * HOUR_MS;
  const lastHourMs = Math.floor((endMs - 1) / HOUR_MS) * HOUR_MS;
  const spanHours = Math.floor((lastHourMs - firstHourMs) / HOUR_MS) + 1;
  if (spanHours <= SESSION_SEGMENT_PAGE_HOURS) {
    return listAllPages<SessionSegmentFile>(
      "session_segments",
      new Date(startMs).toISOString(),
      new Date(endMs).toISOString(),
      deps,
      signal,
    );
  }
  const chunks: Array<{ fromIso: string; toIso: string }> = [];
  const chunkSpanMs = SESSION_SEGMENT_PAGE_HOURS * HOUR_MS;
  for (let h = firstHourMs; h <= lastHourMs; h += chunkSpanMs) {
    const chunkStart = Math.max(startMs, h);
    const chunkEnd = Math.min(endMs, h + chunkSpanMs);
    if (chunkEnd <= chunkStart) continue;
    chunks.push({
      fromIso: new Date(chunkStart).toISOString(),
      toIso: new Date(chunkEnd).toISOString(),
    });
  }
  const byKey = new Map<string, SessionSegmentFile>();
  let next = 0;
  const worker = async () => {
    while (next < chunks.length) {
      const chunk = chunks[next++];
      const files = await listAllPages<SessionSegmentFile>(
        "session_segments",
        chunk.fromIso,
        chunk.toIso,
        deps,
        signal,
      );
      for (const file of files) {
        if (!byKey.has(file.key)) byKey.set(file.key, file);
      }
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(SESSION_SEGMENT_LIST_CONCURRENCY, chunks.length) }, worker),
  );
  return [...byKey.values()];
}

const SEGMENT_COLUMNS = [
  "ip", "ja4", "first_ts", "last_ts", "req_count", "streaming_reqs", "edge_sid_max",
  "edge_count", "shield_count", "asn_min", "country_min", "obs_4xx", "obs_5xx",
  "status_known", "total_bytes", "ua_min",
];

const RAW_SEGMENT_COLUMNS = [
  "timestamp", "ts_ms", "ip", "ja4", "cmcd_sid", "edge_sid", "edge",
  "asn", "country", "status", "resp_bytes", "ua", "_fla_source_fields_v1",
] as const;

export async function handleSessionsListFromSegments(
  body: SessionsListRequest,
  ctx: CloudSessionsContext,
  deps: SessionSegmentsDeps,
): Promise<CloudHttpResult<SessionsListResponse> | null> {
  if (!isSessionSegmentsEligible(body as unknown as Record<string, unknown>)) return null;
  const startMs = Date.parse(body.start_time);
  const endMs = Date.parse(body.end_time);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs < startMs) return null;
  if (endMs - startMs > SESSIONS_MAX_WINDOW_DAYS * 86_400_000) return null;

  const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
  const listFrom = new Date(Math.floor(startMs / 1000) * 1000).toISOString();
  const listTo = new Date(Math.ceil(endMs / 1000) * 1000).toISOString();
  let segmentFiles: SessionSegmentFile[];
  let requestFiles: ManifestFile[];
  try {
    const [segments, requestManifest] = await Promise.all([
      listSessionSegmentFiles(startMs, endMs, deps, ctx.signal),
      fetchManifest(deps.fetchJson, listFrom, listTo, ctx.signal, "request", "raw"),
    ]);
    if (!requestManifest.complete) return null;
    segmentFiles = segments;
    requestFiles = requestManifest.files;
  } catch {
    return null;
  }
  if (segmentFiles.length === 0) return null;

  const plan = await planSegmentCoverage(
    startMs,
    endMs,
    deps.nowMs?.() ?? Date.now(),
    requestFiles,
    segmentFiles,
  );
  if (plan.segments.length === 0) return null;

  const minReqsFlag = Math.max(1, Number(body.min_reqs_flag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG));
  const min4xxPctFlag = Math.max(0, Number(body.min_4xx_pct_flag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG));
  const page = Math.max(1, Number(body.page ?? 1));
  const limit = Math.max(1, Math.min(Number(body.limit ?? 50), 500));
  const targetCount = (page - 1) * limit + limit;
  const countCompleteMatching = (rows: readonly SessionSegmentRow[], safeCutoffMs: number): number => {
    let count = 0;
    for (const s of rows) {
      if (s.first_ts <= safeCutoffMs) continue;
      const flagged = isSegmentFlagged(s, minReqsFlag, min4xxPctFlag);
      if (body.flagged_only && flagged !== true) continue;
      if (body.streaming_only && s.streaming_reqs <= 0) continue;
      count += 1;
      if (count >= targetCount) return count;
    }
    return count;
  };

  let anySegHasJa4 = false;
  let collected: SessionSegmentRow[] = [];
  const observedRawCols = new Set<string>();
  let totalScope: "full" | "loaded_slice" = "full";

  if (isNewestFirstSort(body)) {
    type CoverageUnit =
      | { kind: "segment"; fromMs: number; toMs: number; seg: SegmentCoveragePlan["segments"][number] }
      | { kind: "raw"; fromMs: number; toMs: number };
    const units: CoverageUnit[] = [
      ...plan.segments.map((seg) => ({
        kind: "segment" as const,
        fromMs: seg.hourMs,
        toMs: seg.hourMs + HOUR_MS,
        seg,
      })),
      ...plan.rawSpans.flatMap((span) =>
        splitRawSpanByHour(span).map((u) => ({ kind: "raw" as const, fromMs: u.fromMs, toMs: u.toMs }))),
    ].sort((a, b) => b.toMs - a.toMs || b.fromMs - a.fromMs);

    const initialFloorMs = endMs - SESSIONS_FIRST_SLICE_MS - SESSIONS_GAP_MS;
    let nextIdx = 0;
    let stoppedEarly = false;
    let safeCutoffMs = Number.NEGATIVE_INFINITY;

    while (nextIdx < units.length) {
      let waveEnd: number;
      if (nextIdx === 0) {
        waveEnd = 0;
        while (waveEnd < units.length && units[waveEnd].toMs > initialFloorMs) waveEnd++;
        waveEnd = Math.max(waveEnd, 1);
      } else if (units[nextIdx].kind === "raw") {
        waveEnd = nextIdx + 1;
      } else {
        waveEnd = nextIdx;
        while (
          waveEnd < units.length &&
          waveEnd - nextIdx < SESSION_SEGMENT_FETCH_CONCURRENCY &&
          units[waveEnd].kind === "segment"
        ) {
          waveEnd++;
        }
      }

      const wave = units.slice(nextIdx, waveEnd);
      const segPositions: number[] = [];
      const segItems: SegmentCoveragePlan["segments"] = [];
      for (let i = 0; i < wave.length; i++) {
        const u = wave[i];
        if (u.kind === "segment") {
          segPositions.push(i);
          segItems.push(u.seg);
        }
      }
      const segResults = segItems.length > 0
        ? await fetchAndVerifySegments(segItems, deps, ctx.signal)
        : [];
      const segResultByPos = new Map<number, SegmentFetchResult>();
      for (let i = 0; i < segPositions.length; i++) segResultByPos.set(segPositions[i], segResults[i]);

      let pendingRaw: Array<{ fromMs: number; toMs: number }> = [];
      const flushPendingRaw = async () => {
        if (pendingRaw.length === 0) return;
        for (const span of mergeRawSpans(pendingRaw)) {
          await loadRawSpanWithFallback(span, deps, collected, observedRawCols);
        }
        pendingRaw = [];
      };

      for (let i = 0; i < wave.length; i++) {
        const unit = wave[i];
        if (unit.kind === "raw") {
          pendingRaw.push({ fromMs: unit.fromMs, toMs: unit.toMs });
          nextIdx += 1;
          continue;
        }
        const fetched = segResultByPos.get(i)!;
        if (fetched.ok) {
          anySegHasJa4 ||= fetched.hasJa4;
          const segRows = await readParquetRows(fetched.bytes, SEGMENT_COLUMNS);
          for (const r of segRows) collected.push(toSegmentRow(r));
          nextIdx += 1;
        } else {
          // Avoid falling back to raw for a corrupt older segment once newer units already fill the page.
          await flushPendingRaw();
          collected = coalesceSessionSegments(collected, SESSIONS_GAP_MS);
          const cutoffMs = unit.toMs + SESSIONS_GAP_MS;
          if (countCompleteMatching(collected, cutoffMs) >= targetCount) {
            stoppedEarly = true;
            safeCutoffMs = cutoffMs;
            break;
          }
          pendingRaw.push({ fromMs: unit.fromMs, toMs: unit.toMs });
          nextIdx += 1;
        }
      }
      if (stoppedEarly) break;

      await flushPendingRaw();
      collected = coalesceSessionSegments(collected, SESSIONS_GAP_MS);
      if (nextIdx < units.length) {
        const cutoffMs = units[nextIdx].toMs + SESSIONS_GAP_MS;
        if (countCompleteMatching(collected, cutoffMs) >= targetCount) {
          stoppedEarly = true;
          safeCutoffMs = cutoffMs;
          break;
        }
      }
    }

    if (stoppedEarly) {
      collected = collected.filter((s) => s.first_ts > safeCutoffMs);
      totalScope = "loaded_slice";
    }
  } else {
    const segResults = await fetchAndVerifySegments(plan.segments, deps, ctx.signal);
    const verifiedFiles: Array<{ key: string; bytes: ArrayBuffer }> = [];
    const rejectedSpans: Array<{ fromMs: number; toMs: number }> = [];
    for (let i = 0; i < plan.segments.length; i++) {
      const seg = plan.segments[i];
      const fetched = segResults[i];
      if (fetched.ok) {
        verifiedFiles.push({ key: fetched.key, bytes: fetched.bytes });
        anySegHasJa4 ||= fetched.hasJa4;
      } else {
        rejectedSpans.push({ fromMs: seg.hourMs, toMs: seg.hourMs + HOUR_MS });
      }
    }
    if (verifiedFiles.length === 0) return null;

    const allRawSpans = mergeRawSpans([...plan.rawSpans, ...rejectedSpans]);
    for (const file of verifiedFiles) {
      const segRows = await readParquetRows(file.bytes, SEGMENT_COLUMNS);
      for (const r of segRows) collected.push(toSegmentRow(r));
    }
    for (const span of allRawSpans) {
      await loadRawSpanWithFallback(span, deps, collected, observedRawCols);
    }
    collected = coalesceSessionSegments(collected, SESSIONS_GAP_MS);
  }

  const { pageRows, total } = finalizeSegmentSessions(collected, body);
  const activeFields = await cloudActiveLogFieldIds(
    body.service_id ?? ctx.serviceId,
    ctx.signal ?? new AbortController().signal,
  );
  const enrichCols = new Set<string>(observedRawCols);
  if (activeFields.has("url") || observedRawCols.size === 0) enrichCols.add("url");
  if (activeFields.has("tcp_rtt") || activeFields.has("client_rtt_us")) enrichCols.add("tcp_rtt");
  if (anySegHasJa4 || activeFields.has("ja4")) enrichCols.add("ja4");
  const enrichedRows = pageRows.length > 0 && ctx.loadRange
    ? await enrichSessionsPage(
        pageRows as unknown as Record<string, unknown>[],
        body,
        enrichCols,
        ctx,
        ctx.loadRange,
        { skipUa: true },
      )
    : (pageRows as unknown as Record<string, unknown>[]);

  const maskIps = Boolean(ctx.maskIps || ctx.role === "analyst_masked");
  const serviceId = body.service_id ?? ctx.serviceId ?? "default";
  const asnNamesReady = loadAsnNames();
  const sessions: SessionSummaryRow[] = enrichedRows.map((r) => {
    const rawIp = String(r.ip ?? "");
    const rawJa4 = r.ja4 != null ? String(r.ja4) : "";
    const sessionStart = String(r.session_start ?? body.start_time);
    const sessionEnd = String(r.session_end ?? body.end_time);
    const reqs4xx = r.reqs_4xx == null ? null : Number(r.reqs_4xx);
    const reqs5xx = r.reqs_5xx == null ? null : Number(r.reqs_5xx);
    const flagged = r.flagged == null ? null : Boolean(r.flagged);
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
      req_count: Number(r.req_count ?? 0),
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
  const elapsedMs = Math.max(
    0,
    Math.round(((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0) * 100) / 100,
  );
  return {
    status: 200,
    body: {
      sessions,
      total,
      total_scope: totalScope,
      page: Math.max(1, Number(body.page ?? 1)),
      limit: Math.max(1, Math.min(Number(body.limit ?? 50), 500)),
      has_rtt: activeFields.has("tcp_rtt") || activeFields.has("client_rtt_us"),
      has_ja4: activeFields.has("ja4"),
      has_edge: activeFields.has("edge"),
      has_edge_sid: activeFields.has("edge_sid"),
      has_cmcd: Array.from(activeFields).some((f) => f === "cmcd_sid" || f.startsWith("cmcd_")),
      min_reqs_flag: Math.max(1, Number(body.min_reqs_flag ?? SESSIONS_DEFAULT_MIN_REQS_FLAG)),
      min_4xx_pct_flag: Math.max(0, Number(body.min_4xx_pct_flag ?? SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG)),
      asn_names: asnNames,
      _is_cached: false,
      _section_timings: [{ name: "sessions", duration_ms: elapsedMs }],
    },
  };
}
