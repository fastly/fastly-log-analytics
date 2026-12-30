/**
 * Bounded reads for the Cloud `/api/sessions` list.
 *
 * Pass 1 sessionizes only the columns the list ranks and flags on, over the
 * newest files the requested page needs. Pass 2 reads the wide string columns
 * (`ua`, `url`) only for the page's own sessions, over the files their spans
 * overlap.
 */

import { duckSqlString } from "./dashboard/duckdb";
import { requireSafeIdent } from "./sql-validator";

export const SESSIONS_GAP_MS = 1_800_000;
export const SESSIONS_FIRST_SLICE_MS = 15 * 60_000;
/** Pass-2 loads per page: page spans closer than this share one load. */
const ENRICH_MERGE_GAP_MS = SESSIONS_FIRST_SLICE_MS;
const MAX_ENRICH_LOADS = 8;
const HARD_MAX_ENRICH_LOADS = 16;

/** Request columns only page rows need. */
export const SESSIONS_PAGE_ONLY_COLUMNS = ["ua", "url", "tcp_rtt"] as const;
/** Request columns pass 2 reads, besides filtered fields. */
export const SESSIONS_ENRICH_COLUMNS = ["timestamp", "ts_ms", "ip", "ja4", "ua", "url", "tcp_rtt"] as const;

/** A loaded slice of request files, released once its reads are done. */
export interface SessionsRead {
  runSql: (sql: string) => Promise<Record<string, unknown>[]>;
  release?: () => void;
  /** The request columns the loaded files hold. */
  presentColumns?: () => Promise<ReadonlySet<string>>;
}

/**
 * Loads the request files overlapping [fromMs, toMs) with these columns (all
 * of them when null). Rows outside that span may be present; every row inside
 * it is.
 */
export type SessionsRangeLoader = (fromMs: number, toMs: number, columns: readonly string[] | null) => Promise<SessionsRead>;

export type SessionsRangeStreamer = (
  fromMs: number,
  toMs: number,
  columns: readonly string[] | null,
  onChunk: (read: SessionsRead) => Promise<void>,
  options?: { initialSplit?: boolean },
) => Promise<void>;

export function sessionsNewestFirst(body: { sort_by?: unknown; sort_dir?: unknown }): boolean {
  return body.sort_by === "session_start" && body.sort_dir === "desc";
}

/**
 * The earliest row a newest-first slice from `sliceFromMs` reads: a session
 * that starts at t follows a key's silence over [t − 30 min, t), so sessions
 * starting in [slice, end) need only rows from 30 minutes before the slice.
 */
export function sessionsSliceLoadFrom(sliceFromMs: number, startMs: number): number {
  return sliceFromMs > startMs ? Math.max(startMs, sliceFromMs - SESSIONS_GAP_MS) : startMs;
}

/** Where a list read's first load starts: the first newest slice, or the whole range. */
export function sessionsLoadFrom(body: { sort_by?: unknown; sort_dir?: unknown }, startMs: number, endMs: number): number {
  return sessionsNewestFirst(body) ? sessionsSliceLoadFrom(endMs - SESSIONS_FIRST_SLICE_MS, startMs) : startMs;
}

const HOUR_MS = 3_600_000;

export interface SessionsEnrichSpansOptions {
  /** Actual overlapping file bounds; when supplied, collapse prefers zero extra files over clock gap. */
  fileBounds?: readonly { startMs: number; endMs: number }[];
  maxLoads?: number;
  hardMaxLoads?: number;
}

function enrichCollapseCost(
  left: { startMs: number; endMs: number },
  right: { startMs: number; endMs: number },
  fileBounds?: readonly { startMs: number; endMs: number }[],
): number {
  if (fileBounds) {
    let extra = 0;
    for (const file of fileBounds) {
      if (file.startMs > left.endMs && file.endMs < right.startMs) extra += 1;
    }
    return extra;
  }
  return Math.max(0, Math.floor(right.startMs / HOUR_MS) - Math.floor(left.endMs / HOUR_MS) - 1);
}

/**
 * Groups page sessions' [start, end] spans into disjoint spans, each covering whole sessions.
 * Spans within ENRICH_MERGE_GAP_MS or the same UTC hour share a load; beyond MAX_ENRICH_LOADS,
 * zero-extra-file (or consecutive-hour) pairs collapse first, and pairs that pull in empty
 * intervening hours/files stay split up to HARD_MAX_ENRICH_LOADS.
 */
export function sessionsEnrichSpans(
  spans: readonly { startMs: number; endMs: number }[],
  options?: SessionsEnrichSpansOptions,
): { startMs: number; endMs: number }[] {
  const maxLoads = options?.maxLoads ?? MAX_ENRICH_LOADS;
  const hardMaxLoads = Math.max(maxLoads, options?.hardMaxLoads ?? HARD_MAX_ENRICH_LOADS);
  const merged: { startMs: number; endMs: number }[] = [];
  for (const span of [...spans].sort((a, b) => a.startMs - b.startMs)) {
    const last = merged.at(-1);
    const sameHour = last && Math.floor(span.startMs / HOUR_MS) === Math.floor(last.endMs / HOUR_MS);
    if (last && (span.startMs <= last.endMs + ENRICH_MERGE_GAP_MS || sameHour)) {
      last.endMs = Math.max(last.endMs, span.endMs);
    } else merged.push({ ...span });
  }
  while (merged.length > maxLoads) {
    let bestIdx = 0;
    let bestCost = enrichCollapseCost(merged[0], merged[1], options?.fileBounds);
    let bestGap = merged[1].startMs - merged[0].endMs;
    for (let i = 1; i < merged.length - 1; i++) {
      const cost = enrichCollapseCost(merged[i], merged[i + 1], options?.fileBounds);
      const gap = merged[i + 1].startMs - merged[i].endMs;
      if (cost < bestCost || (cost === bestCost && gap < bestGap)) {
        bestIdx = i;
        bestCost = cost;
        bestGap = gap;
      }
    }
    if (bestCost > 0 && merged.length <= hardMaxLoads) break;
    merged[bestIdx].endMs = Math.max(merged[bestIdx].endMs, merged[bestIdx + 1].endMs);
    merged.splice(bestIdx + 1, 1);
  }
  return merged;
}

export interface SessionsPageKey {
  ip: string;
  ja4: string | null;
  startMs: number;
  endMs: number;
}

/**
 * Pass 2: per page session (`i` is its index in `keys`), the smallest UA and
 * the distinct URL count over its key's rows inside its own [start, end],
 * which are exactly its rows since one key's sessions never overlap.
 */
function buildSessionsEnrichBase(options: {
  tableName?: string;
  keys: readonly SessionsPageKey[];
  hasJa4: boolean;
  msSql: string;
  filterSql: string;
  ua: boolean;
  urls: boolean;
  rtt?: boolean;
}): string {
  const tableName = requireSafeIdent(options.tableName ?? "requests", "tableName");
  const text = (value: string | null) => value == null ? "CAST(NULL AS VARCHAR)" : `CAST(${duckSqlString(value)} AS VARCHAR)`;
  const values = options.keys.map((key, i) =>
    `(${i}, ${text(key.ip)}, ${text(key.ja4)}, ${Math.trunc(key.startMs)}::BIGINT, ${Math.trunc(key.endMs)}::BIGINT)`);
  const fromMs = Math.min(...options.keys.map((key) => key.startMs));
  const toMs = Math.max(...options.keys.map((key) => key.endMs));
  return `
    WITH page_keys AS (
      SELECT * FROM (VALUES ${values.join(", ")}) AS v(i, ip, ja4, s, e)
    ),
    page_rows AS (
      SELECT ${options.msSql} AS t, "ip", ${options.hasJa4 ? `"ja4"` : `NULL AS "ja4"`}${options.ua ? `, "ua"` : ""}${options.urls ? `, "url"` : ""}${options.rtt ? `, "tcp_rtt"` : ""}
      FROM ${tableName}
      WHERE "ip" IS NOT NULL AND "ip" != ''
        AND ${options.msSql} >= ${Math.trunc(fromMs)}
        AND ${options.msSql} <= ${Math.trunc(toMs)}
        AND (${options.filterSql})
    )`;
}

export function buildSessionsEnrichSql(options: {
  tableName?: string;
  keys: readonly SessionsPageKey[];
  hasJa4: boolean;
  msSql: string;
  filterSql: string;
  ua: boolean;
  urls: boolean;
  rtt?: boolean;
}): string {
  const stats = [
    options.ua ? `MIN(r."ua") AS ua` : null,
    options.urls ? `COUNT(DISTINCT r."url") AS unique_urls` : null,
    options.rtt ? `MEDIAN(r."tcp_rtt") / 1000.0 AS median_rtt_ms` : null,
  ].filter(Boolean);
  return `
    ${buildSessionsEnrichBase(options)}
    SELECT p.i, ${stats.join(", ")}
    FROM page_keys p
    JOIN page_rows r ON r."ip" = p.ip AND r."ja4" IS NOT DISTINCT FROM p.ja4 AND r.t BETWEEN p.s AND p.e
    GROUP BY p.i
  `;
}

/**
 * Chunked Pass 2 URL deduplication without materializing an Arrow LIST vector
 * (which can exceed DuckDB-WASM's 244 MiB heap on high-cardinality sessions).
 */
export function buildSessionsEnrichUrlHashesSql(options: {
  tableName?: string;
  keys: readonly SessionsPageKey[];
  hasJa4: boolean;
  msSql: string;
  filterSql: string;
}): string {
  return `
    ${buildSessionsEnrichBase({ ...options, ua: false, urls: true })}
    SELECT p.i, CAST(HASH(r."url") >> 12 AS BIGINT) AS h
    FROM page_keys p
    JOIN page_rows r ON r."ip" = p.ip AND r."ja4" IS NOT DISTINCT FROM p.ja4 AND r.t BETWEEN p.s AND p.e
    WHERE r."url" IS NOT NULL
    GROUP BY p.i, h
  `;
}

/**
 * Chunked Pass 2 exact RTT histogram without materializing an Arrow LIST vector.
 */
export function buildSessionsEnrichRttCountsSql(options: {
  tableName?: string;
  keys: readonly SessionsPageKey[];
  hasJa4: boolean;
  msSql: string;
  filterSql: string;
}): string {
  return `
    ${buildSessionsEnrichBase({ ...options, ua: false, urls: false, rtt: true })}
    SELECT p.i, r."tcp_rtt" AS rtt, COUNT(*)::BIGINT AS c
    FROM page_keys p
    JOIN page_rows r ON r."ip" = p.ip AND r."ja4" IS NOT DISTINCT FROM p.ja4 AND r.t BETWEEN p.s AND p.e
    WHERE r."tcp_rtt" IS NOT NULL
    GROUP BY p.i, r."tcp_rtt"
  `;
}
