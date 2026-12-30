import { isCdnHit } from "../dashboard/cdn-cache";
import type { RunProgress } from "../dashboard/engine";
import {
  clearManifestCache,
  fetchManifest,
  type FetchJson,
  type ManifestFile,
} from "../dashboard/manifest";
import { MissingCloudFileError } from "../dashboard/file-errors";
import { readColumns, readParquetRows as readRows } from "../dashboard/parquet";
import {
  assembleProjectedParquet,
  fetchProjectedRanges,
  filterRowGroupFilter,
  parquetFooterIdentity,
  planParquetProjection,
  timestampBoundsFromFooter,
  type RowGroupFilterPredicate,
} from "../dashboard/parquet-projection";
import {
  evictCachedFooters,
  readSharedParquetFooter,
} from "../dashboard/projected-read";
import {
  compactTag,
  fnv1a32,
  parseCompactTags,
  type CompactTags,
} from "../parquet-key";
import { BILLING_PART_COLUMNS, decodeBillingPart } from "./billing-part";
import {
  FOS_BILLING_PART_COLUMNS,
  decodeFosBillingPart,
  type FosBillingDay,
  type FosBillingPart,
} from "./fos-billing-part";
import type { FosUsageRow } from "../usage/summary";
import {
  OUTBOX_KINDS,
  parseTimestampMs,
  snapshotRequestedAtMs,
  type LiveStatus,
  type LogRow,
  type LogsRange,
  type LogsResult,
  type LogsStats,
  type OpsKind,
} from "./kinds";
import {
  INGEST_DAY_FOLD_PREFIX,
  OpsRangeUnsupportedError,
  clearOpsDecodedCache as clearOpsDecodedCacheBase,
  clearOpsManifestCache,
  deleteDecodedParquet,
  getCachedIngestFold,
  loadDecodedParquet,
  loadFosDeletionsFileFold,
  loadIngestFileFold,
  loadOpsManifestCached,
  setCachedIngestFold,
  sliceManifestFiles,
} from "./decoded-cache";
import {
  FOS_DELETION_COLUMNS,
  INGEST_LIFECYCLE_COLUMNS,
  createFosDeletionsFold,
  createIngestLifecycleFold,
  finalizeIngestLifecycle,
  foldFosDeletionColumns,
  foldFosDeletionRows,
  foldIngestColumns,
  foldIngestRows,
  mergeFosDeletionsFold,
  mergeIngestLifecycleFold,
  type FosDeletionEntry,
  type FosDeletionsFold,
  type IngestLifecycleFold,
  type IngestLifecycleResult,
} from "./ingest-lifecycle";

export { OpsRangeUnsupportedError };

export function clearOpsDecodedCache(): void {
  clearSettledLiveReads();
  clearOpsDecodedCacheBase();
}

export { fnv1a32 };
export type {
  FosDeletionEntry,
  IngestLifecycleResult,
  LogRow,
  LogsRange,
  LogsResult,
  LogsStats,
  OpsKind,
};
export type LogResult = LogsResult;

/**
 * Uncached ops Parquet files larger than this may use HTTP Range projection when `columns`
 * is set. Smaller files are fetched whole in a single request so they populate the persistent
 * Browser Cache API instead of paying 2–3 HTTP 206 round-trips on every load.
 */
export const OPS_PROJECTED_MIN_BYTES = 512 * 1024;
/** Initial tail probe size for large ops Parquet footers. */
export const OPS_FOOTER_PROBE_BYTES = 64 * 1024;
/** Maximum fraction of a file's bytes a projected Range read may transfer before falling back to whole-file GET. */
export const OPS_PROJECTED_MAX_RATIO = 0.5;
/** Maximum extra data Range requests allowed per projected ops Parquet file. */
export const OPS_PROJECTED_MAX_RANGES = 16;

export type OpsSource = {
  /** Optional cache partition key enabling in-memory reuse of decoded immutable ops Parquet files. */
  cacheScope?: string;
  fetchJson: FetchJson;
  fetchFile: (
    key: string,
    signal?: AbortSignal,
  ) => Promise<{ bytes: ArrayBuffer; cached: boolean; cdn?: string | null }>;
  fetchRange?: (
    file: ManifestFile,
    start: number,
    end: number,
    signal?: AbortSignal,
  ) => Promise<{ bytes: ArrayBuffer; cached: boolean; cdn?: string | null }>;
  readIngestFold?: (
    key: string,
    signal?: AbortSignal,
  ) => Promise<IngestLifecycleFold | null>;
  writeIngestFold?: (
    key: string,
    fold: IngestLifecycleFold,
    signal?: AbortSignal,
  ) => Promise<void>;
  readIngestDayFold?: (
    dir: string,
    mode: string,
    expectedSig: string,
    signal?: AbortSignal,
  ) => Promise<IngestLifecycleFold | null>;
  writeIngestDayFold?: (
    dir: string,
    mode: string,
    expectedSig: string,
    fold: IngestLifecycleFold,
    signal?: AbortSignal,
  ) => Promise<void>;
  readFosDeletionsFold?: (
    key: string,
    signal?: AbortSignal,
    etag?: string,
  ) => Promise<FosDeletionsFold | null>;
  writeFosDeletionsFold?: (
    key: string,
    fold: FosDeletionsFold,
    signal?: AbortSignal,
    etag?: string,
  ) => Promise<void>;
  cachedKeys: () => Promise<string[]>;
  evict: (key: string) => Promise<void>;
};

export function normalizeOpsColumns(
  columns: readonly string[] | undefined,
  dedupe = true,
): string[] | null {
  if (!columns || columns.length === 0) return null;
  const set = new Set<string>(columns);
  set.add("timestamp");
  if (dedupe) set.add("event_id");
  return [...set].sort();
}

function isAbortOrAuthError(err: unknown): boolean {
  if (err instanceof DOMException && err.name === "AbortError") return true;
  if (err instanceof Error) {
    if (err.name === "AbortError") return true;
    if (/\((?:401|403)\)$/.test(err.message)) return true;
  }
  return false;
}

export type ReadLogsOptions = {
  kind: OpsKind;
  from: string;
  to: string;
  serviceId?: string;
  signal?: AbortSignal;
  onProgress?: (progress: RunProgress) => void;
  /**
   * For `storage_inventory`, read newest files first and stop once the newest snapshot
   * complete by `to` (`snap-<epochSec>-...`) and any overlapping files are loaded.
   */
  latestCompleteSnapshotOnly?: boolean;
  /** Optional column subset to decode (and Range-project on large uncached files). */
  columns?: readonly string[];
  /**
   * Whether large uncached Parquet files (> `OPS_PROJECTED_MIN_BYTES`) should attempt
   * HTTP Range projection when `columns` is set (default `true`). Callers requesting
   * wide column subsets that exceed `OPS_PROJECTED_MAX_RATIO` can set `false` to avoid
   * a wasted 64 KiB footer probe round-trip before falling back to `fetchFile`.
   */
  rangeProject?: boolean;
  /** Deduplicate rows by `event_id` (default `true`). */
  dedupe?: boolean;
  /** Sort rows by `timestamp` descending, then `event_id` (default `true`). */
  sort?: boolean;
  /** Request slim live outbox rows when callers do not need full `details_json` subfields (default `false`). */
  slim?: boolean;
  /** Allow `fos_usage` reads spanning > 2 days to substitute interior closed days from `ops:fos_billing` (default `false`). */
  useFosBilling?: boolean;
};

const SNAPSHOT_CLOCK_SKEW_MS = 5 * 60_000;

function latestCompleteSnapshotCutoff(
  rows: readonly Record<string, unknown>[],
  toMs: number,
  current: { terminalTs: number; cutoffMs: number } | null = null,
): { terminalTs: number; cutoffMs: number } | null {
  let best = current;
  for (const row of rows) {
    if (row.complete !== true) continue;
    const snapshotId =
      typeof row.snapshot_id === "string" ? row.snapshot_id.trim() : "";
    if (!snapshotId) continue;
    const requestedAtMs = snapshotRequestedAtMs(snapshotId);
    if (requestedAtMs === null) continue;
    const rowTs = Number(row.timestamp);
    if (!Number.isFinite(rowTs) || rowTs >= toMs) continue;
    const terminalTs = parseTimestampMs(row.completed_at) ?? rowTs;
    if (terminalTs > toMs) continue;
    if (!best || terminalTs > best.terminalTs) {
      best = {
        terminalTs,
        cutoffMs: Math.min(requestedAtMs, rowTs) - SNAPSHOT_CLOCK_SKEW_MS,
      };
    }
  }
  return best;
}

function manifestFileEndMs(
  file: ManifestFile,
  parsed: ParsedKey | null,
): number {
  const endMs = Date.parse(file.end);
  if (Number.isFinite(endMs)) return endMs;
  if (parsed) return parsed.end * 60_000 + 60_000;
  return Number.POSITIVE_INFINITY;
}

type LivePage = {
  rows: Record<string, unknown>[];
  next_cursor: string | null;
  truncated?: boolean;
  truncation_reason?: string | null;
  status?: LiveStatus;
};

type MultiLivePage = {
  rows_by_kind?: Record<string, Record<string, unknown>[]>;
  next_cursor: string | null;
  truncated?: boolean;
  truncation_reason?: string | null;
  status?: LiveStatus;
};

type LiveReadResult = {
  rows: Record<string, unknown>[];
  status: LiveStatus | null;
  truncated: boolean;
  truncationReasons: string[];
};

const LIVE_LIMIT = 2000;
const LIVE_SOURCE_CURSOR = "source-v1";
const LIVE_CACHE_CURSOR = "cache-v1";
const CACHE_KINDS = ["fos_usage", "api_telemetry", "platform_errors"] as const;
const MAX_LIVE_RESTARTS = 2;
const MAX_LIVE_PAGES = 50;

function isOutboxKind(kind: OpsKind): boolean {
  return (OUTBOX_KINDS as readonly OpsKind[]).includes(kind);
}

function appendTruncationReason(reasons: string[], reason: unknown): void {
  if (typeof reason === "string" && reason.length > 0 && !reasons.includes(reason)) {
    reasons.push(reason);
  }
}
export const OPS_FETCH_CONCURRENCY = 32;
const CONCURRENCY = OPS_FETCH_CONCURRENCY;
const MINUTE_MS = 60_000;
const DAY_MS = 86_400_000;

const KEY_PATTERN =
  /^(.*\/year=(\d{4})\/month=(\d{2})\/day=(\d{2})\/)(?:hour=(\d{2})\/)?(?:window=(\d+)-(\d+)-[^/]*-n(\d+)|compact=(\d+)-(\d+)-c(\d+)-n(\d+)(?:-([^/]*))?)\.parquet$/;

type ParsedKey = {
  dir: string;
  spanFrom: number;
  spanTo: number;
  kind: "window" | "compact";
  start: number;
  end: number;
  sources: number;
  rows: number;
  /** null for windows and legacy untagged compacts. */
  tags?: CompactTags | null;
  malformed?: boolean;
  fileName: string;
  wideTag?: string;
};

function namesWindow(tags: CompactTags, w: ParsedKey): boolean {
  if (!tags.wide) return tags.tags.has(compactTag(w.fileName, false));
  w.wideTag ??= compactTag(w.fileName, true);
  return tags.tags.has(w.wideTag);
}

function folderOf(key: string): string {
  const slash = key.lastIndexOf("/");
  return slash === -1 ? "" : key.slice(0, slash + 1);
}

type IndexedCompact = { file: ManifestFile; parsed: ParsedKey };

function computeCompactSupersession(validCompacts: readonly IndexedCompact[]) {
  const byFolder = new Map<string, IndexedCompact[]>();
  for (const entry of validCompacts) {
    const folder = folderOf(entry.file.key);
    const list = byFolder.get(folder) ?? [];
    list.push(entry);
    byFolder.set(folder, list);
  }
  const replacedBy = new Map<string, IndexedCompact[]>();
  const childrenOf = new Map<string, string[]>();
  const supersededKeys = new Set<string>();
  for (const entries of byFolder.values()) {
    if (entries.length < 2) continue;
    for (const child of entries) {
      if (!child.parsed.tags) continue;
      const replaced: IndexedCompact[] = [];
      for (const other of entries) {
        if (other.file.key === child.file.key) continue;
        if (namesWindow(child.parsed.tags, other.parsed)) {
          replaced.push(other);
          supersededKeys.add(other.file.key);
          const list = childrenOf.get(other.file.key) ?? [];
          list.push(child.file.key);
          childrenOf.set(other.file.key, list);
        }
      }
      if (replaced.length > 0) replacedBy.set(child.file.key, replaced);
    }
  }
  const activeCompacts = validCompacts.filter((entry) => !supersededKeys.has(entry.file.key));
  const supersededCompacts = validCompacts.filter((entry) => supersededKeys.has(entry.file.key));
  const byKey = new Map(supersededCompacts.map((entry) => [entry.file.key, entry]));
  const expandCoveredCompacts = (compactKey: string): IndexedCompact[] => {
    const out: IndexedCompact[] = [];
    const seen = new Set<string>([compactKey]);
    const stack = [...(replacedBy.get(compactKey) ?? [])];
    while (stack.length > 0) {
      const parent = stack.pop()!;
      if (seen.has(parent.file.key)) continue;
      seen.add(parent.file.key);
      out.push(parent);
      for (const grandparent of replacedBy.get(parent.file.key) ?? []) {
        if (!seen.has(grandparent.file.key)) stack.push(grandparent);
      }
    }
    return out;
  };
  const fallbackCompacts = async (
    coveredCompacts: ReadonlySet<string>,
    loadCompact: (entry: IndexedCompact) => Promise<void>,
    signal?: AbortSignal,
  ) => {
    const pending = new Set(supersededCompacts.map((entry) => entry.file.key));
    while (pending.size > 0) {
      const batch: IndexedCompact[] = [];
      for (const key of pending) {
        if (coveredCompacts.has(key)) {
          pending.delete(key);
          continue;
        }
        const children = childrenOf.get(key) ?? [];
        if (children.every((childKey) => !pending.has(childKey))) {
          batch.push(byKey.get(key)!);
        }
      }
      if (batch.length === 0) break;
      for (const entry of batch) pending.delete(entry.file.key);
      await mapLimit(
        batch,
        async (entry) => {
          if (coveredCompacts.has(entry.file.key)) return;
          await loadCompact(entry);
        },
        signal,
      );
    }
  };
  return { activeCompacts, supersededCompacts, expandCoveredCompacts, fallbackCompacts };
}

function parseKey(key: string): ParsedKey | null {
  const m = KEY_PATTERN.exec(key);
  if (!m) return null;
  const day = Date.UTC(Number(m[2]), Number(m[3]) - 1, Number(m[4]));
  const hour = m[5] === undefined ? null : Number(m[5]);
  const spanFrom = hour === null ? day : day + hour * 3_600_000;
  const spanTo = spanFrom + (hour === null ? 86_400_000 : 3_600_000);
  const isWindow = m[6] !== undefined;
  const sources = isWindow ? 1 : Number(m[11]);
  const tagText = isWindow ? undefined : m[13];
  const tags =
    isWindow || tagText === undefined
      ? null
      : parseCompactTags(tagText, sources);
  return {
    dir: m[1],
    fileName: key.slice(key.lastIndexOf("/") + 1),
    tags,
    malformed: tagText !== undefined && tags === null,
    spanFrom,
    spanTo,
    kind: isWindow ? "window" : "compact",
    start: Number(isWindow ? m[6] : m[9]),
    end: Number(isWindow ? m[7] : m[10]),
    sources,
    rows: Number(isWindow ? m[8] : m[12]),
  };
}

async function readLiveUncoalesced(
  source: OpsSource,
  kind: OpsKind,
  fromMs: number,
  signal?: AbortSignal,
  slim = false,
): Promise<LiveReadResult> {
  let rows: Record<string, unknown>[] = [];
  let status: LiveStatus | null = null;
  let truncated = false;
  let truncationReasons: string[] = [];
  const sourceWalk = isOutboxKind(kind);
  const cacheWalk = (CACHE_KINDS as readonly OpsKind[]).includes(kind);
  let cursor: string | null = sourceWalk
    ? LIVE_SOURCE_CURSOR
    : cacheWalk
      ? LIVE_CACHE_CURSOR
      : null;
  let seen = new Set<string>();
  let restarts = 0;
  for (let page = 0; page < MAX_LIVE_PAGES; page++) {
    const params = new URLSearchParams({
      since: String(fromMs),
      limit: String(LIVE_LIMIT),
    });
    if (cursor) params.set("cursor", cursor);
    if (slim) params.set("slim", "1");
    let body: LivePage;
    try {
      body = (await source.fetchJson(
        `/api/logs/${kind}/live?${params}`,
        signal,
      )) as LivePage;
    } catch (error) {
      // 409: an outbox record this cursor was mid-way through was rewritten.
      // The sources are small; walk them again from the start.
      if (
        sourceWalk &&
        restarts < MAX_LIVE_RESTARTS &&
        error instanceof Error &&
        /\(409\)$/.test(error.message)
      ) {
        restarts += 1;
        rows = [];
        seen = new Set();
        truncated = false;
        truncationReasons = [];
        cursor = LIVE_SOURCE_CURSOR;
        continue;
      }
      throw error;
    }
    rows.push(...body.rows);
    status ??= body.status ?? null;
    if (body.truncated) truncated = true;
    appendTruncationReason(truncationReasons, body.truncation_reason);
    cursor = body.next_cursor;
    if (!cursor) return { rows, status, truncated, truncationReasons };
    if (seen.has(cursor)) throw new Error("Live log cursor repeated");
    seen.add(cursor);
  }
  appendTruncationReason(truncationReasons, "page_limit");
  return { rows, status, truncated: true, truncationReasons };
}

async function readLiveMultiUncoalesced(
  source: OpsSource,
  kinds: readonly OpsKind[],
  fromMs: number,
  signal?: AbortSignal,
  slim = false,
): Promise<Map<OpsKind, LiveReadResult> | null> {
  const initRows = () =>
    new Map<OpsKind, Record<string, unknown>[]>(kinds.map((kind) => [kind, []]));
  let rowsByKind = initRows();
  let status: LiveStatus | null = null;
  let truncated = false;
  let truncationReasons: string[] = [];
  let cursor: string = LIVE_SOURCE_CURSOR;
  let seen = new Set<string>();
  let restarts = 0;
  for (let page = 0; page < MAX_LIVE_PAGES; page++) {
    const params = new URLSearchParams({
      kinds: kinds.join(","),
      since: String(fromMs),
      limit: String(LIVE_LIMIT),
      cursor,
    });
    if (slim) params.set("slim", "1");
    let body: MultiLivePage;
    try {
      body = (await source.fetchJson(
        `/api/logs/live?${params}`,
        signal,
      )) as MultiLivePage;
    } catch (error) {
      if (
        page === 0 &&
        error instanceof Error &&
        /\(404\)$/.test(error.message)
      ) {
        return null;
      }
      if (
        restarts < MAX_LIVE_RESTARTS &&
        error instanceof Error &&
        /\(409\)$/.test(error.message)
      ) {
        restarts += 1;
        rowsByKind = initRows();
        seen = new Set();
        truncated = false;
        truncationReasons = [];
        cursor = LIVE_SOURCE_CURSOR;
        continue;
      }
      throw error;
    }
    const grouped = body.rows_by_kind ?? {};
    for (const kind of kinds) {
      const part = grouped[kind];
      if (Array.isArray(part) && part.length > 0) {
        rowsByKind.get(kind)!.push(...part);
      }
    }
    status ??= body.status ?? null;
    if (body.truncated) truncated = true;
    appendTruncationReason(truncationReasons, body.truncation_reason);
    const nextCursor = body.next_cursor;
    if (!nextCursor) {
      return new Map(
        kinds.map((kind) => [
          kind,
          {
            rows: rowsByKind.get(kind)!,
            status,
            truncated,
            truncationReasons: [...truncationReasons],
          },
        ]),
      );
    }
    if (seen.has(nextCursor)) throw new Error("Live log cursor repeated");
    seen.add(nextCursor);
    cursor = nextCursor;
  }
  appendTruncationReason(truncationReasons, "page_limit");
  return new Map(
    kinds.map((kind) => [
      kind,
      {
        rows: rowsByKind.get(kind)!,
        status,
        truncated: true,
        truncationReasons: [...truncationReasons],
      },
    ]),
  );
}

type InFlightLiveRead = {
  scopeKey: string;
  fromMs: number;
  slim: boolean;
  gen: number;
  controller: AbortController;
  users: number;
  settled: boolean;
  leave?: (reason?: unknown) => void;
  promise: Promise<LiveReadResult>;
};

type MultiBatchEntry = InFlightLiveRead & {
  kind: OpsKind;
  resolve: (result: LiveReadResult) => void;
  reject: (err: unknown) => void;
};

type PendingMultiBatch = {
  key: string;
  source: OpsSource;
  gen: number;
  controller: AbortController;
  dispatched: boolean;
  finished: boolean;
  entries: Map<OpsKind, MultiBatchEntry>;
};

type SettledLiveRead = {
  scopeKey: string;
  fromMs: number;
  slim: boolean;
  at: number;
  result: LiveReadResult;
};

const LIVE_READ_TTL_MS = 15_000;
const MAX_SETTLED_LIVE_READS = 32;
const inFlightLiveReads = new Set<InFlightLiveRead>();
const pendingMultiBatches = new Map<string, PendingMultiBatch>();
const settledLiveReads = new Map<string, SettledLiveRead>();
let liveCacheGeneration = 0;

function totalBatchUsers(batch: PendingMultiBatch): number {
  let total = 0;
  for (const entry of batch.entries.values()) total += entry.users;
  return total;
}

function settleBatchOk(
  batch: PendingMultiBatch,
  entry: MultiBatchEntry,
  result: LiveReadResult,
  fetchedFromMs: number,
  fetchedSlim: boolean,
): void {
  entry.settled = true;
  inFlightLiveReads.delete(entry);
  if (
    !result.truncated &&
    !batch.controller.signal.aborted &&
    batch.gen === liveCacheGeneration
  ) {
    storeSettledLiveRead(entry.scopeKey, fetchedFromMs, result, fetchedSlim);
  }
  entry.resolve(sliceLiveResult(result, fetchedFromMs, entry.fromMs));
}

function settleBatchErr(entry: MultiBatchEntry, err: unknown): void {
  entry.settled = true;
  inFlightLiveReads.delete(entry);
  entry.reject(err);
}

function flushMultiBatch(batch: PendingMultiBatch): void {
  if (batch.dispatched) return;
  batch.dispatched = true;
  pendingMultiBatches.delete(batch.key);
  const active = [...batch.entries.values()]
    .filter((entry) => entry.users > 0)
    .sort((a, b) => a.kind.localeCompare(b.kind));
  batch.entries = new Map(active.map((entry) => [entry.kind, entry]));
  if (active.length === 0) {
    batch.finished = true;
    return;
  }
  if (active.length === 1) {
    const [only] = active;
    readLiveUncoalesced(
      batch.source,
      only.kind,
      only.fromMs,
      batch.controller.signal,
      only.slim,
    )
      .then(
        (result) => {
          batch.finished = true;
          settleBatchOk(batch, only, result, only.fromMs, only.slim);
        },
        (err: unknown) => {
          batch.finished = true;
          settleBatchErr(only, err);
        },
      );
    return;
  }
  const kinds = active.map((entry) => entry.kind);
  const minFromMs = Math.min(...active.map((entry) => entry.fromMs));
  // Compute only trims `details_json` on `cron_runs`; non-cron entries never block `slim=1`.
  const batchSlim = active.every((entry) => entry.kind !== "cron_runs" || entry.slim);
  for (const entry of active) {
    if (entry.kind === "cron_runs") entry.slim = batchSlim;
  }
  readLiveMultiUncoalesced(
    batch.source,
    kinds,
    minFromMs,
    batch.controller.signal,
    batchSlim,
  )
    .then(
      async (results) => {
        if (results) {
          batch.finished = true;
          for (const entry of active) {
            const effectiveSlim = entry.kind === "cron_runs" ? batchSlim : false;
            settleBatchOk(batch, entry, results.get(entry.kind)!, minFromMs, effectiveSlim);
          }
          return;
        }
        if (batch.controller.signal.aborted) {
          batch.finished = true;
          const reason =
            batch.controller.signal.reason ?? new DOMException("Aborted", "AbortError");
          for (const entry of active) settleBatchErr(entry, reason);
          return;
        }
        // Older Compute without /api/logs/live: fall back to single-kind endpoints.
        let remaining = active.length;
        await Promise.all(
          active.map((entry) =>
            readLiveUncoalesced(
              batch.source,
              entry.kind,
              entry.fromMs,
              batch.controller.signal,
              entry.slim,
            ).then(
              (result) => {
                remaining -= 1;
                if (remaining === 0) batch.finished = true;
                settleBatchOk(batch, entry, result, entry.fromMs, entry.slim);
              },
              (err: unknown) => {
                remaining -= 1;
                if (remaining === 0) batch.finished = true;
                settleBatchErr(entry, err);
              },
            ),
          ),
        );
      },
      (err: unknown) => {
        batch.finished = true;
        for (const entry of active) settleBatchErr(entry, err);
      },
    );
}

function enqueueOutboxLiveRead(
  source: OpsSource,
  kind: OpsKind,
  scopeKey: string,
  fromMs: number,
  slim: boolean,
): InFlightLiveRead {
  const batchKey = `${source.cacheScope}\0${liveCacheGeneration}`;
  let batch = pendingMultiBatches.get(batchKey);
  if (!batch) {
    batch = {
      key: batchKey,
      source,
      gen: liveCacheGeneration,
      controller: new AbortController(),
      dispatched: false,
      finished: false,
      entries: new Map(),
    };
    pendingMultiBatches.set(batchKey, batch);
    const scheduled = batch;
    queueMicrotask(() => flushMultiBatch(scheduled));
  }
  const existing = batch.entries.get(kind);
  if (existing) {
    if (fromMs < existing.fromMs) existing.fromMs = fromMs;
    if (!slim && existing.slim) existing.slim = false;
    return existing;
  }
  let resolve!: (result: LiveReadResult) => void;
  let reject!: (err: unknown) => void;
  const promise = new Promise<LiveReadResult>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  const activeBatch = batch;
  const entry: MultiBatchEntry = {
    kind,
    scopeKey,
    fromMs,
    slim,
    gen: batch.gen,
    controller: batch.controller,
    users: 0,
    settled: false,
    promise,
    resolve,
    reject,
    leave: (reason?: unknown) => {
      if (!activeBatch.dispatched) {
        entry.settled = true;
        inFlightLiveReads.delete(entry);
        activeBatch.entries.delete(kind);
        if (activeBatch.entries.size === 0) {
          pendingMultiBatches.delete(activeBatch.key);
        }
        return;
      }
      entry.settled = true;
      inFlightLiveReads.delete(entry);
      if (!activeBatch.finished && totalBatchUsers(activeBatch) === 0) {
        activeBatch.controller.abort(
          reason ?? new DOMException("Aborted", "AbortError"),
        );
      }
    },
  };
  batch.entries.set(kind, entry);
  inFlightLiveReads.add(entry);
  return entry;
}

function clearSettledLiveReads(): void {
  liveCacheGeneration += 1;
  settledLiveReads.clear();
}

function findSettledLiveRead(
  scopeKey: string,
  fromMs: number,
  wantSlim = false,
): SettledLiveRead | null {
  const now = Date.now();
  let bestKey: string | null = null;
  let best: SettledLiveRead | null = null;
  for (const [key, entry] of settledLiveReads) {
    if (now - entry.at >= LIVE_READ_TTL_MS) {
      settledLiveReads.delete(key);
      continue;
    }
    if (entry.scopeKey !== scopeKey || entry.fromMs > fromMs) continue;
    if (!wantSlim && entry.slim) continue;
    if (
      !best ||
      entry.fromMs > best.fromMs ||
      (entry.fromMs === best.fromMs && best.slim && !entry.slim)
    ) {
      bestKey = key;
      best = entry;
    }
  }
  if (best && bestKey !== null) {
    settledLiveReads.delete(bestKey);
    settledLiveReads.set(bestKey, best);
  }
  return best;
}

function storeSettledLiveRead(
  scopeKey: string,
  fromMs: number,
  result: LiveReadResult,
  slim = false,
): void {
  const key = `${scopeKey}\0${fromMs}\0${slim ? 1 : 0}`;
  if (!slim) settledLiveReads.delete(`${scopeKey}\0${fromMs}\0${1}`);
  settledLiveReads.delete(key);
  while (settledLiveReads.size >= MAX_SETTLED_LIVE_READS) {
    const oldest = settledLiveReads.keys().next().value;
    if (oldest === undefined) break;
    settledLiveReads.delete(oldest);
  }
  settledLiveReads.set(key, { scopeKey, fromMs, slim, at: Date.now(), result });
}

function sliceLiveResult(
  result: LiveReadResult,
  sourceFromMs: number,
  fromMs: number,
): LiveReadResult {
  if (sourceFromMs === fromMs) return result;
  return {
    rows: result.rows.filter((row) => {
      const ts = parseTimestampMs(row.timestamp);
      return ts !== null && ts >= fromMs;
    }),
    status: result.status,
    truncated: result.truncated,
    truncationReasons: result.truncated ? [...result.truncationReasons] : [],
  };
}

function joinInFlightLiveRead(
  entry: InFlightLiveRead,
  signal: AbortSignal | undefined,
): Promise<LiveReadResult> {
  if (signal?.aborted) {
    return Promise.reject(
      signal.reason ?? new DOMException("Aborted", "AbortError"),
    );
  }
  entry.users += 1;
  let left = false;
  const leave = () => {
    if (left) return;
    left = true;
    entry.users -= 1;
    if (entry.users === 0) {
      if (entry.leave) {
        entry.leave(signal?.reason);
      } else if (!entry.settled) {
        inFlightLiveReads.delete(entry);
        entry.controller.abort(
          signal?.reason ?? new DOMException("Aborted", "AbortError"),
        );
      }
    }
  };
  return new Promise<LiveReadResult>((resolve, reject) => {
    const onAbort = () => {
      leave();
      reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    entry.promise.then(
      (value) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        resolve(value);
      },
      (err: unknown) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        reject(err);
      },
    );
  });
}

async function readLive(
  source: OpsSource,
  kind: OpsKind,
  fromMs: number,
  signal?: AbortSignal,
  slim = false,
): Promise<LiveReadResult> {
  if (!source.cacheScope || !Number.isFinite(fromMs)) {
    return readLiveUncoalesced(source, kind, fromMs, signal, slim);
  }
  if (signal?.aborted) {
    return Promise.reject(
      signal.reason ?? new DOMException("Aborted", "AbortError"),
    );
  }
  const scopeKey = `${source.cacheScope}\0${kind}`;
  const settled = findSettledLiveRead(scopeKey, fromMs, slim);
  if (settled) {
    return sliceLiveResult(settled.result, settled.fromMs, fromMs);
  }
  // A narrower caller can reuse an in-flight or settled wider-or-equal read when it is
  // complete (not truncated); a wider caller can never reuse a narrower read
  // because the server drops rows older than `since`.
  let best: InFlightLiveRead | null = null;
  for (const entry of inFlightLiveReads) {
    if (
      entry.settled ||
      entry.controller.signal.aborted ||
      entry.scopeKey !== scopeKey ||
      entry.fromMs > fromMs ||
      (!slim && entry.slim)
    ) {
      continue;
    }
    if (
      !best ||
      entry.fromMs > best.fromMs ||
      (entry.fromMs === best.fromMs && best.slim && !entry.slim)
    ) {
      best = entry;
    }
  }
  if (best) {
    const result = await joinInFlightLiveRead(best, signal);
    if (best.fromMs === fromMs) return result;
    if (!result.truncated) {
      return sliceLiveResult(result, best.fromMs, fromMs);
    }
    signal?.throwIfAborted();
    return readLiveUncoalesced(source, kind, fromMs, signal, slim);
  }
  if (isOutboxKind(kind)) {
    const created = enqueueOutboxLiveRead(source, kind, scopeKey, fromMs, slim);
    const result = await joinInFlightLiveRead(created, signal);
    return created.fromMs === fromMs
      ? result
      : sliceLiveResult(result, created.fromMs, fromMs);
  }
  const controller = new AbortController();
  const created: InFlightLiveRead = {
    scopeKey,
    fromMs,
    slim,
    gen: liveCacheGeneration,
    controller,
    users: 0,
    settled: false,
    promise: undefined as unknown as Promise<LiveReadResult>,
  };
  created.promise = readLiveUncoalesced(
    source,
    kind,
    fromMs,
    controller.signal,
    slim,
  )
    .then((result) => {
      if (
        !result.truncated &&
        !controller.signal.aborted &&
        created.gen === liveCacheGeneration
      ) {
        storeSettledLiveRead(scopeKey, fromMs, result, slim);
      }
      return result;
    })
    .finally(() => {
      created.settled = true;
      inFlightLiveReads.delete(created);
    });
  inFlightLiveReads.add(created);
  return joinInFlightLiveRead(created, signal);
}

export async function prefetchLive(
  source: OpsSource,
  kind: OpsKind,
  fromMs: number,
  signal?: AbortSignal,
): Promise<void> {
  if (!source.cacheScope || !Number.isFinite(fromMs)) return;
  await readLive(source, kind, fromMs, signal);
}

async function mapLimit<T>(
  items: T[],
  fn: (item: T) => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      signal?.throwIfAborted();
      await fn(items[next++]);
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(CONCURRENCY, items.length) }, worker),
  );
}

type ProjectedParquetFetch =
  | { kind: "empty"; numRows: number; minTs?: number; maxTs?: number }
  | { kind: "bytes"; bytes: ArrayBuffer; wholeFile?: boolean; totalRows?: number; minTs?: number; maxTs?: number };

async function fetchParquetWithOptionalRange(params: {
  source: OpsSource;
  file: ManifestFile;
  requestedColumns: readonly string[] | null;
  cachedKeys: ReadonlySet<string>;
  rangeProject: boolean;
  minBytes?: number;
  maxRatio?: number;
  footerProbeBytes?: number;
  rowGroupFilters?: readonly RowGroupFilterPredicate[];
  secondaryPass?: boolean;
  stats: LogsStats;
  progress: RunProgress;
  onProgress?: (progress: RunProgress) => void;
  loadSignal?: AbortSignal;
}): Promise<ProjectedParquetFetch> {
  const {
    source,
    file,
    requestedColumns,
    cachedKeys,
    rangeProject,
    minBytes,
    maxRatio,
    footerProbeBytes,
    rowGroupFilters,
    secondaryPass,
    stats,
    progress,
    onProgress,
    loadSignal,
  } = params;
  const recordRead = (
    wasCached: boolean,
    sawCdnHit: boolean,
    cachedBytes: number,
    downloadedBytes: number,
  ) => {
    if (!secondaryPass) {
      if (wasCached) stats.cached++;
      if (sawCdnHit) stats.cdnHits++;
      stats.read++;
      if (wasCached) progress.cached++;
      progress.done++;
    }
    progress.cachedBytes += cachedBytes;
    progress.downloadedBytes += downloadedBytes;
    onProgress?.({ ...progress });
  };

  if (
    rangeProject &&
    requestedColumns !== null &&
    source.fetchRange &&
    file.size > (minBytes ?? OPS_PROJECTED_MIN_BYTES) &&
    !cachedKeys.has(file.key)
  ) {
    try {
      let anyNetwork = false;
      let anyCdnHit = false;
      let downloaded = 0;
      let cachedBytes = 0;
      const fetchRangeBytes = async (
        start: number,
        end: number,
        signal: AbortSignal | undefined = loadSignal,
      ) => {
        const part = await source.fetchRange!(file, start, end, signal);
        if (part.cached) {
          cachedBytes += part.bytes.byteLength;
        } else {
          anyNetwork = true;
          downloaded += part.bytes.byteLength;
        }
        if (isCdnHit(part.cdn)) anyCdnHit = true;
        return part.bytes;
      };
      const maxProbe = footerProbeBytes ?? OPS_FOOTER_PROBE_BYTES;
      const probeBytes = Math.min(
        maxProbe,
        Math.max(16 * 1024, Math.floor(file.size / (footerProbeBytes ? 8 : 4))),
      );
      const footerKey = parquetFooterIdentity(source.cacheScope, file);
      const { footer, fromCache } = await readSharedParquetFooter({
        fileKey: file.key,
        size: file.size,
        footerKey,
        fetchRange: (start, end, sharedSignal) => fetchRangeBytes(start, end, sharedSignal),
        signal: loadSignal,
        canPersist: () => !loadSignal?.aborted && Boolean(file.etag),
        cacheInMemory: Boolean(source.cacheScope && file.etag),
        probeBytes,
        knownFooterLen: file.footer_len,
      });
      if (fromCache && footer.tail) {
        cachedBytes += footer.tail.bytes.byteLength;
      }
      const keepRowGroup = rowGroupFilters && rowGroupFilters.length > 0
        ? filterRowGroupFilter(footer.metadata, rowGroupFilters)
        : undefined;
      const projection = planParquetProjection(footer, new Set(requestedColumns), keepRowGroup);
      const tailStart = footer.tail?.start ?? file.size;
      const extraRanges = projection.ranges.filter((r) => r.start < tailStart);
      const extraBytes = extraRanges.reduce(
        (sum, r) => sum + (Math.min(r.end, tailStart) - r.start),
        0,
      );
      const tailBytes = footer.tail ? footer.tail.bytes.byteLength : 0;
      const tsBounds = timestampBoundsFromFooter(footer.metadata);
      const tsMeta = tsBounds ? { minTs: tsBounds.minTs, maxTs: tsBounds.maxTs } : {};
      if (projection.chunks.length === 0) {
        recordRead(!anyNetwork, anyCdnHit, cachedBytes, downloaded);
        return { kind: "empty", numRows: Number(footer.metadata.num_rows), ...tsMeta };
      }
      if (
        extraBytes + tailBytes < file.size * (maxRatio ?? OPS_PROJECTED_MAX_RATIO) &&
        extraRanges.length <= OPS_PROJECTED_MAX_RANGES
      ) {
        const rangeBytes = await fetchProjectedRanges(projection, fetchRangeBytes);
        const projected = assembleProjectedParquet(projection, rangeBytes);
        recordRead(!anyNetwork, anyCdnHit, cachedBytes, downloaded);
        return {
          kind: "bytes",
          bytes: projected,
          wholeFile: false,
          totalRows: Number(footer.metadata.num_rows),
          ...tsMeta,
        };
      }
      const tail = footer.tail;
      if (
        tail &&
        tail.start > 0 &&
        tail.start < file.size &&
        tail.bytes.byteLength === file.size - tail.start
      ) {
        const head = await fetchRangeBytes(0, tail.start);
        if (head.byteLength === tail.start) {
          const whole = new Uint8Array(file.size);
          whole.set(new Uint8Array(head), 0);
          whole.set(new Uint8Array(tail.bytes), tail.start);
          recordRead(!anyNetwork, anyCdnHit, cachedBytes, downloaded);
          return { kind: "bytes", bytes: whole.buffer, wholeFile: true };
        }
      }
    } catch (err) {
      if (loadSignal?.aborted || isAbortOrAuthError(err)) throw err;
      if (file.etag) evictCachedFooters(file.key);
    }
  }
  const { bytes, cached, cdn } = await source.fetchFile(file.key, loadSignal);
  recordRead(
    cached,
    isCdnHit(cdn),
    cached ? bytes.byteLength : 0,
    cached ? 0 : bytes.byteLength,
  );
  return { kind: "bytes", bytes, wholeFile: true };
}

export async function readLogs(
  source: OpsSource,
  options: ReadLogsOptions,
): Promise<LogsResult>;
export async function readLogs(
  source: OpsSource,
  kind: OpsKind,
  range: LogsRange,
  options?: {
    signal?: AbortSignal;
    latestCompleteSnapshotOnly?: boolean;
    columns?: readonly string[];
    rangeProject?: boolean;
    dedupe?: boolean;
    sort?: boolean;
    slim?: boolean;
    useFosBilling?: boolean;
  },
): Promise<LogsResult>;
export async function readLogs(
  source: OpsSource,
  kindOrOptions: OpsKind | ReadLogsOptions,
  rangeArg?: LogsRange,
  optionsArg: {
    signal?: AbortSignal;
    latestCompleteSnapshotOnly?: boolean;
    columns?: readonly string[];
    rangeProject?: boolean;
    dedupe?: boolean;
    sort?: boolean;
    slim?: boolean;
    useFosBilling?: boolean;
  } = {},
): Promise<LogsResult> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await readLogsPass(source, kindOrOptions, rangeArg, optionsArg);
    } catch (error) {
      if (!(error instanceof MissingCloudFileError) || attempt >= 1) throw error;
      clearManifestCache();
      clearOpsManifestCache();
    }
  }
}

async function readLogsPass(
  source: OpsSource,
  kindOrOptions: OpsKind | ReadLogsOptions,
  rangeArg?: LogsRange,
  optionsArg: {
    signal?: AbortSignal;
    latestCompleteSnapshotOnly?: boolean;
    columns?: readonly string[];
    rangeProject?: boolean;
    dedupe?: boolean;
    sort?: boolean;
    slim?: boolean;
    useFosBilling?: boolean;
  } = {},
): Promise<LogsResult> {
  const kind: OpsKind =
    typeof kindOrOptions === "string" ? kindOrOptions : kindOrOptions.kind;
  const range: LogsRange =
    typeof kindOrOptions === "string"
      ? rangeArg!
      : { from: kindOrOptions.from, to: kindOrOptions.to };
  const signal =
    typeof kindOrOptions === "string" ? optionsArg.signal : kindOrOptions.signal;
  const onProgress = typeof kindOrOptions === "string" ? undefined : kindOrOptions.onProgress;
  const latestCompleteSnapshotOnly =
    typeof kindOrOptions === "string"
      ? optionsArg.latestCompleteSnapshotOnly === true
      : kindOrOptions.latestCompleteSnapshotOnly === true;
  const rangeProject =
    typeof kindOrOptions === "string"
      ? optionsArg.rangeProject !== false
      : kindOrOptions.rangeProject !== false;
  const dedupe =
    typeof kindOrOptions === "string"
      ? optionsArg.dedupe !== false
      : kindOrOptions.dedupe !== false;
  const sort =
    typeof kindOrOptions === "string"
      ? optionsArg.sort !== false
      : kindOrOptions.sort !== false;
  const slim =
    typeof kindOrOptions === "string"
      ? optionsArg.slim === true
      : kindOrOptions.slim === true;
  const rawUseFosBilling =
    typeof kindOrOptions === "string"
      ? optionsArg.useFosBilling === true
      : kindOrOptions.useFosBilling === true;
  const rawColumns =
    typeof kindOrOptions === "string" ? optionsArg.columns : kindOrOptions.columns;
  const requestedColumns = normalizeOpsColumns(rawColumns, dedupe);
  const columnsKey = requestedColumns ? requestedColumns.join(",") : "*";
  const progress: RunProgress = {
    phase: "cache", cached: 0, toFetch: 0, toDecode: 0, done: 0,
    downloadedBytes: 0, cachedBytes: 0,
  };
  const fromMs = Date.parse(range.from);
  const toMs = Date.parse(range.to);
  const useFosBilling =
    kind === "fos_usage" &&
    rawUseFosBilling &&
    Number.isFinite(toMs - fromMs) &&
    toMs - fromMs > 2 * DAY_MS;
  const stats: LogsStats = {
    listed: 0,
    read: 0,
    cached: 0,
    cdnHits: 0,
    skippedCovered: 0,
    ignoredCompact: 0,
    evicted: 0,
    liveRows: 0,
  };
  const [live, manifest, cachedKeyList, summaryListing] = await Promise.all([
    readLive(source, kind, fromMs, signal, slim),
    fetchOpsManifest(source.fetchJson, kind, range.from, range.to, signal, source.cacheScope),
    source.cachedKeys(),
    useFosBilling
      ? fetchOpsManifest(source.fetchJson, "fos_billing", range.from, range.to, signal, source.cacheScope)
          .then((listing) => (listing.complete ? listing.files : null))
          .catch((error) => {
            if (signal?.aborted) throw error;
            console.warn("fla: fos billing summary listing failed; reading the ledger", error);
            return null;
          })
      : Promise.resolve(null),
  ]);
  if (!manifest.complete) {
    throw new Error(
      "The file manifest for this range is incomplete; choose a shorter range.",
    );
  }
  stats.listed = manifest.files.length;

  const summaryFiles = summaryListing ?? [];
  const listed = new Set([...manifest.files, ...summaryFiles].map((file) => file.key));
  const evictPrefixes = [
    `processed/ops/${kind}/`,
    ...(useFosBilling && summaryListing ? ["processed/ops/fos_billing/"] : []),
  ];
  const cachedKeys = new Set(cachedKeyList);
  const evictions = [...cachedKeys].filter((key) => {
    if (listed.has(key) || !evictPrefixes.some((prefix) => key.startsWith(prefix)))
      return false;
    const parsed = parseKey(key);
    return !!parsed && parsed.spanFrom < toMs && parsed.spanTo > fromMs;
  });
  await Promise.all(
    evictions.map(async (key) => {
      if (source.cacheScope) {
        deleteDecodedParquet(source.cacheScope, key);
      }
      await source.evict(key);
    }),
  );
  stats.evicted = evictions.length;

  const fileChunks: Record<string, unknown>[][] = [];
  let billingRows: FosUsageRow[] = [];
  const fetchAndDecode = async (
    file: ManifestFile,
    loadSignal?: AbortSignal,
  ): Promise<Record<string, unknown>[]> => {
    const fetched = await fetchParquetWithOptionalRange({
      source,
      file,
      requestedColumns,
      cachedKeys,
      rangeProject,
      stats,
      progress,
      onProgress,
      loadSignal,
    });
    if (fetched.kind === "empty") {
      return Array.from({ length: fetched.numRows }, () => ({}));
    }
    return readRows(fetched.bytes, requestedColumns ?? undefined);
  };
  const load = async (file: ManifestFile) => {
    if (!source.cacheScope) {
      return fetchAndDecode(file, signal);
    }
    const { rows, coalesced } = await loadDecodedParquet(
      source.cacheScope,
      file.key,
      columnsKey,
      (sharedSignal) => fetchAndDecode(file, sharedSignal),
      signal,
    );
    if (coalesced) {
      stats.cached++;
      stats.read++;
      progress.cached++;
      progress.done++;
      onProgress?.({ ...progress });
    }
    return rows;
  };

  const windows = new Map<
    string,
    { file: ManifestFile; parsed: ParsedKey }[]
  >();
  const compacts: { file: ManifestFile; parsed: ParsedKey }[] = [];
  const plain: ManifestFile[] = [];
  for (const file of manifest.files) {
    const parsed = parseKey(file.key);
    if (!parsed) plain.push(file);
    else if (parsed.kind === "compact") compacts.push({ file, parsed });
    else {
      const list = windows.get(parsed.dir) ?? [];
      list.push({ file, parsed });
      windows.set(parsed.dir, list);
    }
  }

  const covered = new Set<string>();
  const coveredCompacts = new Set<string>();
  const coveredBy = (parsed: ParsedKey) =>
    (windows.get(parsed.dir) ?? []).filter(({ parsed: w }) =>
      parsed.tags
        ? namesWindow(parsed.tags, w)
        : w.start >= parsed.start && w.start <= parsed.end,
    );
  const validCompacts = compacts.filter(({ parsed }) => {
    if (parsed.malformed) return false;
    if (parsed.tags) return true;
    const inRange = coveredBy(parsed);
    return inRange.length === parsed.sources || inRange.length === 0;
  });
  stats.ignoredCompact += compacts.length - validCompacts.length;
  const { activeCompacts, expandCoveredCompacts, fallbackCompacts } =
    computeCompactSupersession(validCompacts);
  const markCompactCovered = (parsed: ParsedKey, compactKey: string) => {
    for (const { file: w } of coveredBy(parsed)) covered.add(w.key);
    for (const parent of expandCoveredCompacts(compactKey)) {
      coveredCompacts.add(parent.file.key);
      for (const { file: w } of coveredBy(parent.parsed)) covered.add(w.key);
    }
  };
  const queueProgress = (files: ManifestFile[]) => {
    for (const file of files) {
      if (cachedKeys.has(file.key)) progress.toDecode++;
      else progress.toFetch++;
    }
    progress.phase = "files";
    onProgress?.({ ...progress });
  };
  if (kind === "storage_inventory" && latestCompleteSnapshotOnly) {
    type Candidate =
      | { kind: "compact"; file: ManifestFile; parsed: ParsedKey; endMs: number }
      | { kind: "window"; file: ManifestFile; parsed: ParsedKey; endMs: number }
      | { kind: "plain"; file: ManifestFile; parsed: null; endMs: number };

    const candidates: Candidate[] = [
      ...activeCompacts.map(({ file, parsed }) => ({
        kind: "compact" as const,
        file,
        parsed,
        endMs: manifestFileEndMs(file, parsed),
      })),
      ...[...windows.values()].flat().map(({ file, parsed }) => ({
        kind: "window" as const,
        file,
        parsed,
        endMs: manifestFileEndMs(file, parsed),
      })),
      ...plain.map((file) => ({
        kind: "plain" as const,
        file,
        parsed: null,
        endMs: manifestFileEndMs(file, null),
      })),
    ].sort((a, b) => {
      if (b.endMs !== a.endMs) return b.endMs - a.endMs;
      if (a.kind === b.kind) return b.file.key.localeCompare(a.file.key);
      return a.kind === "compact" ? -1 : b.kind === "compact" ? 1 : 0;
    });

    let bestCutoff = latestCompleteSnapshotCutoff(live.rows, toMs);
    let cursor = 0;
    let waveSize = 1;

    while (cursor < candidates.length) {
      const wave: Candidate[] = [];
      const limit = bestCutoff ? Number.POSITIVE_INFINITY : waveSize;
      while (cursor < candidates.length && wave.length < limit) {
        const next = candidates[cursor++];
        if (next.kind === "window" && covered.has(next.file.key)) {
          stats.skippedCovered++;
          continue;
        }
        if (bestCutoff && next.endMs < bestCutoff.cutoffMs) {
          break;
        }
        wave.push(next);
      }
      if (wave.length === 0) break;
      queueProgress(wave.map((item) => item.file));
      await mapLimit(
        wave,
        async (item) => {
          const rows = await load(item.file);
          if (item.kind === "compact") {
            if (rows.length !== item.parsed.rows) {
              stats.ignoredCompact++;
              return;
            }
            const before = coveredCompacts.size;
            markCompactCovered(item.parsed, item.file.key);
            stats.skippedCovered += coveredCompacts.size - before;
          }
          fileChunks.push(rows);
          bestCutoff = latestCompleteSnapshotCutoff(rows, toMs, bestCutoff);
        },
        signal,
      );
      waveSize = 4;
    }
  } else {
    const potentiallyCovered = new Set<string>();
    for (const { parsed } of validCompacts) {
      for (const { file: w } of coveredBy(parsed)) potentiallyCovered.add(w.key);
    }
    const rest = [...windows.values()].flat();
    const uncoveredWindows = rest.filter(({ file }) => !potentiallyCovered.has(file.key));
    const coveredWindows = rest.filter(({ file }) => potentiallyCovered.has(file.key));

    const firstWave: FirstWaveCandidate[] = [
      ...activeCompacts.map(({ file, parsed }) => ({
        kind: "compact" as const,
        file,
        parsed,
      })),
      ...plain.map((file) => ({ kind: "file" as const, file, parsed: null })),
      ...uncoveredWindows.map(({ file, parsed }) => ({
        kind: "file" as const,
        file,
        parsed,
      })),
    ];

    const summarized = new Set<string>();
    if (useFosBilling && summaryFiles.length > 0) {
      billingRows = await applyFosBillingSummaries({
        source,
        summaryFiles,
        firstWave,
        fromMs,
        toMs,
        summarized,
        markCompactCovered,
        queueProgress,
        stats,
        progress,
        onProgress,
        signal,
      });
    }
    const remainingFirstWave =
      summarized.size > 0
        ? firstWave.filter((item) => !summarized.has(item.file.key))
        : firstWave;

    queueProgress(remainingFirstWave.map((item) => item.file));
    await mapLimit(
      remainingFirstWave,
      async (item) => {
        const rows = await load(item.file);
        if (item.kind === "compact") {
          if (rows.length !== item.parsed!.rows) {
            stats.ignoredCompact++;
            return;
          }
          markCompactCovered(item.parsed!, item.file.key);
        }
        fileChunks.push(rows);
      },
      signal,
    );

    await fallbackCompacts(
      coveredCompacts,
      async (entry) => {
        queueProgress([entry.file]);
        const rows = await load(entry.file);
        if (rows.length !== entry.parsed.rows) {
          stats.ignoredCompact++;
          return;
        }
        markCompactCovered(entry.parsed, entry.file.key);
        fileChunks.push(rows);
      },
      signal,
    );

    const fallbackWindows = coveredWindows.filter(({ file }) => !covered.has(file.key));
    stats.skippedCovered = coveredWindows.length - fallbackWindows.length + coveredCompacts.size;
    if (fallbackWindows.length > 0) {
      queueProgress(fallbackWindows.map(({ file }) => file));
      await mapLimit(
        fallbackWindows,
        async ({ file }) => {
          fileChunks.push(await load(file));
        },
        signal,
      );
    }
  }

  progress.phase = "aggregate";
  onProgress?.({ ...progress });
  stats.liveRows = live.rows.length;
  let rows: LogRow[];
  if (dedupe) {
    const byId = new Map<string, LogRow>();
    for (const raw of live.rows) {
      const timestamp = Number(raw.timestamp);
      const eventId = String(raw.event_id ?? "");
      if (!Number.isFinite(timestamp) || timestamp < fromMs || timestamp >= toMs)
        continue;
      byId.set(eventId, { ...raw, timestamp, event_id: eventId });
    }
    for (const chunk of fileChunks) {
      for (const raw of chunk) {
        const timestamp = Number(raw.timestamp);
        const eventId = String(raw.event_id ?? "");
        if (!Number.isFinite(timestamp) || timestamp < fromMs || timestamp >= toMs)
          continue;
        byId.set(eventId, { ...raw, timestamp, event_id: eventId });
      }
    }
    rows = [...byId.values()];
  } else {
    rows = [];
    for (const raw of live.rows) {
      const timestamp = Number(raw.timestamp);
      if (!Number.isFinite(timestamp) || timestamp < fromMs || timestamp >= toMs)
        continue;
      rows.push(
        raw.timestamp === timestamp
          ? (raw as LogRow)
          : ({ ...raw, timestamp } as LogRow),
      );
    }
    for (const chunk of fileChunks) {
      for (const raw of chunk) {
        const timestamp = Number(raw.timestamp);
        if (!Number.isFinite(timestamp) || timestamp < fromMs || timestamp >= toMs)
          continue;
        rows.push(
          raw.timestamp === timestamp
            ? (raw as LogRow)
            : ({ ...raw, timestamp } as LogRow),
        );
      }
    }
  }
  for (const agg of billingRows) {
    if (!Number.isFinite(agg.timestamp) || agg.timestamp < fromMs || agg.timestamp >= toMs)
      continue;
    rows.push(agg as unknown as LogRow);
  }
  if (sort) {
    rows.sort(
      (a, b) =>
        b.timestamp - a.timestamp ||
        String(b.event_id ?? "").localeCompare(String(a.event_id ?? "")),
    );
  }
  const liveTimes = live.rows
    .map((row) => Number(row.timestamp))
    .filter(Number.isFinite);
  return {
    kind,
    from: range.from,
    to: range.to,
    rows,
    oldestLiveMs: liveTimes.length
      ? Math.floor(Math.min(...liveTimes) / MINUTE_MS) * MINUTE_MS
      : null,
    liveTruncated: live.truncated,
    ...(live.truncationReasons.length > 0
      ? { liveTruncationReasons: live.truncationReasons }
      : {}),
    status: live.status,
    stats,
  };
}

export interface ReadIngestLifecycleOptions {
  from: string;
  to: string;
  minimumBilledDays?: number;
  outputsFromMs?: number | null;
  deletedParquetSinceMs?: number | null;
  omitIntervals?: boolean;
  /** Only `convertedFiles` will be used, so any day may be read from its billing summary. */
  convertedOnly?: boolean;
  billingWindow?: { fromMs: number; toMs: number };
  signal?: AbortSignal;
  onProgress?: (p: RunProgress) => void;
}

export interface ReadFosDeletionsOptions {
  from: string;
  to: string;
  /** Optional upper bound widening only the ops manifest listing for cache reuse. */
  manifestTo?: string;
  signal?: AbortSignal;
  onProgress?: (p: RunProgress) => void;
}

export interface FosDeletionsResult {
  rows: FosDeletionEntry[];
  complete: boolean;
  liveTruncated?: boolean;
  stats?: LogsStats;
}

/** A summary of some ledger files, naming each with the rows it had. */
type BillingPartOf<TFold> = { fold: TFold; sources: { key: string; rows: number }[] };

type FirstWaveCandidate =
  | { kind: "compact"; file: ManifestFile; parsed: ParsedKey }
  | { kind: "file"; file: ManifestFile; parsed: ParsedKey | null };

function partOverlapsDays(
  file: ManifestFile,
  parsed: ParsedKey | null,
  days: ReadonlySet<number>,
): boolean {
  if (parsed) {
    const minPartMs = parsed.start * MINUTE_MS;
    const maxPartMs = (parsed.end + 1) * MINUTE_MS;
    for (const d of days) {
      if ((d + 1) * DAY_MS > minPartMs && d * DAY_MS < maxPartMs) return true;
    }
    return false;
  }
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (Number.isFinite(startMs) && Number.isFinite(endMs)) {
    for (const d of days) {
      if ((d + 1) * DAY_MS > startMs && d * DAY_MS < endMs) return true;
    }
    return false;
  }
  return true;
}

async function applyFosBillingSummaries(params: {
  source: OpsSource;
  summaryFiles: readonly ManifestFile[];
  firstWave: readonly FirstWaveCandidate[];
  fromMs: number;
  toMs: number;
  eligibleDay?: (day: number) => boolean;
  summarized: Set<string>;
  markCompactCovered: (parsed: ParsedKey, compactKey: string) => void;
  queueProgress: (files: ManifestFile[]) => void;
  stats: LogsStats;
  progress: RunProgress;
  onProgress?: (progress: RunProgress) => void;
  signal?: AbortSignal;
}): Promise<FosUsageRow[]> {
  const {
    source,
    summaryFiles,
    firstWave,
    fromMs,
    toMs,
    eligibleDay,
    summarized,
    markCompactCovered,
    queueProgress,
    stats,
    progress,
    onProgress,
    signal,
  } = params;
  const candidates = new Map<string, FirstWaveCandidate>();
  const candidateDays = new Set<number>();
  for (const item of firstWave) {
    if (!item.parsed) continue;
    const day = Math.floor(item.parsed.spanFrom / DAY_MS);
    if (day * DAY_MS < fromMs || (day + 1) * DAY_MS > toMs) continue;
    if (item.parsed.spanFrom < day * DAY_MS || item.parsed.spanTo > (day + 1) * DAY_MS) continue;
    if (eligibleDay && !eligibleDay(day)) continue;
    candidates.set(item.file.key, item);
    candidateDays.add(day);
  }
  if (candidateDays.size === 0) return [];
  const partFiles = summaryFiles.filter((file) =>
    partOverlapsDays(file, parseKey(file.key), candidateDays),
  );
  if (partFiles.length === 0) return [];
  queueProgress(partFiles);
  const parts: { key: string; part: FosBillingPart }[] = [];
  await mapLimit(
    partFiles,
    async ({ key }) => {
      try {
        const { bytes, cached, cdn } = await source.fetchFile(key, signal);
        if (cached) {
          stats.cached++;
          progress.cached++;
          progress.cachedBytes += bytes.byteLength;
        } else {
          progress.downloadedBytes += bytes.byteLength;
        }
        if (isCdnHit(cdn)) stats.cdnHits++;
        stats.read++;
        const decoded = await readColumns(bytes, [...FOS_BILLING_PART_COLUMNS]);
        const part = decodeFosBillingPart(decoded);
        if (part) parts.push({ key, part });
      } catch (error) {
        if (signal?.aborted) throw error;
        console.warn("fla: fos billing summary unreadable; reading the ledger", error);
      }
      progress.done++;
      onProgress?.({ ...progress });
    },
    signal,
  );
  const dayEntries: { partKey: string; day: number; entry: FosBillingDay }[] = [];
  for (const { key: partKey, part } of parts) {
    const sourceDayCounts = new Map<string, number>();
    for (const entry of part.byDay.values()) {
      for (const s of entry.sources) {
        sourceDayCounts.set(s.key, (sourceDayCounts.get(s.key) ?? 0) + 1);
      }
    }
    for (const [day, entry] of part.byDay) {
      if (!candidateDays.has(day)) continue;
      if (entry.sources.some((s) => (sourceDayCounts.get(s.key) ?? 0) > 1)) continue;
      dayEntries.push({ partKey, day, entry });
    }
  }
  dayEntries.sort(
    (a, b) =>
      a.day - b.day ||
      b.entry.sources.length - a.entry.sources.length ||
      a.partKey.localeCompare(b.partKey),
  );
  const rows: FosUsageRow[] = [];
  for (const { entry } of dayEntries) {
    const usable = entry.sources.every(({ key, rows: sourceRows }) => {
      const item = candidates.get(key);
      return (
        item !== undefined &&
        !summarized.has(key) &&
        (item.kind !== "compact" || item.parsed.rows === sourceRows)
      );
    });
    if (!usable) continue;
    for (const { key } of entry.sources) {
      summarized.add(key);
      const item = candidates.get(key)!;
      if (item.kind === "compact") {
        markCompactCovered(item.parsed, item.file.key);
      }
    }
    for (const row of entry.rows) rows.push(row);
  }
  return rows;
}

interface FoldedOpsReadSpec<TFold extends { rowCount: number; minTs: number; maxTs: number }> {
  kind: OpsKind;
  evictPrefix: string;
  createFold: () => TFold;
  mergeFold: (target: TFold, part: TFold) => void;
  foldLive: (fold: TFold, rows: readonly Record<string, unknown>[], fromMs: number, toMs: number) => void;
  fetchAndFold: (
    file: ManifestFile,
    cachedKeys: ReadonlySet<string>,
    stats: LogsStats,
    progress: RunProgress,
    loadSignal: AbortSignal | undefined,
    filterFrom?: number,
    filterTo?: number,
  ) => Promise<TFold>;
  loadFileFold: (
    scope: string,
    key: string,
    loader: (signal: AbortSignal) => Promise<TFold>,
    signal?: AbortSignal,
  ) => Promise<{ fold: TFold; coalesced: boolean }>;
  foldCacheKey?: (file: ManifestFile) => string;
  allowFileSpanCache?: (file: ManifestFile) => boolean;
  readPersistedFold?: (key: string, signal?: AbortSignal, etag?: string) => Promise<TFold | null>;
  readPersistedForFile?: (file: ManifestFile, signal?: AbortSignal) => Promise<TFold | null>;
  writePersistedFold?: (key: string, fold: TFold, signal?: AbortSignal, etag?: string) => Promise<void>;
  /** Parts that stand in for the listed files of whole days they summarize. */
  summaries?:
    | {
        dataset: "ingest_billing";
        evictPrefix: string;
        eligible: (dayEndMs: number) => boolean;
        decode: (key: string, bytes: ArrayBuffer) => Promise<BillingPartOf<TFold> | null>;
      }
    | {
        dataset: "fos_billing";
        evictPrefix: string;
        eligibleDay?: (day: number) => boolean;
        foldRows: (target: TFold, rows: readonly FosUsageRow[], fromMs: number, toMs: number) => void;
      };
  dayFold?: {
    fileMode: (file: ManifestFile) => "full" | "raw" | "raw-no-del";
    getCached: (scope: string, key: string) => TFold | undefined;
    setCached: (scope: string, key: string, fold: TFold) => void;
    read?: (dir: string, mode: string, expectedSig: string, signal?: AbortSignal) => Promise<TFold | null>;
    write?: (dir: string, mode: string, expectedSig: string, fold: TFold, signal?: AbortSignal) => Promise<void>;
  };
}

const OPS_MANIFEST_WINDOW_MS = 60 * 86_400_000;

async function fetchOpsManifest(
  fetchJson: FetchJson,
  kind: OpsKind | "ingest_billing" | "fos_billing",
  from: string,
  to: string,
  signal?: AbortSignal,
  cacheScope?: string,
) {
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const dataset = `ops:${kind}`;
  const loadRange = async (sig?: AbortSignal) => {
    if (!Number.isFinite(toMs - fromMs) || toMs - fromMs <= OPS_MANIFEST_WINDOW_MS) {
      return fetchManifest(fetchJson, from, to, sig, dataset);
    }
    // Cloud caps listings at 62 days. Union before reading: a compact can span two
    // listings, and creation and deletion of the same raw file can be months apart.
    const files = new Map<string, ManifestFile>();
    for (let start = fromMs; start < toMs;) {
      let end = Math.min(start + OPS_MANIFEST_WINDOW_MS, toMs);
      // Compute truncates bounds to Unix seconds, so leave the last listing a full second.
      if (end < toMs && toMs - end < 1000) end -= 1000;
      const part = await fetchManifest(
        fetchJson,
        new Date(start).toISOString(),
        new Date(end).toISOString(),
        sig,
        dataset,
      );
      if (!part.complete) return part;
      for (const file of part.files) files.set(file.key, file);
      start = end;
    }
    return { files: [...files.values()], complete: true };
  };
  if (!cacheScope) return loadRange(signal);
  return loadOpsManifestCached(cacheScope, dataset, fromMs, toMs, loadRange, signal);
}

async function readCompactedOpsFold<
  TFold extends { rowCount: number; minTs: number; maxTs: number },
>(
  source: OpsSource,
  options: {
    from: string;
    to: string;
    manifestTo?: string;
    signal?: AbortSignal;
    onProgress?: (p: RunProgress) => void;
  },
  spec: FoldedOpsReadSpec<TFold>,
): Promise<{
  fold: TFold;
  live: LiveReadResult;
  stats: LogsStats;
}> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await readCompactedOpsFoldPass(source, options, spec);
    } catch (error) {
      if (!(error instanceof MissingCloudFileError) || attempt >= 1) throw error;
      clearManifestCache();
      clearOpsManifestCache();
    }
  }
}

async function readCompactedOpsFoldPass<
  TFold extends { rowCount: number; minTs: number; maxTs: number },
>(
  source: OpsSource,
  options: {
    from: string;
    to: string;
    manifestTo?: string;
    signal?: AbortSignal;
    onProgress?: (p: RunProgress) => void;
  },
  spec: FoldedOpsReadSpec<TFold>,
): Promise<{
  fold: TFold;
  live: LiveReadResult;
  stats: LogsStats;
}> {
  const { from, to, signal, onProgress } = options;
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const requestedManifestToMs =
    options.manifestTo !== undefined ? Date.parse(options.manifestTo) : Number.NaN;
  const widenManifest =
    Number.isFinite(fromMs) &&
    Number.isFinite(toMs) &&
    Number.isFinite(requestedManifestToMs) &&
    requestedManifestToMs > toMs;
  const manifestTo = widenManifest ? options.manifestTo! : to;
  const progress: RunProgress = {
    phase: "cache",
    cached: 0,
    toFetch: 0,
    toDecode: 0,
    done: 0,
    downloadedBytes: 0,
    cachedBytes: 0,
  };
  const stats: LogsStats = {
    listed: 0,
    read: 0,
    cached: 0,
    cdnHits: 0,
    skippedCovered: 0,
    ignoredCompact: 0,
    evicted: 0,
    liveRows: 0,
  };

  const wantsSummaries =
    spec.summaries !== undefined &&
    (spec.summaries.dataset !== "fos_billing" ||
      (Number.isFinite(fromMs) &&
        Number.isFinite(toMs) &&
        Math.ceil(fromMs / DAY_MS) * DAY_MS + DAY_MS <= toMs));
  const [live, rawManifest, cachedKeyList, summaryListing] = await Promise.all([
    readLive(source, spec.kind, fromMs, signal),
    fetchOpsManifest(source.fetchJson, spec.kind, from, manifestTo, signal, source.cacheScope),
    source.cachedKeys(),
    wantsSummaries
      ? fetchOpsManifest(source.fetchJson, spec.summaries!.dataset, from, to, signal, source.cacheScope)
          .then((listing) => (listing.complete ? listing.files : null))
          .catch((error) => {
            if (signal?.aborted) throw error;
            console.warn("fla: billing summary listing failed; reading the ledger", error);
            return null;
          })
      : Promise.resolve(null),
  ]);
  if (!rawManifest.complete) {
    throw new Error(
      "The file manifest for this range is incomplete; choose a shorter range.",
    );
  }
  const manifest = widenManifest
    ? {
        files: sliceManifestFiles(rawManifest.files, fromMs, toMs),
        complete: rawManifest.complete,
      }
    : rawManifest;
  stats.listed = manifest.files.length;

  const summaryFiles = summaryListing ?? [];
  const listed = new Set([...manifest.files, ...summaryFiles].map((file) => file.key));
  const cachedKeys = new Set(cachedKeyList);
  const evictPrefixes = [
    spec.evictPrefix,
    ...(spec.summaries && summaryListing ? [spec.summaries.evictPrefix] : []),
  ];
  const evictions = [...cachedKeys].filter((key) => {
    if (listed.has(key) || !evictPrefixes.some((prefix) => key.startsWith(prefix))) {
      return false;
    }
    const parsed = parseKey(key);
    return !!parsed && parsed.spanFrom < toMs && parsed.spanTo > fromMs;
  });
  await Promise.all(
    evictions.map(async (key) => {
      if (source.cacheScope) {
        deleteDecodedParquet(source.cacheScope, key);
      }
      await source.evict(key);
    }),
  );
  stats.evicted = evictions.length;

  const pendingFoldWrites: Promise<void>[] = [];
  const loadFold = async (
    file: ManifestFile,
    parsed: ParsedKey | null,
  ): Promise<TFold> => {
    const bySpan = parsed !== null && parsed.spanFrom >= fromMs && parsed.spanTo <= toMs;
    const fileStartMs = Date.parse(file.start);
    const fileEndMs = Date.parse(file.end);
    const byFileSpan =
      spec.allowFileSpanCache?.(file) === true &&
      Number.isFinite(fileStartMs) &&
      Number.isFinite(fileEndMs) &&
      fileStartMs >= fromMs &&
      fileEndMs <= toMs;
    const interior = bySpan || byFileSpan;
    if (source.cacheScope && interior) {
      const memKey = spec.foldCacheKey ? spec.foldCacheKey(file) : file.key;
      const { fold, coalesced } = await spec.loadFileFold(
        source.cacheScope,
        memKey,
        async (sharedSignal) => {
          const readPersisted = spec.readPersistedForFile
            ? () => spec.readPersistedForFile!(file, sharedSignal)
            : spec.readPersistedFold
              ? () => spec.readPersistedFold!(file.key, sharedSignal, file.etag)
              : null;
          if (readPersisted) {
            const persisted = await readPersisted().catch(() => null);
            sharedSignal.throwIfAborted();
            if (persisted) {
              stats.cached++;
              stats.read++;
              progress.cached++;
              progress.done++;
              onProgress?.({ ...progress });
              return persisted;
            }
          }
          const computed = await spec.fetchAndFold(file, cachedKeys, stats, progress, sharedSignal);
          if (spec.writePersistedFold && !sharedSignal.aborted) {
            pendingFoldWrites.push(
              spec
                .writePersistedFold(file.key, computed, sharedSignal, file.etag)
                .catch(() => {}),
            );
          }
          return computed;
        },
        signal,
      );
      if (coalesced) {
        stats.cached++;
        stats.read++;
        progress.cached++;
        progress.done++;
        onProgress?.({ ...progress });
      }
      if (fold.rowCount === 0 || (fold.minTs >= fromMs && fold.maxTs < toMs)) {
        return fold;
      }
      return spec.fetchAndFold(file, cachedKeys, stats, progress, signal, fromMs, toMs);
    }
    return spec.fetchAndFold(file, cachedKeys, stats, progress, signal, fromMs, toMs);
  };

  const windows = new Map<
    string,
    { file: ManifestFile; parsed: ParsedKey }[]
  >();
  const compacts: { file: ManifestFile; parsed: ParsedKey }[] = [];
  const plain: ManifestFile[] = [];
  for (const file of manifest.files) {
    const parsed = parseKey(file.key);
    if (!parsed) plain.push(file);
    else if (parsed.kind === "compact") compacts.push({ file, parsed });
    else {
      const list = windows.get(parsed.dir) ?? [];
      list.push({ file, parsed });
      windows.set(parsed.dir, list);
    }
  }

  const covered = new Set<string>();
  const coveredCompacts = new Set<string>();
  const coveredBy = (parsed: ParsedKey) =>
    (windows.get(parsed.dir) ?? []).filter(({ parsed: w }) =>
      parsed.tags
        ? namesWindow(parsed.tags, w)
        : w.start >= parsed.start && w.start <= parsed.end,
    );
  const validCompacts = compacts.filter(({ parsed }) => {
    if (parsed.malformed) return false;
    if (parsed.tags) return true;
    const inRange = coveredBy(parsed);
    return inRange.length === parsed.sources || inRange.length === 0;
  });
  stats.ignoredCompact += compacts.length - validCompacts.length;
  const { activeCompacts, expandCoveredCompacts, fallbackCompacts } =
    computeCompactSupersession(validCompacts);
  const markCompactCovered = (parsed: ParsedKey, compactKey: string) => {
    for (const { file: w } of coveredBy(parsed)) covered.add(w.key);
    for (const parent of expandCoveredCompacts(compactKey)) {
      coveredCompacts.add(parent.file.key);
      for (const { file: w } of coveredBy(parent.parsed)) covered.add(w.key);
    }
  };

  const queueProgress = (queued: ManifestFile[]) => {
    for (const file of queued) {
      if (cachedKeys.has(file.key)) progress.toDecode++;
      else progress.toFetch++;
    }
    progress.phase = "files";
    onProgress?.({ ...progress });
  };

  const potentiallyCovered = new Set<string>();
  for (const { parsed } of validCompacts) {
    for (const { file: w } of coveredBy(parsed)) potentiallyCovered.add(w.key);
  }
  const rest = [...windows.values()].flat();
  const uncoveredWindows = rest.filter(({ file }) => !potentiallyCovered.has(file.key));
  const coveredWindows = rest.filter(({ file }) => potentiallyCovered.has(file.key));

  type FirstWaveItem =
    | { kind: "compact"; file: ManifestFile; parsed: ParsedKey }
    | { kind: "file"; file: ManifestFile; parsed: ParsedKey | null };
  const firstWave: FirstWaveItem[] = [
    ...activeCompacts.map(({ file, parsed }) => ({
      kind: "compact" as const,
      file,
      parsed,
    })),
    ...plain.map((file) => ({ kind: "file" as const, file, parsed: null })),
    ...uncoveredWindows.map(({ file, parsed }) => ({
      kind: "file" as const,
      file,
      parsed,
    })),
  ];

  const totalFold = spec.createFold();
  const isFileInterior = (file: ManifestFile, parsed: ParsedKey | null): boolean => {
    const bySpan = parsed !== null && parsed.spanFrom >= fromMs && parsed.spanTo <= toMs;
    const fileStartMs = Date.parse(file.start);
    const fileEndMs = Date.parse(file.end);
    const byFileSpan =
      spec.allowFileSpanCache?.(file) === true &&
      Number.isFinite(fileStartMs) &&
      Number.isFinite(fileEndMs) &&
      fileStartMs >= fromMs &&
      fileEndMs <= toMs;
    return bySpan || byFileSpan;
  };

  // A part replaces ledger files only while every file it names is still the one to read.
  const summarized = new Set<string>();
  if (spec.summaries && summaryFiles.length > 0) {
    if (spec.summaries.dataset === "fos_billing") {
      const billingRows = await applyFosBillingSummaries({
        source,
        summaryFiles,
        firstWave,
        fromMs,
        toMs,
        eligibleDay: spec.summaries.eligibleDay,
        summarized,
        markCompactCovered,
        queueProgress,
        stats,
        progress,
        onProgress,
        signal,
      });
      spec.summaries.foldRows(totalFold, billingRows, fromMs, toMs);
    } else {
      const { eligible, decode } = spec.summaries;
      const dayOf = (parsed: ParsedKey) => Math.floor(parsed.spanFrom / DAY_MS) * DAY_MS;
      const candidates = new Map<string, FirstWaveItem>();
      const days = new Set<number>();
      for (const item of firstWave) {
        if (!item.parsed || !isFileInterior(item.file, item.parsed)) continue;
        if (!eligible(dayOf(item.parsed) + DAY_MS)) continue;
        candidates.set(item.file.key, item);
        days.add(dayOf(item.parsed));
      }
      const partFiles = summaryFiles.filter((file) => {
        const parsed = parseKey(file.key);
        return parsed !== null && days.has(dayOf(parsed));
      });
      queueProgress(partFiles);
      const parts: { key: string; part: BillingPartOf<TFold> }[] = [];
      await mapLimit(
        partFiles,
        async ({ key }) => {
          try {
            const { bytes, cached, cdn } = await source.fetchFile(key, signal);
            if (cached) {
              stats.cached++;
              progress.cached++;
              progress.cachedBytes += bytes.byteLength;
            } else {
              progress.downloadedBytes += bytes.byteLength;
            }
            if (isCdnHit(cdn)) stats.cdnHits++;
            stats.read++;
            const part = await decode(key, bytes);
            if (part) parts.push({ key, part });
          } catch (error) {
            if (signal?.aborted) throw error;
            console.warn("fla: billing summary unreadable; reading the ledger", error);
          }
          progress.done++;
          onProgress?.({ ...progress });
        },
        signal,
      );
      // Largest first, so a part left behind by a rebuild never displaces its replacement.
      parts.sort((a, b) => b.part.sources.length - a.part.sources.length || a.key.localeCompare(b.key));
      for (const { part } of parts) {
        const { fold, sources } = part;
        if (fold.rowCount > 0 && (fold.minTs < fromMs || fold.maxTs >= toMs)) continue;
        const usable = sources.every(({ key, rows }) => {
          const item = candidates.get(key);
          return item !== undefined && !summarized.has(key)
            && (item.kind !== "compact" || item.parsed.rows === rows);
        });
        if (!usable) continue;
        for (const { key } of sources) {
          summarized.add(key);
          const item = candidates.get(key)!;
          if (item.kind === "compact") {
            markCompactCovered(item.parsed, item.file.key);
          }
        }
        spec.mergeFold(totalFold, fold);
      }
    }
  }
  const ledgerWave = summarized.size > 0
    ? firstWave.filter((item) => !summarized.has(item.file.key))
    : firstWave;
  type DayGroupMeta = {
    dir: string;
    mode: "full" | "raw" | "raw-no-del" | "mixed";
    sig: string;
    memKey: string;
    items: FirstWaveItem[];
    fold: TFold;
    done: number;
    valid: boolean;
  };
  const dayGroupByFile = new Map<string, DayGroupMeta>();
  const dayGroups: DayGroupMeta[] = [];
  let remainingFirstWave = ledgerWave;

  if (spec.dayFold && source.cacheScope) {
    const byDir = new Map<string, FirstWaveItem[]>();
    for (const item of ledgerWave) {
      if (!item.parsed || !isFileInterior(item.file, item.parsed)) continue;
      const list = byDir.get(item.parsed.dir) ?? [];
      list.push(item);
      byDir.set(item.parsed.dir, list);
    }
    const dayHitFiles = new Set<string>();
    const candidateGroups: DayGroupMeta[] = [];
    for (const [dir, items] of byDir) {
      const modes = new Set<"full" | "raw" | "raw-no-del">();
      const parts = items
        .map(({ file }) => {
          const itemMode = spec.dayFold!.fileMode(file);
          modes.add(itemMode);
          return `${file.key}\0${file.size}\0${file.etag ?? ""}\0${file.rows}\0${file.schema_version ?? ""}\0${itemMode}`;
        })
        .sort();
      const mode: DayGroupMeta["mode"] = modes.size === 1 ? [...modes][0] : "mixed";
      if (items.length === 1 && mode === "full") continue;
      const sig = `v=3|mode=${mode}|count=${items.length}\n${parts.join("\n")}`;
      candidateGroups.push({
        dir,
        mode,
        sig,
        memKey: `${INGEST_DAY_FOLD_PREFIX}${dir}\0${mode}\0${sig}`,
        items,
        fold: spec.createFold(),
        done: 0,
        valid: true,
      });
    }
    await mapLimit(
      candidateGroups,
      async (group) => {
        let hit = spec.dayFold!.getCached(source.cacheScope!, group.memKey) ?? null;
        if (!hit && spec.dayFold!.read) {
          hit = await spec.dayFold!.read(group.dir, group.mode, group.sig, signal).catch((err) => {
            if (signal?.aborted) throw err;
            return null;
          });
          signal?.throwIfAborted();
          if (hit) {
            if (hit.rowCount === 0 || (hit.minTs >= fromMs && hit.maxTs < toMs)) {
              spec.dayFold!.setCached(source.cacheScope!, group.memKey, hit);
            } else {
              hit = null;
            }
          }
        } else if (hit && !(hit.rowCount === 0 || (hit.minTs >= fromMs && hit.maxTs < toMs))) {
          hit = null;
        }
        if (hit) {
          for (const item of group.items) {
            dayHitFiles.add(item.file.key);
            if (item.kind === "compact") {
              markCompactCovered(item.parsed, item.file.key);
            }
          }
          // Not progress: these files are never opened.
          stats.cached += group.items.length;
          stats.read += group.items.length;
          spec.mergeFold(totalFold, hit);
          return;
        }
        dayGroups.push(group);
        for (const item of group.items) {
          dayGroupByFile.set(item.file.key, group);
        }
      },
      signal,
    );
    if (dayHitFiles.size > 0) {
      remainingFirstWave = ledgerWave.filter((item) => !dayHitFiles.has(item.file.key));
    }
  }

  queueProgress(remainingFirstWave.map((item) => item.file));
  await mapLimit(
    remainingFirstWave,
    async (item) => {
      const fold = await loadFold(item.file, item.parsed);
      const dayGroup = dayGroupByFile.get(item.file.key);
      if (item.kind === "compact") {
        if (fold.rowCount !== item.parsed.rows) {
          stats.ignoredCompact++;
          if (dayGroup) dayGroup.valid = false;
          return;
        }
        markCompactCovered(item.parsed, item.file.key);
      }
      if (dayGroup) {
        if (fold.rowCount === 0 || (fold.minTs >= fromMs && fold.maxTs < toMs)) {
          spec.mergeFold(dayGroup.fold, fold);
        } else {
          dayGroup.valid = false;
        }
        dayGroup.done++;
      }
      spec.mergeFold(totalFold, fold);
    },
    signal,
  );
  if (spec.dayFold && source.cacheScope && !signal?.aborted) {
    const writes: Promise<void>[] = [];
    for (const group of dayGroups) {
      if (!group.valid || group.done !== group.items.length) continue;
      spec.dayFold.setCached(source.cacheScope, group.memKey, group.fold);
      if (spec.dayFold.write) {
        writes.push(
          spec.dayFold
            .write(group.dir, group.mode, group.sig, group.fold, signal)
            .catch(() => {}),
        );
      }
    }
    if (writes.length > 0) await Promise.all(writes);
  }

  await fallbackCompacts(
    coveredCompacts,
    async (entry) => {
      queueProgress([entry.file]);
      const fold = await loadFold(entry.file, entry.parsed);
      if (fold.rowCount !== entry.parsed.rows) {
        stats.ignoredCompact++;
        return;
      }
      markCompactCovered(entry.parsed, entry.file.key);
      spec.mergeFold(totalFold, fold);
    },
    signal,
  );

  const fallbackWindows = coveredWindows.filter(({ file }) => !covered.has(file.key));
  stats.skippedCovered = coveredWindows.length - fallbackWindows.length + coveredCompacts.size;
  if (fallbackWindows.length > 0) {
    queueProgress(fallbackWindows.map(({ file }) => file));
    await mapLimit(
      fallbackWindows,
      async ({ file, parsed }) => {
        spec.mergeFold(totalFold, await loadFold(file, parsed));
      },
      signal,
    );
  }

  if (pendingFoldWrites.length > 0 && !signal?.aborted) {
    await Promise.all(pendingFoldWrites);
  }

  progress.phase = "aggregate";
  onProgress?.({ ...progress });
  stats.liveRows = live.rows.length;
  spec.foldLive(totalFold, live.rows, fromMs, toMs);
  return { fold: totalFold, live, stats };
}

const INGEST_RAW_LIFECYCLE_COLUMNS = INGEST_LIFECYCLE_COLUMNS.filter((column) => column !== "output_keys_json");

export async function readIngestLifecycle(
  source: OpsSource,
  options: ReadIngestLifecycleOptions,
): Promise<IngestLifecycleResult> {
  const columns = [...INGEST_LIFECYCLE_COLUMNS];
  const rawColumns = [...INGEST_RAW_LIFECYCLE_COLUMNS];
  const outputsFromMs = options.outputsFromMs;
  const hasOutputsCutoff = typeof outputsFromMs === "number" && Number.isFinite(outputsFromMs);
  const deletedParquetSinceMs = options.deletedParquetSinceMs;
  const hasDeletedSinceCutoff =
    typeof deletedParquetSinceMs === "number" && Number.isFinite(deletedParquetSinceMs);
  const isHistoricalFile = (file: ManifestFile): boolean =>
    hasOutputsCutoff
    && manifestFileEndMs(file, parseKey(file.key)) < outputsFromMs
    && file.size > OPS_PROJECTED_MIN_BYTES;
  const mayNeedDeletedOutputs = (file: ManifestFile): boolean =>
    !hasDeletedSinceCutoff || manifestFileEndMs(file, parseKey(file.key)) >= deletedParquetSinceMs;
  const outputStrippedFolds = new WeakSet<IngestLifecycleFold>();
  const skippedDeletedFolds = new WeakSet<IngestLifecycleFold>();
  const { fold, live, stats } = await readCompactedOpsFold(source, options, {
    kind: "ingest_files",
    evictPrefix: "processed/ops/ingest_files/",
    createFold: createIngestLifecycleFold,
    mergeFold: mergeIngestLifecycleFold,
    foldLive: foldIngestRows,
    foldCacheKey: (file) =>
      isHistoricalFile(file)
        ? (mayNeedDeletedOutputs(file) ? `${file.key}\0raw` : `${file.key}\0raw-no-del`)
        : file.key,
    allowFileSpanCache: (file) => !isHistoricalFile(file),
    loadFileFold: loadIngestFileFold,
    summaries: {
      dataset: "ingest_billing",
      evictPrefix: "processed/ops/ingest_billing/",
      // Summaries leave out output keys, so only days older than both cutoffs can use them.
      eligible: (dayEndMs) =>
        options.convertedOnly === true
        || (options.omitIntervals === true
          && hasDeletedSinceCutoff
          && dayEndMs <= deletedParquetSinceMs
          && (!hasOutputsCutoff || dayEndMs <= outputsFromMs)),
      decode: async (key, bytes) =>
        decodeBillingPart(key, await readColumns(bytes, [...BILLING_PART_COLUMNS])),
    },
    readPersistedForFile: source.readIngestFold
      ? async (file, sig) => {
          const full = await source.readIngestFold!(file.key, sig);
          if (full || !isHistoricalFile(file)) return full;
          const rawOnly = await source.readIngestFold!(`${file.key}\0raw-only`, sig);
          if (rawOnly || mayNeedDeletedOutputs(file)) return rawOnly;
          return source.readIngestFold!(`${file.key}\0raw-no-del`, sig);
        }
      : undefined,
    writePersistedFold: source.writeIngestFold
      ? async (key, fold, sig) => {
          const persistKey = !outputStrippedFolds.has(fold)
            ? key
            : skippedDeletedFolds.has(fold)
              ? `${key}\0raw-no-del`
              : `${key}\0raw-only`;
          return source.writeIngestFold!(persistKey, fold, sig);
        }
      : undefined,
    dayFold:
      source.readIngestDayFold || source.writeIngestDayFold
        ? {
            fileMode: (file) =>
              isHistoricalFile(file)
                ? mayNeedDeletedOutputs(file)
                  ? "raw"
                  : "raw-no-del"
                : "full",
            getCached: getCachedIngestFold,
            setCached: setCachedIngestFold,
            read: source.readIngestDayFold,
            write: source.writeIngestDayFold,
          }
        : undefined,
    // INGEST_LIFECYCLE_COLUMNS includes raw_key and output_keys_json, which dominate
    // ingest_files Parquet files (>50% of bytes), so default to fetching whole files in one
    // request to avoid wasted Range footer probes on small files and populate Browser Cache API.
    // For historical files strictly older than `outputsFromMs`, project only the raw-lifecycle
    // columns and fall back to reading `output_keys_json` only if any row has `status === "parquet_deleted"`.
    fetchAndFold: async (file, cachedKeys, stats, progress, loadSignal, filterFrom, filterTo) => {
      const historicalOnly = isHistoricalFile(file);
      if (historicalOnly) {
        const fetched = await fetchParquetWithOptionalRange({
          source,
          file,
          requestedColumns: rawColumns,
          cachedKeys,
          rangeProject: true,
          minBytes: OPS_PROJECTED_MIN_BYTES,
          maxRatio: 0.85,
          footerProbeBytes: 32 * 1024,
          stats,
          progress,
          onProgress: options.onProgress,
          loadSignal,
        });
        const part = createIngestLifecycleFold();
        if (fetched.kind === "empty") return part;
        if (fetched.wholeFile) {
          const decoded = await readColumns(fetched.bytes, columns);
          foldIngestColumns(part, decoded, filterFrom, filterTo);
          return part;
        }
        const decoded = await readColumns(fetched.bytes, rawColumns);
        let hasParquetDeleted = false;
        if (mayNeedDeletedOutputs(file)) {
          const statusCol = decoded.columns.get("status");
          if (statusCol) {
            for (let i = 0; i < decoded.rows; i++) {
              if (statusCol[i] === "parquet_deleted") {
                hasParquetDeleted = true;
                break;
              }
            }
          }
        }
        if (hasParquetDeleted) {
          const outFetched = await fetchParquetWithOptionalRange({
            source,
            file,
            requestedColumns: ["output_keys_json"],
            cachedKeys,
            rangeProject: true,
            minBytes: OPS_PROJECTED_MIN_BYTES,
            secondaryPass: true,
            stats,
            progress,
            onProgress: options.onProgress,
            loadSignal,
          });
          if (outFetched.kind === "bytes") {
            if (outFetched.wholeFile) {
              const fullDecoded = await readColumns(outFetched.bytes, columns);
              foldIngestColumns(part, fullDecoded, filterFrom, filterTo);
              return part;
            }
            const outDecoded = await readColumns(outFetched.bytes, ["output_keys_json"]);
            const outCol = outDecoded.columns.get("output_keys_json");
            if (outCol) decoded.columns.set("output_keys_json", outCol);
          }
          foldIngestColumns(part, decoded, filterFrom, filterTo);
          return part;
        }
        foldIngestColumns(part, decoded, filterFrom, filterTo);
        outputStrippedFolds.add(part);
        if (!mayNeedDeletedOutputs(file)) {
          skippedDeletedFolds.add(part);
        }
        return part;
      }
      const { bytes, cached, cdn } = await source.fetchFile(file.key, loadSignal);
      if (cached) stats.cached++;
      if (isCdnHit(cdn)) stats.cdnHits++;
      stats.read++;
      if (cached) {
        progress.cached++;
        progress.cachedBytes += bytes.byteLength;
      } else {
        progress.downloadedBytes += bytes.byteLength;
      }
      const decoded = await readColumns(bytes, columns);
      const part = createIngestLifecycleFold();
      foldIngestColumns(part, decoded, filterFrom, filterTo);
      progress.done++;
      options.onProgress?.({ ...progress });
      return part;
    },
  });

  return finalizeIngestLifecycle(fold, {
    minimumBilledDays: options.minimumBilledDays,
    liveTruncated: live.truncated,
    stats,
    omitIntervals: options.omitIntervals,
    billingWindow: options.billingWindow,
    referenceMs: Date.parse(options.to),
    outputsFromMs: options.outputsFromMs,
    deletedSinceMs: options.deletedParquetSinceMs,
  });
}

export async function readFosDeletions(
  source: OpsSource,
  options: ReadFosDeletionsOptions,
): Promise<FosDeletionsResult> {
  const columns = [...FOS_DELETION_COLUMNS];
  const { fold, live, stats } = await readCompactedOpsFold(source, options, {
    kind: "fos_usage",
    evictPrefix: "processed/ops/fos_usage/",
    createFold: createFosDeletionsFold,
    mergeFold: mergeFosDeletionsFold,
    foldLive: foldFosDeletionRows,
    foldCacheKey: (file) => (file.etag ? `${file.key}\0etag=${file.etag}` : file.key),
    allowFileSpanCache: () => true,
    loadFileFold: loadFosDeletionsFileFold,
    readPersistedFold: source.readFosDeletionsFold,
    writePersistedFold: source.writeFosDeletionsFold,
    summaries: {
      dataset: "fos_billing",
      evictPrefix: "processed/ops/fos_billing/",
      foldRows: (target, rows, fromMs, toMs) => {
        for (const row of rows) {
          if (row.op !== "DELETE" && row.op !== "DELETE_OBJECTS") continue;
          if (!Number.isFinite(row.timestamp) || row.timestamp < fromMs || row.timestamp >= toMs) {
            continue;
          }
          target.rowCount += row.op_count;
          if (row.timestamp < target.minTs) target.minTs = row.timestamp;
          if (row.timestamp > target.maxTs) target.maxTs = row.timestamp;
          target.rows.push({
            timestamp: row.timestamp,
            op: row.op,
            dataset: row.dataset,
            caller: row.caller,
            bytes_deleted: row.bytes_deleted,
            ...(typeof row.bytes_deleted_complete === "boolean"
              ? { bytes_deleted_complete: row.bytes_deleted_complete }
              : {}),
            ...(typeof row.created_at === "number" ? { created_at: row.created_at } : {}),
          });
        }
      },
    },
    fetchAndFold: async (file, cachedKeys, stats, progress, loadSignal, filterFrom, filterTo) => {
      const fetched = await fetchParquetWithOptionalRange({
        source,
        file,
        requestedColumns: columns,
        cachedKeys,
        rangeProject: true,
        minBytes: OPS_PROJECTED_MIN_BYTES,
        maxRatio: 0.85,
        footerProbeBytes: Math.min(file.size, 32 * 1024),
        rowGroupFilters: [{ field: "op", mode: "include", values: ["DELETE", "DELETE_OBJECTS"] }],
        stats,
        progress,
        onProgress: options.onProgress,
        loadSignal,
      });
      const part = createFosDeletionsFold();
      if (fetched.kind === "empty") {
        part.rowCount = fetched.numRows;
        if (
          filterFrom === undefined &&
          filterTo === undefined &&
          fetched.minTs !== undefined &&
          fetched.maxTs !== undefined
        ) {
          part.minTs = fetched.minTs;
          part.maxTs = fetched.maxTs;
        }
        return part;
      }
      const decoded = await readColumns(fetched.bytes, columns);
      foldFosDeletionColumns(part, decoded, filterFrom, filterTo);
      if (!fetched.wholeFile && fetched.totalRows !== undefined) {
        part.rowCount = fetched.totalRows;
        if (filterFrom === undefined && filterTo === undefined
          && fetched.minTs !== undefined && fetched.maxTs !== undefined) {
          part.minTs = Math.min(part.minTs, fetched.minTs);
          part.maxTs = Math.max(part.maxTs, fetched.maxTs);
        }
      }
      return part;
    },
  });

  return {
    rows: fold.rows,
    complete: live.truncated !== true,
    ...(live.truncated !== undefined ? { liveTruncated: live.truncated } : {}),
    stats,
  };
}
