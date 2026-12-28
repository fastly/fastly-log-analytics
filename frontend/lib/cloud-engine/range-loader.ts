import { abortError } from "./abort";
import { joinSharedWork, type SharedWork } from "./shared-work";
import { ALL_TABLE_FIELDS, getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import type { CustomField } from "./dashboard/summaries";
import { fetchManifest, type Manifest, type ManifestFile } from "./dashboard/manifest";
import { assertStrongFileRevision } from "./dashboard/file-errors";
import { IncompleteManifestError, ManifestRequestError } from "./dashboard/catalog-manifest";
import {
  browserSource,
  dashboardCacheScope,
  type DerivedFile,
} from "./dashboard/sources";
import {
  assembleProjectedParquet, fetchProjectedRanges, filterRowGroupFilter, MAX_PASS1_FALLBACK_RANGES,
  parquetFooterIdentity, planParquetProjection, readsWholeFirst, readWholeParquetFooter,
  requireAnyColumnsRowGroupFilter, shouldFallbackToWhole, timestampRowGroupFilter, wholeReadLimits,
  type ParquetFooter, type ParquetProjection, type RowGroupFilterPredicate,
} from "./dashboard/parquet-projection";
import {
  derivedProjectionIdentity,
  derivedWholeIdentity,
  effectiveProjectedColumnCount,
  isPartialCompactWindow,
  prefersWholeForWideProjection,
  readPersistentRange,
  readSharedParquetFooter,
  readWholeWithTailStitch,
  resetProjectedReadCache,
  WIDE_PROJECTION_MIN_COLUMNS,
  wholeFileIdentity,
  writePersistentRange,
} from "./dashboard/projected-read";
import { beginCloudLoading } from "./loading-progress";
import { fetchLanes, rawLaneForBytes } from "./fetch-lanes";
import { O2BFDecoder } from "./bloom-sidecar";
import {
  CloudBudgetError,
  MAX_REGISTERED_BYTES,
  type CloudBudgetDetail,
  type CloudRangeChunk,
} from "./dashboard/budget";

const MAX_RANGE_FILES = 256;
// RUM window files are a few KiB each and the open hour's stay loose until they age into a
// compact, so a day lists more of them than the request table does; the byte budget, not the file
// count, bounds that scan.
const MAX_RUM_RANGE_FILES = 2048;
const MAX_RANGE_BYTES = MAX_REGISTERED_BYTES;
const PREFETCH_CONCURRENCY = 6;
// Projected ranges are mostly a few KiB, so their round trips, not bandwidth, bound a cold load.
const RANGE_CONCURRENCY = 16;
const MAX_MEMORY_RANGE_CACHE_BYTES = 16 * 1024 * 1024;
const MAX_MEMORY_RANGE_ENTRY_BYTES = 4 * 1024 * 1024;
const MIN_CACHED_RANGE_SAVINGS_BYTES = 32 * 1024;
const MAX_SKIPPED_FILE_MEMO_ENTRIES = 2048;
const source = browserSource("");
const requestReads = new WeakMap<Request, DuckDBReadContext>();
const activeRangeDownloads = new Set<AbortController>();

type CachedRange = {
  id: string;
  fileId: string;
  start: number;
  end: number;
  bytes: ArrayBuffer;
};

type ProjectedBuild = {
  bytes: ArrayBuffer;
  cached: boolean;
  downloaded?: number;
  presentColumns?: string[];
};

type SharedFlight<T> = SharedWork<T> & {
  activeCanPersist: Set<() => boolean>;
};

let rangeLoaderEpoch = 0;
let rangeSlots = RANGE_CONCURRENCY;
const rangeWaiting: (() => void)[] = [];
const activeFlightControllers = new Set<AbortController>();
const inflightProjections = new Map<string, SharedFlight<ProjectedBuild>>();
const rangeLru = new Map<string, CachedRange>();
let rangeLruBytes = 0;
const rangesByFile = new Map<string, Set<CachedRange>>();
const skippedFileMemo = new Set<string>();

function hasSkippedFileMemo(key: string): boolean {
  if (!skippedFileMemo.has(key)) return false;
  skippedFileMemo.delete(key);
  skippedFileMemo.add(key);
  return true;
}

function rememberSkippedFile(key: string): void {
  if (skippedFileMemo.has(key)) {
    skippedFileMemo.delete(key);
  } else if (skippedFileMemo.size >= MAX_SKIPPED_FILE_MEMO_ENTRIES) {
    const oldest = skippedFileMemo.values().next().value;
    if (oldest !== undefined) skippedFileMemo.delete(oldest);
  }
  skippedFileMemo.add(key);
}

function touchCachedRange(entry: CachedRange): void {
  rangeLru.delete(entry.id);
  rangeLru.set(entry.id, entry);
}

function deleteCachedRange(entry: CachedRange): void {
  if (!rangeLru.delete(entry.id)) return;
  rangeLruBytes -= entry.bytes.byteLength;
  const set = rangesByFile.get(entry.fileId);
  if (set) {
    set.delete(entry);
    if (set.size === 0) rangesByFile.delete(entry.fileId);
  }
}

function evictFileRanges(fileId: string): void {
  const set = rangesByFile.get(fileId);
  if (!set) return;
  for (const entry of [...set]) deleteCachedRange(entry);
}

function rememberRange(fileId: string, start: number, end: number, bytes: ArrayBuffer): void {
  const length = bytes.byteLength;
  if (length <= 0 || length !== end - start || length > MAX_MEMORY_RANGE_ENTRY_BYTES) return;
  const id = `${fileId}\0${start}\0${end}`;
  const existing = rangeLru.get(id);
  if (existing) {
    touchCachedRange(existing);
    return;
  }
  const set = rangesByFile.get(fileId);
  if (set) {
    for (const candidate of [...set]) {
      if (candidate.start >= start && candidate.end <= end) {
        deleteCachedRange(candidate);
      } else if (candidate.start <= start && candidate.end >= end) {
        touchCachedRange(candidate);
        return;
      }
    }
  }
  while (rangeLru.size > 0 && rangeLruBytes + length > MAX_MEMORY_RANGE_CACHE_BYTES) {
    const oldest = rangeLru.values().next().value;
    if (!oldest) break;
    deleteCachedRange(oldest);
  }
  if (rangeLruBytes + length > MAX_MEMORY_RANGE_CACHE_BYTES) return;
  const entry: CachedRange = { id, fileId, start, end, bytes: bytes.slice(0) };
  rangeLru.set(id, entry);
  rangeLruBytes += length;
  let fileSet = rangesByFile.get(fileId);
  if (!fileSet) {
    fileSet = new Set();
    rangesByFile.set(fileId, fileSet);
  }
  fileSet.add(entry);
}

function planCachedRange(fileId: string, start: number, end: number): {
  parts: { start: number; end: number; entry?: CachedRange }[];
  savedBytes: number;
} {
  const entries = rangesByFile.get(fileId);
  if (!entries || entries.size === 0) return { parts: [{ start, end }], savedBytes: 0 };
  const overlapping = [...entries].filter((entry) => entry.start < end && entry.end > start);
  if (overlapping.length === 0) return { parts: [{ start, end }], savedBytes: 0 };
  const parts: { start: number; end: number; entry?: CachedRange }[] = [];
  let cursor = start;
  let savedBytes = 0;
  while (cursor < end) {
    let best: CachedRange | undefined;
    for (const entry of overlapping) {
      if (entry.start <= cursor && entry.end > cursor && (!best || entry.end > best.end)) {
        best = entry;
      }
    }
    if (best) {
      const partEnd = Math.min(best.end, end);
      parts.push({ start: cursor, end: partEnd, entry: best });
      savedBytes += partEnd - cursor;
      cursor = partEnd;
      continue;
    }
    let nextStart = end;
    for (const entry of overlapping) {
      if (entry.start > cursor && entry.start < nextStart) nextStart = entry.start;
    }
    parts.push({ start: cursor, end: nextStart });
    cursor = nextStart;
  }
  return { parts, savedBytes };
}

function uncoveredRangePlan(
  fileId: string,
  plan: ParquetProjection,
): { ranges: { start: number; end: number }[]; bytes: number; savedBytes: number } {
  const tailStart = plan.footer.tail?.start ?? Infinity;
  const ranges: { start: number; end: number }[] = [];
  let bytes = 0;
  let savedBytes = 0;
  for (const r of plan.ranges) {
    const end = Math.min(r.end, tailStart);
    if (end <= r.start) continue;
    const { parts, savedBytes: rangeSaved } = planCachedRange(fileId, r.start, end);
    const fullHit = parts.length === 1 && Boolean(parts[0].entry);
    if (fullHit) {
      savedBytes += rangeSaved;
      continue;
    }
    if (rangeSaved < MIN_CACHED_RANGE_SAVINGS_BYTES) {
      ranges.push({ start: r.start, end });
      bytes += end - r.start;
      continue;
    }
    savedBytes += rangeSaved;
    for (const part of parts) {
      if (!part.entry) {
        ranges.push({ start: part.start, end: part.end });
        bytes += part.end - part.start;
      }
    }
  }
  return { ranges, bytes, savedBytes };
}

async function inRangeSlot<T>(
  flightSignal: AbortSignal,
  read: () => Promise<T>,
  lane: "raw" | "large" = "raw",
): Promise<T> {
  flightSignal.throwIfAborted();
  if (rangeSlots === 0) {
    await new Promise<void>((resolve, reject) => {
      const wake = () => {
        flightSignal.removeEventListener("abort", onAbort);
        resolve();
      };
      const onAbort = () => {
        const idx = rangeWaiting.indexOf(wake);
        if (idx !== -1) rangeWaiting.splice(idx, 1);
        reject(flightSignal.reason);
      };
      flightSignal.addEventListener("abort", onAbort, { once: true });
      rangeWaiting.push(wake);
    });
  } else {
    rangeSlots--;
  }
  try {
    return await fetchLanes.run(lane, () => {
      flightSignal.throwIfAborted();
      return read();
    }, flightSignal);
  } finally {
    const next = rangeWaiting.shift();
    if (next) next();
    else rangeSlots++;
  }
}

export function runSharedFlight<T>(
  flights: Map<string, SharedFlight<T>>,
  key: string,
  signal: AbortSignal,
  canPersistWaiter: () => boolean,
  start: (sharedSignal: AbortSignal, canPersist: () => boolean) => Promise<T>,
): Promise<T> {
  signal.throwIfAborted();
  let shared = flights.get(key);
  if (!shared || shared.settled || shared.controller.signal.aborted) {
    const controller = new AbortController();
    const startEpoch = rangeLoaderEpoch;
    const activeCanPersist = new Set<() => boolean>();
    activeFlightControllers.add(controller);
    const created: SharedFlight<T> = {
      controller,
      waiters: 0,
      settled: false,
      activeCanPersist,
      promise: undefined as unknown as Promise<T>,
    };
    const canPersist = () =>
      !controller.signal.aborted
      && startEpoch === rangeLoaderEpoch
      && [...activeCanPersist].some((fn) => fn());
    created.promise = start(controller.signal, canPersist).finally(() => {
      created.settled = true;
      activeFlightControllers.delete(controller);
      if (flights.get(key) === created) flights.delete(key);
    });
    created.promise.catch(() => {});
    flights.set(key, created);
    shared = created;
  }
  const active = shared;
  active.activeCanPersist.add(canPersistWaiter);
  return joinSharedWork(active, signal, {
    abortedSignal: "leave",
    onLeave: () => active.activeCanPersist.delete(canPersistWaiter),
  });
}

export { CloudBudgetError, type CloudBudgetDetail, type CloudRangeChunk };

export function formatBudgetAmount(unit: CloudBudgetDetail["unit"], amount: number): string {
  return unit === "files" ? `${amount} files` : `${(amount / (1024 * 1024)).toFixed(1)} MiB`;
}

/** A listing stops one past a file limit, so that count only says the limit is exceeded. */
export function formatBudgetNeed({ unit, needed, limit }: CloudBudgetDetail): string {
  return unit === "files" && needed === limit + 1 ? `more than ${limit} files` : formatBudgetAmount(unit, needed);
}

function overBudget(
  detail: CloudBudgetDetail,
  chunks?: readonly CloudRangeChunk[],
): CloudBudgetError {
  return new CloudBudgetError(
    `Cloud query range needs ${formatBudgetNeed(detail)} but the browser scan budget is ${
      formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter time range`,
    detail,
    chunks,
  );
}

function splitTimeChunks(fromIso: string, toIso: string): CloudRangeChunk[] | undefined {
  const fromMs = Date.parse(fromIso);
  const toMs = Date.parse(toIso);
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs - fromMs <= 60_000) {
    return undefined;
  }
  const midMs = Math.floor((fromMs + toMs) / 2);
  if (midMs <= fromMs || midMs >= toMs) return undefined;
  const midIso = new Date(midMs).toISOString();
  return [
    { from: fromIso, to: midIso },
    { from: midIso, to: toIso },
  ];
}

export function packFileChunks<T extends ManifestFile>(
  list: readonly T[],
  byteOf: (file: T) => number,
  fileLimit: number,
  byteLimit: number,
  fallbackFrom: string,
  fallbackTo: string,
): CloudRangeChunk[] | undefined {
  if (list.length <= 1) return undefined;
  const sorted = [...list].sort(
    (a, b) => (Date.parse(a.start) || 0) - (Date.parse(b.start) || 0)
      || (Date.parse(a.end) || 0) - (Date.parse(b.end) || 0)
      || a.key.localeCompare(b.key),
  );
  const parentFromMs = Date.parse(fallbackFrom);
  const parentToMs = Date.parse(fallbackTo);
  const hasParentBounds = Number.isFinite(parentFromMs) && Number.isFinite(parentToMs) && parentFromMs < parentToMs;
  const chunks: CloudRangeChunk[] = [];
  let cur: T[] = [];
  let curBytes = 0;
  const flush = () => {
    if (cur.length === 0) return;
    const starts = cur.map((f) => Date.parse(f.start)).filter(Number.isFinite);
    const ends = cur.map((f) => Date.parse(f.end)).filter(Number.isFinite);
    let fromMs = starts.length ? Math.min(...starts) : parentFromMs;
    let toMs = ends.length ? Math.max(...ends) : parentToMs;
    if (hasParentBounds) {
      fromMs = Math.max(parentFromMs, fromMs);
      toMs = Math.min(parentToMs, toMs);
    }
    const valid = Number.isFinite(fromMs) && Number.isFinite(toMs) && fromMs < toMs;
    const from = valid ? new Date(fromMs).toISOString() : fallbackFrom;
    const to = valid ? new Date(toMs).toISOString() : fallbackTo;
    chunks.push({ from, to, fileKeys: new Set(cur.map((f) => f.key)) });
    cur = [];
    curBytes = 0;
  };
  for (const file of sorted) {
    const fileBytes = Math.max(0, byteOf(file));
    if (cur.length > 0 && (cur.length >= fileLimit || curBytes + fileBytes > byteLimit)) {
      flush();
    }
    cur.push(file);
    curBytes += fileBytes;
  }
  flush();
  return chunks.length > 1 ? chunks : undefined;
}

/**
 * The Cloud file source the range loader reads through, scoped to a service
 * when one is named; its cache scope follows the signed-in identity.
 */
export function cloudFileSource(serviceId?: string) {
  const scoped = serviceId ? source.withOptions({ serviceId }) : source;
  return { ...scoped, cacheScope: `${dashboardCacheScope()}:${serviceId ?? ""}` };
}

export function resetRangeLoaderCache(): void {
  rangeLoaderEpoch += 1;
  for (const downloads of activeRangeDownloads) {
    downloads.abort(abortError());
  }
  activeRangeDownloads.clear();
  for (const controller of activeFlightControllers) {
    controller.abort(abortError());
  }
  activeFlightControllers.clear();
  inflightProjections.clear();
  rangeLru.clear();
  rangesByFile.clear();
  rangeLruBytes = 0;
  skippedFileMemo.clear();
  resetProjectedReadCache();
  source.clearMemoryCache?.();
}

export function scopedFetchJson(serviceId?: string) {
  if (!serviceId) return source.fetchJson;
  return source.withOptions({ serviceId }).fetchJson;
}

const fileIdentity = (scope: string, serviceId: string | undefined, dataset: string, file: ManifestFile) =>
  [scope, serviceId ?? "", dataset, file.key, file.etag ?? "", file.size, file.schema_version ?? "",
    ...(file.etag ? ["strong-etag-v1"] : [])];

export function bindCloudReadContext(request: Request, context: DuckDBReadContext): Request {
  requestReads.set(request, context);
  return request;
}

export function cloudReadContext(request: Request): DuckDBReadContext {
  const context = requestReads.get(request) ?? getDuckDBEngine().readContext();
  context.assertCurrent();
  return context;
}

export async function ensureCloudRange(
  from: string,
  to: string,
  signal: AbortSignal,
  datasets: readonly string[] = ["request"],
  options: {
    serviceId?: string;
    customFields?: readonly CustomField[];
    rumTables?: readonly ("vitals" | "errors")[];
    /** Reuse an already-listed raw manifest when dataset and bounds match. */
    prefetchedManifest?: { dataset: string; from: string; to: string; manifest: Manifest };
    /** Restrict registration to this disjoint subset of manifest file keys (used by chunked streaming). */
    fileKeys?: ReadonlySet<string>;
    /** Cap total compressed bytes loaded per call (for both whole-file and projected scans). */
    maxBytes?: number;
    /**
     * Loads only these request columns, read as byte ranges, and budgets the
     * range on their footer-measured bytes (at most `maxBytes`, capped at and
     * defaulting to what DuckDB can register) instead of whole-file sizes. Files a listing from
     * `wider.from` to the range end would include also load `wider.columns`,
     * so they share the cache entries of an earlier load of that range.
     */
    projection?: {
      columns: readonly string[];
      /** Skip files whose schema has none of these columns without downloading their data ranges. */
      requireAnyColumns?: readonly string[];
      /** Exact-value include/exclude filters used to prune non-matching Parquet row groups via footer statistics. */
      filters?: readonly RowGroupFilterPredicate[];
      /** Fetch files up to this size whole-first when total candidates fit `byteLimit`, avoiding footer probes and range fan-out across multi-pass scans (e.g. /sessions). */
      preferWholeUpToBytes?: number;
      /** Skip the `closedHourUpToBytes` whole-file override for initial reads while keeping the `MAX_PASS1_FALLBACK_RANGES` whole-file fallback. */
      preferRanges?: boolean;
      maxBytes?: number;
      maxFiles?: number;
      /** Stop listing once the range holds more than `maxFiles`, for a caller that then refuses it whole instead of reading the packed chunks. */
      stopListingAtMaxFiles?: boolean;
      /** Called once a load is within budget, with the bytes it was budgeted on, so a caller can share one budget across loads. */
      onMeasured?: (bytes: number) => void;
      wider?: { from: string; columns: readonly string[] };
    };
  } = {},
): Promise<DuckDBReadContext> {
  const projection = options.projection;
  if (projection && !datasets.includes("request"))
    throw new Error("Cloud column projection applies to request files only");
  const projectedColumns = projection ? new Set(projection.columns) : null;
  const requiredAnyColumns = projection?.requireAnyColumns?.length ? new Set(projection.requireAnyColumns) : null;
  const wider = projection?.wider;
  const widerColumns = wider ? new Set([...projection.columns, ...wider.columns]) : null;
  const widerFromMs = wider ? Math.floor(Date.parse(wider.from) / 1000) * 1000 : NaN;
  if (wider && !Number.isFinite(widerFromMs)) throw new Error("Invalid Cloud projection range");
  // DuckDB registers at most MAX_REGISTERED_BYTES, so a larger projection budget could only fail later.
  const byteLimit = Math.min(
    options.maxBytes ?? MAX_RANGE_BYTES,
    projection?.maxBytes ?? MAX_RANGE_BYTES,
    MAX_REGISTERED_BYTES,
  );
  const fileLimit = datasets.every((dataset) => dataset === "rum")
    ? MAX_RUM_RANGE_FILES
    : Math.min(projection?.maxFiles ?? MAX_RANGE_FILES, 1024);
  const rumTableSet = options.rumTables ? new Set(options.rumTables) : null;
  const fileKeyFilter = options.fileKeys;
  const rumTableForKey = (key: string): "vitals" | "errors" | null =>
    key.includes("/client_vitals/") ? "vitals"
      : key.includes("/client_errors/") ? "errors" : null;
  const filterManifestFiles = (dataset: string, manifestFiles: readonly ManifestFile[]): readonly ManifestFile[] => {
    let list = manifestFiles;
    if (fileKeyFilter) {
      list = list.filter((file) => fileKeyFilter.has(file.key));
    }
    if (dataset !== "rum" || !rumTableSet) return list;
    return list.filter((file) => {
      const table = rumTableForKey(file.key);
      if (table !== null && !rumTableSet.has(table)) return false;
      return file.rows !== 0;
    });
  };
  const fetchJson = scopedFetchJson(options.serviceId);
  // Native discovery has second precision; SQL retains the original bounds.
  const listFrom = new Date(Math.floor(Date.parse(from) / 1000) * 1000).toISOString();
  const listTo = new Date(Math.ceil(Date.parse(to) / 1000) * 1000).toISOString();
  const rangeSpanMs = Date.parse(listTo) - Date.parse(listFrom);
  const fetchManifests = async () => {
    let manifests: Awaited<ReturnType<typeof fetchManifest>>[];
    try {
      manifests = await Promise.all(datasets.map((dataset) =>
        options.prefetchedManifest &&
        options.prefetchedManifest.dataset === dataset &&
        options.prefetchedManifest.from === listFrom &&
        options.prefetchedManifest.to === listTo
          ? Promise.resolve(options.prefetchedManifest.manifest)
          : projection?.stopListingAtMaxFiles && !fileKeyFilter
            ? fetchManifest(fetchJson, listFrom, listTo, signal, dataset, "raw", undefined, fileLimit)
            : fetchManifest(fetchJson, listFrom, listTo, signal, dataset, "raw"),
      ));
    } catch (error) {
      if (
        error instanceof IncompleteManifestError ||
        (error instanceof ManifestRequestError && (
          error.status === 413 ||
          (error.status === 503 && error.code !== "catalog_head_behind" && rangeSpanMs > 6 * 3_600_000)
        ))
      ) {
        throw overBudget(
          { unit: "files", needed: fileLimit + 1, limit: fileLimit },
          splitTimeChunks(listFrom, listTo),
        );
      }
      throw error;
    }
    signal.throwIfAborted();
    if (manifests.some((manifest) => !manifest.complete)) {
      throw overBudget(
        { unit: "files", needed: fileLimit + 1, limit: fileLimit },
        splitTimeChunks(listFrom, listTo),
      );
    }
    return manifests;
  };

  let preListedManifests: Awaited<ReturnType<typeof fetchManifests>> | null = null;
  if (rumTableSet) {
    signal.throwIfAborted();
    preListedManifests = await fetchManifests();
    const hasMatchingFiles = preListedManifests.some(
      (manifest, index) => filterManifestFiles(datasets[index], manifest.files).length > 0,
    );
    if (!hasMatchingFiles) {
      return {
        assertCurrent: () => { signal.throwIfAborted(); },
        release: () => {},
        getPresentColumns: async () => new Set<string>(),
        getCustomColumnTypes: () => new Map(),
        getFileMeta: () => undefined,
        querySql: async () => [],
        executeSql: async () => [],
        forEachRow: async () => { signal.throwIfAborted(); },
      };
    }
  }

  const engine = getDuckDBEngine();
  const generation = await engine.beginRequest();
  generation.assertCurrent();
  signal.throwIfAborted();
  const loading = beginCloudLoading("listing");
  // WASM instantiation needs nothing from the listing, so it overlaps it. A
  // failure here surfaces from the first DuckDB operation below.
  engine.prewarm().catch(() => {});
  let success = false;
  try {
    const manifests = preListedManifests ?? await fetchManifests();
    generation.assertCurrent();
    const fileSource = options.serviceId ? source.withOptions({ serviceId: options.serviceId }) : source;
    const scope = dashboardCacheScope();
    const wholeScope = options.serviceId ? `${scope}:${options.serviceId}` : scope;
    const files = manifests.flatMap((manifest, index) =>
      filterManifestFiles(datasets[index], manifest.files).map((file) => {
        assertStrongFileRevision(file);
        const identity = fileIdentity(scope, options.serviceId, datasets[index], file);
        const isWider = Boolean(widerColumns && Date.parse(file.end) > widerFromMs);
        const columns = datasets[index] === "request" ? (isWider ? widerColumns : projectedColumns) : null;
        return { ...file, dataset: datasets[index], identity, isWider, columns,
          wholeKey: wholeFileIdentity(wholeScope, file, datasets[index]),
          derivedWholeKey: derivedWholeIdentity(wholeScope, file, datasets[index]),
          footerKey: parquetFooterIdentity(wholeScope, file),
          derivedProjectionKey: columns ? derivedProjectionIdentity(wholeScope, file, [...columns]) : null,
          scopedKey: JSON.stringify([...identity,
            ...columns ? ["projection", ...[...columns].sort()] : []]),
        };
      }),
    );
    const rangeFromMs = Date.parse(from);
    const rangeToMs = Date.parse(to);
    const rowGroupFilters = projection?.filters?.length ? projection.filters : null;
    const sortedReqAny = requiredAnyColumns ? [...requiredAnyColumns].sort() : null;
    const canonicalFilters = rowGroupFilters
      ? [...new Set(rowGroupFilters.map((f) => JSON.stringify([f.field, f.mode, [...new Set(f.values)].sort()])))].sort()
      : null;
    const fileWinFrom = (file: typeof files[number]) =>
      file.isWider && Number.isFinite(widerFromMs) ? Math.min(rangeFromMs, widerFromMs) : rangeFromMs;
    const timeBoundsForFile = (file: typeof files[number]): [number, number] | null => {
      const winFrom = fileWinFrom(file);
      return Number.isFinite(winFrom) && Number.isFinite(rangeToMs) ? [winFrom, rangeToMs] : null;
    };
    const emptyFileMemoKey = (file: typeof files[number]) =>
      JSON.stringify([wholeScope, file.footerKey, "emptyFile"]);
    const reqAnyMemoKey = (file: typeof files[number]) =>
      sortedReqAny ? JSON.stringify([wholeScope, file.footerKey, "reqAny", sortedReqAny]) : null;
    const rgEmptyMemoKey = (file: typeof files[number]) =>
      JSON.stringify([wholeScope, file.footerKey, "rgEmpty", timeBoundsForFile(file), canonicalFilters, sortedReqAny]);
    const planForFile = (file: typeof files[number], footer: ParquetFooter, bfBitmask: Uint8Array | null = null): ParquetProjection => {
      const winFrom = fileWinFrom(file);
      const byTime = Number.isFinite(winFrom) && Number.isFinite(rangeToMs)
        ? timestampRowGroupFilter(footer.metadata, winFrom, rangeToMs) : null;
      const byFilters = rowGroupFilters ? filterRowGroupFilter(footer.metadata, rowGroupFilters) : null;
      const byRequiredAny = requiredAnyColumns
        ? requireAnyColumnsRowGroupFilter(footer.metadata, requiredAnyColumns) : null;
      const predicates = [byTime, byFilters, byRequiredAny].filter(
        (fn): fn is (rowGroup: number) => boolean => fn !== null,
      );
      const keep = (predicates.length || bfBitmask)
        ? (rg: number) => {
            if (bfBitmask && (bfBitmask[Math.floor(rg / 8)] & (1 << (rg % 8))) === 0) return false;
            return predicates.every((fn) => fn(rg));
          }
        : undefined;
      return planParquetProjection(footer, file.columns!, keep);
    };
    if (files.length > fileLimit) {
      throw overBudget(
        { unit: "files", needed: files.length, limit: fileLimit },
        packFileChunks(files, (file) => (projectedColumns && file.columns ? Math.min(file.size, byteLimit) : file.size), fileLimit, byteLimit, listFrom, listTo),
      );
    }
    const wholeBytes = files.reduce((total, file) => total + file.size, 0);
    if (!projection && wholeBytes > byteLimit) {
      throw overBudget(
        { unit: "bytes", needed: wholeBytes, limit: byteLimit },
        packFileChunks(files, (file) => file.size, fileLimit, byteLimit, listFrom, listTo),
      );
    }
    const downloads = new AbortController();
    activeRangeDownloads.add(downloads);
    const abortDownloads = () => downloads.abort(signal.reason);
    signal.addEventListener("abort", abortDownloads, { once: true });
    if (signal.aborted) abortDownloads();
    const fetchRangeWithSignal = (file: typeof files[number], start: number, end: number, flightSignal: AbortSignal) =>
      inRangeSlot(flightSignal, () => fileSource.fetchRange(file, start, end, flightSignal, "low"));
    const fetchCachedRange = async (
      file: typeof files[number],
      start: number,
      end: number,
      flightSignal: AbortSignal,
      canPersist: () => boolean,
      persistRange = true,
    ): Promise<{ bytes: ArrayBuffer; networkBytes: number }> => {
      if (!file.etag) {
        const bytes = await fetchRangeWithSignal(file, start, end, flightSignal);
        return { bytes, networkBytes: bytes.byteLength };
      }
      const fileId = file.footerKey;
      const length = end - start;
      const { parts, savedBytes } = planCachedRange(fileId, start, end);
      if (parts.length === 1 && parts[0].entry) {
        touchCachedRange(parts[0].entry);
        return {
          bytes: parts[0].entry.bytes.slice(start - parts[0].entry.start, end - parts[0].entry.start),
          networkBytes: 0,
        };
      }
      const persistedFull = await readPersistentRange(
        wholeScope,
        fileSource.readDerivedFile,
        file,
        start,
        end,
        flightSignal,
      );
      if (persistedFull) {
        if (canPersist() && !flightSignal.aborted) rememberRange(fileId, start, end, persistedFull);
        return { bytes: persistedFull, networkBytes: 0 };
      }
      if (savedBytes < MIN_CACHED_RANGE_SAVINGS_BYTES) {
        const bytes = await fetchRangeWithSignal(file, start, end, flightSignal);
        if (canPersist() && !flightSignal.aborted) {
          rememberRange(fileId, start, end, bytes);
          if (persistRange) {
            void writePersistentRange(
              wholeScope,
              fileSource.writeDerivedFile,
              file,
              start,
              end,
              bytes,
            )?.catch?.(() => {});
          }
        }
        return { bytes, networkBytes: bytes.byteLength };
      }
      const stitchCacheable = length <= MAX_MEMORY_RANGE_ENTRY_BYTES && parts.every(
        (part) => !part.entry || (part.entry.start >= start && part.entry.end <= end),
      );
      const snapshots = parts.map((part) => {
        if (!part.entry) return null;
        touchCachedRange(part.entry);
        return part.entry.bytes.slice(part.start - part.entry.start, part.end - part.entry.start);
      });
      let networkBytes = 0;
      const resolved = await Promise.all(parts.map(async (part, index) => {
        const snap = snapshots[index];
        if (snap) return snap;
        const persistedPart = await readPersistentRange(
          wholeScope,
          fileSource.readDerivedFile,
          file,
          part.start,
          part.end,
          flightSignal,
        );
        if (persistedPart) {
          if (!stitchCacheable && canPersist() && !flightSignal.aborted) {
            rememberRange(fileId, part.start, part.end, persistedPart);
          }
          return persistedPart;
        }
        const buf = await fetchRangeWithSignal(file, part.start, part.end, flightSignal);
        networkBytes += buf.byteLength;
        if (!stitchCacheable && canPersist() && !flightSignal.aborted) {
          rememberRange(fileId, part.start, part.end, buf);
          if (persistRange) {
            void writePersistentRange(
              wholeScope,
              fileSource.writeDerivedFile,
              file,
              part.start,
              part.end,
              buf,
            )?.catch?.(() => {});
          }
        }
        return buf;
      }));
      const out = new Uint8Array(length);
      for (let i = 0; i < parts.length; i++) {
        out.set(new Uint8Array(resolved[i]), parts[i].start - start);
      }
      if (stitchCacheable && canPersist() && !flightSignal.aborted) {
        rememberRange(fileId, start, end, out.buffer);
        if (persistRange) {
          void writePersistentRange(
            wholeScope,
            fileSource.writeDerivedFile,
            file,
            start,
            end,
            out.buffer,
          )?.catch?.(() => {});
        }
      }
      return { bytes: out.buffer, networkBytes };
    };
    const canPersistDerived = () => {
      if (downloads.signal.aborted) return false;
      try {
        generation.assertCurrent();
        return true;
      } catch {
        return false;
      }
    };
    const readFooterWithSignal = (file: typeof files[number], flightSignal: AbortSignal, canPersist: () => boolean) =>
      readSharedParquetFooter({
        fileKey: file.key,
        size: file.size,
        footerKey: file.footerKey,
        readDerivedFile: fileSource.readDerivedFile,
        writeDerivedFile: fileSource.writeDerivedFile,
        fetchRange: (start, end, sharedSignal) => fetchRangeWithSignal(file, start, end, sharedSignal),
        signal: flightSignal,
        canPersist,
        cacheInMemory: Boolean(file.etag),
      }).then((result) => result.footer);
    const readFooter = async (file: typeof files[number]) => {
      const footer = await readFooterWithSignal(file, downloads.signal, canPersistDerived);
      generation.assertCurrent();
      downloads.signal.throwIfAborted();
      return footer;
    };
    const fetchWholeWithSignal = async (file: typeof files[number], flightSignal: AbortSignal) => {
      const lane = rawLaneForBytes(file.size);
      const fetched = await inRangeSlot(
        flightSignal,
        () => fileSource.fetchFile(file.key, flightSignal, {
          identity: file.wholeKey,
          expectedEtag: file.etag,
          ...(lane === "large" ? { priority: "low" as const } : {}),
        }),
        lane,
      );
      if (fetched.bytes.byteLength !== file.size) {
        throw new Error(`Whole-file read of ${file.key} returned ${fetched.bytes.byteLength} bytes, not ${file.size}`);
      }
      return fetched;
    };
    const fetchWhole = (file: typeof files[number]) => fetchWholeWithSignal(file, downloads.signal);

    try {
      const plans = new Map<string, ParquetProjection>();
      const persisted = new Map<string, DerivedFile>();
      // Files read whole skip their footer reads. They download before the budget check, so they
      // are read whole only when together they fit the budget.
      const wholeFirst = new Set<string>();
      const wholes = new Map<string, Awaited<ReturnType<typeof fetchWhole>>>();
      const skippedKeys = new Set<string>();
      const preferWholeUpToBytes = projection?.preferWholeUpToBytes ?? 0;
      const rangeWindow = { fromMs: Date.parse(from), toMs: Date.parse(to) };
      const effectiveColumnCount = projectedColumns !== null ? effectiveProjectedColumnCount(projectedColumns) : 0;
      const projectionNow = Date.now();
      const shouldReadWholeFirst = (file: typeof files[number], nowMs: number) =>
        (readsWholeFirst(file, nowMs, projection?.columns ?? null, projection?.preferRanges)
          && !(file.size > wholeReadLimits.anyUpToBytes && isPartialCompactWindow(file, rangeWindow)))
        || (projectedColumns !== null && prefersWholeForWideProjection(file, effectiveColumnCount, rangeWindow))
        || (preferWholeUpToBytes > 0 && file.size > 0 && file.size <= preferWholeUpToBytes);
      const shouldFallbackToWholeForFile = (
        file: typeof files[number],
        targetPlan: { ranges: readonly { start: number; end: number }[] },
        plannedBytes: number,
        fullPlan: ParquetProjection,
        cachedSavedBytes = 0,
      ): boolean => {
        if (shouldFallbackToWhole(targetPlan, file.size, plannedBytes)) return true;
        if (fullPlan.rowGroups.length === 0) return false;
        if (requiredAnyColumns && !fullPlan.presentColumns.some((col) => requiredAnyColumns.has(col))) return false;
        if (wholeReadLimits.closedHourUpToBytes <= 0 || file.size > wholeReadLimits.closedHourUpToBytes) return false;
        // Keep ranged Pass 2 reads when cached Pass 1 bytes already cover at least as much as the uncovered delta.
        if (cachedSavedBytes > 0 && cachedSavedBytes >= plannedBytes) return false;
        return targetPlan.ranges.length > MAX_PASS1_FALLBACK_RANGES
          && readsWholeFirst(file, projectionNow, null);
      };
      const planWholeFallback = (file: typeof files[number], plan: ParquetProjection) => {
        const plannedRangeBytes = plan.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
        const cachedPlan = file.etag ? uncoveredRangePlan(file.footerKey, plan) : null;
        const useCached = Boolean(cachedPlan && cachedPlan.savedBytes > 0);
        const targetRanges = useCached ? cachedPlan!.ranges : plan.ranges;
        const targetBytes = useCached ? cachedPlan!.bytes : plannedRangeBytes;
        const fallback = targetRanges.length > 0 && shouldFallbackToWholeForFile(
          file,
          { ranges: targetRanges },
          targetBytes,
          plan,
          useCached ? cachedPlan!.savedBytes : 0,
        );
        return { fallback, wireBytes: fallback ? file.size : targetBytes };
      };
      if (projectedColumns) {
        loading.update({ stage: "files" });
        const isMemoSkipped = (file: typeof files[number]): boolean => {
          if (!file.etag) return false;
          if (hasSkippedFileMemo(emptyFileMemoKey(file))) return true;
          const reqAnyKey = reqAnyMemoKey(file);
          if (reqAnyKey && hasSkippedFileMemo(reqAnyKey)) return true;
          return hasSkippedFileMemo(rgEmptyMemoKey(file));
        };
        const unknown: typeof files = [];
        for (const file of files) {
          if (file.columns === null || engine.getFileMeta(file.scopedKey)) continue;
          if (isMemoSkipped(file)) {
            skippedKeys.add(file.scopedKey);
            continue;
          }
          unknown.push(file);
        }
        if (unknown.some((file) => !(file.size > 0))) throw new Error("Cloud file listing has no file size to project");
        const residentPriorBytes = files.reduce(
          (sum, file) => sum + (engine.getFileMeta(file.scopedKey)?.byteLength ?? 0),
          0,
        );
        const now = projectionNow;
        const EARLY_PROBE_BATCH = 16;
        const SMALL_EARLY_PROBE_BATCH = 4;
        const EXTREME_OVER_BUDGET_FACTOR = 4;
        const totalUnknownListedBytes = unknown.reduce((sum, file) => sum + file.size, 0);
        // When raw listed bytes already exceed 4x byteLimit, probe 4 footers first instead of 16
        // so severely over-budget scans fail before reading megabytes of blind footer tails.
        const isExtremeOverBudget =
          projection?.maxBytes !== undefined &&
          !requiredAnyColumns &&
          totalUnknownListedBytes > byteLimit * EXTREME_OVER_BUDGET_FACTOR;
        const initialProbeBatch = isExtremeOverBudget ? SMALL_EARLY_PROBE_BATCH : EARLY_PROBE_BATCH;
        const earlyAbortOnBudget =
          projection?.maxBytes !== undefined && !requiredAnyColumns && unknown.length > initialProbeBatch;
        // When `earlyAbortOnBudget` is set, read footers first on larger files so over-budget scans
        // abort before downloading whole compacts. Small files <= `anyUpToBytes` are still admitted
        // ahead of `earlyAbortOnBudget`, `MAX_NARROW_WHOLE_FIRST_BYTES`, and compact reserves (bounded
        // by `availableBudget`). When `requireAnyColumns` is set, only files up to `anyUpToBytes`
        // read whole-first so larger files lacking required columns still prune on footer probes.
        const isSmallWhole = (file: typeof unknown[number]) =>
          Number.isSafeInteger(file.size) && file.size > 0 && file.size <= wholeReadLimits.anyUpToBytes;
        const smallCandidates = unknown.filter(isSmallWhole);
        const allowRequiredAnyWhole = requiredAnyColumns !== null && preferWholeUpToBytes > 0;
        const largeCandidates = earlyAbortOnBudget || (requiredAnyColumns && !allowRequiredAnyWhole)
          ? []
          : unknown.filter((file) =>
              !isSmallWhole(file) &&
              (allowRequiredAnyWhole
                ? file.size <= preferWholeUpToBytes &&
                  readsWholeFirst(file, now, projection?.columns ?? null, projection?.preferRanges) &&
                  !(file.size > wholeReadLimits.anyUpToBytes && isPartialCompactWindow(file, rangeWindow))
                : shouldReadWholeFirst(file, now)));
        const hasWideProjectionFile =
          !requiredAnyColumns &&
          !earlyAbortOnBudget &&
          files.some((file) => file.columns !== null && prefersWholeForWideProjection(file, effectiveColumnCount, rangeWindow));
        const MAX_NARROW_WHOLE_FIRST_BYTES = 10 * 1024 * 1024;
        const MEDIUM_NARROW_MIN_COLUMNS = 10;
        const availableBudget = Math.max(0, byteLimit - residentPriorBytes);
        const reserveOf = (file: typeof unknown[number]) =>
          effectiveColumnCount <= 4
            ? Math.min(Math.ceil(file.size * 0.25), 256 * 1024)
            : Math.min(
                file.size,
                Math.max(256 * 1024, Math.ceil(file.size * Math.min(0.5, effectiveColumnCount / 32))),
              );
        let remainingReserve = unknown.reduce((sum, file) => sum + reserveOf(file), 0);
        const smallCandidateBytes = smallCandidates.reduce((total, file) => total + file.size, 0);
        const largeCandidateBytes = largeCandidates.reduce((total, file) => total + file.size, 0);
        const candidateBytes = smallCandidateBytes + largeCandidateBytes;
        const isMediumNarrow =
          !requiredAnyColumns &&
          !earlyAbortOnBudget &&
          effectiveColumnCount >= MEDIUM_NARROW_MIN_COLUMNS &&
          effectiveColumnCount < WIDE_PROJECTION_MIN_COLUMNS;
        // Chunked medium-narrow passes already fit byteLimit via packFileChunks; keep closed-hour
        // candidates whole-first per chunk so they skip footer probes before 200-full fallback.
        const allowChunkWholeFirst = Boolean(fileKeyFilter) && isMediumNarrow;
        const narrowWholeCapExceeded =
          !allowChunkWholeFirst &&
          effectiveColumnCount < WIDE_PROJECTION_MIN_COLUMNS &&
          candidateBytes > MAX_NARROW_WHOLE_FIRST_BYTES;
        // When an unchunked medium-narrow scan's reserve already exceeds availableBudget,
        // wholeFirst would be empty and every file would probe its footer before chunking.
        const mediumNarrowChunkOverflow =
          !fileKeyFilter &&
          isMediumNarrow &&
          projection?.maxBytes === undefined &&
          residentPriorBytes + candidateBytes > byteLimit &&
          remainingReserve > availableBudget;
        if (residentPriorBytes + candidateBytes <= byteLimit && !narrowWholeCapExceeded) {
          for (const file of smallCandidates) wholeFirst.add(file.scopedKey);
          for (const file of largeCandidates) wholeFirst.add(file.scopedKey);
        } else if ((hasWideProjectionFile || mediumNarrowChunkOverflow) && residentPriorBytes + candidateBytes > byteLimit) {
          throw overBudget(
            { unit: "bytes", needed: residentPriorBytes + candidateBytes, limit: byteLimit },
            packFileChunks(files, (file) => file.size, fileLimit, byteLimit, listFrom, listTo),
          );
        } else {
          let packedBytes = 0;
          const sortedSmall = [...smallCandidates].sort(
            (a, b) => (Date.parse(b.end) || 0) - (Date.parse(a.end) || 0),
          );
          for (const file of sortedSmall) {
            if (packedBytes + file.size <= availableBudget) {
              wholeFirst.add(file.scopedKey);
              packedBytes += file.size;
              remainingReserve -= reserveOf(file);
            }
          }
          // Greedily pack newest-first whole-file candidates up to a bounded share of availableBudget
          // (and a narrow-projection whole cap so multi-hour filtered scans like /assets-shield project
          // older compacts instead of downloading 70+ MiB whole).
          const MAX_OVER_BUDGET_WHOLE_PACK_BYTES = 20 * 1024 * 1024;
          const capCeiling = effectiveColumnCount < WIDE_PROJECTION_MIN_COLUMNS
            ? MAX_NARROW_WHOLE_FIRST_BYTES
            : MAX_OVER_BUDGET_WHOLE_PACK_BYTES;
          const wholeCap = Math.min(Math.floor(availableBudget * 0.85), capCeiling);
          const sortedLarge = [...largeCandidates].sort(
            (a, b) => (Date.parse(b.end) || 0) - (Date.parse(a.end) || 0),
          );
          for (const file of sortedLarge) {
            const nextPacked = packedBytes + file.size;
            const nextReserve = remainingReserve - reserveOf(file);
            if (nextPacked <= wholeCap && nextPacked + nextReserve <= availableBudget) {
              wholeFirst.add(file.scopedKey);
              packedBytes = nextPacked;
              remainingReserve = nextReserve;
            }
          }
        }
        const probeOrder = earlyAbortOnBudget
          ? [...unknown].sort((a, b) => (Date.parse(b.end) || 0) - (Date.parse(a.end) || 0))
          : unknown;
        let probedCount = 0;
        let measuredCount = 0;
        let probedListedBytes = 0;
        let skippedListedBytes = 0;
        let runningProjectedBytes = residentPriorBytes;
        let runningWireBytes = 0;
        let earlyOverBudget = false;
        const recordProbeBudget = (file: typeof unknown[number], projectedBytes: number, wireBytes: number) => {
          probedCount += 1;
          measuredCount += 1;
          probedListedBytes += file.size;
          runningProjectedBytes += projectedBytes;
          runningWireBytes += wireBytes;
          if (earlyAbortOnBudget && !earlyOverBudget && probedCount >= initialProbeBatch) {
            const overActual = runningProjectedBytes > byteLimit || runningWireBytes > byteLimit;
            let overPredicted = false;
            if (
              !overActual &&
              isExtremeOverBudget &&
              !rowGroupFilters?.length &&
              measuredCount >= SMALL_EARLY_PROBE_BATCH &&
              probedListedBytes > 0
            ) {
              const unprobedListedBytes = Math.max(0, totalUnknownListedBytes - skippedListedBytes - probedListedBytes);
              const projectedDelta = Math.max(0, runningProjectedBytes - residentPriorBytes);
              const predictedProjected =
                runningProjectedBytes + Math.ceil(projectedDelta * (unprobedListedBytes / probedListedBytes));
              const predictedWire =
                runningWireBytes + Math.ceil(runningWireBytes * (unprobedListedBytes / probedListedBytes));
              overPredicted = predictedProjected > byteLimit || predictedWire > byteLimit;
            }
            if (overActual || overPredicted) {
              // Stop scheduling further files; let in-flight footer reads finish and persist.
              earlyOverBudget = true;
            }
          }
        };
        const probeFile = async (file: typeof unknown[number]) => {
          if (earlyOverBudget) return;
          generation.assertCurrent();
          downloads.signal.throwIfAborted();
          const stored = await fileSource.readDerivedFile(file.key, file.derivedProjectionKey!);
          generation.assertCurrent();
          downloads.signal.throwIfAborted();
          if (stored) {
            persisted.set(file.scopedKey, stored);
            recordProbeBudget(file, stored.byteLength, 0);
            return;
          }
          let whole: Awaited<ReturnType<typeof fetchWhole>> | undefined;
          let footer: ParquetFooter;

          const isCompact = file.key.includes("/compact=") || file.key.startsWith("compact=");
          let bfBitmask: Uint8Array | null = null;
          const pointFilters = rowGroupFilters?.filter(f => f.mode === "include" && ["ip", "fastly_req_id", "req_id", "rid", "ja4", "url"].includes(f.field));
          if (isCompact && pointFilters && pointFilters.length > 0 && file.key.includes("processed/") && file.key.endsWith(".parquet")) {
            try {
              const bfKey = file.key.replace("processed/", "processed/bloom/").replace(/\.parquet$/, ".bf");
              const bfResponse = await fileSource.fetchFile(bfKey, downloads.signal);
              const decoder = new O2BFDecoder(bfResponse.bytes);
              const anyMatchRg = new Uint8Array(Math.ceil(decoder.numRowGroups / 8));
              anyMatchRg.fill(0xff);
              for (const pf of pointFilters) {
                const fieldMatchRg = new Uint8Array(anyMatchRg.length);
                let fieldMatched = false;
                for (const val of pf.values) {
                  const checkVec = decoder.check(pf.field, val);
                  if (checkVec) {
                    fieldMatched = true;
                    for (let i = 0; i < fieldMatchRg.length; i++) fieldMatchRg[i] |= checkVec[i];
                  }
                }
                if (fieldMatched) {
                  for (let i = 0; i < anyMatchRg.length; i++) anyMatchRg[i] &= fieldMatchRg[i];
                }
              }
              let allMiss = true;
              for (let i = 0; i < anyMatchRg.length; i++) {
                if (anyMatchRg[i] !== 0) {
                  allMiss = false;
                  break;
                }
              }
              if (allMiss) {
                skippedKeys.add(file.scopedKey);
                skippedListedBytes += file.size;
                probedCount += 1;
                return;
              }
              bfBitmask = anyMatchRg;
            } catch (_e) {
            }
          }

          const hasWhole = Boolean(await fileSource.hasFile?.(file.key, { identity: file.wholeKey, expectedEtag: file.etag }));
          generation.assertCurrent();
          downloads.signal.throwIfAborted();
          const cachedDerivedWhole = hasWhole
            ? null
            : await fileSource.readDerivedFile(file.key, file.derivedWholeKey);
          generation.assertCurrent();
          downloads.signal.throwIfAborted();
          const derivedWholeBytes = cachedDerivedWhole && cachedDerivedWhole.byteLength === file.size
            ? await cachedDerivedWhole.bytes()
            : null;
          generation.assertCurrent();
          downloads.signal.throwIfAborted();
          if (derivedWholeBytes && derivedWholeBytes.byteLength === file.size) {
            whole = { bytes: derivedWholeBytes, cached: true, cdn: null };
            footer = await readWholeParquetFooter(whole.bytes);
          } else if (wholeFirst.has(file.scopedKey) || hasWhole) {
            whole = await fetchWhole(file);
            generation.assertCurrent();
            downloads.signal.throwIfAborted();
            footer = await readWholeParquetFooter(whole.bytes);
          } else {
            footer = await readFooter(file);
          }
          const plan = planForFile(file, footer, bfBitmask);
          if (plan.rowGroups.length === 0) {
            if (file.etag && canPersistDerived()) {
              if (footer.metadata.row_groups.length === 0) {
                rememberSkippedFile(emptyFileMemoKey(file));
              } else {
                const reqAnyKey = reqAnyMemoKey(file);
                let reqAnyEmpty = false;
                if (reqAnyKey) {
                  if (!plan.presentColumns.some((col) => requiredAnyColumns!.has(col))) {
                    reqAnyEmpty = true;
                  } else {
                    const byRequiredAny = requireAnyColumnsRowGroupFilter(footer.metadata, requiredAnyColumns!);
                    reqAnyEmpty = footer.metadata.row_groups.every((_, rg) => !byRequiredAny(rg));
                  }
                }
                if (reqAnyKey && reqAnyEmpty) {
                  rememberSkippedFile(reqAnyKey);
                } else if (bfBitmask === null) {
                  rememberSkippedFile(rgEmptyMemoKey(file));
                }
              }
            }
            skippedKeys.add(file.scopedKey);
            skippedListedBytes += file.size;
            probedCount += 1;
            return;
          }
          if (plan.rowGroups.length < footer.metadata.row_groups.length) {
            file.scopedKey = JSON.stringify([
              ...file.identity, "projection", ...[...file.columns!].sort(), { rowGroups: plan.rowGroups },
            ]);
            file.derivedProjectionKey = derivedProjectionIdentity(wholeScope, file, [...file.columns!], plan.rowGroups);
            if (engine.getFileMeta(file.scopedKey)) {
              skippedListedBytes += file.size;
              probedCount += 1;
              return;
            }
            const prunedStored = await fileSource.readDerivedFile(file.key, file.derivedProjectionKey!);
            generation.assertCurrent();
            downloads.signal.throwIfAborted();
            if (prunedStored) {
              persisted.set(file.scopedKey, prunedStored);
              recordProbeBudget(file, prunedStored.byteLength, 0);
              return;
            }
          }
          if (whole) wholes.set(file.scopedKey, whole);
          plans.set(file.scopedKey, plan);
          const fileWireBytes = whole
            ? (whole.cached ? 0 : file.size)
            : planWholeFallback(file, plan).wireBytes;
          recordProbeBudget(file, plan.projectedBytes, fileWireBytes);
        };
        const throwEarlyOverBudget = (): never => {
          const remainingActive = files.filter((file) => !skippedKeys.has(file.scopedKey));
          const totalActiveListedBytes = remainingActive.reduce((sum, file) => sum + file.size, 0);
          const runningMeasured = Math.max(runningProjectedBytes, runningWireBytes);
          const scaled = probedListedBytes > 0 && totalActiveListedBytes > probedListedBytes
            ? Math.ceil(runningMeasured * (totalActiveListedBytes / probedListedBytes))
            : runningMeasured;
          const needed = Math.max(runningMeasured, scaled);
          const ratio = probedListedBytes > 0 ? runningMeasured / probedListedBytes : 1;
          const estBytes = (file: typeof files[number]) =>
            plans.get(file.scopedKey)?.projectedBytes
            ?? persisted.get(file.scopedKey)?.byteLength
            ?? engine.getFileMeta(file.scopedKey)?.byteLength
            ?? Math.max(1, Math.ceil(file.size * ratio));
          throw overBudget(
            { unit: "bytes", needed, limit: byteLimit },
            packFileChunks(remainingActive, estBytes, fileLimit, byteLimit, listFrom, listTo),
          );
        };
        try {
          if (earlyAbortOnBudget) {
            // Probe the newest batch first so over-budget wide/long-window scans fail before queuing remaining files.
            await Promise.all(probeOrder.slice(0, initialProbeBatch).map(probeFile));
            if (!earlyOverBudget) {
              let nextIdx = initialProbeBatch;
              await Promise.all(
                Array.from(
                  { length: Math.min(initialProbeBatch, probeOrder.length - initialProbeBatch) },
                  async () => {
                    while (!earlyOverBudget && !downloads.signal.aborted) {
                      const idx = nextIdx++;
                      if (idx >= probeOrder.length) break;
                      await probeFile(probeOrder[idx]);
                    }
                  },
                ),
              );
            }
          } else {
            await Promise.all(probeOrder.map(probeFile));
          }
        } catch (err) {
          if (earlyOverBudget && !signal.aborted) {
            throwEarlyOverBudget();
          }
          throw err;
        }
        if (earlyOverBudget && !signal.aborted) {
          throwEarlyOverBudget();
        }
        generation.assertCurrent();
        signal.throwIfAborted();
        if (requiredAnyColumns) {
          for (const file of files) {
            const reqAnyKey = reqAnyMemoKey(file);
            const plan = plans.get(file.scopedKey);
            if (plan && !plan.presentColumns.some((col) => requiredAnyColumns.has(col))) {
              if (file.etag && reqAnyKey && canPersistDerived()) rememberSkippedFile(reqAnyKey);
              skippedKeys.add(file.scopedKey);
              continue;
            }
            const stored = persisted.get(file.scopedKey);
            if (stored) {
              try {
                const cols: unknown = JSON.parse(stored.meta);
                if (Array.isArray(cols) && !cols.some((col) => typeof col === "string" && requiredAnyColumns.has(col))) {
                  if (file.etag && reqAnyKey && canPersistDerived()) rememberSkippedFile(reqAnyKey);
                  skippedKeys.add(file.scopedKey);
                }
              } catch {
              }
            }
          }
        }
      }
      const activeFiles = skippedKeys.size ? files.filter((file) => !skippedKeys.has(file.scopedKey)) : files;
      if (projectedColumns) {
        const projectedBytesOf = (file: typeof activeFiles[number]) =>
          plans.get(file.scopedKey)?.projectedBytes
          ?? persisted.get(file.scopedKey)?.byteLength
          ?? engine.getFileMeta(file.scopedKey)?.byteLength
          ?? (file.columns ? 0 : file.size);
        const wireBytesOf = (file: typeof activeFiles[number]) => {
          const plan = plans.get(file.scopedKey);
          if (!plan) return file.columns ? 0 : file.size;
          const held = wholes.get(file.scopedKey);
          if (held?.cached) return 0;
          if (held) return file.size;
          return planWholeFallback(file, plan).wireBytes;
        };
        const needed = activeFiles.reduce((total, file) => total + projectedBytesOf(file), 0);
        if (needed > byteLimit) {
          throw overBudget(
            { unit: "bytes", needed, limit: byteLimit },
            packFileChunks(activeFiles, (file) => Math.max(projectedBytesOf(file as typeof activeFiles[number]), wireBytesOf(file as typeof activeFiles[number])), fileLimit, byteLimit, listFrom, listTo),
          );
        }
        const wireNeeded = activeFiles.reduce((total, file) => total + wireBytesOf(file), 0);
        if (wireNeeded > byteLimit) {
          throw overBudget(
            { unit: "bytes", needed: wireNeeded, limit: byteLimit },
            packFileChunks(activeFiles, (file) => Math.max(projectedBytesOf(file as typeof activeFiles[number]), wireBytesOf(file as typeof activeFiles[number])), fileLimit, byteLimit, listFrom, listTo),
          );
        }
        const residentActiveBytes = activeFiles.reduce(
          (total, file) => total + (engine.getFileMeta(file.scopedKey)?.byteLength ?? 0),
          0,
        );
        projection?.onMeasured?.(Math.max(Math.max(0, needed - residentActiveBytes), wireNeeded));
      }
      const progress = { phase: "files" as const, cached: 0, toFetch: activeFiles.length,
        toDecode: 0, done: 0, downloadedBytes: 0, cachedBytes: 0 };
      loading.update({ stage: "files", progress: { ...progress } });
      const kind = (file: typeof files[number]) => file.dataset !== "rum" ? "request"
        : file.key.includes("/client_vitals/") ? "vitals"
          : file.key.includes("/client_errors/") ? "errors" : null;
      if (activeFiles.some((file) => kind(file) === null)) throw new Error("Unrecognized Cloud RUM file kind");
      await engine.retainFiles({
        request: activeFiles.filter((file) => kind(file) === "request").map((file) => file.scopedKey),
        vitals: activeFiles.filter((file) => kind(file) === "vitals").map((file) => file.scopedKey),
        errors: activeFiles.filter((file) => kind(file) === "errors").map((file) => file.scopedKey),
      }, signal);
      generation.assertCurrent();
      const customFields = options.customFields?.filter((field) => !ALL_TABLE_FIELDS.includes(field.id)) ?? [];
      const lease = engine.lease(customFields, options.serviceId);
      const residentBytesByKey = new Map<string, number>();
      for (const file of activeFiles) {
        const fileKind = kind(file);
        if (!fileKind) throw new Error("Unrecognized Cloud RUM file kind");
        const meta = lease.getFileMeta(file.scopedKey, fileKind);
        if (meta) residentBytesByKey.set(file.scopedKey, meta.byteLength);
      }
      let bytes = 0;
      let handedOff = false;
      const pending = activeFiles.filter((file) => !residentBytesByKey.has(file.scopedKey));
      const fetchProjected = async (file: typeof files[number]) => {
        const stored = persisted.get(file.scopedKey);
        if (stored) {
          const presentColumns: unknown = JSON.parse(stored.meta);
          if (!Array.isArray(presentColumns) || !presentColumns.every((name) => typeof name === "string")) {
            throw new Error(`Cached projection of ${file.key} has no column list`);
          }
          return { bytes: await stored.bytes(), cached: true, presentColumns };
        }
        let held = wholes.get(file.scopedKey);
        wholes.delete(file.scopedKey);
        let plan = plans.get(file.scopedKey);
        const built = await runSharedFlight(
          inflightProjections,
          `${wholeScope}|${file.scopedKey}`,
          downloads.signal,
          canPersistDerived,
          async (sharedSignal, canPersist) => {
            const latestStored = await fileSource.readDerivedFile(file.key, file.derivedProjectionKey!);
            sharedSignal.throwIfAborted();
            if (latestStored) {
              const presentColumns: unknown = JSON.parse(latestStored.meta);
              if (!Array.isArray(presentColumns) || !presentColumns.every((name) => typeof name === "string")) {
                throw new Error(`Cached projection of ${file.key} has no column list`);
              }
              return { bytes: await latestStored.bytes(), cached: true, presentColumns };
            }

            // Resident at the budget check but evicted since.
            if (!plan && shouldReadWholeFirst(file, Date.now())) {
              held = await fetchWholeWithSignal(file, sharedSignal);
              plan = planForFile(file, await readWholeParquetFooter(held.bytes));
            }
            plan ??= planForFile(file, await readFooterWithSignal(file, sharedSignal, canPersist));
            // When coalesced ranges cover most of a file or a closed-hour compact has high sparse
            // fan-out (> MAX_PASS1_FALLBACK_RANGES), fetch the file once via `fileSource.fetchFile`
            // so concurrent page sections share a single cached download instead of issuing HTTP 206s.
            const { fallback: useWholeFallback } = planWholeFallback(file, plan);
            if (held || useWholeFallback) {
              let fetched: { bytes: ArrayBuffer; cached: boolean; downloadedBytes: number };
              if (held) {
                fetched = { bytes: held.bytes, cached: held.cached, downloadedBytes: held.cached ? 0 : held.bytes.byteLength };
              } else {
                const hasWhole = Boolean(await fileSource.hasFile?.(file.key, { identity: file.wholeKey, expectedEtag: file.etag }));
                sharedSignal.throwIfAborted();
                if (hasWhole) {
                  const whole = await fetchWholeWithSignal(file, sharedSignal);
                  fetched = { bytes: whole.bytes, cached: whole.cached, downloadedBytes: whole.cached ? 0 : whole.bytes.byteLength };
                } else {
                  const cachedDerivedWhole = await fileSource.readDerivedFile(file.key, file.derivedWholeKey);
                  sharedSignal.throwIfAborted();
                  const derivedWholeBytes = cachedDerivedWhole && cachedDerivedWhole.byteLength === file.size
                    ? await cachedDerivedWhole.bytes()
                    : null;
                  sharedSignal.throwIfAborted();
                  if (derivedWholeBytes && derivedWholeBytes.byteLength === file.size) {
                    fetched = { bytes: derivedWholeBytes, cached: true, downloadedBytes: 0 };
                  } else {
                    fetched = await readWholeWithTailStitch({
                      file,
                      tail: plan.footer.tail,
                      fetchHead: (start, end) => fetchCachedRange(file, start, end, sharedSignal, canPersist, false),
                      fetchWhole: () => fetchWholeWithSignal(file, sharedSignal),
                      signal: sharedSignal,
                      onStitched: (stitchedBytes) => {
                        if (canPersist()) {
                          void fileSource.writeDerivedFile(file.key, file.derivedWholeKey, stitchedBytes, "whole")?.catch?.(() => {});
                        }
                      },
                    });
                  }
                }
              }
              if (file.etag) evictFileRanges(file.footerKey);
              const parts = await fetchProjectedRanges(plan, async (start, end) => fetched.bytes.slice(start, end));
              const bytes = assembleProjectedParquet(plan, parts);
              return {
                bytes,
                cached: fetched.cached,
                downloaded: fetched.downloadedBytes,
                presentColumns: plan.presentColumns,
              };
            }
            let downloaded = 0;
            const parts = await fetchProjectedRanges(plan, async (start, end) => {
              const part = await fetchCachedRange(file, start, end, sharedSignal, canPersist);
              downloaded += part.networkBytes;
              return part.bytes;
            });
            const bytes = assembleProjectedParquet(plan, parts);
            if (canPersist()) {
              void fileSource.writeDerivedFile(file.key, file.derivedProjectionKey!, bytes, JSON.stringify(plan.presentColumns));
            }
            return { bytes, cached: downloaded === 0, downloaded, presentColumns: plan.presentColumns };
          },
        );
        generation.assertCurrent();
        downloads.signal.throwIfAborted();
        return { ...built, bytes: built.bytes.slice(0) };
      };
      const fetchOne = (file: typeof files[number]): Promise<ProjectedBuild> => {
        if (file.columns) return fetchProjected(file);
        const lane = rawLaneForBytes(file.size);
        return inRangeSlot(
          downloads.signal,
          () => fileSource.fetchFile(file.key, downloads.signal, {
            identity: file.wholeKey,
            expectedEtag: file.etag,
            ...(lane === "large" ? { priority: "low" as const } : {}),
          }),
          lane,
        );
      };
      const fetches = new Map<string, ReturnType<typeof fetchOne>>();
      let nextFetch = 0;
      const prefetch = () => {
        while (nextFetch < pending.length && fetches.size < PREFETCH_CONCURRENCY && !downloads.signal.aborted) {
          const file = pending[nextFetch++];
          const fetched = fetchOne(file);
          fetched.catch(() => {});
          fetches.set(file.scopedKey, fetched);
        }
      };
      try {
        prefetch();
        for (const file of activeFiles) {
          signal.throwIfAborted();
          const fileKind = kind(file);
          if (!fileKind) throw new Error("Unrecognized Cloud RUM file kind");
          const residentBytes = residentBytesByKey.get(file.scopedKey);
          if (residentBytes !== undefined) {
            bytes += residentBytes;
            if (bytes > byteLimit) throw new CloudBudgetError("Cloud query scan exceeded the browser byte budget");
            progress.cached++;
            progress.cachedBytes += residentBytes;
            progress.done++;
            loading.update({ progress: { ...progress } });
            continue;
          }
          const fetched = await (fetches.get(file.scopedKey) ?? fetchOne(file));
          fetches.delete(file.scopedKey);
          prefetch();
          generation.assertCurrent();
          signal.throwIfAborted();
          bytes += fetched.bytes.byteLength;
          if (bytes > byteLimit) throw new CloudBudgetError("Cloud query scan exceeded the browser byte budget");
          if (fetched.cached) {
            progress.cached++;
            progress.cachedBytes += fetched.bytes.byteLength;
          } else {
            progress.downloadedBytes += fetched.downloaded ?? fetched.bytes.byteLength;
          }
          const item = { key: file.key, scopedKey: file.scopedKey, bytes: fetched.bytes };
          await lease.ingestFile(item.scopedKey, item.key, item.bytes, undefined, signal, fileKind,
            fetched.presentColumns ? { deferView: true, presentColumns: fetched.presentColumns } : { deferView: true });
          generation.assertCurrent();
          signal.throwIfAborted();
          progress.done++;
          loading.update({ progress: { ...progress } });
        }
        await lease.publishView(signal);
        generation.assertCurrent();
        const read = lease.readContext();
        handedOff = true;
        success = true;
        return read;
      } finally {
        if (!handedOff) lease.release();
      }
    } finally {
      activeRangeDownloads.delete(downloads);
      signal.removeEventListener("abort", abortDownloads);
      downloads.abort();
    }
  } finally {
    loading.finish(success);
  }
}
