import { GENERATED_COLUMN_ALIAS_GROUPS, GENERATED_VIRTUAL_CSV_COLUMNS } from "../../generated/catalogMeta.generated";
import { abortError } from "../abort";
import { fetchLanes, rawLaneForBytes } from "../fetch-lanes";
import { fnv1a32 } from "../parquet-key";
import { joinSharedWork, type SharedWork } from "../shared-work";
import { FIELD_DUCKDB_TYPES } from "./duckdb";
import type { FileSource } from "./engine";
import { assertStrongFileRevision } from "./file-errors";
import { currentStoreMetaEpoch } from "./file-store";
import type { DashboardFilter } from "./filters";
import type { ManifestFile } from "./manifest";
import {
  assembleProjectedParquet, fetchProjectedRanges, parquetFooterIdentity, parquetQuerySchema, planParquetProjection,
  projectedSchema, readParquetFooter, readsWholeFirst, readWholeParquetFooter, shouldFallbackToWhole,
  timestampIntervalsRowGroupFilter, timestampRowGroupFilter, validKnownFooterBytes, wholeReadLimits,
  type ParquetFooter, type ParquetProjection, type ParquetQuerySchema,
} from "./parquet-projection";
import type { BrowserFileSource } from "./sources";
import type { CustomField } from "./summaries";

const QUERY_COLUMNS = ["timestamp", "status", "cache", "resp_bytes", "edge"];
// Projected ranges are mostly a few KiB, so their round trips, not bandwidth, bound a cold load.
const RANGE_CONCURRENCY = 16;
const MAX_MEMORY_RANGE_CACHE_BYTES = 16 * 1024 * 1024;
const MAX_MEMORY_RANGE_ENTRY_BYTES = 4 * 1024 * 1024;
const MAX_MEMORY_FOOTER_CACHE_BYTES = 16 * 1024 * 1024;
const MAX_MEMORY_FOOTER_CACHE_ENTRIES = 256;
const MAX_MEMORY_FOOTER_ENTRY_BYTES = 2 * 1024 * 1024;
const MAX_RESIDUAL_LEDGER_ENTRIES = 256;
const MAX_RESIDUAL_LEDGER_KEYS = 16;
const RESIDUAL_PROMOTE_BYTE_RATIO = 0.60;
const MIN_CACHED_RANGE_SAVINGS_BYTES = 32 * 1024;
export const WIDE_PROJECTION_MIN_COLUMNS = 16;

type CachedRange = {
  id: string;
  fileId: string;
  start: number;
  end: number;
  bytes: ArrayBuffer;
};

type CachedFooter = {
  id: string;
  fileKey: string;
  footer: ParquetFooter;
  bytes: number;
};

type InFlightFooter = SharedWork<ParquetFooter> & {
  activeCanPersist: Set<() => boolean>;
};

type InFlightRange = SharedWork<{ bytes: ArrayBuffer; fromCache: boolean }> & {
  fileId: string;
  start: number;
  end: number;
  activeCanCacheInMemory: Set<() => boolean>;
  activeCanPersist: Set<() => boolean>;
};

type ResidualLedger = {
  keys: string[];
  bytes: number;
};

const rangeLru = new Map<string, CachedRange>();
let rangeLruBytes = 0;
const rangesByFile = new Map<string, Set<CachedRange>>();
const inflightRangesByFile = new Map<string, Set<InFlightRange>>();
let rangeCacheEpoch = 0;
let rangeStoreMetaEpoch = currentStoreMetaEpoch();
const footerLru = new Map<string, CachedFooter>();
let footerLruBytes = 0;
const footersByFile = new Map<string, Set<CachedFooter>>();
const inflightFooters = new Map<string, InFlightFooter>();
let footerCacheEpoch = 0;
let footerStoreMetaEpoch = currentStoreMetaEpoch();
const residualLedgers = new Map<string, ResidualLedger>();

function syncRangeCacheEpoch(): void {
  const current = currentStoreMetaEpoch();
  if (current !== rangeStoreMetaEpoch) {
    rangeCacheEpoch += 1;
    inflightRangesByFile.clear();
    rangeLru.clear();
    rangesByFile.clear();
    rangeLruBytes = 0;
    rangeStoreMetaEpoch = current;
  }
}

function syncFooterCacheEpoch(): void {
  const current = currentStoreMetaEpoch();
  if (current !== footerStoreMetaEpoch) {
    footerCacheEpoch += 1;
    inflightFooters.clear();
    footerLru.clear();
    footersByFile.clear();
    footerLruBytes = 0;
    footerStoreMetaEpoch = current;
  }
}

function cloneFooter(footer: ParquetFooter): ParquetFooter {
  return footer.tail
    ? {
        ...footer,
        tail: {
          start: footer.tail.start,
          bytes: footer.tail.bytes.slice(0),
        },
      }
    : footer;
}

function deleteCachedFooter(entry: CachedFooter): void {
  if (!footerLru.delete(entry.id)) return;
  footerLruBytes -= entry.bytes;
  const set = footersByFile.get(entry.fileKey);
  if (set) {
    set.delete(entry);
    if (set.size === 0) footersByFile.delete(entry.fileKey);
  }
}

export function sharedFooterCacheKey(fileKey: string, footerIdentity: string): string {
  return `${fileKey}\0${footerIdentity}`;
}

export function evictCachedFooters(fileKey: string): void {
  const set = footersByFile.get(fileKey);
  if (!set) return;
  for (const entry of [...set]) deleteCachedFooter(entry);
}

export function resetSharedFooterCache(): void {
  footerCacheEpoch += 1;
  for (const flight of inflightFooters.values()) {
    flight.controller.abort(abortError());
  }
  inflightFooters.clear();
  footerLru.clear();
  footersByFile.clear();
  footerLruBytes = 0;
  footerStoreMetaEpoch = currentStoreMetaEpoch();
}

function getCachedFooter(fileKey: string, footerIdentity: string): ParquetFooter | null {
  syncFooterCacheEpoch();
  const id = sharedFooterCacheKey(fileKey, footerIdentity);
  const entry = footerLru.get(id);
  if (!entry) return null;
  footerLru.delete(id);
  footerLru.set(id, entry);
  return cloneFooter(entry.footer);
}

function rememberFooterTail(fileKey: string, footerIdentity: string, footer: ParquetFooter): void {
  syncFooterCacheEpoch();
  const bytes = footer.tail?.bytes.byteLength ?? 0;
  if (!footer.tail || bytes <= 0 || bytes > MAX_MEMORY_FOOTER_ENTRY_BYTES) return;
  const id = sharedFooterCacheKey(fileKey, footerIdentity);
  const existing = footerLru.get(id);
  if (existing) deleteCachedFooter(existing);
  while (
    footerLru.size > 0 &&
    (footerLru.size >= MAX_MEMORY_FOOTER_CACHE_ENTRIES ||
      footerLruBytes + bytes > MAX_MEMORY_FOOTER_CACHE_BYTES)
  ) {
    const oldest = footerLru.values().next().value;
    if (!oldest) break;
    deleteCachedFooter(oldest);
  }
  if (footerLruBytes + bytes > MAX_MEMORY_FOOTER_CACHE_BYTES) return;
  const entry: CachedFooter = {
    id,
    fileKey,
    footer: cloneFooter(footer),
    bytes,
  };
  footerLru.set(id, entry);
  footerLruBytes += bytes;
  let fileSet = footersByFile.get(fileKey);
  if (!fileSet) {
    fileSet = new Set();
    footersByFile.set(fileKey, fileSet);
  }
  fileSet.add(entry);
}

/**
 * Shared Parquet footer reader across `projectedReader` and `range-loader`:
 * checks a bounded in-memory tail LRU, coalesces concurrent in-flight footer
 * reads, falls back to persisted derived footers, and populates both memory
 * and CacheStorage when allowed by `canPersist`.
 */
export async function readSharedParquetFooter(params: {
  fileKey: string;
  size: number;
  footerKey: string;
  readDerivedFile?: BrowserFileSource["readDerivedFile"];
  writeDerivedFile?: BrowserFileSource["writeDerivedFile"];
  fetchRange: (start: number, end: number, signal: AbortSignal) => Promise<ArrayBuffer>;
  signal?: AbortSignal;
  canPersist?: () => boolean;
  cacheInMemory?: boolean;
  probeBytes?: number;
  knownFooterLen?: number;
}): Promise<{ footer: ParquetFooter; fromCache: boolean }> {
  const {
    fileKey,
    size,
    footerKey,
    readDerivedFile,
    writeDerivedFile,
    fetchRange,
    signal,
    canPersist = () => !signal?.aborted,
    cacheInMemory = true,
    probeBytes,
    knownFooterLen,
  } = params;
  const effectiveProbeBytes = validKnownFooterBytes(knownFooterLen, size) ?? probeBytes;
  signal?.throwIfAborted();
  syncFooterCacheEpoch();
  if (cacheInMemory) {
    const cachedMem = getCachedFooter(fileKey, footerKey);
    if (cachedMem) {
      return { footer: cachedMem, fromCache: true };
    }
  }
  const cacheKey = sharedFooterCacheKey(fileKey, footerKey);
  let shared = inflightFooters.get(cacheKey);
  if (!shared || shared.settled || shared.controller.signal.aborted) {
    const controller = new AbortController();
    const startEpoch = footerCacheEpoch;
    const startStoreEpoch = currentStoreMetaEpoch();
    const activeCanPersist = new Set<() => boolean>();
    const created: InFlightFooter = {
      controller,
      waiters: 0,
      settled: false,
      activeCanPersist,
      promise: undefined as unknown as Promise<ParquetFooter>,
    };
    const canPersistShared = () =>
      !controller.signal.aborted &&
      startEpoch === footerCacheEpoch &&
      startStoreEpoch === currentStoreMetaEpoch() &&
      [...activeCanPersist].some((fn) => fn());
    created.promise = (async () => {
      controller.signal.throwIfAborted();
      const cached = await readDerivedFile?.(fileKey, footerKey);
      controller.signal.throwIfAborted();
      const tailStart = cached ? Number(cached.meta) : NaN;
      const tail =
        cached && Number.isSafeInteger(tailStart) && tailStart >= 0
          ? { start: tailStart, bytes: await cached.bytes() }
          : null;
      controller.signal.throwIfAborted();
      const tailFitsFile =
        tail !== null &&
        Number.isSafeInteger(tail.start) &&
        tail.start >= 0 &&
        tail.start < size &&
        tail.bytes.byteLength === size - tail.start;
      let footer: ParquetFooter | null = null;
      let tailCorrupt = false;
      if (tailFitsFile && tail.bytes.byteLength >= 8) {
        const view = new DataView(tail.bytes);
        const footerLength = view.getUint32(tail.bytes.byteLength - 8, true);
        if (
          view.getUint32(tail.bytes.byteLength - 4, true) === 0x31524150 &&
          footerLength + 12 <= size &&
          footerLength + 8 <= tail.bytes.byteLength
        ) {
          try {
            footer = await readParquetFooter(
              size,
              async (start, end) => tail.bytes.slice(start - tail.start, end - tail.start),
              tail.bytes.byteLength,
            );
          } catch {
            tailCorrupt = true;
          }
        }
      }
      if (!footer) {
        const fallbackTail = tailCorrupt ? null : tail;
        footer = await readParquetFooter(size, (start, end) =>
          fallbackTail && start >= fallbackTail.start && end <= fallbackTail.start + fallbackTail.bytes.byteLength
            ? Promise.resolve(fallbackTail.bytes.slice(start - fallbackTail.start, end - fallbackTail.start))
            : fetchRange(start, end, controller.signal),
          effectiveProbeBytes,
        );
      }
      controller.signal.throwIfAborted();
      const resolvedFooter =
        tailFitsFile && !tailCorrupt && (!footer.tail || tail.start < footer.tail.start)
          ? { ...footer, tail }
          : footer;
      if (canPersistShared()) {
        if (cacheInMemory) rememberFooterTail(fileKey, footerKey, resolvedFooter);
        if ((!tail || tailCorrupt) && resolvedFooter.tail && writeDerivedFile) {
          void writeDerivedFile(
            fileKey,
            footerKey,
            resolvedFooter.tail.bytes,
            String(resolvedFooter.tail.start),
          )?.catch?.(() => {});
        }
      }
      return resolvedFooter;
    })().finally(() => {
      created.settled = true;
      if (inflightFooters.get(cacheKey) === created) inflightFooters.delete(cacheKey);
    });
    created.promise.catch(() => {});
    inflightFooters.set(cacheKey, created);
    shared = created;
  }
  const active = shared;
  active.activeCanPersist.add(canPersist);
  const footer = await joinSharedWork(active, signal, {
    abortedSignal: "leave",
    settleWithoutSignal: !signal,
    onLeave: () => active.activeCanPersist.delete(canPersist),
  });
  return { footer: cloneFooter(footer), fromCache: false };
}

/** Clears the in-memory projected range cache, footer cache, in-flight coalescing maps, and residual ledger. */
export function resetProjectedReadCache(): void {
  rangeCacheEpoch += 1;
  for (const flights of inflightRangesByFile.values()) {
    for (const flight of flights) {
      flight.controller.abort(abortError());
    }
  }
  inflightRangesByFile.clear();
  rangeLru.clear();
  rangesByFile.clear();
  rangeLruBytes = 0;
  rangeStoreMetaEpoch = currentStoreMetaEpoch();
  resetSharedFooterCache();
  residualLedgers.clear();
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

export function evictCachedRanges(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
): void {
  if (!file.etag) return;
  syncRangeCacheEpoch();
  evictFileRanges(parquetFooterIdentity(cacheScope, file));
}

function rememberRange(fileId: string, start: number, end: number, bytes: ArrayBuffer): void {
  syncRangeCacheEpoch();
  const length = bytes.byteLength;
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(end) ||
    start < 0 ||
    length <= 0 ||
    length !== end - start ||
    length > MAX_MEMORY_RANGE_ENTRY_BYTES
  ) {
    return;
  }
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
  syncRangeCacheEpoch();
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

export function uncoveredRangePlan(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  plan: ParquetProjection,
): { ranges: { start: number; end: number }[]; bytes: number; savedBytes: number } {
  const tailStart = plan.footer.tail?.start ?? Infinity;
  const fileId = parquetFooterIdentity(cacheScope, file);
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

function findCoveringInFlightRange(fileId: string, start: number, end: number): InFlightRange | undefined {
  const flights = inflightRangesByFile.get(fileId);
  if (!flights) return undefined;
  for (const active of flights) {
    if (active.start <= start && end <= active.end && !active.settled && !active.controller.signal.aborted) {
      return active;
    }
  }
  return undefined;
}

async function joinInFlightRange(
  active: InFlightRange,
  start: number,
  end: number,
  signal: AbortSignal | undefined,
  canCacheWaiter: () => boolean,
  canPersistWaiter: () => boolean,
  sliceCopy: boolean,
): Promise<{ bytes: ArrayBuffer; networkBytes: number }> {
  active.activeCanCacheInMemory.add(canCacheWaiter);
  active.activeCanPersist.add(canPersistWaiter);
  const resolved = await joinSharedWork(active, signal, {
    abortedSignal: "leave",
    settleWithoutSignal: !signal,
    onLeave: () => {
      active.activeCanCacheInMemory.delete(canCacheWaiter);
      active.activeCanPersist.delete(canPersistWaiter);
    },
  });
  return {
    bytes: sliceCopy
      ? resolved.bytes.slice(start - active.start, end - active.start)
      : resolved.bytes.slice(0),
    networkBytes: sliceCopy || resolved.fromCache ? 0 : resolved.bytes.byteLength,
  };
}

async function fetchSingleSharedRange(params: {
  cacheScope: string | undefined;
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">;
  fileId: string;
  start: number;
  end: number;
  readDerivedFile?: BrowserFileSource["readDerivedFile"];
  writeDerivedFile?: BrowserFileSource["writeDerivedFile"];
  fetchRange: (start: number, end: number, signal: AbortSignal) => Promise<ArrayBuffer>;
  signal?: AbortSignal;
  canPersist: () => boolean;
  storeInCache: boolean;
  persistRange: boolean;
}): Promise<{ bytes: ArrayBuffer; networkBytes: number }> {
  const {
    cacheScope, file, fileId, start, end, readDerivedFile, writeDerivedFile,
    fetchRange, signal, canPersist, storeInCache, persistRange,
  } = params;
  signal?.throwIfAborted();
  syncRangeCacheEpoch();
  const canCacheWaiter = () => storeInCache && canPersist() && !signal?.aborted;
  const canPersistWaiter = () => persistRange && canPersist() && !signal?.aborted;
  const covering = findCoveringInFlightRange(fileId, start, end);
  if (covering) {
    return joinInFlightRange(covering, start, end, signal, canCacheWaiter, canPersistWaiter, true);
  }
  const controller = new AbortController();
  const startEpoch = rangeCacheEpoch;
  const startStoreEpoch = currentStoreMetaEpoch();
  const activeCanCacheInMemory = new Set<() => boolean>();
  const activeCanPersist = new Set<() => boolean>();
  const canCacheInMemoryShared = () =>
    !controller.signal.aborted &&
    startEpoch === rangeCacheEpoch &&
    startStoreEpoch === currentStoreMetaEpoch() &&
    [...activeCanCacheInMemory].some((fn) => fn());
  const canPersistShared = () =>
    !controller.signal.aborted &&
    startEpoch === rangeCacheEpoch &&
    startStoreEpoch === currentStoreMetaEpoch() &&
    [...activeCanPersist].some((fn) => fn());
  const created: InFlightRange = {
    fileId,
    start,
    end,
    controller,
    waiters: 0,
    settled: false,
    activeCanCacheInMemory,
    activeCanPersist,
    promise: undefined as unknown as Promise<{ bytes: ArrayBuffer; fromCache: boolean }>,
  };
  created.promise = (async () => {
    const persisted = await readPersistentRange(
      cacheScope,
      readDerivedFile,
      file,
      start,
      end,
      controller.signal,
    );
    if (persisted) {
      controller.signal.throwIfAborted();
      if (canCacheInMemoryShared()) rememberRange(fileId, start, end, persisted);
      return { bytes: persisted, fromCache: true };
    }
    const buf = await fetchRange(start, end, controller.signal);
    if (!controller.signal.aborted) {
      if (canCacheInMemoryShared()) rememberRange(fileId, start, end, buf);
      if (canPersistShared()) {
        void writePersistentRange(
          cacheScope,
          writeDerivedFile,
          file,
          start,
          end,
          buf,
        )?.catch?.(() => {});
      }
    }
    return { bytes: buf, fromCache: false };
  })()
    .finally(() => {
      created.settled = true;
      const set = inflightRangesByFile.get(fileId);
      if (set) {
        set.delete(created);
        if (set.size === 0) inflightRangesByFile.delete(fileId);
      }
    });
  created.promise.catch(() => {});
  let flights = inflightRangesByFile.get(fileId);
  if (!flights) {
    flights = new Set();
    inflightRangesByFile.set(fileId, flights);
  }
  flights.add(created);
  return joinInFlightRange(created, start, end, signal, canCacheWaiter, canPersistWaiter, false);
}

/**
 * Shared byte-range reader across `projectedReader` and `range-loader`:
 * serves hits from one bounded ETag-keyed LRU, coalesces exact/superset
 * in-flight reads with independent per-waiter abort signals, and persists
 * eligible ranges in CacheStorage when `canPersist` allows.
 */
export async function readSharedCachedRange(params: {
  cacheScope: string | undefined;
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">;
  start: number;
  end: number;
  readDerivedFile?: BrowserFileSource["readDerivedFile"];
  writeDerivedFile?: BrowserFileSource["writeDerivedFile"];
  fetchRange: (start: number, end: number, signal: AbortSignal) => Promise<ArrayBuffer>;
  signal?: AbortSignal;
  canPersist?: () => boolean;
  persistRange?: boolean;
}): Promise<{ bytes: ArrayBuffer; networkBytes: number }> {
  const {
    cacheScope,
    file,
    start,
    end,
    readDerivedFile,
    writeDerivedFile,
    fetchRange,
    signal,
    canPersist = () => !signal?.aborted,
    persistRange = true,
  } = params;
  signal?.throwIfAborted();
  if (!file.etag) {
    const bytes = await fetchRange(start, end, signal ?? new AbortController().signal);
    return { bytes, networkBytes: bytes.byteLength };
  }
  syncRangeCacheEpoch();
  const fileId = parquetFooterIdentity(cacheScope, file);
  const length = end - start;
  const { parts, savedBytes } = planCachedRange(fileId, start, end);
  if (parts.length === 1 && parts[0].entry) {
    touchCachedRange(parts[0].entry);
    return {
      bytes: parts[0].entry.bytes.slice(start - parts[0].entry.start, end - parts[0].entry.start),
      networkBytes: 0,
    };
  }
  const covering = findCoveringInFlightRange(fileId, start, end);
  if (covering) {
    return joinInFlightRange(
      covering,
      start,
      end,
      signal,
      () => canPersist() && !signal?.aborted,
      () => persistRange && canPersist() && !signal?.aborted,
      true,
    );
  }
  if (savedBytes < MIN_CACHED_RANGE_SAVINGS_BYTES) {
    return fetchSingleSharedRange({
      cacheScope,
      file,
      fileId,
      start,
      end,
      readDerivedFile,
      writeDerivedFile,
      fetchRange,
      signal,
      canPersist,
      storeInCache: true,
      persistRange,
    });
  }
  const startEpoch = rangeCacheEpoch;
  const startStoreEpoch = currentStoreMetaEpoch();
  const persistedFull = await readPersistentRange(
    cacheScope,
    readDerivedFile,
    file,
    start,
    end,
    signal,
  );
  if (persistedFull) {
    if (
      !signal?.aborted &&
      startEpoch === rangeCacheEpoch &&
      startStoreEpoch === currentStoreMetaEpoch() &&
      canPersist()
    ) {
      rememberRange(fileId, start, end, persistedFull);
    }
    return { bytes: persistedFull, networkBytes: 0 };
  }
  const latest = planCachedRange(fileId, start, end);
  if (latest.parts.length === 1 && latest.parts[0].entry) {
    touchCachedRange(latest.parts[0].entry);
    return {
      bytes: latest.parts[0].entry.bytes.slice(start - latest.parts[0].entry.start, end - latest.parts[0].entry.start),
      networkBytes: 0,
    };
  }
  const latestCovering = findCoveringInFlightRange(fileId, start, end);
  if (latestCovering) {
    return joinInFlightRange(
      latestCovering,
      start,
      end,
      signal,
      () => canPersist() && !signal?.aborted,
      () => persistRange && canPersist() && !signal?.aborted,
      true,
    );
  }
  const stitchCacheable = length <= MAX_MEMORY_RANGE_ENTRY_BYTES && latest.parts.every(
    (part) => !part.entry || (part.entry.start >= start && part.entry.end <= end),
  );
  const snapshots = latest.parts.map((part) => {
    if (!part.entry) return null;
    touchCachedRange(part.entry);
    return part.entry.bytes.slice(part.start - part.entry.start, part.end - part.entry.start);
  });
  let networkBytes = 0;
  const resolved = await Promise.all(latest.parts.map(async (part, index) => {
    const snap = snapshots[index];
    if (snap) return snap;
    const fetched = await fetchSingleSharedRange({
      cacheScope,
      file,
      fileId,
      start: part.start,
      end: part.end,
      readDerivedFile,
      writeDerivedFile,
      fetchRange,
      signal,
      canPersist,
      storeInCache: !stitchCacheable,
      persistRange: persistRange && !stitchCacheable,
    });
    networkBytes += fetched.networkBytes;
    return fetched.bytes;
  }));
  const out = new Uint8Array(length);
  for (let i = 0; i < latest.parts.length; i++) {
    out.set(new Uint8Array(resolved[i]), latest.parts[i].start - start);
  }
  if (
    stitchCacheable &&
    !signal?.aborted &&
    startEpoch === rangeCacheEpoch &&
    startStoreEpoch === currentStoreMetaEpoch() &&
    canPersist()
  ) {
    rememberRange(fileId, start, end, out.buffer);
    if (persistRange) {
      void writePersistentRange(
        cacheScope,
        writeDerivedFile,
        file,
        start,
        end,
        out.buffer,
      )?.catch?.(() => {});
    }
  }
  return { bytes: out.buffer, networkBytes };
}

function residualLedgerKey(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
): string {
  const scope = (cacheScope ?? "").replace(/:$/, "");
  return JSON.stringify([
    "residual-read-v1",
    scope,
    file.key,
    file.etag ?? "",
    file.size,
    file.schema_version ?? "",
    ...(file.etag ? ["strong-etag-v1"] : []),
  ]);
}

function projectionSignature(key: string): string {
  return fnv1a32(key).toString(16).padStart(8, "0");
}

function parseResidualLedger(meta: string | undefined): ResidualLedger | null {
  if (!meta) return null;
  try {
    const parsed: unknown = JSON.parse(meta);
    if (!parsed || typeof parsed !== "object") return null;
    const { keys, bytes } = parsed as { keys?: unknown; bytes?: unknown };
    if (!Array.isArray(keys) || !keys.every((k) => typeof k === "string")) return null;
    if (typeof bytes !== "number" || !Number.isFinite(bytes) || bytes < 0) return null;
    return { keys: keys.slice(0, MAX_RESIDUAL_LEDGER_KEYS), bytes };
  } catch {
    return null;
  }
}

function getMemoryLedger(key: string): ResidualLedger | null {
  const hit = residualLedgers.get(key);
  if (!hit) return null;
  residualLedgers.delete(key);
  residualLedgers.set(key, hit);
  return hit;
}

function setMemoryLedger(key: string, ledger: ResidualLedger): void {
  residualLedgers.delete(key);
  while (residualLedgers.size >= MAX_RESIDUAL_LEDGER_ENTRIES) {
    const oldest = residualLedgers.keys().next().value;
    if (oldest === undefined) break;
    residualLedgers.delete(oldest);
  }
  residualLedgers.set(key, ledger);
}

function mergeResidualLedgers(a: ResidualLedger | null, b: ResidualLedger | null): ResidualLedger {
  const keys: string[] = [];
  for (const src of [a, b]) {
    if (!src) continue;
    for (const k of src.keys) {
      if (keys.length >= MAX_RESIDUAL_LEDGER_KEYS) break;
      if (!keys.includes(k)) keys.push(k);
    }
  }
  return { keys, bytes: Math.max(a?.bytes ?? 0, b?.bytes ?? 0) };
}

function shouldPromoteFromLedger(
  ledger: ResidualLedger,
  projSig: string,
  uncoveredBytes: number,
  fileSize: number,
): boolean {
  if (uncoveredBytes <= 0) return false;
  if (!ledger.keys.some((k) => k !== projSig)) return false;
  return ledger.bytes + uncoveredBytes >= Math.ceil(fileSize * RESIDUAL_PROMOTE_BYTE_RATIO);
}
const VERY_WIDE_PROJECTION_MIN_COLUMNS = 25;
const WIDE_PROJECTION_MIN_OVERLAP = 0.5;
const WIDE_PROJECTION_MAX_BYTES = 32 * 1024 * 1024;
const WIDE_PROJECTION_WHOLE_MAX_BYTES = 6 * 1024 * 1024;
const VERY_WIDE_PROJECTION_WHOLE_MAX_BYTES = WIDE_PROJECTION_WHOLE_MAX_BYTES;

const LEGACY_PROJECTED_ALIAS_GROUPS: readonly (readonly string[])[] = [
  ["timestamp", "ts_ms"],
  ["resp_bytes", "resp_body_bytes", "resp_body_size"],
  ["content_type", "resp_header_content_type"],
  ["content_encoding", "resp_header_content_encoding"],
  ["fastly_is_shield", "is_shield", "edge", "is_edge"],
  ["is_ssl", "tls_version", "tls"],
  ["waf_action", "ngwaf_decision"],
  ["bot_verified", "verified_bot"],
  ["_bot_name", "ngwaf_bot_name", "bot_category"],
  ["tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt"],
  ["ploss", "client_ploss"],
  ["cwnd", "q_cwnd", "tcpi_snd_cwnd", "client_cwnd"],
  ["rtt_var", "q_rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar"],
  ["retrans", "tcpi_total_retrans", "client_tcpi_delta_retrans"],
];

const PROJECTED_COLUMN_ALIAS_GROUPS: readonly (readonly string[])[] = [
  ...GENERATED_COLUMN_ALIAS_GROUPS,
  ...LEGACY_PROJECTED_ALIAS_GROUPS,
];

const PROJECTED_COLUMN_CANONICAL = new Map<string, string>(
  PROJECTED_COLUMN_ALIAS_GROUPS.flatMap((group) =>
    group.map((alias) => [alias, group[0]] as const),
  ),
);

/**
 * Counts distinct logical columns in a projection set, collapsing mutually-aliased
 * schema names to 1 each when checking wide-projection thresholds while keeping
 * every alias in `wanted` for Parquet footer projection.
 */
export function effectiveProjectedColumnCount(columns: Iterable<string>): number {
  const canonical = new Set<string>();
  for (const column of columns) {
    canonical.add(PROJECTED_COLUMN_CANONICAL.get(column) ?? column);
  }
  return canonical.size;
}

export type ProjectionWindow = {
  fromMs: number;
  toMs: number;
  intervals?: readonly { startMs: number; endMs: number }[];
};

const DAY_COMPACT_KEY_RE =
  /(?:^|\/)year=\d+\/month=\d+\/day=\d+\/(?:catalog1\/[0-9a-f]{64}\/)?compact=/;
const COMPACT_KEY_RE =
  /(?:^|\/)year=\d+\/month=\d+\/day=\d+\/(?:hour=\d+\/)?(?:catalog1\/[0-9a-f]{64}\/)?compact=/;

function isPartialWindowForKey(
  file: { key?: string; start: string; end: string },
  window: ProjectionWindow | undefined,
  pattern: RegExp,
): boolean {
  if (!window || !file.key || !pattern.test(file.key)) return false;
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return false;
  return Boolean(
    (window.intervals && window.intervals.length > 1) ||
    window.fromMs > startMs ||
    window.toMs < endMs,
  );
}

function windowOverlapRatio(
  startMs: number,
  endMs: number,
  window: ProjectionWindow,
): number {
  const spanMs = endMs - startMs;
  if (!(spanMs > 0)) return 0;
  if (window.intervals && window.intervals.length > 0) {
    let overlapMs = 0;
    for (const iv of window.intervals) {
      const s = Math.max(startMs, iv.startMs);
      const e = Math.min(endMs, iv.endMs);
      if (e > s) overlapMs += e - s;
    }
    return overlapMs / spanMs;
  }
  const s = Math.max(startMs, window.fromMs);
  const e = Math.min(endMs, window.toMs);
  return e > s ? (e - s) / spanMs : 0;
}

function isPartialDayCompactWindow(
  file: { key?: string; start: string; end: string },
  window?: ProjectionWindow,
): boolean {
  return isPartialWindowForKey(file, window, DAY_COMPACT_KEY_RE);
}

/**
 * True when a compact should probe its footer instead of reading whole-first:
 * any clipped or multi-interval day compact, or an hour compact whose overlap
 * with `window` falls below `WIDE_PROJECTION_MIN_OVERLAP`.
 */
export function isPartialCompactWindow(
  file: { key?: string; start: string; end: string },
  window?: ProjectionWindow,
): boolean {
  if (!window || !file.key || !COMPACT_KEY_RE.test(file.key)) return false;
  if (isPartialDayCompactWindow(file, window)) return true;
  if (DAY_COMPACT_KEY_RE.test(file.key)) return false;
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return false;
  return windowOverlapRatio(startMs, endMs, window) < WIDE_PROJECTION_MIN_OVERLAP;
}

/**
 * Wide projections (dashboard cards, security residual, insights) covering most of a
 * compact's span up to `WIDE_PROJECTION_WHOLE_MAX_BYTES` (6 MiB) fetch whole-first to skip
 * serial footer probes and range fan-out. Larger (>6 MiB) or clipped compacts probe the
 * footer first so `planParquetProjection` measures the actual column footprint.
 */
export function prefersWholeForWideProjection(
  file: Pick<ManifestFile, "size" | "start" | "end"> & { key?: string },
  columnCount: number,
  window?: ProjectionWindow,
): boolean {
  if (wholeReadLimits.closedHourUpToBytes <= 0) return false;
  if (columnCount < WIDE_PROJECTION_MIN_COLUMNS) return false;
  const minBytes = columnCount >= VERY_WIDE_PROJECTION_MIN_COLUMNS ? 0 : wholeReadLimits.closedHourUpToBytes;
  const maxBytes = columnCount >= VERY_WIDE_PROJECTION_MIN_COLUMNS
    ? VERY_WIDE_PROJECTION_WHOLE_MAX_BYTES
    : WIDE_PROJECTION_WHOLE_MAX_BYTES;
  if (!(Number.isSafeInteger(file.size) && file.size > minBytes && file.size <= maxBytes)) {
    return false;
  }
  if (!window) return true;
  if (isPartialDayCompactWindow(file, window)) return false;
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return false;
  if (window.intervals && window.intervals.length > 0) {
    let overlapMs = 0;
    for (const iv of window.intervals) {
      const s = Math.max(startMs, iv.startMs);
      const e = Math.min(endMs, iv.endMs);
      if (e > s) overlapMs += e - s;
    }
    return overlapMs / (endMs - startMs) >= WIDE_PROJECTION_MIN_OVERLAP;
  }
  const overlapStart = Math.max(startMs, window.fromMs);
  const overlapEnd = Math.min(endMs, window.toMs);
  if (overlapEnd <= overlapStart) return false;
  return (overlapEnd - overlapStart) / (endMs - startMs) >= WIDE_PROJECTION_MIN_OVERLAP;
}

/** Canonical whole-file cache identity shared between projectedReader and range-loader. */
export function wholeFileIdentity(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  dataset = "request",
): string {
  const scope = (cacheScope ?? "").replace(/:$/, "");
  return JSON.stringify([scope, dataset, file.key, file.etag ?? "", file.size, file.schema_version ?? ""]);
}

/** Canonical derived whole-file cache identity shared between projectedReader and range-loader. */
export function derivedWholeIdentity(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  dataset = "request",
): string {
  const scope = (cacheScope ?? "").replace(/:$/, "");
  return JSON.stringify([
    "parquet-whole-v1",
    scope,
    dataset,
    file.key,
    file.etag ?? "",
    file.size,
    file.schema_version ?? "",
    ...(file.etag ? ["strong-etag-v1"] : []),
  ]);
}

/** Minimum and maximum byte-range sizes persisted across reloads in CacheStorage. */
export const MIN_PERSISTENT_RANGE_BYTES = 32 * 1024;
export const MAX_PERSISTENT_RANGE_BYTES = 4 * 1024 * 1024;

export function isPersistableRange(start: number, end: number): boolean {
  const length = end - start;
  return Number.isSafeInteger(start)
    && Number.isSafeInteger(end)
    && start >= 0
    && length >= MIN_PERSISTENT_RANGE_BYTES
    && length <= MAX_PERSISTENT_RANGE_BYTES;
}

/** Canonical derived-projection cache identity shared between projectedReader and range-loader. */
export function derivedProjectionIdentity(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  columns: readonly string[],
  rowGroups?: readonly number[],
): string {
  const scope = (cacheScope ?? "").replace(/:$/, "");
  const columnsKey = [...new Set(columns)].sort();
  return JSON.stringify([
    "dashboard-projection-v2",
    scope,
    file.key,
    file.etag ?? "",
    file.size,
    file.schema_version ?? "",
    "projection",
    ...columnsKey,
    ...(rowGroups ? [{ rowGroups: [...rowGroups] }] : []),
  ]);
}

/** Canonical derived byte-range cache identity shared between projectedReader and range-loader. */
export function persistentRangeIdentity(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  start: number,
  end: number,
): string {
  const scope = (cacheScope ?? "").replace(/:$/, "");
  return JSON.stringify([
    "parquet-range-v1",
    scope,
    file.key,
    file.etag ?? "",
    file.size,
    file.schema_version ?? "",
    start,
    end,
    ...(file.etag ? ["strong-etag-v1"] : []),
  ]);
}

export async function readPersistentRange(
  cacheScope: string | undefined,
  readDerivedFile: BrowserFileSource["readDerivedFile"] | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  start: number,
  end: number,
  signal?: AbortSignal,
): Promise<ArrayBuffer | null> {
  if (!file.etag || !readDerivedFile || !isPersistableRange(start, end)) return null;
  signal?.throwIfAborted();
  const cached = await readDerivedFile(file.key, persistentRangeIdentity(cacheScope, file, start, end));
  signal?.throwIfAborted();
  if (!cached || cached.byteLength !== end - start) return null;
  const bytes = await cached.bytes();
  signal?.throwIfAborted();
  return bytes.byteLength === end - start ? bytes : null;
}

export function writePersistentRange(
  cacheScope: string | undefined,
  writeDerivedFile: BrowserFileSource["writeDerivedFile"] | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  start: number,
  end: number,
  bytes: ArrayBuffer,
): Promise<void> | undefined {
  if (!file.etag || !writeDerivedFile || !isPersistableRange(start, end) || bytes.byteLength !== end - start) {
    return undefined;
  }
  return writeDerivedFile(
    file.key,
    persistentRangeIdentity(cacheScope, file, start, end),
    bytes,
    "range",
  );
}

/** Derives the matching `parquet-whole-v1` identity from a `wholeFileIdentity` tuple, or null on mismatch. */
export function derivedWholeIdentityFromWhole(
  wholeId: string | undefined,
  key: string,
  expectedEtag: string | undefined,
  expectedScope: string,
): { identity: string; size: number } | null {
  if (!wholeId) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(wholeId);
  } catch {
    return null;
  }
  if (!Array.isArray(parsed) || parsed.length !== 6) return null;
  const [scope, dataset, fileKey, etag, size, schemaVersion] = parsed as unknown[];
  if (
    scope !== expectedScope.replace(/:$/, "")
    || typeof dataset !== "string"
    || dataset.length === 0
    || fileKey !== key
    || typeof etag !== "string"
    || etag !== (expectedEtag ?? "")
    || typeof size !== "number"
    || !Number.isSafeInteger(size)
    || size <= 0
    || (typeof schemaVersion !== "string" && typeof schemaVersion !== "number")
  ) {
    return null;
  }
  return {
    identity: JSON.stringify([
      "parquet-whole-v1",
      scope,
      dataset,
      fileKey,
      etag,
      size,
      schemaVersion,
      ...(etag ? ["strong-etag-v1"] : []),
    ]),
    size,
  };
}

/**
 * Fetches only `[0, tail.start)` and stitches it with a verified Parquet footer tail,
 * falling back to `fetchWhole` when the tail is invalid or the range fetch fails or mismatches.
 */
export async function readWholeWithTailStitch(params: {
  file: Pick<ManifestFile, "key" | "size" | "etag">;
  tail: ParquetFooter["tail"] | null | undefined;
  fetchHead: (start: number, end: number) => Promise<{ bytes: ArrayBuffer; networkBytes: number }>;
  fetchWhole: () => Promise<{ bytes: ArrayBuffer; cached: boolean }>;
  signal?: AbortSignal;
  onStitched?: (bytes: ArrayBuffer) => void;
}): Promise<{ bytes: ArrayBuffer; cached: boolean; downloadedBytes: number }> {
  const { file, tail, fetchHead, fetchWhole, signal, onStitched } = params;
  if (
    tail
    && Number.isSafeInteger(tail.start)
    && tail.start > 0
    && tail.start < file.size
    && tail.bytes.byteLength === file.size - tail.start
  ) {
    let head: { bytes: ArrayBuffer; networkBytes: number } | null = null;
    try {
      signal?.throwIfAborted();
      head = await fetchHead(0, tail.start);
      signal?.throwIfAborted();
    } catch (err) {
      if (signal?.aborted) throw err;
      head = null;
    }
    if (head && head.bytes.byteLength === tail.start) {
      const combined = new Uint8Array(file.size);
      combined.set(new Uint8Array(head.bytes), 0);
      combined.set(new Uint8Array(tail.bytes), tail.start);
      onStitched?.(combined.buffer);
      return {
        bytes: combined.buffer,
        cached: head.networkBytes === 0,
        downloadedBytes: head.networkBytes,
      };
    }
  }
  signal?.throwIfAborted();
  const whole = await fetchWhole();
  signal?.throwIfAborted();
  if (whole.bytes.byteLength !== file.size) {
    throw new Error(`Whole-file read of ${file.key} returned ${whole.bytes.byteLength} bytes, not ${file.size}`);
  }
  return {
    bytes: whole.bytes,
    cached: whole.cached,
    downloadedBytes: whole.cached ? 0 : whole.bytes.byteLength,
  };
}

/**
 * The raw columns a selective dashboard query reads for these cards and
 * filters, or null when one names a column it can't type, so the caller reads
 * the whole file.
 */
export function dashboardScanColumns(
  fields: readonly string[],
  filters: readonly DashboardFilter[],
  customFields: readonly CustomField[],
): string[] | null {
  const custom = new Set(customFields.map((field) => field.id));
  const resolve = (name: string) => GENERATED_VIRTUAL_CSV_COLUMNS[name] ?? name;
  const columns = new Set([
    ...QUERY_COLUMNS,
    ...fields.map(resolve),
    ...filters.map((filter) => resolve(filter.field)),
  ]);
  for (const column of columns) {
    if (column !== "timestamp" && !Object.hasOwn(FIELD_DUCKDB_TYPES, column) && !custom.has(column)) return null;
  }
  return [...columns];
}

export type ProjectionSource = Pick<FileSource, "cacheScope" | "fetchRange"> &
  Partial<Pick<FileSource, "fetchFile" | "hasFile">> &
  Partial<Pick<BrowserFileSource, "readDerivedFile" | "writeDerivedFile">>;

/** A file's projection, sized before its column ranges are fetched. */
export type ProjectedRead = {
  /** Upper bound of the bytes `read` holds. */
  bytes: number;
  /** True when the footer proves zero row groups overlap the requested window/intervals. */
  empty?: boolean;
  /** `schema`, when the footer settles it, saves the reader describing the file. */
  read(): Promise<{ bytes: ArrayBuffer; cached: boolean; downloaded: number; schema?: ParquetQuerySchema | null }>;
};

/**
 * Reads files as standalone Parquet holding only `columns`, through footer-planned
 * byte ranges, or from one whole-file read when `readsWholeFirst` picks the file and the
 * source can fetch whole files. Footers and projections persist as derived files of the source file.
 * With `window`, row groups whose timestamp statistics lie wholly outside it are
 * left out too; the caller still clips rows to the window.
 */
export function projectedReader(
  source: ProjectionSource,
  columns: readonly string[],
  signal?: AbortSignal,
  window?: ProjectionWindow,
  dataset = "request",
  options?: { preferRanges?: boolean },
): (file: ManifestFile) => Promise<ProjectedRead> {
  const fetchFrom = source.fetchRange;
  if (!fetchFrom) throw new Error("Projected Cloud reads need a range-capable file source");
  const wanted = new Set(columns);
  const effectiveColumnCount = effectiveProjectedColumnCount(wanted);
  const columnsKey = [...wanted].sort();
  let slots = RANGE_CONCURRENCY;
  const waiting: (() => void)[] = [];
  const runInSlot = async <T>(flightSignal: AbortSignal | undefined, work: () => Promise<T>): Promise<T> => {
    flightSignal?.throwIfAborted();
    if (slots === 0) {
      await new Promise<void>((resolve, reject) => {
        const wake = () => {
          flightSignal?.removeEventListener("abort", onAbort);
          resolve();
        };
        const onAbort = () => {
          const idx = waiting.indexOf(wake);
          if (idx !== -1) waiting.splice(idx, 1);
          reject(flightSignal?.reason ?? abortError());
        };
        flightSignal?.addEventListener("abort", onAbort, { once: true });
        waiting.push(wake);
      });
    } else {
      slots--;
    }
    try {
      return await fetchLanes.run("raw", () => {
        flightSignal?.throwIfAborted();
        return work();
      }, flightSignal);
    } finally {
      const next = waiting.shift();
      if (next) next();
      else slots++;
    }
  };
  const fetchRange = (file: ManifestFile, start: number, end: number) =>
    runInSlot(signal, () => fetchFrom(file, start, end, signal, "low"));
  const fetchCachedRange = (
    file: ManifestFile,
    start: number,
    end: number,
    persistRange = true,
  ) =>
    readSharedCachedRange({
      cacheScope: source.cacheScope,
      file,
      start,
      end,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (s, e, sharedSignal) => runInSlot(sharedSignal, () => fetchFrom(file, s, e, sharedSignal, "low")),
      signal,
      canPersist: () => !signal?.aborted,
      persistRange,
    });
  return async (file) => {
    file = { ...file };
    assertStrongFileRevision(file);
    if (!(Number.isSafeInteger(file.size) && file.size > 0)) {
      throw new Error(`Cloud file listing has no size to project ${file.key}`);
    }
    const footerKey = parquetFooterIdentity(source.cacheScope, file);
    const projectionKey = (rowGroups?: number[]) =>
      derivedProjectionIdentity(source.cacheScope, file, columnsKey, rowGroups);
    // Without a window the projection's identity needs no footer.
    const stored = window ? null : await source.readDerivedFile?.(file.key, projectionKey());
    if (stored) {
      return { bytes: stored.byteLength, read: async () => ({ bytes: await stored.bytes(), cached: true, downloaded: 0 }) };
    }
    const plan = (footer: ParquetFooter) => planParquetProjection(
      footer,
      wanted,
      window?.intervals && window.intervals.length > 0
        ? timestampIntervalsRowGroupFilter(footer.metadata, window.intervals)
        : window
          ? timestampRowGroupFilter(footer.metadata, window.fromMs, window.toMs)
          : undefined,
    );
    const schemaOf = (projection: ParquetProjection) => parquetQuerySchema(projectedSchema(projection));
    const keyOf = (footer: ParquetFooter, rowGroups: number[]) =>
      projectionKey(rowGroups.length < footer.metadata.row_groups.length ? rowGroups : undefined);
    const fetchFile = source.fetchFile;
    const wholeId = wholeFileIdentity(source.cacheScope, file, dataset);
    const derivedWholeId = derivedWholeIdentity(source.cacheScope, file, dataset);
    const projectWholeBytes = async (wholeBytes: ArrayBuffer, cached: boolean, totalDownloaded: number) => {
      if (wholeBytes.byteLength !== file.size) {
        throw new Error(`Whole-file read of ${file.key} returned ${wholeBytes.byteLength} bytes, not ${file.size}`);
      }
      if (file.etag) evictFileRanges(footerKey);
      const footer = await readWholeParquetFooter(wholeBytes);
      const projection = plan(footer);
      const bytes = assembleProjectedParquet(
        projection,
        await fetchProjectedRanges(projection, async (start, end) => wholeBytes.slice(start, end)),
      );
      return { bytes, cached, downloaded: totalDownloaded, schema: schemaOf(projection) };
    };
    const [hasWhole, cachedDerivedWhole] = await Promise.all([
      fetchFile ? source.hasFile?.(file.key, { identity: wholeId, expectedEtag: file.etag }) ?? false : false,
      source.readDerivedFile?.(file.key, derivedWholeId) ?? null,
    ]);
    if (!hasWhole && cachedDerivedWhole && cachedDerivedWhole.byteLength === file.size) {
      return {
        bytes: file.size,
        read: async () => {
          signal?.throwIfAborted();
          const wholeBytes = await cachedDerivedWhole.bytes();
          signal?.throwIfAborted();
          return projectWholeBytes(wholeBytes, true, 0);
        },
      };
    }
    if (fetchFile && (
      (readsWholeFirst(file, Date.now(), columns, options?.preferRanges) && !(file.size > wholeReadLimits.anyUpToBytes && isPartialCompactWindow(file, window)))
      || (!options?.preferRanges && prefersWholeForWideProjection(file, effectiveColumnCount, window))
      || Boolean(hasWhole)
    )) {
      return {
        bytes: file.size,
        read: async () => {
          signal?.throwIfAborted();
          const lane = rawLaneForBytes(file.size);
          const whole = await fetchLanes.run(
            lane,
            () => {
              signal?.throwIfAborted();
              return fetchFile(file.key, signal, {
                identity: wholeId,
                expectedEtag: file.etag,
                ...(lane === "large" ? { priority: "low" as const } : {}),
              });
            },
            signal,
          );
          return projectWholeBytes(whole.bytes, whole.cached, whole.cached ? 0 : whole.bytes.byteLength);
        },
      };
    }
    let downloaded = 0;
    const counted = async (start: number, end: number) => {
      const part = await fetchRange(file, start, end);
      downloaded += part.byteLength;
      return part;
    };
    const { footer } = await readSharedParquetFooter({
      fileKey: file.key,
      size: file.size,
      footerKey,
      readDerivedFile: source.readDerivedFile,
      writeDerivedFile: source.writeDerivedFile,
      fetchRange: (start, end, sharedSignal) => runInSlot(sharedSignal, async () => {
        const part = await fetchFrom(file, start, end, sharedSignal, "low");
        downloaded += part.byteLength;
        return part;
      }),
      signal,
      canPersist: () => !signal?.aborted,
      cacheInMemory: Boolean(file.etag),
      knownFooterLen: file.footer_len,
    });
    const projection = plan(footer);
    if (projection.rowGroups.length === 0) {
      return {
        bytes: 0,
        empty: true,
        read: async () => ({
          bytes: new ArrayBuffer(0),
          cached: true,
          downloaded,
          schema: schemaOf(projection),
        }),
      };
    }
    const key = keyOf(footer, projection.rowGroups);
    const windowed = window ? await source.readDerivedFile?.(file.key, key) : null;
    if (windowed) {
      return {
        bytes: windowed.byteLength,
        read: async () => ({ bytes: await windowed.bytes(), cached: true, downloaded: 0, schema: schemaOf(projection) }),
      };
    }
    const plannedRangeBytes = projection.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    const readWholeFallback = async () => {
      signal?.throwIfAborted();
      const hasCachedWhole = Boolean(await source.hasFile?.(file.key, { identity: wholeId, expectedEtag: file.etag }));
      signal?.throwIfAborted();
      const fetchWhole = () => {
        const lane = rawLaneForBytes(file.size);
        return fetchLanes.run(
          lane,
          () => {
            signal?.throwIfAborted();
            return fetchFile!(file.key, signal, {
              identity: wholeId,
              expectedEtag: file.etag,
              ...(lane === "large" ? { priority: "low" as const } : {}),
            });
          },
          signal,
        );
      };
      let resolved: { bytes: ArrayBuffer; cached: boolean; downloadedBytes: number };
      if (hasCachedWhole) {
        const whole = await fetchWhole();
        if (whole.bytes.byteLength !== file.size) {
          throw new Error(`Whole-file read of ${file.key} returned ${whole.bytes.byteLength} bytes, not ${file.size}`);
        }
        resolved = { bytes: whole.bytes, cached: whole.cached, downloadedBytes: whole.cached ? 0 : whole.bytes.byteLength };
      } else {
        const knownTail = footer.tail;
        const fetchHead = async (start: number, end: number) => {
          if (file.etag) return fetchCachedRange(file, start, end, false);
          const bytes = await fetchRange(file, start, end);
          return { bytes, networkBytes: bytes.byteLength };
        };
        resolved = await readWholeWithTailStitch({
          file,
          tail: knownTail,
          fetchHead,
          fetchWhole,
          signal,
          onStitched: (stitchedBytes) => {
            if (!signal?.aborted) {
              void source.writeDerivedFile?.(file.key, derivedWholeId, stitchedBytes, "whole")?.catch?.(() => {});
            }
          },
        });
      }
      if (file.etag) evictFileRanges(footerKey);
      const bytes = assembleProjectedParquet(
        projection,
        await fetchProjectedRanges(projection, async (start, end) => resolved.bytes.slice(start, end)),
      );
      return {
        bytes,
        cached: hasCachedWhole ? resolved.cached : downloaded === 0 && resolved.downloadedBytes === 0,
        downloaded: downloaded + resolved.downloadedBytes,
        schema: schemaOf(projection),
      };
    };
    const trackResidual = Boolean(
      fetchFile
      && file.etag
      && wholeReadLimits.closedHourUpToBytes > 0
      && file.size > wholeReadLimits.anyUpToBytes
      && file.size <= WIDE_PROJECTION_MAX_BYTES
      && projection.ranges.length > 0,
    );
    const ledgerKey = trackResidual ? residualLedgerKey(source.cacheScope, file) : "";
    const projSig = trackResidual ? projectionSignature(key) : "";
    const loadLedger = async (): Promise<ResidualLedger> => {
      const mem = getMemoryLedger(ledgerKey);
      const storedLedger = await source.readDerivedFile?.(file.key, ledgerKey);
      const persisted = parseResidualLedger(storedLedger?.meta);
      const merged = mergeResidualLedgers(mem, persisted);
      if (merged.keys.length > 0 || merged.bytes > 0) setMemoryLedger(ledgerKey, merged);
      return merged;
    };
    const cachedPlan = file.etag ? uncoveredRangePlan(source.cacheScope, file, projection) : null;
    const useCachedPlan = Boolean(cachedPlan && cachedPlan.savedBytes > 0);
    const fallbackRanges = useCachedPlan ? cachedPlan!.ranges : projection.ranges;
    const fallbackBytes = useCachedPlan ? cachedPlan!.bytes : plannedRangeBytes;
    const allowWholeFallback =
      fallbackRanges.length > 1
      && !(useCachedPlan && cachedPlan!.savedBytes >= fallbackBytes);
    if (fetchFile && allowWholeFallback && shouldFallbackToWhole({ ranges: fallbackRanges }, file.size, fallbackBytes)) {
      return { bytes: file.size, read: readWholeFallback };
    }
    if (trackResidual) {
      const ledger = await loadLedger();
      const uncovered = uncoveredRangePlan(source.cacheScope, file, projection).bytes;
      if (shouldPromoteFromLedger(ledger, projSig, uncovered, file.size)) {
        return { bytes: file.size, read: readWholeFallback };
      }
    }
    return {
      bytes: projection.projectedBytes,
      read: async () => {
        if (trackResidual) {
          const latestLedger = getMemoryLedger(ledgerKey);
          const uncovered = uncoveredRangePlan(source.cacheScope, file, projection).bytes;
          if (latestLedger && shouldPromoteFromLedger(latestLedger, projSig, uncovered, file.size)) {
            return readWholeFallback();
          }
        }
        let dataDownloaded = 0;
        const readRange = file.etag
          ? async (start: number, end: number) => {
              const result = await fetchCachedRange(file, start, end);
              dataDownloaded += result.networkBytes;
              downloaded += result.networkBytes;
              return result.bytes;
            }
          : counted;
        const bytes = assembleProjectedParquet(projection, await fetchProjectedRanges(projection, readRange));
        void source.writeDerivedFile?.(file.key, key, bytes, JSON.stringify(projection.presentColumns));
        if (trackResidual && dataDownloaded > 0) {
          const latest = getMemoryLedger(ledgerKey) ?? { keys: [], bytes: 0 };
          const alreadySeen = latest.keys.includes(projSig);
          const updated: ResidualLedger = {
            keys: alreadySeen || latest.keys.length >= MAX_RESIDUAL_LEDGER_KEYS
              ? latest.keys
              : [...latest.keys, projSig],
            bytes: alreadySeen && latest.keys.length < MAX_RESIDUAL_LEDGER_KEYS
              ? latest.bytes
              : Math.min(file.size, latest.bytes + dataDownloaded),
          };
          setMemoryLedger(ledgerKey, updated);
          void source.writeDerivedFile?.(file.key, ledgerKey, new ArrayBuffer(0), JSON.stringify(updated));
        }
        return { bytes, cached: downloaded === 0, downloaded, schema: schemaOf(projection) };
      },
    };
  };
}
