import { createSharedRequests } from "../shared-request";
import type { FosDeletionsFold, IngestLifecycleFold } from "./ingest-lifecycle";

export class OpsRangeUnsupportedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "OpsRangeUnsupportedError";
  }
}

const MAX_DECODED_PARQUET_ENTRIES = 512;
const decodedParquetCache = new Map<string, Record<string, unknown>[]>();
const sharedDecodedParquet = createSharedRequests<Record<string, unknown>[]>();
const ingestFoldCache = new Map<string, IngestLifecycleFold>();
const sharedIngestFolds = createSharedRequests<IngestLifecycleFold>();
const fosDeletionsFoldCache = new Map<string, FosDeletionsFold>();
const sharedFosDeletionsFolds = createSharedRequests<FosDeletionsFold>();
let decodedCacheGeneration = 0;

export function clearOpsDecodedCache(): void {
  decodedCacheGeneration += 1;
  decodedParquetCache.clear();
  ingestFoldCache.clear();
  fosDeletionsFoldCache.clear();
}

function decodedCacheKey(scope: string, key: string, columnsKey: string): string {
  return `${scope}\0${key}\0${columnsKey}`;
}

export function getDecodedParquet(
  scope: string,
  key: string,
  columnsKey: string,
): Record<string, unknown>[] | undefined {
  const exact = decodedCacheKey(scope, key, columnsKey);
  let hit = decodedParquetCache.get(exact);
  let hitKey = exact;
  if (hit === undefined && columnsKey !== "*") {
    const full = decodedCacheKey(scope, key, "*");
    hit = decodedParquetCache.get(full);
    hitKey = full;
  }
  if (hit !== undefined) {
    decodedParquetCache.delete(hitKey);
    decodedParquetCache.set(hitKey, hit);
  }
  return hit;
}

export function setDecodedParquet(
  scope: string,
  key: string,
  columnsKey: string,
  rows: Record<string, unknown>[],
): void {
  const full = decodedCacheKey(scope, key, columnsKey);
  decodedParquetCache.delete(full);
  decodedParquetCache.set(full, rows);
  if (decodedParquetCache.size > MAX_DECODED_PARQUET_ENTRIES) {
    const oldest = decodedParquetCache.keys().next().value;
    if (oldest !== undefined) decodedParquetCache.delete(oldest);
  }
}

export const INGEST_DAY_FOLD_PREFIX = "__day\0v1\0";
const DAY_DIR_RE = /^(.*\/year=\d{4}\/month=\d{2}\/day=\d{2}\/)/;

export function extractOpsDayDir(key: string): string | null {
  return DAY_DIR_RE.exec(key)?.[1] ?? null;
}

export function deleteDecodedParquet(scope: string, key: string): void {
  decodedCacheGeneration += 1;
  const prefix = `${scope}\0${key}\0`;
  for (const cacheKey of [...decodedParquetCache.keys()]) {
    if (cacheKey.startsWith(prefix)) decodedParquetCache.delete(cacheKey);
  }
  const foldKey = `${scope}\0${key}`;
  for (const foldCache of [ingestFoldCache, fosDeletionsFoldCache]) {
    foldCache.delete(foldKey);
    for (const cacheKey of [...foldCache.keys()]) {
      if (cacheKey.startsWith(prefix)) foldCache.delete(cacheKey);
    }
  }
  const dayDir = extractOpsDayDir(key);
  if (dayDir) {
    const dayPrefix = `${scope}\0${INGEST_DAY_FOLD_PREFIX}${dayDir}\0`;
    for (const cacheKey of [...ingestFoldCache.keys()]) {
      if (cacheKey.startsWith(dayPrefix)) ingestFoldCache.delete(cacheKey);
    }
  }
}

export function getCachedIngestFold(
  scope: string,
  key: string,
): IngestLifecycleFold | undefined {
  const foldKey = `${scope}\0${key}`;
  const cached = ingestFoldCache.get(foldKey);
  if (cached !== undefined) {
    ingestFoldCache.delete(foldKey);
    ingestFoldCache.set(foldKey, cached);
  }
  return cached;
}

export function setCachedIngestFold(
  scope: string,
  key: string,
  fold: IngestLifecycleFold,
): void {
  const foldKey = `${scope}\0${key}`;
  ingestFoldCache.delete(foldKey);
  ingestFoldCache.set(foldKey, fold);
  if (ingestFoldCache.size > MAX_DECODED_PARQUET_ENTRIES) {
    const oldest = ingestFoldCache.keys().next().value;
    if (oldest !== undefined) ingestFoldCache.delete(oldest);
  }
}

async function loadCachedFold<T>(
  cache: Map<string, T>,
  shared: ReturnType<typeof createSharedRequests<T>>,
  scope: string,
  key: string,
  loader: (signal: AbortSignal) => Promise<T>,
  signal?: AbortSignal,
): Promise<{ fold: T; coalesced: boolean }> {
  signal?.throwIfAborted();
  const foldKey = `${scope}\0${key}`;
  const cached = cache.get(foldKey);
  if (cached !== undefined) {
    cache.delete(foldKey);
    cache.set(foldKey, cached);
    return { fold: cached, coalesced: true };
  }
  const gen = decodedCacheGeneration;
  const inFlightKey = `${gen}\0${foldKey}`;
  let started = false;
  const fold = await shared(
    inFlightKey,
    async (sharedSignal) => {
      started = true;
      const computed = await loader(sharedSignal);
      if (decodedCacheGeneration === gen) {
        cache.delete(foldKey);
        cache.set(foldKey, computed);
        if (cache.size > MAX_DECODED_PARQUET_ENTRIES) {
          const oldest = cache.keys().next().value;
          if (oldest !== undefined) cache.delete(oldest);
        }
      }
      return computed;
    },
    { signal },
  );
  return { fold, coalesced: !started };
}

export function loadIngestFileFold(
  scope: string,
  key: string,
  loader: (signal: AbortSignal) => Promise<IngestLifecycleFold>,
  signal?: AbortSignal,
): Promise<{ fold: IngestLifecycleFold; coalesced: boolean }> {
  return loadCachedFold(ingestFoldCache, sharedIngestFolds, scope, key, loader, signal);
}

export function loadFosDeletionsFileFold(
  scope: string,
  key: string,
  loader: (signal: AbortSignal) => Promise<FosDeletionsFold>,
  signal?: AbortSignal,
): Promise<{ fold: FosDeletionsFold; coalesced: boolean }> {
  return loadCachedFold(fosDeletionsFoldCache, sharedFosDeletionsFolds, scope, key, loader, signal);
}

/**
 * Returns decoded Parquet rows from cache or coalesces concurrent in-flight loads for the
 * same `(scope, key, columnsKey)` so overlapping ops reads share one fetch and decode.
 */
export async function loadDecodedParquet(
  scope: string,
  key: string,
  columnsKey: string,
  loader: (signal: AbortSignal) => Promise<Record<string, unknown>[]>,
  signal?: AbortSignal,
): Promise<{ rows: Record<string, unknown>[]; coalesced: boolean }> {
  signal?.throwIfAborted();
  const cached = getDecodedParquet(scope, key, columnsKey);
  if (cached !== undefined) {
    return { rows: cached, coalesced: true };
  }
  const gen = decodedCacheGeneration;
  const inFlightKey = `${gen}\0${decodedCacheKey(scope, key, columnsKey)}`;
  let started = false;
  const rows = await sharedDecodedParquet(
    inFlightKey,
    async (sharedSignal) => {
      started = true;
      const decoded = await loader(sharedSignal);
      if (decodedCacheGeneration === gen) {
        setDecodedParquet(scope, key, columnsKey, decoded);
      }
      return decoded;
    },
    { signal },
  );
  return { rows, coalesced: !started };
}
