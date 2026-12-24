import { createSharedRequests } from "../shared-request";
import type { Manifest, ManifestFile } from "../dashboard/manifest";
import type { FosDeletionsFold, IngestLifecycleFold } from "./ingest-lifecycle";

export class OpsRangeUnsupportedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "OpsRangeUnsupportedError";
  }
}

const MAX_DECODED_PARQUET_ENTRIES = 512;
const OPS_MANIFEST_TTL_MS = 15_000;
const MAX_OPS_MANIFEST_ENTRIES = 64;
const decodedParquetCache = new Map<string, Record<string, unknown>[]>();
const sharedDecodedParquet = createSharedRequests<Record<string, unknown>[]>();
const ingestFoldCache = new Map<string, IngestLifecycleFold>();
const sharedIngestFolds = createSharedRequests<IngestLifecycleFold>();
const fosDeletionsFoldCache = new Map<string, FosDeletionsFold>();
const sharedFosDeletionsFolds = createSharedRequests<FosDeletionsFold>();

interface SettledOpsManifest {
  scopeKey: string;
  fromMs: number;
  toMs: number;
  at: number;
  manifest: Manifest;
}

interface InFlightOpsManifest {
  scopeKey: string;
  fromMs: number;
  toMs: number;
  gen: number;
  controller: AbortController;
  waiters: number;
  settled: boolean;
  promise: Promise<Manifest>;
}

const settledOpsManifests = new Map<string, SettledOpsManifest>();
const inFlightOpsManifests = new Set<InFlightOpsManifest>();
let decodedCacheGeneration = 0;

export function clearOpsManifestCache(): void {
  settledOpsManifests.clear();
  for (const entry of inFlightOpsManifests) {
    entry.controller.abort();
  }
  inFlightOpsManifests.clear();
}

export function clearOpsDecodedCache(): void {
  decodedCacheGeneration += 1;
  decodedParquetCache.clear();
  ingestFoldCache.clear();
  fosDeletionsFoldCache.clear();
  clearOpsManifestCache();
}

export function sliceManifestFiles(
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): ManifestFile[] {
  return files.filter((file) => {
    const start = Date.parse(file.start);
    const end = Date.parse(file.end);
    if (!Number.isFinite(start) || !Number.isFinite(end)) return true;
    return end > fromMs && start < toMs;
  });
}

function pruneSettledOpsManifests(now: number): void {
  for (const [key, entry] of settledOpsManifests) {
    if (now - entry.at >= OPS_MANIFEST_TTL_MS) settledOpsManifests.delete(key);
  }
}

function joinInFlightOpsManifest(
  entry: InFlightOpsManifest,
  signal: AbortSignal | undefined,
): Promise<Manifest> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
  }
  entry.waiters += 1;
  let left = false;
  const leave = () => {
    if (left) return;
    left = true;
    entry.waiters -= 1;
    if (entry.waiters === 0 && !entry.settled) {
      inFlightOpsManifests.delete(entry);
      entry.controller.abort(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    }
  };
  return new Promise<Manifest>((resolve, reject) => {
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
      (err) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        reject(err);
      },
    );
  });
}

export async function loadOpsManifestCached(
  scope: string,
  dataset: string,
  fromMs: number,
  toMs: number,
  loader: (signal: AbortSignal | undefined) => Promise<Manifest>,
  signal?: AbortSignal,
): Promise<Manifest> {
  signal?.throwIfAborted();
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs < fromMs) {
    return loader(signal);
  }
  const scopeKey = `${scope}\0${dataset}`;
  const now = Date.now();
  pruneSettledOpsManifests(now);

  let bestSettled: SettledOpsManifest | null = null;
  let bestSettledSpan = Number.POSITIVE_INFINITY;
  const overlapping: SettledOpsManifest[] = [];
  for (const entry of settledOpsManifests.values()) {
    if (entry.scopeKey !== scopeKey) continue;
    if (entry.fromMs <= fromMs && entry.toMs >= toMs) {
      const span = entry.toMs - entry.fromMs;
      if (span < bestSettledSpan) {
        bestSettled = entry;
        bestSettledSpan = span;
      }
    } else if (fromMs < toMs && entry.toMs > fromMs && entry.fromMs < toMs) {
      overlapping.push(entry);
    }
  }
  if (bestSettled) {
    const exact = bestSettled.fromMs === fromMs && bestSettled.toMs === toMs;
    return {
      files: exact
        ? [...bestSettled.manifest.files]
        : sliceManifestFiles(bestSettled.manifest.files, fromMs, toMs),
      complete: true,
    };
  }
  if (fromMs < toMs && overlapping.length > 1) {
    overlapping.sort((a, b) => a.fromMs - b.fromMs || b.toMs - a.toMs);
    let coveredTo = fromMs;
    const picked: SettledOpsManifest[] = [];
    for (const entry of overlapping) {
      if (entry.fromMs > coveredTo) break;
      if (entry.toMs > coveredTo) {
        picked.push(entry);
        coveredTo = entry.toMs;
        if (coveredTo >= toMs) break;
      }
    }
    if (coveredTo >= toMs) {
      const byKey = new Map<string, ManifestFile>();
      for (const entry of picked) {
        for (const file of entry.manifest.files) byKey.set(file.key, file);
      }
      return {
        files: sliceManifestFiles([...byKey.values()], fromMs, toMs),
        complete: true,
      };
    }
  }

  let bestInFlight: InFlightOpsManifest | null = null;
  let bestInFlightSpan = Number.POSITIVE_INFINITY;
  const gen = decodedCacheGeneration;
  for (const entry of inFlightOpsManifests) {
    if (entry.settled || entry.gen !== gen || entry.scopeKey !== scopeKey) continue;
    if (entry.fromMs <= fromMs && entry.toMs >= toMs) {
      const span = entry.toMs - entry.fromMs;
      if (span < bestInFlightSpan) {
        bestInFlight = entry;
        bestInFlightSpan = span;
      }
    }
  }
  if (bestInFlight) {
    const result = await joinInFlightOpsManifest(bestInFlight, signal);
    const exact = bestInFlight.fromMs === fromMs && bestInFlight.toMs === toMs;
    if (!exact && !result.complete) {
      return loader(signal);
    }
    return {
      files: exact
        ? [...result.files]
        : sliceManifestFiles(result.files, fromMs, toMs),
      complete: result.complete,
    };
  }

  const controller = new AbortController();
  const own: InFlightOpsManifest = {
    scopeKey,
    fromMs,
    toMs,
    gen,
    controller,
    waiters: 0,
    settled: false,
    promise: undefined as unknown as Promise<Manifest>,
  };
  own.promise = loader(controller.signal)
    .then((manifest) => {
      if (manifest.complete && decodedCacheGeneration === gen) {
        const cacheKey = `${scopeKey}\0${fromMs}\0${toMs}`;
        settledOpsManifests.delete(cacheKey);
        if (settledOpsManifests.size >= MAX_OPS_MANIFEST_ENTRIES) {
          const oldest = settledOpsManifests.keys().next().value;
          if (oldest !== undefined) settledOpsManifests.delete(oldest);
        }
        settledOpsManifests.set(cacheKey, {
          scopeKey,
          fromMs,
          toMs,
          at: Date.now(),
          manifest: { files: [...manifest.files], complete: true },
        });
      }
      return manifest;
    })
    .finally(() => {
      own.settled = true;
      inFlightOpsManifests.delete(own);
    });
  inFlightOpsManifests.add(own);
  const result = await joinInFlightOpsManifest(own, signal);
  return { ...result, files: [...result.files] };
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
