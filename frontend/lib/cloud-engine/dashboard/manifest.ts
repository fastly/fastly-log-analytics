export type SummaryIndex = {
  footer_len: number;
  rg: readonly (readonly string[])[];
  rg_bytes: readonly (readonly [number, number])[];
  ins_source?: readonly string[];
  cols?: readonly string[];
  rg_cols?: readonly (readonly (readonly [number, number, number])[])[];
};

export type ManifestFile = {
  key: string;
  start: string;
  end: string;
  size: number;
  rows: number;
  etag?: string;
  schema_version?: string | number;
  /** Row-group [min_ms, max_ms] bounds exposed for day-level compacts. */
  row_group_spans?: readonly (readonly [number, number])[];
  /** Compact footer length and per-row-group layout/byte offsets for summary bundles. */
  summary_index?: SummaryIndex;
  /** Exact Parquet footer metadata length in bytes (excluding the 8-byte length+PAR1 trailer). */
  footer_len?: number;
  /** view=summary only. */
  kind?: "day" | "hour" | "window";
  sources?: number;
};

export type Manifest = {
  files: ManifestFile[];
  complete: boolean;
  /** Listing stopped, incomplete, because it already held more files than its caller's `maxFiles`. */
  overLimit?: boolean;
  catalogGeneration?: number;
  /** Inline summary listing returned for `summaryRange` when requested. */
  summaryFiles?: ManifestFile[];
  summaryRange?: { from: string; to: string };
};

/** Which closed hours of a raw request listing a browser may keep, and under which generation. */
type CacheHint = { gen: number; from: string; before: string };

type ManifestPage = {
  files: ManifestFile[];
  next_cursor: string | null;
  complete: boolean;
  cache?: CacheHint | null;
  summary_files?: ManifestFile[];
  catalog_generation?: number | string;
  /** Cursors of concurrent chains that replace this first page's own cursor. */
  forks?: string[];
};

export type ListView = "raw" | "summary";

export type FetchJson = ((
  url: string,
  signal?: AbortSignal,
) => Promise<unknown>) & {
  manifestCacheScope?: () => string;
};

/** Stops a server that never ends its listing. 62 days of a busy service can take about 600 pages. */
const MAX_PAGES = 1024;
const HOUR_MS = 3_600_000;
const SEGMENT_MAX_AGE_MS = HOUR_MS;
const MAX_SUMMARY_WINDOWS = 24;

/**
 * The raw request listing of `[from, to)`, closed hours the server marked
 * immutable under generation `gen`. Each file overlaps the range.
 */
type Segment = {
  scopeKey: string;
  gen: number;
  from: number;
  to: number;
  savedAt: number;
  files: ManifestFile[];
};

let segment: Segment | null = null;
let summaryEpoch = 0;
let summaryRefreshGeneration = 0;
const summaryLoadedAtRefresh = new Map<string, number>();
const summaryResetScopes = new Map<string, number>();
const summaryLoadedAtReset = new Map<string, number>();
const summaryLoadedScopes = new Set<string>();
const blockedSummaryScopes = new Set<string>();
let summaryStoreWork: Promise<void> = Promise.resolve();
let pendingSummaryInvalidation: Promise<void> | null = null;

function queueSummaryStoreWork(operation: () => Promise<void>): Promise<void> {
  const pending = summaryStoreWork.then(operation, operation);
  summaryStoreWork = pending.then(
    () => undefined,
    () => undefined,
  );
  return pending;
}

function queueSummaryDelete(cacheKey: string): void {
  if (typeof caches === "undefined") return;
  const pending = queueSummaryStoreWork(async () => {
    let deleted = false;
    try {
      deleted = await deleteManifestSnapshot(cacheKey);
    } catch {
      deleted = false;
    }
    if (deleted) blockedSummaryScopes.delete(cacheKey);
    else blockedSummaryScopes.add(cacheKey);
  });
  pendingSummaryInvalidation = pending;
  void pending.then(() => {
    if (pendingSummaryInvalidation === pending) pendingSummaryInvalidation = null;
  });
}

function scopeIdOfKey(cacheKey: string): string {
  return (JSON.parse(cacheKey) as [string])[0];
}

/** Invalidates only recent/closed-segment cursors so future listings check freshness without aborting active loads. */
export function invalidateManifestRecent(): void {
  segment = null;
  summaryRefreshGeneration += 1;
  invalidateCatalogRecent();
}

/** Invalidates closed hours too: a committed late arrival can change them. */
export function clearManifestCache(): void {
  segment = null;
  summaryEpoch += 1;
  summaryRefreshGeneration = 0;
  summaryLoadedAtRefresh.clear();
  summaryResetScopes.clear();
  summaryLoadedAtReset.clear();
  summaryLoadedScopes.clear();
  blockedSummaryScopes.clear();
  clearCatalogManifests();
}

export function observeManifestCommit(
  fetchJson: FetchJson,
  event: {
    type: "ready" | "commit" | "resync";
    generation: number;
    manifest?: string | null;
  },
): void {
  segment = null;
  if (event.type === "resync") {
    const summaryKey = manifestCacheKey(fetchJson, "request", "summary", false);
    const identity = scopeIdOfKey(summaryKey);
    summaryResetScopes.set(identity, (summaryResetScopes.get(identity) ?? 0) + 1);
    summaryLoadedAtRefresh.delete(summaryKey);
    if (summaryLoadedScopes.delete(summaryKey)) {
      queueSummaryDelete(summaryKey);
    }
  }
  observeCatalogCommit(fetchJson, event);
}

/**
 * Call before discovery after every commit/resync notification, including a
 * late batch in a closed hour. This leaves decoded summaries and rollups intact.
 */
export const invalidateManifestCache = clearManifestCache;

type Listing = Manifest & { hint: CacheHint | null };

/** A listing cursor the server no longer holds, or a commit changed catalog_generation; restarts up to 3 attempts. */
class CursorExpired extends Error {}

/** The listing already holds more files than its caller can read. */
class OverFileLimit extends Error {}

async function listPages(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  view: ListView | undefined,
  includeSummaries?: boolean,
  budget?: ManifestBudget,
  fresh = false,
  maxFiles = Infinity,
): Promise<Listing> {
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      return await listOnce(
        fetchJson,
        from,
        to,
        signal,
        dataset,
        view,
        includeSummaries,
        budget,
        fresh,
        maxFiles,
      );
    } catch (error) {
      if (!(error instanceof CursorExpired)) throw error;
      if (attempt === 2) throw error.cause instanceof Error ? error.cause : error;
      signal?.throwIfAborted();
      if (attempt === 1) await sleepWithAbort(50, signal);
    }
  }
  throw new Error("File manifest retries exhausted");
}

/**
 * One listing of `[from, to)`. A request catalog listing asks to fork: the
 * server may answer the first request with cursors of independent chains that
 * together list the range exactly once, all pinned to one catalog generation,
 * which are paged concurrently instead of as one sequential walk.
 */
async function listOnce(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  view: ListView | undefined,
  includeSummaries?: boolean,
  budget?: ManifestBudget,
  fresh = false,
  maxFiles = Infinity,
): Promise<Listing> {
  const files = new Map<string, ManifestFile>();
  let hint: CacheHint | null | undefined;
  const summaryFiles = new Map<string, ManifestFile>();
  let summariesIncluded = false;
  let catalogGeneration: number | string | undefined;
  const seen = new Set<string>();
  let pages = 0;
  const forkable = !dataset || dataset === "request";

  const fetchPage = async (
    cursor: string | null,
    pageSignal: AbortSignal | undefined,
  ): Promise<ManifestPage> => {
    if (++pages > MAX_PAGES) throw new Error("File manifest exceeded the page limit");
    const params = new URLSearchParams({ from, to });
    if (dataset) params.set("dataset", dataset);
    if (view) params.set("view", view);
    if (includeSummaries) params.set("summaries", "1");
    if (fresh) params.set("fresh", "1");
    if (cursor) params.set("cursor", cursor);
    else if (forkable) params.set("fork", "1");
    let body: ManifestPage;
    try {
      body = (await fetchJson(`/api/files?${params}`, pageSignal)) as ManifestPage;
    } catch (error) {
      if (
        cursor &&
        error &&
        typeof error === "object" &&
        "status" in error &&
        error.status === 409
      ) {
        throw new CursorExpired("File manifest cursor expired", { cause: error });
      }
      throw error;
    }
    pageSignal?.throwIfAborted();
    if (budget) accountManifestPage(body, budget);
    if (cursor === null) catalogGeneration = body.catalog_generation;
    else if (body.catalog_generation !== catalogGeneration) {
      const cause = new Error(
        "File manifest catalog generation changed during pagination",
      );
      throw new CursorExpired(cause.message, { cause });
    }
    for (const file of body.files) files.set(file.key, file);
    if (files.size > maxFiles) throw new OverFileLimit();
    // Catalog pages always carry `summary_files`, empty unless requested.
    if (includeSummaries && Array.isArray(body.summary_files)) {
      summariesIncluded = true;
      for (const file of body.summary_files) summaryFiles.set(file.key, file);
    }
    // Pages that disagree on the generation straddled a commit.
    const pageHint = body.cache ?? null;
    hint =
      hint === undefined
        ? pageHint
        : hint && pageHint && hint.gen === pageHint.gen
          ? hint
          : null;
    return body;
  };

  const follow = async (
    body: ManifestPage,
    chainSignal: AbortSignal | undefined,
  ): Promise<void> => {
    for (;;) {
      const cursor = body.next_cursor;
      if (!cursor) {
        if (!body.complete) {
          throw new IncompleteManifestError(
            "File manifest ended incomplete without a cursor",
          );
        }
        return;
      }
      if (seen.has(cursor)) throw new Error("File manifest cursor repeated");
      seen.add(cursor);
      body = await fetchPage(cursor, chainSignal);
    }
  };

  const pageAll = async (): Promise<void> => {
    const first = await fetchPage(null, signal);
    const forks = forkable && Array.isArray(first.forks) ? first.forks : [];
    if (forks.length === 0 || first.next_cursor) return follow(first, signal);
    // A failed chain stops its siblings: the listing fails, stops or restarts as a whole.
    const siblings = new AbortController();
    const stop = () => siblings.abort(signal?.reason);
    signal?.addEventListener("abort", stop, { once: true });
    try {
      await Promise.all(
        forks.map(async (cursor) => {
          try {
            if (seen.has(cursor)) throw new Error("File manifest cursor repeated");
            seen.add(cursor);
            await follow(await fetchPage(cursor, siblings.signal), siblings.signal);
          } catch (error) {
            siblings.abort(error);
            throw error;
          }
        }),
      );
    } finally {
      signal?.removeEventListener("abort", stop);
    }
  };

  let overLimit = false;
  try {
    await pageAll();
  } catch (error) {
    if (!(error instanceof OverFileLimit)) throw error;
    overLimit = true;
  }
  return {
    files: [...files.values()],
    complete: !overLimit,
    ...(overLimit ? { overLimit } : {}),
    hint: hint ?? null,
    ...(catalogGeneration !== undefined
      ? { catalogGeneration: manifestGeneration(catalogGeneration) }
      : {}),
    ...(summariesIncluded
      ? {
          summaryFiles: [...summaryFiles.values()],
          summaryRange: { from, to },
        }
      : {}),
  };
}

/** Keeps `files` (a complete listing of at least `[fromMs, toMs)`) up to the last closed hour. */
function remember(
  hint: CacheHint | null,
  files: ManifestFile[],
  fromMs: number,
  toMs: number,
  scopeKey: string,
): void {
  if (!hint) return;
  const end = Math.min(
    Math.floor(Date.parse(hint.before) / HOUR_MS) * HOUR_MS,
    Math.floor(toMs / HOUR_MS) * HOUR_MS,
  );
  if (!(end > fromMs) || fromMs < Date.parse(hint.from)) return;
  segment = {
    scopeKey,
    gen: hint.gen,
    from: fromMs,
    to: end,
    savedAt: Date.now(),
    files: filesOverlapping(files, fromMs, end),
  };
}

function selectPersistedSummarySnapshot(
  saved: PersistedManifestSnapshot,
  from: string,
  to: string,
  now: number,
): Manifest | null {
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const closedCutoffMs = Math.floor(now / HOUR_MS) * HOUR_MS;
  let best: ManifestSnapshot | null = null;
  let bestSpan = Infinity;
  let bestIsExact = false;
  for (const entry of [saved.snapshot, ...(saved.windows ?? [])]) {
    const isExact = entry.from === from && entry.to === to;
    const entryFromMs = Date.parse(entry.from);
    const entryToMs = Date.parse(entry.to);
    if (
      !entry.manifest.complete ||
      !Number.isFinite(entryFromMs) ||
      !Number.isFinite(entryToMs) ||
      entryToMs > closedCutoffMs ||
      (!isExact &&
        (entryFromMs > fromMs ||
          toMs > entryToMs ||
          !canSliceSummaryFiles(entry.manifest.files, fromMs, toMs)))
    ) {
      continue;
    }
    const span = entryToMs - entryFromMs;
    if (
      !best ||
      entry.generation > best.generation ||
      (entry.generation === best.generation &&
        (span < bestSpan || (span === bestSpan && isExact && !bestIsExact)))
    ) {
      best = entry;
      bestSpan = span;
      bestIsExact = isExact;
    }
  }
  if (!best) return null;
  return bestIsExact
    ? best.manifest
    : {
        files: filesOverlapping(best.manifest.files, fromMs, toMs),
        complete: best.manifest.complete,
        ...(best.manifest.catalogGeneration !== undefined
          ? { catalogGeneration: best.manifest.catalogGeneration }
          : {}),
      };
}

async function readSummarySnapshotRecord(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  fresh = false,
): Promise<{
  saved: PersistedManifestSnapshot | null;
  scopeKey: string;
  identity: string;
  callSummaryEpoch: number;
  callRefreshGen: number;
  callReset: number;
  skipForRefresh: boolean;
  skipForResync: boolean;
}> {
  const callSummaryEpoch = summaryEpoch;
  const callRefreshGen = summaryRefreshGeneration;
  const scopeKey = manifestCacheKey(fetchJson, dataset, "summary", false);
  const identity = scopeIdOfKey(scopeKey);
  const callReset = summaryResetScopes.get(identity) ?? 0;
  const toMs = Date.parse(to);
  while (pendingSummaryInvalidation) {
    signal?.throwIfAborted();
    await pendingSummaryInvalidation;
  }
  signal?.throwIfAborted();
  if (
    callSummaryEpoch !== summaryEpoch ||
    callReset !== (summaryResetScopes.get(identity) ?? 0)
  ) {
    throw new Error("File manifest cache identity changed during discovery");
  }
  const now = Date.now();
  const isClosedRange =
    Number.isFinite(toMs) && toMs <= Math.floor(now / HOUR_MS) * HOUR_MS;
  const skipForRefresh =
    (summaryLoadedAtRefresh.get(scopeKey) ?? 0) < callRefreshGen;
  const skipForResync =
    (summaryLoadedAtReset.get(scopeKey) ?? 0) < callReset;
  const saved =
    !fresh &&
    !skipForRefresh &&
    !skipForResync &&
    isClosedRange &&
    typeof caches !== "undefined" &&
    !blockedSummaryScopes.has(scopeKey)
      ? await readManifestSnapshotWithAge(scopeKey, now)
      : null;
  signal?.throwIfAborted();
  if (
    callSummaryEpoch !== summaryEpoch ||
    callReset !== (summaryResetScopes.get(identity) ?? 0)
  ) {
    throw new Error("File manifest cache identity changed during discovery");
  }
  return {
    saved,
    scopeKey,
    identity,
    callSummaryEpoch,
    callRefreshGen,
    callReset,
    skipForRefresh,
    skipForResync,
  };
}

/** Reads a persisted closed-hour `view=summary` snapshot covering `[from, to)` without issuing a request. */
export async function readPersistedSummarySnapshot(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal?: AbortSignal,
): Promise<Manifest | null> {
  const { saved, scopeKey } = await readSummarySnapshotRecord(
    fetchJson,
    from,
    to,
    signal,
    undefined,
  );
  if (!saved) return null;
  const hit = selectPersistedSummarySnapshot(saved, from, to, Date.now());
  if (hit) summaryLoadedScopes.add(scopeKey);
  return hit;
}

/**
 * Lists `/api/files` for `[from, to)`. A raw request listing keeps the closed
 * hours the server marks immutable; a later listing that starts inside them
 * re-lists only from their end and reuses them while the generation holds.
 */
async function fetchSnapshot(
  fetchJson: FetchJson,
  readIdentity: string,
  from: string,
  to: string,
  signal?: AbortSignal,
  dataset?: string,
  view?: ListView,
  includeSummaries?: boolean,
  budget?: ManifestBudget,
  fresh = false,
  maxFiles?: number,
): Promise<Manifest> {
  const cacheable =
    (!dataset || dataset === "request") && (!view || view === "raw");
  const persistableSummary =
    (!dataset || dataset === "request") && view === "summary" && !includeSummaries;
  if (!cacheable) {
    if (!persistableSummary) {
      const listing = await listPages(
        fetchJson,
        from,
        to,
        signal,
        dataset,
        view,
        includeSummaries,
        budget,
        fresh,
      );
      return {
        files: listing.files,
        complete: listing.complete,
        ...(listing.catalogGeneration !== undefined
          ? { catalogGeneration: listing.catalogGeneration }
          : {}),
        ...(listing.summaryFiles
          ? {
              summaryFiles: listing.summaryFiles,
              summaryRange: listing.summaryRange,
            }
          : {}),
      };
    }
    const baseIdentity = catalogBaseIdentity(fetchJson);
    const {
      saved,
      scopeKey,
      identity,
      callSummaryEpoch,
      callRefreshGen,
      callReset,
      skipForRefresh,
      skipForResync,
    } = await readSummarySnapshotRecord(fetchJson, from, to, signal, dataset, fresh);
    const fromMs = Date.parse(from);
    const toMs = Date.parse(to);
    if (saved) {
      const hit = selectPersistedSummarySnapshot(saved, from, to, Date.now());
      if (hit) {
        summaryLoadedScopes.add(scopeKey);
        return hit;
      }
    }
    const listing = await listPages(
      fetchJson,
      from,
      to,
      signal,
      dataset,
      view,
      includeSummaries,
      budget,
      fresh,
    );
    const manifest: Manifest = {
      files: listing.files,
      complete: listing.complete,
      ...(listing.catalogGeneration !== undefined
        ? { catalogGeneration: listing.catalogGeneration }
        : {}),
    };
    const persistNow = Date.now();
    const closedCutoffMs = Math.floor(persistNow / HOUR_MS) * HOUR_MS;
    const closedRange = Number.isFinite(toMs) && toMs <= closedCutoffMs;
    const persistPrefix =
      !closedRange &&
      Number.isFinite(fromMs) &&
      Number.isFinite(toMs) &&
      fromMs < closedCutoffMs &&
      toMs > closedCutoffMs &&
      canSliceSummaryFiles(listing.files, fromMs, closedCutoffMs);
    if (
      listing.complete &&
      listing.catalogGeneration !== undefined &&
      (closedRange || persistPrefix) &&
      baseIdentity === catalogBaseIdentity(fetchJson) &&
      callSummaryEpoch === summaryEpoch &&
      callReset === (summaryResetScopes.get(identity) ?? 0)
    ) {
      const persistTo = closedRange ? to : new Date(closedCutoffMs).toISOString();
      const persistManifest = closedRange
        ? manifest
        : {
            files: filesOverlapping(listing.files, fromMs, closedCutoffMs),
            complete: true,
            catalogGeneration: listing.catalogGeneration,
          };
      // Open-hour listings skip reading CacheStorage up front; hydrate before writing so closed windows aren't clobbered.
      const baseSaved =
        saved ??
        (!fresh &&
        !skipForRefresh &&
        !skipForResync &&
        typeof caches !== "undefined" &&
        !blockedSummaryScopes.has(scopeKey)
          ? await readManifestSnapshotWithAge(scopeKey, persistNow)
          : null);
      if (
        baseIdentity === catalogBaseIdentity(fetchJson) &&
        callSummaryEpoch === summaryEpoch &&
        callReset === (summaryResetScopes.get(identity) ?? 0)
      ) {
        const snapshot: ManifestSnapshot = {
          from,
          to: persistTo,
          generation: listing.catalogGeneration,
          manifest: persistManifest,
        };
        const priorWindows = baseSaved
          ? [baseSaved.snapshot, ...(baseSaved.windows ?? [])].filter(
              (w) =>
                !(w.from === from && w.to === persistTo) &&
                Date.parse(w.to) <= closedCutoffMs,
            )
          : [];
        const windows = priorWindows.slice(-(MAX_SUMMARY_WINDOWS - 1));
        let persistedSummary = false;
        const persistMetaEpoch = currentStoreMetaEpoch();
        await queueSummaryStoreWork(() => {
          if (
            callSummaryEpoch !== summaryEpoch ||
            callReset !== (summaryResetScopes.get(identity) ?? 0) ||
            persistMetaEpoch !== currentStoreMetaEpoch()
          ) {
            return Promise.resolve();
          }
          persistedSummary = true;
          return persistManifestSnapshot(scopeKey, snapshot, windows);
        });
        if (
          persistedSummary &&
          callSummaryEpoch === summaryEpoch &&
          persistMetaEpoch === currentStoreMetaEpoch()
        ) {
          summaryLoadedScopes.add(scopeKey);
          summaryLoadedAtRefresh.set(scopeKey, callRefreshGen);
          summaryLoadedAtReset.set(scopeKey, callReset);
        }
      }
    }
    return manifest;
  }
  const baseIdentity = catalogBaseIdentity(fetchJson);
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const scopeKey = manifestCacheKey(fetchJson, dataset, view, includeSummaries);
  const kept = segment;
  if (
    !includeSummaries &&
    !fresh &&
    kept &&
    kept.scopeKey === scopeKey &&
    Date.now() - kept.savedAt < SEGMENT_MAX_AGE_MS &&
    kept.from <= fromMs &&
    fromMs < kept.to &&
    kept.to < toMs
  ) {
    const tail = await listPages(
      fetchJson,
      new Date(kept.to).toISOString(),
      to,
      signal,
      dataset,
      view,
      undefined,
      budget,
      false,
      maxFiles,
    );
    if (tail.overLimit) return tail;
    if (
      tail.hint &&
      tail.hint.gen === kept.gen &&
      kept.from >= Date.parse(tail.hint.from)
    ) {
      const files = new Map<string, ManifestFile>();
      for (const file of filesOverlapping(kept.files, fromMs, kept.to)) {
        files.set(file.key, file);
      }
      for (const file of tail.files) files.set(file.key, file);
      const merged = [...files.values()];
      if (tail.complete && baseIdentity === catalogBaseIdentity(fetchJson)) {
        remember({ ...tail.hint }, merged, fromMs, toMs, scopeKey);
      }
      return { files: merged, complete: tail.complete };
    }
  }
  const listing = await listPages(
    fetchJson,
    from,
    to,
    signal,
    dataset,
    view,
    includeSummaries,
    budget,
    fresh,
    maxFiles,
  );
  if (listing.complete && baseIdentity === catalogBaseIdentity(fetchJson))
    remember(listing.hint, listing.files, fromMs, toMs, scopeKey);
  return {
    files: listing.files,
    complete: listing.complete,
    ...(listing.overLimit ? { overLimit: true } : {}),
    ...(listing.catalogGeneration !== undefined
      ? { catalogGeneration: listing.catalogGeneration }
      : {}),
    ...(listing.summaryFiles
      ? {
          summaryFiles: listing.summaryFiles,
          summaryRange: listing.summaryRange,
        }
      : {}),
  };
}

/**
 * With `maxFiles`, a raw listing that turns out to hold more files than that
 * stops there and comes back incomplete with `overLimit` set.
 */
export async function fetchManifest(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal?: AbortSignal,
  dataset?: string,
  view?: ListView,
  includeSummaries?: boolean,
  maxFiles?: number,
): Promise<Manifest> {
  const readIdentity = catalogReadIdentity(fetchJson);
  return fetchCatalogManifest(
    fetchJson,
    from,
    to,
    signal,
    dataset,
    view,
    includeSummaries,
    (budget, fresh, shared) =>
      fetchSnapshot(
        fetchJson,
        readIdentity,
        from,
        to,
        shared,
        dataset,
        view,
        includeSummaries,
        budget,
        fresh,
        maxFiles,
      ),
    maxFiles,
  );
}

export function filesOverlapping(
  files: ManifestFile[],
  fromMs: number,
  toMs: number,
): ManifestFile[] {
  return files.filter((file) => {
    if (!(Date.parse(file.end) > fromMs && Date.parse(file.start) < toMs)) return false;
    if (Array.isArray(file.row_group_spans) && file.row_group_spans.length > 0) {
      return file.row_group_spans.some(([lo, hi]) => hi >= fromMs && lo < toMs);
    }
    return true;
  });
}
import { currentStoreMetaEpoch } from "./file-store";
import {
  deleteManifestSnapshot,
  persistManifestSnapshot,
  readManifestSnapshotWithAge,
  type ManifestSnapshot,
  type PersistedManifestSnapshot,
} from "./manifest-store";
import { sleepWithAbort } from "../fetch-retry";
import {
  accountManifestPage,
  canSliceSummaryFiles,
  catalogBaseIdentity,
  catalogReadIdentity,
  clearCatalogManifests,
  fetchCatalogManifest,
  IncompleteManifestError,
  invalidateCatalogRecent,
  manifestCacheKey,
  manifestGeneration,
  observeCatalogCommit,
  type ManifestBudget,
} from "./catalog-manifest";

export { IncompleteManifestError } from "./catalog-manifest";

/**
 * The raw request listing and its summary listing from one chain of requests:
 * `summaries=1` carries summaries inline, and on later calls as a delta. Falls
 * back to the `view=summary` listing only when the server omits them.
 */
export async function fetchManifestWithSummaries(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal?: AbortSignal,
): Promise<{ raw: Manifest; summaries: Manifest }> {
  const raw = await fetchManifest(
    fetchJson,
    from,
    to,
    signal,
    undefined,
    undefined,
    true,
  );
  if (raw.summaryFiles)
    return { raw, summaries: { files: raw.summaryFiles, complete: true } };
  const summaries = await fetchManifest(
    fetchJson,
    from,
    to,
    signal,
    undefined,
    "summary",
  );
  return { raw, summaries };
}
