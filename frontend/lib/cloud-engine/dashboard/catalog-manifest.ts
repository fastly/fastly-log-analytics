import type { FetchJson, Manifest, ManifestFile, ListView } from "./manifest";
import { abortError } from "../abort";
import {
  deleteManifestSnapshot,
  deleteManifestSnapshots,
  persistManifestSnapshot,
  readManifestSnapshotWithAge,
} from "./manifest-store";
import { CARD_FIELDS } from "./summaries";
import { isCatalogHeadBehindError, ManifestRequestError } from "../manifest-error";
import { CloudBudgetError } from "./budget";
import { FETCH_RETRY_DELAYS_MS, sleepWithAbort } from "../fetch-retry";

export { ManifestRequestError } from "../manifest-error";

export const FIELD_GROUP_BY_COLUMN: Readonly<Record<string, string>> =
  Object.fromEntries(CARD_FIELDS.map((field) => [field, field]));

export const ALWAYS_AVAILABLE_FILTER_FIELDS: ReadonlySet<string> = new Set([
  ...CARD_FIELDS,
  "query",
  "service_id",
  "timestamp",
  "ts_ms",
  "time",
  "bytes",
]);

const CATALOG_KEY_RE = /(?:^|\/)catalog(\d+)\/([0-9a-f]{64})\//;

export function hasLegacyUncatalogedFiles(files: ManifestFile[]): boolean {
  return files.some((f) => !CATALOG_KEY_RE.test(f.key));
}

export const MAX_MANIFEST_BYTES = 16 * 1024 * 1024;
export const MAX_IDENTITIES = 16_384;
const MAX_REPLAY = 32;
const MAX_SNAPSHOTS = 16;
const MAX_WINDOWS_PER_KEY = 24;
const MAX_DELTA_PAGES = 64;
const DAY_MS = 86_400_000;
const HOUR_MS = 3_600_000;
// Delta pagination is single-chain, so uncovered strips wider than 6h fall back to a
// snapshot listing (inline up to discovery::MIN_HOURS_PER_FORK = 26, forked beyond).
export const MAX_DELTA_STRIP_MS = 6 * HOUR_MS;

function uncoveredStripMs(
  baseFrom: number,
  baseTo: number,
  fromMs: number,
  toMs: number,
): number {
  return Math.max(0, baseFrom - fromMs) + Math.max(0, toMs - baseTo);
}
/**
 * A page's scans run one after another on the analytical queue, and each asks
 * for the same range (or a narrowed sub-range) across several seconds. A
 * listing this young is served again without a round trip unless a commit
 * notification or a cache reset arrived since.
 */
export const SNAPSHOT_REUSE_MS = 120_000;
type Recent = {
  key: string;
  fromMs: number;
  toMs: number;
  manifest: Manifest;
  at: number;
  epoch: number;
  reset: number;
  commits: number;
  required: number | undefined;
};
const recent = new Map<string, Recent>();

export class IncompleteManifestError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "IncompleteManifestError";
  }
}

export type ManifestBudget = { bytes: number; identities: Set<string> };
type Snapshot = {
  from: string;
  to: string;
  generation: number;
  manifest: Manifest;
};
type Commit = { generation: number; files: ManifestFile[]; replaces: string[] };
type Partition = { from: string; to: string };
type DeltaPage = {
  files: ManifestFile[];
  summary_files?: ManifestFile[];
  changes: Commit[];
  summary_partitions: Partition[];
  base_generation: number;
  catalog_generation: number;
  next_cursor: string | null;
  complete: boolean;
};
type Requirement = {
  generation: number;
  reset: number;
  commits: number;
  manifest?: string | null;
};
const snapshots = new Map<string, Snapshot[]>();
const persistedMeta = new Map<string, { generation: number; toMs: number }>();
const requirements = new Map<string, Requirement>();

function selectBestFromList(
  list: readonly Snapshot[],
  fromMs: number,
  toMs: number,
  summaries: boolean | undefined,
): Snapshot | undefined {
  let best: Snapshot | undefined;
  let bestHasOverlap = false;
  let bestGen = -1;
  let bestOverlap = -1;
  let bestToMs = -Infinity;
  for (const s of list) {
    if (summaries && !s.manifest.summaryFiles) continue;
    const sFrom = Date.parse(s.from);
    const sTo = Date.parse(s.to);
    const overlap =
      Number.isFinite(fromMs) &&
      Number.isFinite(toMs) &&
      Number.isFinite(sFrom) &&
      Number.isFinite(sTo)
        ? Math.max(0, Math.min(toMs, sTo) - Math.max(fromMs, sFrom))
        : 0;
    const hasOverlap = overlap > 0;
    if (
      hasOverlap &&
      uncoveredStripMs(sFrom, sTo, fromMs, toMs) > MAX_DELTA_STRIP_MS
    ) {
      continue;
    }
    if (
      !best ||
      hasOverlap !== bestHasOverlap && hasOverlap ||
      hasOverlap === bestHasOverlap && (
        s.generation > bestGen ||
        (s.generation === bestGen &&
          (overlap > bestOverlap ||
            (overlap === bestOverlap && sTo > bestToMs)))
      )
    ) {
      best = s;
      bestHasOverlap = hasOverlap;
      bestGen = s.generation;
      bestOverlap = overlap;
      bestToMs = sTo;
    }
  }
  return best;
}

function selectBaseSnapshot(
  key: string,
  fromMs: number,
  toMs: number,
  summaries: boolean | undefined,
): Snapshot | undefined {
  const list = snapshots.get(key);
  if (!list?.length) return undefined;
  return selectBestFromList(list, fromMs, toMs, summaries);
}

function saveMemorySnapshot(key: string, snapshot: Snapshot, resynced: boolean): void {
  const existing = resynced ? [] : (snapshots.get(key) ?? []);
  const filtered = existing.filter(
    (s) => !(s.from === snapshot.from && s.to === snapshot.to),
  );
  filtered.push(snapshot);
  while (filtered.length > MAX_WINDOWS_PER_KEY) filtered.shift();
  snapshots.delete(key);
  snapshots.set(key, filtered);
  while (snapshots.size > MAX_SNAPSHOTS) {
    const oldest = snapshots.keys().next().value!;
    snapshots.delete(oldest);
    persistedMeta.delete(oldest);
  }
}
let fetchIds = new WeakMap<FetchJson, number>();
let nextFetchId = 0;
let epoch = 0;
let recentEpoch = 0;
let storeWork: Promise<void> = Promise.resolve();
let pendingStoreInvalidation: Promise<void> | null = null;
let globalHydrationBlocked = false;
const blockedHydrationScopes = new Set<string>();

function queueStoreWork(operation: () => Promise<void>): Promise<void> {
  const pending = storeWork.then(operation, operation);
  storeWork = pending.then(
    () => undefined,
    () => undefined,
  );
  return pending;
}

function queueStoreInvalidation(
  cacheKey: string | undefined,
  invalidate: () => Promise<boolean>,
): void {
  if (typeof caches === "undefined") return;
  const pending = queueStoreWork(async () => {
    let deleted = false;
    try {
      deleted = await invalidate();
    } catch {
      deleted = false;
    }
    if (cacheKey === undefined) {
      globalHydrationBlocked = !deleted;
      if (deleted) blockedHydrationScopes.clear();
    } else if (deleted) {
      blockedHydrationScopes.delete(cacheKey);
    } else {
      blockedHydrationScopes.add(cacheKey);
    }
  });
  pendingStoreInvalidation = pending;
  void pending.then(() => {
    if (pendingStoreInvalidation === pending) pendingStoreInvalidation = null;
  });
}

function scope(fetchJson: FetchJson): string {
  if (fetchJson.manifestCacheScope) return fetchJson.manifestCacheScope();
  let id = fetchIds.get(fetchJson);
  if (id === undefined) {
    id = ++nextFetchId;
    fetchIds.set(fetchJson, id);
  }
  return `fetch:${id}`;
}

export function manifestCacheKey(
  fetchJson: FetchJson,
  dataset?: string,
  view?: ListView,
  summaries?: boolean,
): string {
  return JSON.stringify([
    scope(fetchJson),
    dataset ?? "request",
    view ?? "raw",
    Boolean(summaries),
  ]);
}

export function catalogReadIdentity(fetchJson: FetchJson): string {
  const identity = scope(fetchJson);
  const requirement = requirements.get(identity);
  return JSON.stringify([
    identity, epoch, recentEpoch, requirement?.generation ?? null,
    requirement?.reset ?? 0, requirement?.commits ?? 0, requirement?.manifest ?? null,
  ]);
}

export function catalogBaseIdentity(fetchJson: FetchJson): string {
  const identity = scope(fetchJson);
  const requirement = requirements.get(identity);
  return JSON.stringify([identity, epoch, requirement?.reset ?? 0]);
}

export type CatalogCacheState = {
  epoch: number;
  reset: number;
  recentEpoch: number;
};

export type RawDeltaBaseRange = {
  fromMs: number;
  toMs: number;
  generation: number;
};

export function captureCatalogCacheState(fetchJson: FetchJson): CatalogCacheState {
  const identity = scope(fetchJson);
  return {
    epoch,
    reset: requirements.get(identity)?.reset ?? 0,
    recentEpoch,
  };
}

/**
 * Returns cached or persisted raw catalog snapshot bounds usable as a delta
 * base overlapping `[fromMs, toMs]` without exceeding the replay window.
 */
export async function findRawDeltaBaseRanges(
  fetchJson: FetchJson,
  fromMs: number,
  toMs: number,
): Promise<RawDeltaBaseRange[]> {
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs) return [];
  const callEpoch = epoch;
  const callIdentity = scope(fetchJson);
  const key = manifestCacheKey(fetchJson, undefined, "raw", false);
  const candidates: Snapshot[] = [...(snapshots.get(key) ?? [])];
  const hasCoveringInMemory = candidates.some((s) => {
    const sFrom = Date.parse(s.from);
    const sTo = Date.parse(s.to);
    return Number.isFinite(sFrom) && Number.isFinite(sTo) && sFrom <= fromMs && toMs <= sTo;
  });
  if (
    !hasCoveringInMemory &&
    typeof caches !== "undefined" &&
    !globalHydrationBlocked &&
    !blockedHydrationScopes.has(key)
  ) {
    const saved = await readManifestSnapshotWithAge(key);
    if (saved && callEpoch === epoch && scope(fetchJson) === callIdentity) {
      candidates.push(saved.snapshot, ...(saved.windows ?? []));
    }
  }
  const requiredGeneration = requirements.get(callIdentity)?.generation;
  const seen = new Set<string>();
  const out: RawDeltaBaseRange[] = [];
  for (const s of candidates) {
    if (requiredGeneration !== undefined && requiredGeneration - s.generation > MAX_REPLAY) continue;
    const sFrom = Date.parse(s.from);
    const sTo = Date.parse(s.to);
    if (!Number.isFinite(sFrom) || !Number.isFinite(sTo) || sTo <= sFrom) continue;
    if (Math.min(toMs, sTo) <= Math.max(fromMs, sFrom)) continue;
    const dedupKey = `${sFrom}|${sTo}|${s.generation}`;
    if (seen.has(dedupKey)) continue;
    seen.add(dedupKey);
    out.push({ fromMs: sFrom, toMs: sTo, generation: s.generation });
  }
  return out;
}

/**
 * Seeds the current thread's short-lived raw manifest cache with a complete
 * listing fetched by the dashboard worker during the same page load, so a
 * subsequent follow-up scan can slice it without re-listing.
 */
export function seedRawManifestRecent(
  fetchJson: FetchJson,
  from: string,
  to: string,
  manifest: Manifest,
  expected: CatalogCacheState,
): void {
  if (!manifest.complete) return;
  const identity = scope(fetchJson);
  const reqNow = requirements.get(identity);
  if (
    expected.epoch !== epoch ||
    expected.recentEpoch !== recentEpoch ||
    expected.reset !== (reqNow?.reset ?? 0)
  ) {
    return;
  }
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs) return;
  if (
    reqNow?.generation !== undefined &&
    (manifest.catalogGeneration === undefined || manifest.catalogGeneration < reqNow.generation)
  ) {
    return;
  }
  const key = manifestCacheKey(fetchJson, undefined, "raw", false);
  const shareKey = `${key}|${from}|${to}`;
  const prev = recent.get(shareKey);
  if (
    prev &&
    prev.epoch === epoch &&
    prev.reset === expected.reset &&
    prev.manifest.catalogGeneration !== undefined &&
    (manifest.catalogGeneration === undefined ||
      prev.manifest.catalogGeneration > manifest.catalogGeneration)
  ) {
    return;
  }
  recent.set(shareKey, {
    key,
    fromMs,
    toMs,
    manifest,
    at: Date.now(),
    epoch,
    reset: expected.reset,
    commits: reqNow?.commits ?? 0,
    required: reqNow?.generation,
  });
  while (recent.size > MAX_SNAPSHOTS) {
    recent.delete(recent.keys().next().value!);
  }
  if (manifest.catalogGeneration !== undefined) {
    const existing = (snapshots.get(key) ?? []).find((s) => s.from === from && s.to === to);
    if (!existing || manifest.catalogGeneration > existing.generation) {
      saveMemorySnapshot(key, { from, to, generation: manifest.catalogGeneration, manifest }, false);
    }
  }
}

export function invalidateCatalogRecent(): void {
  recentEpoch++;
  recent.clear();
}

export function clearCatalogManifests(): void {
  for (const s of inFlight.values()) {
    s.controller.abort();
  }
  inFlight.clear();
  recent.clear();
  snapshots.clear();
  persistedMeta.clear();
  requirements.clear();
  fetchIds = new WeakMap();
  epoch++;
  queueStoreInvalidation(undefined, deleteManifestSnapshots);
}

export function drainCatalogManifestStore(): Promise<void> {
  return storeWork.then(
    () => undefined,
    () => undefined,
  );
}

export function observeCatalogCommit(
  fetchJson: FetchJson,
  event: {
    type: "ready" | "commit" | "resync";
    generation: number;
    manifest?: string | null;
  },
): void {
  const identity = scope(fetchJson);
  const previous = requirements.get(identity);
  if (event.type === "resync") {
    for (const key of snapshots.keys())
      if (JSON.parse(key)[0] === identity) {
        snapshots.delete(key);
        persistedMeta.delete(key);
      }
    for (const summaries of [false, true]) {
      const key = manifestCacheKey(fetchJson, undefined, undefined, summaries);
      queueStoreInvalidation(key, () => deleteManifestSnapshot(key));
    }
  }
  requirements.set(identity, {
    generation:
      event.type === "resync"
        ? event.generation
        : Math.max(previous?.generation ?? 0, event.generation),
    reset: (previous?.reset ?? 0) + (event.type === "resync" ? 1 : 0),
    commits:
      event.type === "resync"
        ? 0
        : (previous?.commits ?? 0) + (event.type === "commit" ? 1 : 0),
    manifest: event.manifest,
  });
}

export function manifestGeneration(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  const number =
    typeof value === "string" && /^\d+$/.test(value) ? Number(value) : value;
  if (typeof number !== "number" || !Number.isSafeInteger(number) || number < 0)
    throw new Error("Invalid file manifest catalog generation");
  return number;
}

export function accountManifestPage(
  body: unknown,
  budget: ManifestBudget,
): void {
  budget.bytes += new TextEncoder().encode(JSON.stringify(body)).byteLength;
  if (budget.bytes > MAX_MANIFEST_BYTES)
    throw new Error("File manifest exceeded the metadata byte limit");
  const page = body as Partial<DeltaPage>;
  const add = (file: ManifestFile) => {
    if (!file || typeof file.key !== "string" || !file.key)
      throw new Error("Invalid file manifest identity");
    budget.identities.add(file.key);
  };
  for (const file of page.files ?? []) add(file);
  for (const file of page.summary_files ?? []) add(file);
  for (const change of page.changes ?? []) {
    for (const file of change.files ?? []) add(file);
    for (const key of change.replaces ?? []) {
      if (typeof key !== "string" || !key)
        throw new Error("Invalid file manifest replacement identity");
      budget.identities.add(key);
    }
  }
  if (budget.identities.size > MAX_IDENTITIES)
    throw new Error("File manifest exceeded the identity limit");
}

function overlaps(file: ManifestFile, from: string, to: string): boolean {
  const start = Date.parse(file.start);
  const end = Date.parse(file.end);
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  if (!Number.isFinite(start) || !Number.isFinite(end)) return true;
  if (!(end > fromMs && start < toMs)) return false;
  if (
    Number.isFinite(fromMs) &&
    Number.isFinite(toMs) &&
    Array.isArray(file.row_group_spans) &&
    file.row_group_spans.length > 0
  ) {
    return file.row_group_spans.some(([lo, hi]) => hi >= fromMs && lo < toMs);
  }
  return true;
}

async function delta(
  fetchJson: FetchJson,
  base: Snapshot,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  view: ListView | undefined,
  summaries: boolean | undefined,
  budget: ManifestBudget,
): Promise<Manifest> {
  const entered = new Map<string, ManifestFile>();
  const summariesAtTarget = new Map<string, ManifestFile>();
  const commits = new Map<
    number,
    { files: Map<string, ManifestFile>; replaces: Set<string> }
  >();
  const resetPartitions = new Map<string, Partition>();
  const seen = new Set<string>();
  let target: number | undefined;
  let cursor: string | null = null;
  for (let page = 0; page < MAX_DELTA_PAGES; page++) {
    signal?.throwIfAborted();
    const params = new URLSearchParams({
      from,
      to,
      since_generation: String(base.generation),
      previous_from: base.from,
      previous_to: base.to,
    });
    if (dataset) params.set("dataset", dataset);
    if (view) params.set("view", view);
    if (summaries) params.set("summaries", "1");
    if (cursor) params.set("cursor", cursor);
    const body = (await fetchJson(`/api/files?${params}`, signal)) as DeltaPage;
    signal?.throwIfAborted();
    accountManifestPage(body, budget);
    if (manifestGeneration(body.base_generation) !== base.generation)
      throw new Error("File manifest base generation changed");
    const generation = manifestGeneration(body.catalog_generation);
    if (generation === undefined)
      throw new Error("File manifest delta omitted its catalog generation");
    if (generation < base.generation)
      throw new Error("File manifest returned an older catalog generation");
    if (generation - base.generation > MAX_REPLAY)
      throw new Error("File manifest exceeded the replay limit");
    if (target !== undefined && target !== generation)
      throw new Error(
        "File manifest catalog generation changed during pagination",
      );
    target = generation;
    if (
      !Array.isArray(body.files) ||
      !Array.isArray(body.changes) ||
      !Array.isArray(body.summary_partitions)
    )
      throw new Error("Invalid incremental file manifest");
    for (const file of body.files) entered.set(file.key, file);
    for (const file of body.summary_files ?? [])
      summariesAtTarget.set(file.key, file);
    for (const partition of body.summary_partitions) {
      const start = Date.parse(partition.from);
      const end = Date.parse(partition.to);
      if (
        !Number.isFinite(start) ||
        !Number.isFinite(end) ||
        start % DAY_MS !== 0 ||
        end !== start + DAY_MS
      )
        throw new Error("Invalid summary reset partition");
      resetPartitions.set(partition.from, partition);
    }
    for (const change of body.changes) {
      const at = manifestGeneration(change.generation);
      if (
        at === undefined ||
        at <= base.generation ||
        at > target ||
        !Array.isArray(change.files) ||
        !Array.isArray(change.replaces)
      )
        throw new Error("Invalid file manifest change generation");
      let commit = commits.get(at);
      if (!commit) {
        commit = { files: new Map(), replaces: new Set() };
        commits.set(at, commit);
      }
      for (const key of change.replaces) commit.replaces.add(key);
      for (const file of change.files) commit.files.set(file.key, file);
    }
    cursor = body.next_cursor;
    if (!cursor) {
      if (body.complete !== true)
        throw new IncompleteManifestError(
          "Incremental file manifest is incomplete",
        );
      break;
    }
    if (typeof cursor !== "string" || seen.has(cursor))
      throw new Error("File manifest cursor repeated or invalid");
    seen.add(cursor);
    if (page === MAX_DELTA_PAGES - 1)
      throw new Error("File manifest exceeded the page limit");
  }
  const files = new Map(base.manifest.files.map((file) => [file.key, file]));
  for (const [, commit] of [...commits].sort(([a], [b]) => a - b)) {
    for (const key of commit.replaces) files.delete(key);
    for (const [key, file] of commit.files) files.set(key, file);
  }
  for (const [key, file] of entered) files.set(key, file);
  const summaryFiles = new Map(
    (base.manifest.summaryFiles ?? []).map((file) => [file.key, file]),
  );
  const partitions = [...resetPartitions.values()];
  for (const [key, file] of summaryFiles) {
    if (
      partitions.some((partition) =>
        overlaps(file, partition.from, partition.to),
      )
    )
      summaryFiles.delete(key);
  }
  for (const [key, file] of summariesAtTarget) {
    if (
      !partitions.some((partition) =>
        overlaps(file, partition.from, partition.to),
      )
    )
      throw new Error(
        "Summary lies outside its authoritative reset partitions",
      );
    summaryFiles.set(key, file);
  }
  const retained = [...files.values()].filter((file) =>
    overlaps(file, from, to),
  );
  const retainedSummaries = [...summaryFiles.values()].filter((file) =>
    overlaps(file, from, to),
  );
  if (retained.length + retainedSummaries.length > MAX_IDENTITIES)
    throw new Error("File manifest exceeded the identity limit");
  return {
    files: retained,
    complete: true,
    catalogGeneration: target,
    ...(summaries
      ? { summaryFiles: retainedSummaries, summaryRange: { from, to } }
      : {}),
  };
}

type SharedListing = {
  key: string;
  fromMs: number;
  toMs: number;
  summaries: boolean;
  promise: Promise<Manifest>;
  controller: AbortController;
  waiters: number;
  settled: boolean;
  reset: number;
  readIdentity: string;
  recentEpoch: number;
  /** Set when the listing stops early at this many files, which only an identical caller can use. */
  maxFiles: number | undefined;
  persisting?: Manifest;
};

const inFlight = new Map<string, SharedListing>();

function isAbort(error: unknown): boolean {
  return (
    error instanceof Error &&
    (error.name === "AbortError" || error.name === "TimeoutError")
  );
}

function abortReason(signal: AbortSignal): unknown {
  return (
    signal.reason ?? Object.assign(new Error("aborted"), { name: "AbortError" })
  );
}

async function waitForStoreInvalidation(
  signal: AbortSignal | undefined,
): Promise<void> {
  while (pendingStoreInvalidation) {
    const pending = pendingStoreInvalidation;
    signal?.throwIfAborted();
    if (!signal) {
      await pending;
      continue;
    }
    await new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        reject(abortReason(signal));
      };
      const cleanup = () => signal.removeEventListener("abort", onAbort);
      signal.addEventListener("abort", onAbort, { once: true });
      pending.then(
        () => {
          cleanup();
          resolve();
        },
        (error: unknown) => {
          cleanup();
          reject(error);
        },
      );
    });
  }
  signal?.throwIfAborted();
}

/** Whether a completed `view="summary"` listing can be sliced to `[fromMs, toMs)` without splitting a bundle across a boundary. */
export function canSliceSummaryFiles(
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): boolean {
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || fromMs >= toMs) {
    return false;
  }
  return !files.some((file) => {
    const isBundle =
      file.kind === "day" ||
      file.kind === "hour" ||
      file.key.includes("/day_bundle=") ||
      file.key.includes("/hour_bundle=") ||
      file.key.includes("/open_bundle=");
    if (!isBundle) return false;
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (!Number.isFinite(s) || !Number.isFinite(e)) return true;
    return (s < fromMs && e > fromMs) || (s < toMs && e > toMs);
  });
}

/**
 * Concurrent callers asking for the same listing share one request. A page
 * opens several panels at once; without this each one listed the range
 * itself before the first snapshot could be cached. The shared request runs
 * on its own signal and is aborted only once every caller has aborted, so a
 * panel that re-renders and cancels its query does not restart the listing
 * for the others.
 */
export async function fetchCatalogManifest(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  view: ListView | undefined,
  summaries: boolean | undefined,
  loadSnapshot: (
    budget: ManifestBudget,
    fresh: boolean,
    signal: AbortSignal,
  ) => Promise<Manifest>,
  maxFiles?: number,
): Promise<Manifest> {
  let remainingDelays: readonly number[] = FETCH_RETRY_DELAYS_MS;
  for (;;) {
    try {
      return await fetchCatalogManifestAttempt(
        fetchJson,
        from,
        to,
        signal,
        dataset,
        view,
        summaries,
        loadSnapshot,
        remainingDelays,
        maxFiles,
      );
    } catch (error) {
      if (
        !(error instanceof SharedCatalogHeadBehindError) ||
        signal?.aborted ||
        remainingDelays.length === 0
      ) {
        if (error instanceof SharedCatalogHeadBehindError) {
          throw new ManifestRequestError(503, "catalog_head_behind");
        }
        throw error;
      }
      await sleepWithAbort(remainingDelays[0], signal);
      remainingDelays = remainingDelays.slice(1);
    }
  }
}

class SharedCatalogHeadBehindError extends Error {}

async function fetchCatalogManifestAttempt(
  fetchJson: FetchJson,
  from: string,
  to: string,
  signal: AbortSignal | undefined,
  dataset: string | undefined,
  view: ListView | undefined,
  summaries: boolean | undefined,
  loadSnapshot: (
    budget: ManifestBudget,
    fresh: boolean,
    signal: AbortSignal,
  ) => Promise<Manifest>,
  retryDelays: readonly number[],
  maxFiles: number | undefined,
): Promise<Manifest> {
  const callEpoch = epoch;
  const callIdentity = scope(fetchJson);
  if (pendingStoreInvalidation) {
    await waitForStoreInvalidation(signal);
    if (callEpoch !== epoch || scope(fetchJson) !== callIdentity) {
      throw new Error("File manifest cache identity changed during discovery");
    }
  } else {
    signal?.throwIfAborted();
  }
  const key = manifestCacheKey(fetchJson, dataset, view, summaries);
  const shareKey = `${key}|${from}|${to}${maxFiles === undefined ? "" : `|max=${maxFiles}`}`;
  signal?.throwIfAborted();
  const identity = callIdentity;
  const requirement = requirements.get(identity);
  const readIdentity = catalogReadIdentity(fetchJson);
  const inFlightKey = JSON.stringify([shareKey, readIdentity]);
  const required = requirement?.generation;
  const reset = requirement?.reset ?? 0;
  const commits = requirement?.commits ?? 0;
  const incremental =
    (!dataset || dataset === "request") && (!view || view === "raw");
  const closedHourSummary =
    (!dataset || dataset === "request") && view === "summary";
  const recentSatisfiesRequirement = (young: Recent): boolean => {
    if (!incremental) {
      if (
        closedHourSummary &&
        Number.isFinite(young.toMs) &&
        young.toMs <= Math.floor(Date.now() / HOUR_MS) * HOUR_MS
      ) {
        return true;
      }
      return young.commits === commits;
    }
    return (
      required === undefined ||
      young.required === required ||
      (young.manifest.catalogGeneration !== undefined &&
        young.manifest.catalogGeneration >= required)
    );
  };
  // A listing with inline summaries holds the same raw files, so a raw-only
  // caller of the same range (or a narrowed sub-range) reuses it rather than
  // listing again.
  const withSummariesKey =
    !summaries &&
    (!dataset || dataset === "request") &&
    (!view || view === "raw")
      ? manifestCacheKey(fetchJson, dataset, view, true)
      : null;
  const withSummaries = withSummariesKey
    ? `${withSummariesKey}|${from}|${to}`
    : null;
  const rawOnly = (manifest: Manifest): Manifest => ({
    files: manifest.files,
    complete: manifest.complete,
    ...(manifest.catalogGeneration !== undefined
      ? { catalogGeneration: manifest.catalogGeneration }
      : {}),
  });
  const checkSharedGeneration = (manifest: Manifest): void => {
    if (
      incremental &&
      required !== undefined &&
      manifest.catalogGeneration !== undefined &&
      manifest.catalogGeneration < required
    )
      throw new SharedCatalogHeadBehindError();
  };
  const now = Date.now();
  for (const candidate of [shareKey, withSummaries]) {
    const young = candidate ? recent.get(candidate) : undefined;
    if (
      young &&
      young.epoch === epoch &&
      young.reset === reset &&
      recentSatisfiesRequirement(young) &&
      now - young.at < SNAPSHOT_REUSE_MS
    )
      return candidate === shareKey ? young.manifest : rawOnly(young.manifest);
  }
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  // Slicing view="summary" across a bundle boundary drops that bundle's coverage because the
  // wider listing omits finer-grained entries; recent entries can check resolved files, while
  // in-flight entries stay UTC day-aligned so callers never block on an unusable wider listing.
  const canSlice =
    Number.isFinite(fromMs) &&
    Number.isFinite(toMs) &&
    fromMs <= toMs &&
    (view !== "summary" || (fromMs % DAY_MS === 0 && toMs % DAY_MS === 0));
  const canSliceRecent =
    Number.isFinite(fromMs) &&
    Number.isFinite(toMs) &&
    fromMs <= toMs &&
    (view !== "summary" || fromMs < toMs);
  if (canSliceRecent) {
    const candidateKeys = withSummariesKey ? [key, withSummariesKey] : [key];
    for (const candidateKey of candidateKeys) {
      for (const young of recent.values()) {
        if (
          young.key !== candidateKey ||
          young.epoch !== epoch ||
          young.reset !== reset ||
          !recentSatisfiesRequirement(young) ||
          now - young.at >= SNAPSHOT_REUSE_MS ||
          !young.manifest.complete ||
          !Number.isFinite(young.fromMs) ||
          !Number.isFinite(young.toMs) ||
          young.fromMs > fromMs ||
          toMs > young.toMs
        )
          continue;
        if (summaries && young.manifest.summaryFiles === undefined) continue;
        if (
          view === "summary" &&
          !canSliceSummaryFiles(young.manifest.files, fromMs, toMs)
        )
          continue;
        return {
          files: young.manifest.files.filter((file) => overlaps(file, from, to)),
          complete: young.manifest.complete,
          ...(young.manifest.catalogGeneration !== undefined
            ? { catalogGeneration: young.manifest.catalogGeneration }
            : {}),
          ...(summaries && young.manifest.summaryFiles !== undefined
            ? {
                summaryFiles: young.manifest.summaryFiles.filter((file) =>
                  overlaps(file, from, to),
                ),
                summaryRange: { from, to },
              }
            : {}),
        };
      }
    }
  }
  for (const candidate of [shareKey, withSummaries]) {
    const shared = candidate ? inFlight.get(JSON.stringify([candidate, readIdentity])) : undefined;
    if (shared && !shared.settled) {
      let manifest: Manifest;
      try {
        manifest = await join(shared, signal);
      } catch (error) {
        signal?.throwIfAborted();
        if (isCatalogHeadBehindError(error)) {
          if (shared.readIdentity !== readIdentity) {
            throw new SharedCatalogHeadBehindError();
          }
          throw error;
        }
        // A failed summaries listing may still leave raw listing possible.
        if (!isAbort(error) && candidate === shareKey) throw error;
        continue;
      }
      checkSharedGeneration(manifest);
      return candidate === shareKey ? manifest : rawOnly(manifest);
    }
  }
  if (canSlice) {
    const candidateKeys = withSummariesKey ? [key, withSummariesKey] : [key];
    for (const candidateKey of candidateKeys) {
      for (const shared of inFlight.values()) {
        if (
          shared.settled ||
          (shared.maxFiles !== undefined && !shared.persisting) ||
          shared.reset !== reset ||
          shared.recentEpoch !== recentEpoch ||
          (shared.readIdentity !== readIdentity && !shared.persisting) ||
          shared.key !== candidateKey ||
          !Number.isFinite(shared.fromMs) ||
          !Number.isFinite(shared.toMs) ||
          shared.fromMs > fromMs ||
          toMs > shared.toMs ||
          (summaries && !shared.summaries)
        )
          continue;
        let manifest: Manifest;
        try {
          // A completed listing awaiting disk is already usable, subject to this caller's floor.
          manifest = shared.persisting ?? await join(shared, signal);
        } catch (error) {
          signal?.throwIfAborted();
          if (isCatalogHeadBehindError(error)) {
            if (shared.readIdentity !== readIdentity) {
              throw new SharedCatalogHeadBehindError();
            }
            throw error;
          }
          if (!isAbort(error) && candidateKey === key) throw error;
          continue;
        }
        if (!manifest.complete) continue;
        if (summaries && manifest.summaryFiles === undefined) continue;
        checkSharedGeneration(manifest);
        return {
          files: manifest.files.filter((file) => overlaps(file, from, to)),
          complete: manifest.complete,
          ...(manifest.catalogGeneration !== undefined
            ? { catalogGeneration: manifest.catalogGeneration }
            : {}),
          ...(summaries && manifest.summaryFiles !== undefined
            ? {
                summaryFiles: manifest.summaryFiles.filter((file) =>
                  overlaps(file, from, to),
                ),
                summaryRange: { from, to },
              }
            : {}),
        };
      }
    }
    // Cross-thread handoff: when the worker just persisted a fresh summaries listing
    // covering [from, to], a raw-only main-thread caller can slice it without re-listing.
    if (
      typeof caches !== "undefined" &&
      withSummariesKey &&
      !globalHydrationBlocked &&
      !blockedHydrationScopes.has(withSummariesKey)
    ) {
      const saved = await readManifestSnapshotWithAge(withSummariesKey, now);
      signal?.throwIfAborted();
      if (
        callEpoch !== epoch ||
        scope(fetchJson) !== callIdentity ||
        reset !== (requirements.get(identity)?.reset ?? 0)
      ) {
        throw new Error("File manifest cache identity changed during discovery");
      }
      const currentRequired = requirements.get(identity)?.generation;
      if (
        saved &&
        now - saved.savedAt < SNAPSHOT_REUSE_MS &&
        (currentRequired === undefined || saved.snapshot.generation >= currentRequired)
      ) {
        const sFrom = Date.parse(saved.snapshot.from);
        const sTo = Date.parse(saved.snapshot.to);
        if (Number.isFinite(sFrom) && Number.isFinite(sTo) && sFrom <= fromMs && toMs <= sTo) {
          return {
            files: saved.snapshot.manifest.files.filter((file) => overlaps(file, from, to)),
            complete: saved.snapshot.manifest.complete,
            ...(saved.snapshot.manifest.catalogGeneration !== undefined
              ? { catalogGeneration: saved.snapshot.manifest.catalogGeneration }
              : {}),
          };
        }
      }
    }
  }
  signal?.throwIfAborted();
  if (callEpoch !== epoch || scope(fetchJson) !== callIdentity) {
    throw abortError();
  }
  // Another caller can win the same slot while the cross-thread lookup is suspended.
  const concurrent = inFlight.get(inFlightKey);
  if (concurrent && !concurrent.settled && !concurrent.controller.signal.aborted) {
    const manifest = await join(concurrent, signal);
    checkSharedGeneration(manifest);
    return manifest;
  }
  const controller = new AbortController();
  const startEpoch = epoch;
  const own: SharedListing = {
    key,
    fromMs,
    toMs,
    summaries: Boolean(summaries),
    controller,
    waiters: 0,
    settled: false,
    reset,
    readIdentity,
    recentEpoch,
    maxFiles,
    promise: undefined as unknown as Promise<Manifest>,
  };
  own.promise = fetchCatalogManifestUncached(
    fetchJson,
    from,
    to,
    own,
    dataset,
    view,
    summaries,
    loadSnapshot,
    retryDelays,
  )
    .then((manifest) => {
      const reqNow = requirements.get(identity);
      const stillSameReadBase =
        startEpoch === epoch &&
        scope(fetchJson) === identity &&
        own.recentEpoch === recentEpoch &&
        reset === (reqNow?.reset ?? 0);
      const recentStillValid = incremental
        ? stillSameReadBase &&
          (reqNow?.generation === undefined ||
            (manifest.catalogGeneration !== undefined &&
              manifest.catalogGeneration >= reqNow.generation))
        : stillSameReadBase && commits === (reqNow?.commits ?? 0);
      if (recentStillValid) {
        recent.set(shareKey, {
          key,
          fromMs,
          toMs,
          manifest,
          at: Date.now(),
          epoch,
          reset,
          commits,
          required: incremental ? required : reqNow?.generation,
        });
        while (recent.size > MAX_SNAPSHOTS)
          recent.delete(recent.keys().next().value!);
      }
      return manifest;
    })
    .finally(() => {
      own.settled = true;
      if (inFlight.get(inFlightKey) === own) inFlight.delete(inFlightKey);
    });
  inFlight.set(inFlightKey, own);
  return join(own, signal);
}

/** Waits on a shared listing, leaving it when this caller's own signal aborts. */
function join(
  shared: SharedListing,
  signal: AbortSignal | undefined,
): Promise<Manifest> {
  shared.waiters++;
  let left = false;
  const leave = () => {
    if (left) return;
    left = true;
    if (--shared.waiters === 0 && !shared.settled) shared.controller.abort();
  };
  return new Promise<Manifest>((resolve, reject) => {
    const onAbort = () => {
      leave();
      reject(abortReason(signal!));
    };
    if (signal?.aborted) {
      onAbort();
      return;
    }
    signal?.addEventListener("abort", onAbort, { once: true });
    shared.promise.then(
      (value) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        resolve(value);
      },
      (error: unknown) => {
        signal?.removeEventListener("abort", onAbort);
        leave();
        reject(error);
      },
    );
  });
}

async function fetchCatalogManifestUncached(
  fetchJson: FetchJson,
  from: string,
  to: string,
  shared: SharedListing,
  dataset: string | undefined,
  view: ListView | undefined,
  summaries: boolean | undefined,
  loadSnapshot: (
    budget: ManifestBudget,
    fresh: boolean,
    signal: AbortSignal,
  ) => Promise<Manifest>,
  retryDelays: readonly number[],
): Promise<Manifest> {
  const { signal } = shared.controller;
  const isCurrent = () => shared.readIdentity === catalogReadIdentity(fetchJson);
  const key = manifestCacheKey(fetchJson, dataset, view, summaries);
  const identity = scope(fetchJson);
  const incremental =
    (!dataset || dataset === "request") && (!view || view === "raw");
  const persisted = incremental;
  const startEpoch = epoch;
  const reset = requirements.get(identity)?.reset ?? 0;
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  let base = incremental ? selectBaseSnapshot(key, fromMs, toMs, summaries) : undefined;
  let hydratedWindows: Snapshot[] = [];
  if (
    !base &&
    persisted &&
    !globalHydrationBlocked &&
    !blockedHydrationScopes.has(key)
  ) {
    const saved = await readManifestSnapshotWithAge(key);
    if (saved) {
      hydratedWindows = [saved.snapshot, ...(saved.windows ?? [])];
      const savedWithinStripLimit =
        uncoveredStripMs(
          Date.parse(saved.snapshot.from),
          Date.parse(saved.snapshot.to),
          fromMs,
          toMs,
        ) <= MAX_DELTA_STRIP_MS;
      base =
        selectBestFromList(hydratedWindows, fromMs, toMs, summaries) ??
        (savedWithinStripLimit
          ? {
              from: saved.snapshot.from,
              to: saved.snapshot.to,
              generation: saved.snapshot.generation,
              manifest: saved.snapshot.manifest,
            }
          : undefined);
      if (isCurrent()) persistedMeta.set(key, {
        generation: saved.snapshot.generation,
        toMs: Date.parse(saved.snapshot.to),
      });
    }
  }
  const requiredGeneration = requirements.get(identity)?.generation;
  if (
    base &&
    requiredGeneration !== undefined &&
    requiredGeneration - base.generation > MAX_REPLAY
  ) {
    if (isCurrent()) {
      snapshots.delete(key);
      persistedMeta.delete(key);
      if (persisted) queueStoreInvalidation(key, () => deleteManifestSnapshot(key));
    }
    base = undefined;
  }
  const deltaBase =
    base &&
    Math.min(toMs, Date.parse(base.to)) >
      Math.max(fromMs, Date.parse(base.from)) &&
    uncoveredStripMs(Date.parse(base.from), Date.parse(base.to), fromMs, toMs) <=
      MAX_DELTA_STRIP_MS
      ? base
      : undefined;
  const baseCoversRange = (candidate: Snapshot): boolean => {
    const bFrom = Date.parse(candidate.from);
    const bTo = Date.parse(candidate.to);
    return (
      !summaries &&
      incremental &&
      Number.isFinite(bFrom) &&
      Number.isFinite(bTo) &&
      bFrom <= fromMs &&
      toMs <= bTo &&
      (candidate.from !== from || candidate.to !== to)
    );
  };
  const loadCoveringDelta = async (coveringBase: Snapshot): Promise<Manifest> => {
    const coveringShareKey = `${key}|${coveringBase.from}|${coveringBase.to}`;
    const coveringInFlightKey = JSON.stringify([coveringShareKey, shared.readIdentity]);
    let covering = inFlight.get(coveringInFlightKey);
    if (
      !covering ||
      covering.settled ||
      covering.controller.signal.aborted ||
      covering.maxFiles !== undefined ||
      covering.reset !== reset ||
      covering.recentEpoch !== shared.recentEpoch
    ) {
      const controller = new AbortController();
      const baseFromMs = Date.parse(coveringBase.from);
      const baseToMs = Date.parse(coveringBase.to);
      const ownCovering: SharedListing = {
        key,
        fromMs: baseFromMs,
        toMs: baseToMs,
        summaries: false,
        controller,
        waiters: 0,
        settled: false,
        reset,
        readIdentity: shared.readIdentity,
        recentEpoch: shared.recentEpoch,
        maxFiles: undefined,
        promise: undefined as unknown as Promise<Manifest>,
      };
      ownCovering.promise = (async () => {
        const coveringBudget: ManifestBudget = { bytes: 0, identities: new Set() };
        const full = await delta(
          fetchJson,
          coveringBase,
          coveringBase.from,
          coveringBase.to,
          controller.signal,
          dataset,
          view,
          false,
          coveringBudget,
        );
        controller.signal.throwIfAborted();
        const coveringGen = full.catalogGeneration;
        const reqNow = requirements.get(identity);
        const minimum = reqNow?.generation;
        const sameIdentity =
          startEpoch === epoch &&
          scope(fetchJson) === identity &&
          reset === (reqNow?.reset ?? 0);
        if (
          sameIdentity &&
          ownCovering.recentEpoch === recentEpoch &&
          full.complete &&
          coveringGen !== undefined &&
          (minimum === undefined || coveringGen >= minimum)
        ) {
          recent.set(coveringShareKey, {
            key,
            fromMs: baseFromMs,
            toMs: baseToMs,
            manifest: full,
            at: Date.now(),
            epoch,
            reset,
            commits: reqNow?.commits ?? 0,
            required: minimum,
          });
          while (recent.size > MAX_SNAPSHOTS) {
            recent.delete(recent.keys().next().value!);
          }
          const current = selectBaseSnapshot(key, baseFromMs, baseToMs, false);
          if (!current || coveringGen >= current.generation) {
            for (const candidate of hydratedWindows) {
              saveMemorySnapshot(key, candidate, false);
            }
            const snapshot = {
              from: coveringBase.from,
              to: coveringBase.to,
              generation: coveringGen,
              manifest: full,
            };
            saveMemorySnapshot(key, snapshot, false);
            const prevPersisted = persistedMeta.get(key);
            const shouldPersist =
              persisted &&
              (!prevPersisted ||
                coveringGen > prevPersisted.generation ||
                (coveringGen === prevPersisted.generation && baseToMs >= prevPersisted.toMs));
            if (shouldPersist) {
              ownCovering.persisting = full;
              persistedMeta.set(key, { generation: coveringGen, toMs: baseToMs });
              await queueStoreWork(() =>
                persistManifestSnapshot(key, snapshot, snapshots.get(key)),
              );
            }
          }
        }
        return full;
      })().finally(() => {
        ownCovering.settled = true;
        if (inFlight.get(coveringInFlightKey) === ownCovering) {
          inFlight.delete(coveringInFlightKey);
        }
      });
      inFlight.set(coveringInFlightKey, ownCovering);
      covering = ownCovering;
    }
    const full = await join(covering, signal);
    if (!full.complete) {
      throw new IncompleteManifestError("Covering file manifest delta is incomplete");
    }
    return {
      files: full.files.filter((file) => overlaps(file, from, to)),
      complete: true,
      ...(full.catalogGeneration !== undefined
        ? { catalogGeneration: full.catalogGeneration }
        : {}),
    };
  };
  let activeDeltaBase = deltaBase;
  let usedCoveringDelta = false;
  let resynced = false;
  let resetMemory = false;
  let result!: Manifest;
  let generation: number | undefined;
  for (let attempt = 0; ; attempt += 1) {
    usedCoveringDelta = false;
    const budget: ManifestBudget = { bytes: 0, identities: new Set() };
    try {
      if (activeDeltaBase && baseCoversRange(activeDeltaBase)) {
        usedCoveringDelta = true;
        result = await loadCoveringDelta(activeDeltaBase);
      } else {
        result = activeDeltaBase
          ? await delta(
              fetchJson,
              activeDeltaBase,
              from,
              to,
              signal,
              dataset,
              view,
              summaries,
              budget,
            )
          : await loadSnapshot(budget, resynced, signal);
      }
    } catch (error) {
      const isAbort =
        signal?.aborted ||
        (error instanceof DOMException && error.name === "AbortError") ||
        (error instanceof Error && error.name === "AbortError");
      if (
        !activeDeltaBase ||
        isAbort ||
        isCatalogHeadBehindError(error) ||
        error instanceof CloudBudgetError
      ) {
        throw error;
      }
      if (isCurrent()) {
        snapshots.delete(key);
        persistedMeta.delete(key);
        if (persisted) queueStoreInvalidation(key, () => deleteManifestSnapshot(key));
      }
      signal?.throwIfAborted();
      activeDeltaBase = undefined;
      usedCoveringDelta = false;
      resynced = true;
      resetMemory = true;
      result = await loadSnapshot(budget, true, signal);
      if (!(result.complete || result.overLimit) || result.catalogGeneration === undefined)
        throw new Error("Catalog resync snapshot is incomplete or unversioned");
    }
    signal?.throwIfAborted();
    if (
      startEpoch !== epoch ||
      scope(fetchJson) !== identity ||
      (incremental && reset !== (requirements.get(identity)?.reset ?? 0))
    )
      throw new Error("File manifest cache identity changed during discovery");
    generation = result.catalogGeneration;
    if (incremental && generation !== undefined && (result.complete || result.overLimit)) {
      const minimum = requirements.get(identity)?.generation;
      if (minimum !== undefined && generation < minimum) {
        if (attempt < retryDelays.length && !signal.aborted) {
          await sleepWithAbort(retryDelays[attempt], signal);
          signal.throwIfAborted();
          if (
            startEpoch !== epoch ||
            scope(fetchJson) !== identity ||
            reset !== (requirements.get(identity)?.reset ?? 0)
          )
            throw new Error("File manifest cache identity changed during discovery");
          resynced = true;
          activeDeltaBase = undefined;
          usedCoveringDelta = false;
          continue;
        }
        throw new ManifestRequestError(503, "catalog_head_behind");
      }
    }
    break;
  }
  if (!usedCoveringDelta && incremental && generation !== undefined && result.complete) {
    if (
      startEpoch !== epoch ||
      scope(fetchJson) !== identity ||
      shared.recentEpoch !== recentEpoch ||
      reset !== (requirements.get(identity)?.reset ?? 0)
    )
      return result;
    const current = selectBaseSnapshot(key, fromMs, toMs, summaries);
    if (!current || generation >= current.generation || resetMemory) {
      for (const candidate of hydratedWindows) {
        if (!resynced) saveMemorySnapshot(key, candidate, false);
      }
      if (resynced && !resetMemory) {
        const existing = snapshots.get(key);
        if (existing) {
          const kept = existing.filter((s) => s.generation >= generation);
          if (kept.length !== existing.length) {
            if (kept.length) snapshots.set(key, kept);
            else snapshots.delete(key);
          }
        }
      }
      const snapshot = { from, to, generation, manifest: result };
      saveMemorySnapshot(key, snapshot, resetMemory);
      const prevPersisted = persistedMeta.get(key);
      const shouldPersist =
        persisted &&
        (resetMemory ||
          !prevPersisted ||
          generation > prevPersisted.generation ||
          (generation === prevPersisted.generation &&
            (toMs >= prevPersisted.toMs || resynced)));
      if (shouldPersist) {
        const allWindows = snapshots.get(key) ?? [snapshot];
        const primary = allWindows.reduce((best, s) =>
          s.generation > best.generation ||
          (s.generation === best.generation && Date.parse(s.to) >= Date.parse(best.to))
            ? s
            : best,
        );
        shared.persisting = result;
        persistedMeta.set(key, { generation: primary.generation, toMs: Date.parse(primary.to) });
        await queueStoreWork(() => persistManifestSnapshot(key, primary, allWindows));
        if (
          startEpoch !== epoch ||
          scope(fetchJson) !== identity ||
          reset !== (requirements.get(identity)?.reset ?? 0)
        )
          throw new Error(
            "File manifest cache identity changed during persist",
          );
      }
    }
  }
  return result;
}
