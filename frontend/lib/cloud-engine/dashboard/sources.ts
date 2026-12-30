import { abortError } from "../abort";
import { fnv1a32, keyWindowMs } from "../parquet-key";
import { fetchHttpRetrying, fetchRetrying, sleepWithAbort } from "../fetch-retry";
import { assertStrongFileRevision, MissingCloudFileError } from "./file-errors";
import {
  derivedWholeIdentityFromWhole,
  evictCachedFooters,
  resetSharedFooterCache,
  wholeFileIdentity,
} from "./projected-read";
import { CARD_FIELDS } from "./summaries";
import { isCdnHit } from "./cdn-cache";
import { noteDirectRead } from "../direct-reads";
import { parseServerTiming, type ServerTimingEntry } from "../../call-timeline";
import type { FileRollup, FileSource } from "./engine";
import {
  DERIVED_BYTES_HEADER,
  STORE_META_CACHE,
  StoreIndex,
  bumpStoreMetaEpoch,
  currentStoreMetaEpoch,
  describeError,
  getStoreStats,
  isQuotaExceededError,
  recordStoreError,
  resetAndDrainStoreMeta,
  storageEstimate,
} from "./file-store";
import { FILTERED_CACHE_NAME, FilteredResultCache } from "./filtered-cache";
import type { Manifest } from "./manifest";
import {
  MANIFEST_SNAPSHOT_CACHE,
  drainManifestStore,
} from "./manifest-store";
import {
  MAX_MANIFEST_BYTES,
  ManifestRequestError,
  catalogReadIdentity,
  drainCatalogManifestStore,
} from "./catalog-manifest";
import {
  decodeRollup,
  encodeRollup,
  estimateRollupBytes,
} from "./rollup-codec";
import {
  OPFS_DIRECTORY,
  OPFSParquetStore,
  bumpOpfsEpoch,
  clearOPFSParquetStore,
} from "./store-index";

export { getStoreStats, keyWindowMs };

export const SESSION_CACHE_KEY = "fla-dashboard-cache-session";
export const IDENTITY_CACHE_KEY = "fla-dashboard-cache-identity";
/** The identity whose caches a finished transition cleared; a new tab of it reuses them. */
export const READY_CACHE_KEY = "fla-dashboard-cache-ready";
let volatileCacheScope: string | undefined;
let volatileCacheIdentity: string | null = null;

// Shared by every tab of the origin so a new tab of the same signed-in identity reuses persisted
// files; an identity change or sign-out rotates the scope and clears the caches.
export function dashboardCacheScope(): string {
  try {
    let session = localStorage.getItem(SESSION_CACHE_KEY);
    if (!session) {
      session = crypto.randomUUID();
      localStorage.setItem(SESSION_CACHE_KEY, session);
    }
    return JSON.stringify([
      session,
      localStorage.getItem(IDENTITY_CACHE_KEY) ?? "",
    ]);
  } catch {
    const session = (volatileCacheScope ??= crypto.randomUUID());
    return JSON.stringify([session, volatileCacheIdentity ?? ""]);
  }
}

export function dashboardManifestCacheScope(
  baseUrl: string,
  serviceId?: string,
  cacheScope = dashboardCacheScope(),
): string {
  let normalizedBaseUrl = baseUrl.replace(/\/+$/, "");
  try {
    const url = new URL(
      baseUrl || "/",
      globalThis.location?.origin ?? "http://localhost",
    );
    normalizedBaseUrl =
      url.origin + url.pathname.replace(/\/+$/, "") + url.search;
  } catch {
    /* Preserve non-URL test adapters while still normalizing trailing slashes. */
  }
  return JSON.stringify([normalizedBaseUrl, cacheScope, serviceId ?? ""]);
}

export function dashboardCacheIdentity(): string | null {
  try {
    if (typeof localStorage === "undefined") return volatileCacheIdentity;
    const stored = localStorage.getItem(IDENTITY_CACHE_KEY);
    volatileCacheIdentity = stored;
    return stored;
  } catch {
    return volatileCacheIdentity;
  }
}

type ActiveSourceClosure = {
  clearMemoryCache: () => void;
  drainStoreQueue: () => Promise<void>;
  pinnedKeys: () => ReadonlySet<string>;
  evictFromMemory: (key: string) => void;
  makeRoom: StoreIndex["makeRoom"];
};

const activeSources = new Set<WeakRef<ActiveSourceClosure>>();
const sourceKeepAlive = new WeakMap<object, ActiveSourceClosure>();
const pendingSourceClosures = new Set<ActiveSourceClosure>();
const EXTERNAL_STORE_EVICT_MIN_BYTES = 4 * 1024 * 1024;
let externalRoomQueue: Promise<unknown> = Promise.resolve();

export function makeRoomForExternalStore(
  bytes: number,
): Promise<{
  ok: boolean;
  evicted: number;
  usage: number | null;
  quota: number | null;
}> {
  const callMetaEpoch = currentStoreMetaEpoch();
  const targetBytes = Math.max(bytes, EXTERNAL_STORE_EVICT_MIN_BYTES);
  const run = async () => {
    if (callMetaEpoch !== currentStoreMetaEpoch()) {
      return { ok: false, evicted: 0, usage: null, quota: null };
    }
    const live: ActiveSourceClosure[] = [];
    const extraPinned = new Set<string>();
    for (const ref of activeSources) {
      const instance = ref.deref();
      if (!instance) {
        activeSources.delete(ref);
        continue;
      }
      live.push(instance);
      for (const key of instance.pinnedKeys()) extraPinned.add(key);
    }
    const openFileCache = () =>
      callMetaEpoch === currentStoreMetaEpoch()
        ? openCache(CACHE_NAME)
        : Promise.resolve(null);
    const notifyEvict = (key: string) => {
      for (const instance of live) instance.evictFromMemory(key);
    };
    if (live.length > 0) {
      return live[0].makeRoom(openFileCache, targetBytes, notifyEvict, {
        force: true,
        extraPinned,
      });
    }
    const tempIndex = new StoreIndex();
    try {
      const result = await tempIndex.makeRoom(
        openFileCache,
        targetBytes,
        () => {},
        { force: true },
      );
      if (result.evicted > 0 && callMetaEpoch === currentStoreMetaEpoch()) {
        await tempIndex.flush();
      }
      return result;
    } finally {
      tempIndex.reset();
    }
  };
  const pending = externalRoomQueue.then(run, run);
  externalRoomQueue = pending;
  return pending;
}

// A listed object that answered 404 is remembered for this realm so later reads and pages
// re-plan around it without another request. Keys are content-named, so one that reappears
// is a new publish; the TTL only bounds a transient miss right after publication.
const MISSING_FILE_TTL_MS = 5 * 60_000;
const MAX_KNOWN_MISSING_FILES = 2048;
const knownMissingFiles = new Map<string, number>();
let knownMissingEpoch = 0;

function knownMissing(scopeKey: string): boolean {
  const expires = knownMissingFiles.get(scopeKey);
  if (expires === undefined) return false;
  if (Date.now() < expires) return true;
  knownMissingFiles.delete(scopeKey);
  return false;
}

function rememberMissing(scopeKey: string, epoch: number): void {
  if (epoch !== knownMissingEpoch) return;
  if (!knownMissingFiles.has(scopeKey) && knownMissingFiles.size >= MAX_KNOWN_MISSING_FILES) {
    const oldest = knownMissingFiles.keys().next().value;
    if (oldest !== undefined) knownMissingFiles.delete(oldest);
  }
  knownMissingFiles.set(scopeKey, Date.now() + MISSING_FILE_TTL_MS);
}

export function clearBrowserSourceMemoryCaches(): void {
  knownMissingFiles.clear();
  knownMissingEpoch += 1;
  bumpStoreMetaEpoch();
  bumpOpfsEpoch();
  resetSharedFooterCache();
  for (const ref of activeSources) {
    const instance = ref.deref();
    if (!instance) {
      activeSources.delete(ref);
      continue;
    }
    instance.clearMemoryCache();
  }
}

async function drainBrowserSourceStoreQueues(): Promise<void> {
  const pending: Promise<void>[] = [];
  for (const ref of activeSources) {
    const instance = ref.deref();
    if (!instance) {
      activeSources.delete(ref);
      continue;
    }
    pending.push(instance.drainStoreQueue());
  }
  if (pending.length > 0) {
    await Promise.allSettled(pending);
  }
}

export function updateDashboardCacheIdentity(
  identity: string | null,
  options: { syncStorage?: boolean } = {},
): void {
  volatileCacheIdentity = identity;
  volatileCacheScope = undefined;
  clearBrowserSourceMemoryCaches();
  if (options.syncStorage === false) return;
  try {
    if (typeof localStorage !== "undefined") {
      localStorage.removeItem(READY_CACHE_KEY);
      localStorage.removeItem(SESSION_CACHE_KEY);
      if (identity === null) localStorage.removeItem(IDENTITY_CACHE_KEY);
      else localStorage.setItem(IDENTITY_CACHE_KEY, identity);
    }
  } catch {
    volatileCacheIdentity = identity;
    /* A fresh in-memory scope still isolates this session. */
  }
}

export const setDashboardCacheIdentity = updateDashboardCacheIdentity;

export function parseVcpuMsHeader(
  input?: Pick<Headers, "get"> | string | null,
): number | null {
  const raw =
    typeof input === "string" ? input : input?.get?.("x-fla-vcpu-ms");
  if (raw == null || raw === "") return null;
  const n = Number(raw);
  return Number.isFinite(n) ? n : null;
}

export const routeVia = (
  cdn: string | null,
  vcpuMs: number | null,
): "cdn" | "compute" => (cdn !== null && vcpuMs === null ? "cdn" : "compute");

export async function mapLimit<T, R>(
  items: readonly T[],
  limit: number,
  fn: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(items.length);
  let nextIndex = 0;
  const workers = Array.from(
    { length: Math.min(Math.max(1, limit), items.length) },
    async () => {
      while (nextIndex < items.length) {
        const index = nextIndex++;
        results[index] = await fn(items[index], index);
      }
    },
  );
  await Promise.all(workers);
  return results;
}

function scopedCacheUrl(
  url: string,
  scope?: string,
  identity?: string,
): string {
  if (!scope && identity === undefined) return url;
  const params = new URLSearchParams();
  if (scope) params.set("scope", scope);
  if (identity !== undefined) params.set("identity", identity);
  return `${url}${url.includes("?") ? "&" : "?"}${params}`;
}

async function manifestJson(response: Response): Promise<unknown> {
  const rawLength =
    response.headers.get("content-length") ?? response.headers.get("x-uncompressed-length");
  if (rawLength !== null && /^\d+$/.test(rawLength.trim())) {
    const contentLength = Number(rawLength.trim());
    if (Number.isSafeInteger(contentLength)) {
      if (contentLength > MAX_MANIFEST_BYTES) {
        await response.body?.cancel();
        throw new Error("File manifest exceeded the metadata byte limit");
      }
      return response.json();
    }
  }
  const reader = response.body?.getReader();
  if (!reader) return response.json();
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > MAX_MANIFEST_BYTES) {
        await reader.cancel();
        throw new Error("File manifest exceeded the metadata byte limit");
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const body = new Uint8Array(bytes);
  let at = 0;
  for (const chunk of chunks) {
    body.set(chunk, at);
    at += chunk.byteLength;
  }
  return JSON.parse(new TextDecoder().decode(body));
}

export const CACHE_NAME = "fla-parquet-v1";
const ROLLUP_CACHE_PREFIX = "fla-parquet-rollup-";
/** Bump when per-file rollup aggregation changes without a CARD_FIELDS change. */
export const ROLLUP_SEMANTICS = "rollup-3-sampled-codec-v4";
export const BROWSER_CACHE_RETENTION_MS = 30 * 24 * 3600 * 1000;
const MAX_PRUNE_DELETES = 256;

/** FNV-1a over the field list and semantics tag, as 8 hex digits. */
export function rollupCacheVersion(
  fields: readonly string[],
  semantics: string,
): string {
  return fnv1a32(fields, semantics);
}

export const ROLLUP_CACHE_VERSION = rollupCacheVersion(
  CARD_FIELDS,
  ROLLUP_SEMANTICS,
);
export const ROLLUP_CACHE_NAME = `${ROLLUP_CACHE_PREFIX}${ROLLUP_CACHE_VERSION}`;
const MAX_MEMORY_ROLLUP_BYTES = 128 * 1024 * 1024;
const MAX_MEMORY_FILE_BYTES = 128 * 1024 * 1024;

export async function openCache(name = CACHE_NAME): Promise<Cache | null> {
  try {
    return typeof caches === "undefined" ? null : await caches.open(name);
  } catch {
    return null;
  }
}

/**
 * The rollup version for runs that also count custom fields (`variant`, see
 * `customFieldsKey`); without any it is `ROLLUP_CACHE_VERSION`, so existing
 * entries stay valid.
 */
export function rollupVariantVersion(variant = ""): string {
  return variant
    ? rollupCacheVersion([...CARD_FIELDS, variant], ROLLUP_SEMANTICS)
    : ROLLUP_CACHE_VERSION;
}

function rollupCacheUrl(baseUrl: string, key: string, variant = ""): string {
  return `${baseUrl}/__fla_rollup?${new URLSearchParams({ v: rollupVariantVersion(variant), key })}`;
}

export async function deleteCaches(
  match: (name: string) => boolean,
): Promise<void> {
  if (typeof caches === "undefined") return;
  try {
    for (const name of await caches.keys()) {
      if (match(name)) await caches.delete(name);
    }
  } catch {
  }
}

/** Deletes every cache holding request-log Parquet files, their rollups or store index. */
export async function clearRequestLogCaches(): Promise<void> {
  clearBrowserSourceMemoryCaches();
  await drainBrowserSourceStoreQueues();
  await drainCatalogManifestStore();
  await drainManifestStore();
  await resetAndDrainStoreMeta();
  await clearOPFSParquetStore();
  await deleteCaches(
    (name) =>
      name === CACHE_NAME ||
      name === STORE_META_CACHE ||
      name === FILTERED_CACHE_NAME ||
      name === MANIFEST_SNAPSHOT_CACHE ||
      name.startsWith(`${MANIFEST_SNAPSHOT_CACHE}:`) ||
      name.startsWith(ROLLUP_CACHE_PREFIX),
  );
}

export const clearDashboardBrowserCaches = clearRequestLogCaches;

const keyPrefix = (key: string) => {
  const at = key.indexOf("year=");
  return at < 0 ? null : key.slice(0, at);
};

/**
 * Deletes cached entries past the retention cutoff, and entries whose window lies
 * inside a complete manifest's range but which the manifest no longer lists
 * (superseded or deleted objects). Deletions are capped per run; later runs finish.
 */
export async function pruneRequestCache(
  cache: Cache,
  manifest: Manifest,
  fromMs: number,
  toMs: number,
  options: {
    retentionCutoffMs?: number;
    maxDeletes?: number;
    scope?: string;
  } = {},
): Promise<string[]> {
  const cutoff =
    options.retentionCutoffMs ?? Date.now() - BROWSER_CACHE_RETENTION_MS;
  const maxDeletes = options.maxDeletes ?? MAX_PRUNE_DELETES;
  const listed = new Set(manifest.files.map((file) => file.key));
  const prefixes = new Set(
    manifest.files.map((file) => keyPrefix(file.key)).filter(Boolean),
  );
  const deleted: string[] = [];
  const filtersScope = Object.hasOwn(options, "scope");
  for (const request of await cache.keys()) {
    if (deleted.length >= maxDeletes) break;
    if (
      filtersScope &&
      (new URL(request.url, "http://localhost").searchParams.get("scope") ??
        undefined) !== options.scope
    ) continue;
    const key = keyFromFileUrl(request.url);
    if (!key) continue;
    const window = keyWindowMs(key);
    if (!window) continue;
    const expired = window[1] <= cutoff;
    const superseded =
      manifest.complete &&
      !listed.has(key) &&
      prefixes.has(keyPrefix(key)) &&
      window[0] >= fromMs &&
      window[1] <= toMs;
    if (expired || superseded) {
      await cache.delete(request.url);
      deleted.push(key);
    }
  }
  return deleted;
}

export type BrowserSourceCallEvent = {
  source:
    | "Compute API"
    | "Fastly API"
    | "FOS S3"
    | "CDN Cache"
    | "Browser Cache";
  method: string;
  path: string;
  status: number | null;
  duration_ms: number;
  vcpu_ms?: number | null;
  bytes?: number | null;
  cache?: "hit" | "miss" | "browser" | "cdn" | null;
  error?: string | null;
  endpoint: string;
  page_load_id?: string;
  /** Epoch milliseconds, so page and worker calls share one timeline. */
  start_ms?: number;
  server_timing?: ServerTimingEntry[];
  via?: "cdn" | "compute";
};

export type BrowserSourceOptions = {
  getPageLoadId?: () => string;
  debugResponses?: () => boolean;
  onApiCall?: (call: BrowserSourceCallEvent) => void;
  serviceId?: string;
};

export type BrowserSourceTelemetry = BrowserSourceOptions;

const epochNow = () =>
  typeof performance !== "undefined"
    ? performance.timeOrigin + performance.now()
    : Date.now();

function withCallStart(
  options?: BrowserSourceOptions,
): BrowserSourceOptions | undefined {
  const onApiCall = options?.onApiCall;
  if (!onApiCall) return options;
  return {
    ...options,
    onApiCall: (call) =>
      onApiCall(
        call.start_ms === undefined
          ? { ...call, start_ms: epochNow() - call.duration_ms }
          : call,
      ),
  };
}

export function emitDebugSubCalls(
  response: Response | undefined,
  endpoint: string,
  pageLoadId: string | undefined,
  onApiCall?: (call: BrowserSourceCallEvent) => void,
) {
  if (!onApiCall) return;
  const debugCallsHeader = response?.headers?.get?.("x-fla-debug-calls");
  if (!debugCallsHeader) return;
  try {
    const subCalls = JSON.parse(debugCallsHeader);
    if (!Array.isArray(subCalls)) return;
    for (const sub of subCalls) {
      if (!sub || typeof sub !== "object") continue;
      const rawSource = typeof sub.source === "string" ? sub.source : "";
      const cdnCache =
        typeof sub.cdn_cache === "string"
          ? sub.cdn_cache.toUpperCase()
          : undefined;
      const cdnHit =
        rawSource === "cdn_cache" && (!cdnCache || isCdnHit(cdnCache))
          ? true
          : isCdnHit(cdnCache);
      const isFos =
        !cdnHit &&
        (rawSource === "fos_usage" ||
          rawSource === "fos_s3" ||
          rawSource === "cdn_cache");
      const source: BrowserSourceCallEvent["source"] = cdnHit
        ? "CDN Cache"
        : isFos
          ? "FOS S3"
          : "Fastly API";
      const method = String(
        sub.method ?? sub.op ?? (source === "FOS S3" ? "S3" : "GET"),
      );
      const rawPath = String(sub.path || sub.endpoint || "");
      const opCount =
        typeof sub.op_count === "number" && sub.op_count > 1
          ? sub.op_count
          : null;
      const path =
        opCount && rawPath && !rawPath.includes(" ops)")
          ? `${rawPath} (${opCount} ops)`
          : rawPath || endpoint;
      const rawStatus =
        typeof sub.status === "number" && sub.status > 0
          ? sub.status
          : typeof sub.status_code === "number" && sub.status_code > 0
            ? sub.status_code
            : null;
      const error =
        typeof sub.error === "string" && sub.error.length > 0
          ? sub.error
          : null;
      const status = rawStatus ?? (error ? null : 200);
      const rawBytes =
        typeof sub.bytes === "number" && sub.bytes > 0
          ? sub.bytes
          : typeof sub.bytes_out === "number" && sub.bytes_out > 0
            ? sub.bytes_out
            : typeof sub.bytes_in === "number" && sub.bytes_in > 0
              ? sub.bytes_in
              : null;
      const cache: BrowserSourceCallEvent["cache"] = cdnHit
        ? "cdn"
        : cdnCache === "MISS"
          ? "miss"
          : null;
      onApiCall({
        source,
        method,
        path,
        status,
        duration_ms: typeof sub.duration_ms === "number" ? sub.duration_ms : 0,
        bytes: rawBytes,
        cache,
        error,
        endpoint,
        page_load_id: pageLoadId,
      });
    }
  } catch {
  }
}

export type BrowserFileSource = FileSource & {
  fetchRange: NonNullable<FileSource["fetchRange"]>;
  /**
   * The same caches with different telemetry, so concurrent requests in one
   * worker each report their own page load and calls.
   */
  withOptions(options?: BrowserSourceOptions): BrowserFileSource;
  /**
   * A file derived from `key` (such as a column projection) persisted in the
   * request-log cache under its caller-built identity, so a later page load or
   * tab reuses it. Evicted and pruned with `key`.
   */
  readDerivedFile(key: string, identity: string): Promise<DerivedFile | null>;
  writeDerivedFile(key: string, identity: string, bytes: ArrayBuffer, meta: string): Promise<void>;
  /** Waits for queued CacheStorage, OPFS, and filtered-cache writes to settle. */
  drainPendingStores(): Promise<void>;
};

export type DerivedFile = { byteLength: number; meta: string; bytes(): Promise<ArrayBuffer> };

const DERIVED_META_HEADER = "x-fla-derived-meta";
const DERIVED_META_FAST_LANE_MAX_BYTES = 512 * 1024;
const MAX_MEMORY_DERIVED_BYTES = 8 * 1024 * 1024;
const MAX_MEMORY_DERIVED_ENTRY_BYTES = 1024 * 1024;
const STORED_HEADERS = [
  "content-type",
  "etag",
  "content-length",
  DERIVED_BYTES_HEADER,
  DERIVED_META_HEADER,
] as const;

const sanitizeStoredHeaders = (headers: HeadersInit): Record<string, string> => {
  const src = new Headers(headers);
  const out: Record<string, string> = {};
  for (const name of STORED_HEADERS) {
    const value = src.get(name);
    if (value) out[name] = value;
  }
  return out;
};

const DIRECT_CDN_PARQUET_KEY =
  /^(?:[A-Za-z0-9._=-]+\/)*processed\/(?:(?:request|rum|ops|summary|summary_bundle)\/[A-Za-z0-9._=/-]*year=\d{4}\/[A-Za-z0-9._=/-]+\.parquet|bloom\/[A-Za-z0-9._=/-]*year=\d{4}\/[A-Za-z0-9._=/-]+\.bf)$/;

export function isDirectCdnParquetKey(key: string): boolean {
  return (
    key.length <= 1024 &&
    !key.includes("..") &&
    !key.includes("//") &&
    DIRECT_CDN_PARQUET_KEY.test(key)
  );
}

export function fileRequestPath(key: string): string {
  return isDirectCdnParquetKey(key)
    ? `/fos/${key}`
    : `/api/file?${new URLSearchParams({ key })}`;
}

export function fileDisplayPath(key: string): string {
  return isDirectCdnParquetKey(key)
    ? key
    : `/api/file?${new URLSearchParams({ key })}`;
}

export function keyFromFileUrl(rawUrl: string): string | null {
  try {
    const parsed = new URL(rawUrl, "http://localhost");
    const byQuery = parsed.searchParams.get("key");
    if (byQuery !== null) return byQuery;
    if (parsed.pathname.startsWith("/fos/")) {
      return decodeURIComponent(parsed.pathname.slice(5));
    }
  } catch {
  }
  return null;
}

export const CATALOG_503_RETRY_DELAYS_MS: readonly number[] = [250, 1000];

function isRetryableCatalog503(
  endpointPath: string,
  status: number,
  code: string | undefined,
): boolean {
  return (
    endpointPath === "/api/files" &&
    status === 503 &&
    (code === undefined ||
      code === "catalog_head_behind" ||
      code.toLowerCase().includes("retry"))
  );
}

export function browserSource(
  baseUrl: string,
  defaultOptions?: BrowserSourceOptions,
  limits: {
    maxMemoryRollupBytes?: number;
    foldFileTelemetry?: boolean;
    cacheScope?: string;
    catalog503RetryDelays?: readonly number[];
  } = {},
): BrowserFileSource {
  const currentCacheScope = () =>
    limits.cacheScope ??
    (typeof window !== "undefined" ? dashboardCacheScope() : undefined);
  // Successful file reads are reported in the next beacon instead of one server row each.
  const folded = { requests: 0, vcpuMs: 0 };
  const maxMemoryRollupBytes =
    limits.maxMemoryRollupBytes ?? MAX_MEMORY_ROLLUP_BYTES;
  const memoryRollups = new Map<
    string,
    { rollup: FileRollup; bytes: number; variant: string }
  >();
  let memoryRollupBytes = 0;
  const memoryFiles = new Map<string, ArrayBuffer>();
  const memoryFileIdentities = new Map<string, string | undefined>();
  let memoryFileBytes = 0;
  const MAX_MEMORY_RANGE_BYTES = 8 * 1024 * 1024;
  const MAX_MEMORY_RANGE_ENTRY_BYTES = 2 * 1024 * 1024;
  const memoryRanges = new Map<string, ArrayBuffer>();
  let memoryRangeBytes = 0;
  type MemoryDerivedEntry = {
    key: string;
    ownerScope: string | undefined;
    bytes: ArrayBuffer;
    meta: string;
  };
  const memoryDerived = new Map<string, MemoryDerivedEntry>();
  let memoryDerivedBytes = 0;
  type InFlightFile = {
    controller: AbortController;
    promise: Promise<{ bytes: ArrayBuffer; cached: boolean; cdn: string | null }>;
    waiters: number;
    networkDone: boolean;
    complete: boolean;
  };
  type InFlightShared<T> = {
    controller: AbortController;
    promise: Promise<T>;
    waiters: number;
    complete: boolean;
  };
  const inFlightFiles = new Map<string, InFlightFile>();
  const inFlightRanges = new Map<string, InFlightShared<ArrayBuffer>>();
  const inFlightJson = new Map<string, InFlightShared<unknown>>();
  const activeRangeControllers = new Set<AbortController>();
  let cacheEpoch = 0;
  const waitShared = <T>(
    entry: InFlightShared<T>,
    signal?: AbortSignal,
  ): Promise<T> => {
    signal?.throwIfAborted();
    entry.controller.signal.throwIfAborted();
    entry.waiters += 1;
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      entry.waiters -= 1;
      if (entry.waiters === 0 && !entry.complete) {
        entry.controller.abort(signal?.reason);
      }
    };
    return new Promise<T>((resolve, reject) => {
      const onCallerAbort = () => {
        cleanup();
        release();
        reject(signal?.reason ?? abortError("Aborted"));
      };
      const onSharedAbort = () => {
        cleanup();
        release();
        reject(
          entry.controller.signal.reason ??
            abortError(),
        );
      };
      const cleanup = () => {
        if (signal) signal.removeEventListener("abort", onCallerAbort);
        entry.controller.signal.removeEventListener("abort", onSharedAbort);
      };
      if (signal) signal.addEventListener("abort", onCallerAbort, { once: true });
      entry.controller.signal.addEventListener("abort", onSharedAbort, { once: true });
      entry.promise.then(
        (value) => {
          cleanup();
          release();
          resolve(value);
        },
        (error) => {
          cleanup();
          release();
          reject(error);
        },
      );
    });
  };
  let fileCachePromise: Promise<Cache | null> | null = null;
  let rollupCachePromise: Promise<Cache | null> | null = null;
  let pruning = false;
  const storeIndex = new StoreIndex();
  const opfsStores = new Map<string, OPFSParquetStore>();
  const opfsStore = (variant = "") => {
    const scope = currentCacheScope() ?? "browser";
    const key = `${scope}\0${variant}`;
    let store = opfsStores.get(key);
    if (!store) {
      store = new OPFSParquetStore(
        JSON.stringify([
          baseUrl,
          scope,
          ROLLUP_CACHE_VERSION,
          variant,
        ]),
      );
      opfsStores.set(key, store);
      if (opfsStores.size > 8)
        opfsStores.delete(opfsStores.keys().next().value!);
    }
    return store;
  };
  const fileIdentity = (file: import("./manifest").ManifestFile) =>
    JSON.stringify([
      file.key,
      file.size,
      file.etag ?? "",
      file.schema_version ?? "",
    ]);
  const filteredCaches = new Map<string, FilteredResultCache>();
  const filteredCache = (scope: string) => {
    let cache = filteredCaches.get(scope);
    if (!cache) {
      const createdEpoch = cacheEpoch;
      cache = new FilteredResultCache({
        baseUrl,
        scope,
        openCache: () =>
          cacheEpoch === createdEpoch
            ? caches.open(FILTERED_CACHE_NAME)
            : Promise.reject(new Error("Cache cleared")),
      });
      filteredCaches.set(scope, cache);
    }
    return cache;
  };
  // One write at a time, so each quota check sees the previous write's usage.
  // Small derived metadata writes run ahead of queued multi-MiB blobs.
  type StoreTask = { run: () => Promise<void>; resolve: () => void };
  const storeMetaQueue: StoreTask[] = [];
  const storeBulkQueue: StoreTask[] = [];
  let storeRunning = false;
  let storeDrainWaiters: (() => void)[] = [];
  const flushStoreDrainWaiters = () => {
    if (storeRunning || storeMetaQueue.length > 0 || storeBulkQueue.length > 0) return;
    const waiters = storeDrainWaiters;
    storeDrainWaiters = [];
    for (const resolve of waiters) resolve();
  };
  const pumpStoreQueue = () => {
    if (storeRunning) return;
    const next = storeMetaQueue.shift() ?? storeBulkQueue.shift();
    if (!next) {
      flushStoreDrainWaiters();
      return;
    }
    storeRunning = true;
    void next.run().then(
      () => {
        storeRunning = false;
        next.resolve();
        pumpStoreQueue();
      },
      () => {
        storeRunning = false;
        next.resolve();
        pumpStoreQueue();
      },
    );
  };
  const enqueueStoreTask = (priority: "meta" | "bulk", run: () => Promise<void>): Promise<void> =>
    new Promise<void>((resolve) => {
      const task: StoreTask = { run, resolve };
      if (priority === "meta") storeMetaQueue.push(task);
      else storeBulkQueue.push(task);
      pumpStoreQueue();
    });
  const waitStoreIdle = (): Promise<void> => {
    if (!storeRunning && storeMetaQueue.length === 0 && storeBulkQueue.length === 0) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      storeDrainWaiters.push(resolve);
    });
  };
  const activeOpfsWrites = new Set<Promise<unknown>>();
  let drainingFilteredCaches: Promise<void>[] = [];
  let pendingStoreWrites = 0;
  let storeIndexFlushPinTimer: ReturnType<typeof setTimeout> | null = null;
  const clearClosureMemory = () => {
    cacheEpoch += 1;
    for (const request of inFlightFiles.values()) {
      request.controller.abort();
    }
    inFlightFiles.clear();
    for (const request of inFlightRanges.values()) {
      request.controller.abort();
    }
    inFlightRanges.clear();
    for (const request of inFlightJson.values()) {
      request.controller.abort();
    }
    inFlightJson.clear();
    for (const controller of activeRangeControllers) controller.abort();
    activeRangeControllers.clear();
    memoryRollups.clear();
    memoryRollupBytes = 0;
    memoryFiles.clear();
    memoryFileIdentities.clear();
    memoryFileBytes = 0;
    memoryRanges.clear();
    memoryRangeBytes = 0;
    memoryDerived.clear();
    memoryDerivedBytes = 0;
    resetSharedFooterCache();
    fileCachePromise = null;
    rollupCachePromise = null;
    opfsStores.clear();
    storeIndex.reset();
    if (storeIndexFlushPinTimer !== null) {
      clearTimeout(storeIndexFlushPinTimer);
      storeIndexFlushPinTimer = null;
    }
    const draining = [...filteredCaches.values()].map((c) => c.drain());
    for (const cache of filteredCaches.values()) cache.clearMemory();
    filteredCaches.clear();
    if (draining.length > 0) {
      drainingFilteredCaches = [...drainingFilteredCaches, ...draining];
    }
    syncClosurePin();
  };
  const closureHandle: ActiveSourceClosure = {
    clearMemoryCache: clearClosureMemory,
    drainStoreQueue: async () => {
      const snap = drainingFilteredCaches;
      drainingFilteredCaches = [];
      await Promise.allSettled([
        waitStoreIdle(),
        ...activeOpfsWrites,
        ...snap,
        ...[...filteredCaches.values()].map((c) => c.drain()),
      ]);
    },
    pinnedKeys: () => storeIndex.pinnedKeys(),
    evictFromMemory: (key) => {
      forgetFile(key);
      forgetStoreIndex(key);
    },
    makeRoom: (open, bytes, onEvict, opts) =>
      storeIndex.makeRoom(open, bytes, onEvict, opts),
  };
  activeSources.add(new WeakRef(closureHandle));
  function syncClosurePin(): void {
    if (
      pendingStoreWrites > 0 ||
      activeOpfsWrites.size > 0 ||
      storeIndexFlushPinTimer !== null ||
      inFlightFiles.size > 0 ||
      inFlightRanges.size > 0 ||
      inFlightJson.size > 0 ||
      activeRangeControllers.size > 0
    ) {
      pendingSourceClosures.add(closureHandle);
    } else {
      pendingSourceClosures.delete(closureHandle);
    }
  }
  const pinStoreIndexFlush = () => {
    if (storeIndexFlushPinTimer !== null) {
      clearTimeout(storeIndexFlushPinTimer);
    }
    storeIndexFlushPinTimer = setTimeout(() => {
      storeIndexFlushPinTimer = null;
      syncClosurePin();
    }, 2_200);
    (storeIndexFlushPinTimer as { unref?: () => void }).unref?.();
    syncClosurePin();
  };
  const touchStoreIndex = (
    key: string,
    bytes?: number,
    options?: { keepMaxBytes?: boolean },
  ) => {
    storeIndex.touch(key, bytes, options);
    pinStoreIndexFlush();
  };
  const forgetStoreIndex = (key: string) => {
    storeIndex.forget(key);
    pinStoreIndexFlush();
  };
  const pinManifestStoreIndex = (keys: Iterable<string>) => {
    storeIndex.useManifest(keys);
    pinStoreIndexFlush();
  };

  const buildRequestHeaders = (
    options: BrowserSourceOptions | undefined,
    extra?: Record<string, string>,
  ) => {
    const headers: Record<string, string> = { ...extra };
    const pageLoadId = options?.getPageLoadId?.();
    if (pageLoadId) {
      headers["X-Page-Load-ID"] = pageLoadId;
    }
    if (options?.debugResponses?.()) {
      headers["X-Debug-Responses"] = "1";
    }
    if (options?.serviceId) headers["x-service-id"] = options.serviceId;
    return Object.keys(headers).length > 0 ? headers : undefined;
  };

  const getFileCache = (): Promise<Cache | null> => {
    const openEpoch = cacheEpoch;
    if (!fileCachePromise) {
      const pending = openCache(CACHE_NAME).then((cache) =>
        openEpoch === cacheEpoch ? cache : null,
      );
      if (openEpoch === cacheEpoch) fileCachePromise = pending;
      return pending;
    }
    return fileCachePromise.then((cache) =>
      openEpoch === cacheEpoch ? cache : null,
    );
  };

  const getRollupCache = (): Promise<Cache | null> => {
    const openEpoch = cacheEpoch;
    if (!rollupCachePromise) {
      const pending = deleteCaches(
        (name) =>
          name.startsWith(ROLLUP_CACHE_PREFIX) && name !== ROLLUP_CACHE_NAME,
      )
        .then(() =>
          openEpoch === cacheEpoch ? openCache(ROLLUP_CACHE_NAME) : null,
        )
        .then((cache) => {
          if (!cache || openEpoch !== cacheEpoch) return null;
          void cache
            ?.delete?.(`${baseUrl}/__fla_rollup_snapshot?v=1`)
            .catch(() => {});
          return cache;
        });
      if (openEpoch === cacheEpoch) rollupCachePromise = pending;
      return pending;
    }
    return rollupCachePromise.then((cache) =>
      openEpoch === cacheEpoch ? cache : null,
    );
  };

  const rollupMemoryKey = (key: string, scope?: string) =>
    JSON.stringify([scope ?? null, key]);
  const forgetRollup = (key: string, scope?: string): void => {
    const memoryKey = rollupMemoryKey(key, scope);
    const existing = memoryRollups.get(memoryKey);
    if (!existing) return;
    memoryRollupBytes -= existing.bytes;
    memoryRollups.delete(memoryKey);
  };

  const rememberRollup = (
    key: string,
    rollup: FileRollup,
    variant: string,
    bytes = estimateRollupBytes(rollup),
    scope?: string,
  ): void => {
    const memoryKey = rollupMemoryKey(key, scope);
    forgetRollup(key, scope);
    if (bytes > maxMemoryRollupBytes) return;
    while (
      memoryRollups.size > 0 &&
      memoryRollupBytes + bytes > maxMemoryRollupBytes
    ) {
      const oldestKey = memoryRollups.keys().next().value;
      if (oldestKey === undefined) break;
      const existing = memoryRollups.get(oldestKey);
      if (existing) {
        memoryRollupBytes -= existing.bytes;
        memoryRollups.delete(oldestKey);
      }
    }
    memoryRollups.set(memoryKey, { rollup, bytes, variant });
    memoryRollupBytes += bytes;
  };

  const rememberFile = (key: string, bytes: ArrayBuffer, identity?: string): void => {
    const existing = memoryFiles.get(key);
    if (existing) {
      memoryFileBytes -= existing.byteLength;
      memoryFiles.delete(key);
      memoryFileIdentities.delete(key);
    }
    const size = bytes.byteLength;
    if (size > MAX_MEMORY_FILE_BYTES) return;
    while (
      memoryFiles.size > 0 &&
      memoryFileBytes + size > MAX_MEMORY_FILE_BYTES
    ) {
      const oldestKey = memoryFiles.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = memoryFiles.get(oldestKey);
      memoryFiles.delete(oldestKey);
      memoryFileIdentities.delete(oldestKey);
      if (oldest) memoryFileBytes -= oldest.byteLength;
    }
    memoryFiles.set(key, bytes);
    memoryFileIdentities.set(key, identity);
    memoryFileBytes += size;
  };

  const deleteMemoryDerived = (url: string): void => {
    const existing = memoryDerived.get(url);
    if (!existing) return;
    memoryDerivedBytes -= existing.bytes.byteLength;
    memoryDerived.delete(url);
  };

  const rememberDerived = (
    url: string,
    key: string,
    ownerScope: string | undefined,
    bytes: ArrayBuffer,
    meta: string,
  ): void => {
    deleteMemoryDerived(url);
    const size = bytes.byteLength;
    if (size > MAX_MEMORY_DERIVED_ENTRY_BYTES) return;
    while (
      memoryDerived.size > 0 &&
      memoryDerivedBytes + size > MAX_MEMORY_DERIVED_BYTES
    ) {
      const oldestUrl = memoryDerived.keys().next().value;
      if (oldestUrl === undefined) break;
      deleteMemoryDerived(oldestUrl);
    }
    if (memoryDerivedBytes + size > MAX_MEMORY_DERIVED_BYTES) return;
    memoryDerived.set(url, { key, ownerScope, bytes, meta });
    memoryDerivedBytes += size;
  };

  const forgetDerived = (key: string, ownerScope?: string): void => {
    for (const [url, entry] of [...memoryDerived.entries()]) {
      if (entry.key === key && (ownerScope === undefined || entry.ownerScope === ownerScope)) {
        deleteMemoryDerived(url);
      }
    }
    evictCachedFooters(key);
  };

  const forgetFile = (key: string, ownerScope?: string): void => {
    const bytes = memoryFiles.get(key);
    if (bytes) memoryFileBytes -= bytes.byteLength;
    memoryFiles.delete(key);
    memoryFileIdentities.delete(key);
    forgetDerived(key, ownerScope);
  };

  /**
   * Writes after making room under the quota. A write that can't fit or fails
   * is recorded for /cache; the query still uses the bytes it already has.
   */
  const store = (
    cacheName: string,
    cache: Cache,
    url: string,
    key: string,
    body: () => Promise<{
      data: BodyInit;
      bytes: number;
      headers: HeadersInit;
    }>,
    tracked: boolean | "derived",
    callEpoch: number,
    priority: "meta" | "bulk" = "bulk",
  ): Promise<void> => {
    const callMetaEpoch = currentStoreMetaEpoch();
    if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
      return Promise.resolve();
    }
    pendingStoreWrites += 1;
    syncClosurePin();
    return enqueueStoreTask(priority, async () => {
      if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
        pendingStoreWrites = Math.max(0, pendingStoreWrites - 1);
        syncClosurePin();
        return;
      }
      let size = 0;
      let room: { usage: number | null; quota: number | null } = {
        usage: null,
        quota: null,
      };
      try {
        const { data, bytes, headers } = await body();
        if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
          return;
        }
        size = bytes;
        const safeHeaders = sanitizeStoredHeaders(headers);
        const made = await storeIndex.makeRoom(
          () => (callEpoch === cacheEpoch ? getFileCache() : Promise.resolve(null)),
          bytes,
          forgetFile,
        );
        if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
          return;
        }
        room = made;
        if (!made.ok && made.evicted === 0) {
          await recordStoreError(
            {
              at: Date.now(),
              cache: cacheName,
              key,
              bytes,
              message:
                "Not enough browser storage: every cached file is in use by the current range.",
              usage: made.usage,
              quota: made.quota,
            },
            callMetaEpoch,
          );
          return;
        }
        if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
          return;
        }
        try {
          await cache.put(url, new Response(data, { headers: safeHeaders }));
        } catch (error) {
          if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
            return;
          }
          if (!isQuotaExceededError(error)) {
            throw error;
          }
          let forced: {
            ok: boolean;
            evicted: number;
            usage: number | null;
            quota: number | null;
          };
          try {
            forced = await storeIndex.makeRoom(
              () => (callEpoch === cacheEpoch ? getFileCache() : Promise.resolve(null)),
              bytes,
              forgetFile,
              { force: true },
            );
          } catch (evictError) {
            throw new Error(
              `${describeError(error)} (eviction failed: ${describeError(evictError)})`,
            );
          }
          if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
            return;
          }
          room = forced;
          if (forced.evicted === 0) {
            throw error;
          }
          const retry = await body();
          if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
            return;
          }
          await cache.put(
            url,
            new Response(retry.data, {
              headers: sanitizeStoredHeaders(retry.headers),
            }),
          );
        }
        if (callEpoch === cacheEpoch) {
          if (tracked === true) touchStoreIndex(key, bytes);
          else if (tracked === "derived") touchStoreIndex(key, bytes, { keepMaxBytes: true });
        }
      } catch (error) {
        if (callEpoch !== cacheEpoch || callMetaEpoch !== currentStoreMetaEpoch()) {
          return;
        }
        await recordStoreError(
          {
            at: Date.now(),
            cache: cacheName,
            key,
            bytes: size,
            message: describeError(error),
            usage: room.usage,
            quota: room.quota,
          },
          callMetaEpoch,
        );
      } finally {
        pendingStoreWrites = Math.max(0, pendingStoreWrites - 1);
        syncClosurePin();
      }
    });
  };

  const derivedCacheUrl = (
    key: string,
    identity: string,
    options?: BrowserSourceOptions,
  ) =>
    scopedCacheUrl(
      `${baseUrl}${fileRequestPath(key)}`,
      fileOwnerScope(options),
      `derived:${identity}`,
    );

  const sourceScope = (options?: BrowserSourceOptions) => {
    const scope = currentCacheScope();
    return options?.serviceId
      ? `${scope ?? "browser"}:${options.serviceId}`
      : scope ?? "browser";
  };
  const fileScope = (options?: BrowserSourceOptions) =>
    options?.serviceId ? sourceScope(options) : currentCacheScope();
  const fileOwnerScope = (options?: BrowserSourceOptions) =>
    options?.serviceId ? sourceScope(options) : undefined;
  const missingScopeKey = (
    options: BrowserSourceOptions | undefined,
    key: string,
    etag?: string,
  ) => JSON.stringify([baseUrl, fileScope(options) ?? null, key, etag ?? null]);
  const fileHeaders = (options?: BrowserSourceOptions, etag?: string, range?: string) =>
    buildRequestHeaders(options, {
      ...(limits.foldFileTelemetry ? { "X-FLA-Fold-Telemetry": "1" } : {}),
      ...(etag ? { "If-Match": etag } : {}),
      ...(range ? { Range: range } : {}),
    });
  const fileMemoryIdentity = (
    options: BrowserSourceOptions | undefined,
    identity?: string,
  ) => JSON.stringify([fileOwnerScope(options) ?? null, identity ?? null]);
  const revisionIdentity = (mode?: { identity?: string; expectedEtag?: string }) =>
    mode?.expectedEtag
      ? JSON.stringify(["whole-etag-v1", mode.identity ?? null, mode.expectedEtag])
      : mode?.identity;
  const fileMemoryIdentityOwnedBy = (
    stored: string | undefined,
    options: BrowserSourceOptions | undefined,
  ) => {
    if (stored === undefined) return false;
    const decoded = JSON.parse(stored) as [unknown, unknown];
    return decoded[0] === (fileOwnerScope(options) ?? null);
  };
  const isValidDerivedWholeResponse = (
    hit: Response | undefined,
    expectedSize: number,
  ): boolean => {
    if (!hit || Number(hit.headers.get(DERIVED_BYTES_HEADER)) !== expectedSize) {
      return false;
    }
    try {
      return (
        decodeURIComponent(hit.headers.get(DERIVED_META_HEADER) ?? "") ===
        "whole"
      );
    } catch {
      return false;
    }
  };
  const derivedWholeTarget = (
    key: string,
    mode: { identity?: string; expectedEtag?: string } | undefined,
    options: BrowserSourceOptions | undefined,
  ) => {
    const derived = derivedWholeIdentityFromWhole(
      mode?.identity,
      key,
      mode?.expectedEtag,
      sourceScope(options),
    );
    if (!derived) return null;
    return {
      url: derivedCacheUrl(key, derived.identity, options),
      size: derived.size,
    };
  };
  const matchMemoryDerivedWhole = (target: { url: string; size: number }) => {
    const mem = memoryDerived.get(target.url);
    if (!mem || mem.meta !== "whole" || mem.bytes.byteLength !== target.size) {
      return null;
    }
    memoryDerived.delete(target.url);
    memoryDerived.set(target.url, mem);
    return mem;
  };
  const sourceWith = (
    sourceOptions?: BrowserSourceOptions,
  ): BrowserFileSource => {
    const options = withCallStart(sourceOptions);
    const instance: BrowserFileSource = {
    async readDerivedFile(key, identity) {
      const callEpoch = cacheEpoch;
      if (callEpoch !== cacheEpoch) return null;
      const url = derivedCacheUrl(key, identity, options);
      const mem = memoryDerived.get(url);
      if (mem) {
        memoryDerived.delete(url);
        memoryDerived.set(url, mem);
        const byteLength = mem.bytes.byteLength;
        const decodedMeta = mem.meta;
        return {
          byteLength,
          meta: decodedMeta,
          bytes: async () => {
            if (callEpoch !== cacheEpoch) throw abortError();
            const start = performance.now();
            const bytes = mem.bytes.slice(0);
            touchStoreIndex(key, byteLength, { keepMaxBytes: true });
            options?.onApiCall?.({
              source: "Browser Cache",
              method: "GET",
              path: fileDisplayPath(key),
              status: 200,
              duration_ms: Math.max(0, Math.round(performance.now() - start)),
              bytes: byteLength,
              cache: "browser",
              endpoint: "GET /api/file",
              page_load_id: options?.getPageLoadId?.(),
            });
            return bytes;
          },
        };
      }
      const cache = await getFileCache();
      if (!cache || callEpoch !== cacheEpoch) return null;
      const hit = await cache.match(url);
      if (callEpoch !== cacheEpoch) {
        await hit?.body?.cancel();
        return null;
      }
      const byteLength = Number(hit?.headers.get(DERIVED_BYTES_HEADER));
      if (!hit || !Number.isSafeInteger(byteLength) || byteLength < 0) {
        await hit?.body?.cancel();
        return null;
      }
      let decodedMeta = "";
      try {
        decodedMeta = decodeURIComponent(hit.headers.get(DERIVED_META_HEADER) ?? "");
      } catch {
        await hit.body?.cancel();
        return null;
      }
      return {
        byteLength,
        meta: decodedMeta,
        bytes: async () => {
          if (callEpoch !== cacheEpoch) {
            await hit.body?.cancel();
            throw abortError();
          }
          const start = performance.now();
          const bytes = await hit.arrayBuffer();
          if (callEpoch !== cacheEpoch) {
            throw abortError();
          }
          if (bytes.byteLength !== byteLength) throw new Error(`Cached derived file for ${key} is truncated`);
          if (bytes.byteLength <= MAX_MEMORY_DERIVED_ENTRY_BYTES) {
            rememberDerived(url, key, fileOwnerScope(options), bytes.slice(0), decodedMeta);
          }
          touchStoreIndex(key, byteLength, { keepMaxBytes: true });
          options?.onApiCall?.({
            source: "Browser Cache",
            method: "GET",
            path: fileDisplayPath(key),
            status: 200,
            duration_ms: Math.max(0, Math.round(performance.now() - start)),
            bytes: byteLength,
            cache: "browser",
            endpoint: "GET /api/file",
            page_load_id: options?.getPageLoadId?.(),
          });
          return bytes;
        },
      };
    },
    async writeDerivedFile(key, identity, bytes, meta) {
      const callEpoch = cacheEpoch;
      // Copied before any await: the caller may hand the buffer to DuckDB, which can detach it.
      const data = new Blob([bytes]);
      if (callEpoch !== cacheEpoch) return;
      const url = derivedCacheUrl(key, identity, options);
      if (bytes.byteLength <= MAX_MEMORY_DERIVED_ENTRY_BYTES) {
        rememberDerived(url, key, fileOwnerScope(options), bytes.slice(0), meta);
      } else {
        deleteMemoryDerived(url);
      }
      const cache = await getFileCache();
      if (!cache || callEpoch !== cacheEpoch) return;
      // Tracked through the full file's index entry keeping its largest recorded size.
      await store(
        CACHE_NAME,
        cache,
        url,
        key,
        async () => ({
          data,
          bytes: data.size,
          headers: {
            [DERIVED_BYTES_HEADER]: String(data.size),
            [DERIVED_META_HEADER]: encodeURIComponent(meta),
          },
        }),
        "derived",
        callEpoch,
        data.size <= DERIVED_META_FAST_LANE_MAX_BYTES ? "meta" : "bulk",
      );
    },
    get cacheScope() {
      return sourceScope(options);
    },
    async readFilteredResult(id) {
      try {
        return await filteredCache(sourceScope(options)).read(id);
      } catch {
        return null;
      }
    },
    async writeFilteredResult(id, result) {
      const callEpoch = cacheEpoch;
      if (callEpoch !== cacheEpoch) return;
      try {
        await filteredCache(sourceScope(options)).write(id, result);
      } catch {
        /* quota, private browsing or no Cache API: the result stays in memory */
      }
    },
    withOptions: (next) => sourceWith(next),
    async openParquet(file, signal, variant) {
      file = { ...file };
      assertStrongFileRevision(file);
      const callEpoch = cacheEpoch;
      const openMetaEpoch = currentStoreMetaEpoch();
      signal?.throwIfAborted();
      if (callEpoch !== cacheEpoch || openMetaEpoch !== currentStoreMetaEpoch()) {
        throw abortError();
      }
      const origin = globalThis.location?.origin;
      const reqPath = fileRequestPath(file.key);
      const path = fileDisplayPath(file.key);
      const url = new URL(`${baseUrl}${reqPath}`, origin ?? "http://localhost");
      if (origin && url.origin !== origin)
        throw new Error(
          "Selective Parquet reads require the authenticated same-origin file route",
        );
      const controller = new AbortController();
      const onCallerAbort = () => controller.abort(signal?.reason);
      if (signal) {
        if (signal.aborted) controller.abort(signal.reason);
        else signal.addEventListener("abort", onCallerAbort, { once: true });
      }
      activeRangeControllers.add(controller);
      syncClosurePin();
      let onOpAbort: (() => void) | undefined;
      const aborted = new Promise<never>((_, reject) => {
        onOpAbort = () =>
          reject(
            controller.signal.reason ??
              abortError(),
          );
        if (controller.signal.aborted) onOpAbort();
        else controller.signal.addEventListener("abort", onOpAbort, { once: true });
      });
      const openWork = (async () => {
        const local = await opfsStore(variant).open(
          fileIdentity(file),
          controller.signal,
        );
        if (callEpoch !== cacheEpoch) {
          local?.release();
          throw abortError();
        }
        if (local)
          return {
            kind: "opfs" as const,
            ...local,
            cached: true,
            fallbackUrl: url.href,
            onPersistenceError: async (error: unknown) => {
              if (
                callEpoch !== cacheEpoch ||
                openMetaEpoch !== currentStoreMetaEpoch()
              ) {
                return;
              }
              const estimate = await storageEstimate();
              if (
                callEpoch !== cacheEpoch ||
                openMetaEpoch !== currentStoreMetaEpoch()
              ) {
                return;
              }
              await recordStoreError(
                {
                  at: Date.now(),
                  cache: OPFS_DIRECTORY,
                  key: file.key,
                  bytes: file.size,
                  message: `OPFS read unavailable; using nonpersistent selective HTTP reads: ${describeError(error)}`,
                  ...estimate,
                },
                openMetaEpoch,
              );
            },
          };
        // Catalog keys are write-once and the listing carries their size, so
        // the probe round trip only runs for files without a listed size.
        if (file.size > 0 && !file.etag)
          return { kind: "http" as const, url: url.href, cached: false };
        const start = performance.now();
        const response = await fetchRetrying(url.href, {
          credentials: "same-origin",
          cache: "no-store",
          signal: controller.signal,
          headers: buildRequestHeaders(options, {
            Range: "bytes=0-0",
            ...(file.etag ? { "If-Match": file.etag } : {}),
          }),
        });
        noteDirectRead(baseUrl, file.key, response);
        try {
          if (callEpoch !== cacheEpoch) {
            throw abortError();
          }
          const range = /^bytes 0-0\/(\d+)$/.exec(
            response.headers.get("content-range") ?? "",
          );
          if (
            response.status !== 206 ||
            !range ||
            !Number.isSafeInteger(Number(range[1])) ||
            Number(range[1]) <= 0 ||
            (file.size > 0 && Number(range[1]) !== file.size)
          ) {
            throw new Error(
              `Selective file ${file.key} failed (${response.status}): a valid 206 Content-Range with matching object length is required`,
            );
          }
          if (file.etag && response.headers.get("etag") !== file.etag)
            throw new Error(`Immutable file identity changed: ${file.key}`);
          const probe = await response.arrayBuffer();
          if (callEpoch !== cacheEpoch) {
            throw abortError();
          }
          if (probe.byteLength !== 1)
            throw new Error("Invalid HTTP Range response length");
          const cdn = response.headers.get("x-fla-cdn-cache");
          const cdnHit = isCdnHit(cdn);
          const vcpuMs = parseVcpuMsHeader(response.headers);
          const via = routeVia(cdn, vcpuMs);
          options?.onApiCall?.({
            source: cdnHit
              ? "CDN Cache"
              : via === "cdn"
                ? "FOS S3"
                : "Compute API",
            via,
            method: "GET",
            path,
            status: 206,
            duration_ms: Math.round(performance.now() - start),
            bytes: 1,
            vcpu_ms: vcpuMs,
            cache: cdnHit ? "cdn" : "miss",
            endpoint: "GET /api/file",
            server_timing: parseServerTiming(response.headers.get("server-timing")),
            page_load_id: options?.getPageLoadId?.(),
          });
          return { kind: "http" as const, url: url.href, cached: false };
        } finally {
          if (!response.bodyUsed) await response.body?.cancel();
        }
      })();
      openWork.catch(() => {});
      try {
        return await Promise.race([openWork, aborted]);
      } finally {
        activeRangeControllers.delete(controller);
        syncClosurePin();
        if (signal) signal.removeEventListener("abort", onCallerAbort);
        if (onOpAbort) controller.signal.removeEventListener("abort", onOpAbort);
      }
    },
    async hasPersistentFile(file, signal, variant) {
      assertStrongFileRevision(file);
      const callEpoch = cacheEpoch;
      if (callEpoch !== cacheEpoch) return false;
      const found = await opfsStore(variant).has(
        fileIdentity(file),
        file.size,
        signal,
      );
      return callEpoch === cacheEpoch && found;
    },
    async persistFile(file, signal, variant) {
      file = { ...file };
      assertStrongFileRevision(file);
      const callEpoch = cacheEpoch;
      signal?.throwIfAborted();
      if (callEpoch !== cacheEpoch) {
        throw abortError();
      }
      const reqPath = fileRequestPath(file.key);
      const path = fileDisplayPath(file.key);
      const origin = globalThis.location?.origin;
      const url = new URL(`${baseUrl}${reqPath}`, origin ?? "http://localhost");
      if (origin && url.origin !== origin) {
        throw new Error(
          "Persistent Parquet reads require the authenticated same-origin file route",
        );
      }
      const cacheUrl = scopedCacheUrl(
        `${baseUrl}${reqPath}`,
        fileOwnerScope(options),
        revisionIdentity({
          identity: wholeFileIdentity(sourceScope(options), file),
          expectedEtag: file.etag,
        }),
      );
      const controller = new AbortController();
      const onCallerAbort = () => controller.abort(signal?.reason);
      if (signal) {
        if (signal.aborted) controller.abort(signal.reason);
        else signal.addEventListener("abort", onCallerAbort, { once: true });
      }
      activeRangeControllers.add(controller);
      syncClosurePin();
      let onPersistAbort: (() => void) | undefined;
      const aborted = new Promise<never>((_, reject) => {
        onPersistAbort = () =>
          reject(
            controller.signal.reason ??
              abortError(),
          );
        if (controller.signal.aborted) onPersistAbort();
        else controller.signal.addEventListener("abort", onPersistAbort, { once: true });
      });
      const persistWork = (async () => {
        let response: Response | undefined;
        let started = 0;
        let failure: unknown;
        try {
          await opfsStore(variant).persist(
            fileIdentity(file),
            file.size,
            async () => {
              if (callEpoch !== cacheEpoch) {
                throw abortError();
              }
              started = performance.now();
              response = await fetchRetrying(url.href, {
                credentials: "same-origin",
                cache: "no-store",
                signal: controller.signal,
                headers: fileHeaders(options, file.etag),
              });
              noteDirectRead(baseUrl, file.key, response);
              if (callEpoch !== cacheEpoch) {
                await response.body?.cancel();
                throw abortError();
              }
              if (file.etag && response.headers.get("etag") !== file.etag) {
                await response.body?.cancel();
                throw new Error(`Immutable file identity changed: ${file.key}`);
              }
              return response;
            },
            controller.signal,
          );
          if (callEpoch !== cacheEpoch) {
            throw abortError();
          }
          const cache = await getFileCache();
          if (callEpoch !== cacheEpoch || controller.signal.aborted) throw abortError();
          if (cache) {
            await cache.delete(cacheUrl).catch(async (error) => {
              const estimate = await storageEstimate();
              if (callEpoch !== cacheEpoch) return;
              await recordStoreError({
                at: Date.now(), cache: CACHE_NAME, key: file.key, bytes: file.size,
                message: describeError(error), ...estimate,
              });
            });
          }
          if (callEpoch !== cacheEpoch || controller.signal.aborted) throw abortError();
          return { downloaded: response !== undefined };
        } catch (error) {
          failure = error;
          throw error;
        } finally {
          if (response && callEpoch === cacheEpoch) {
            const vcpuMs = parseVcpuMsHeader(response.headers);
            const cdn = response.headers.get("x-fla-cdn-cache");
            const cdnHit = isCdnHit(cdn);
            const via = routeVia(cdn, vcpuMs);
            const directCdn = via === "cdn";
            if (limits.foldFileTelemetry && !directCdn) {
              folded.requests++;
              if (vcpuMs !== null) folded.vcpuMs += vcpuMs;
            }
            const pageLoadId = options?.getPageLoadId?.();
            options?.onApiCall?.({
              source: cdnHit
                ? "CDN Cache"
                : directCdn
                  ? "FOS S3"
                  : "Compute API",
              via,
              method: "GET",
              path,
              status: response.status,
              duration_ms: Math.round(performance.now() - started),
              bytes: failure ? null : file.size,
              vcpu_ms: vcpuMs,
              cache: cdnHit ? "cdn" : "miss",
              error: failure ? describeError(failure) : null,
              endpoint: "GET /api/file",
              server_timing: parseServerTiming(response.headers.get("server-timing")),
              page_load_id: pageLoadId,
            });
            emitDebugSubCalls(
              response,
              "GET /api/file",
              pageLoadId,
              options?.onApiCall,
            );
          }
        }
      })();
      persistWork.catch(() => {});
      try {
        return await Promise.race([persistWork, aborted]);
      } finally {
        activeRangeControllers.delete(controller);
        syncClosurePin();
        if (signal) signal.removeEventListener("abort", onCallerAbort);
        if (onPersistAbort) controller.signal.removeEventListener("abort", onPersistAbort);
      }
    },
    fetchJson: Object.assign(
      async (url: string, signal?: AbortSignal) => {
        signal?.throwIfAborted();
        if (options?.serviceId) {
          const scopedUrl = new URL(url, globalThis.location?.origin ?? "http://localhost");
          scopedUrl.searchParams.set("service_id", options.serviceId);
          url = `${scopedUrl.pathname}${scopedUrl.search}`;
        }
        const callEpoch = cacheEpoch;
        const endpointPath = url.split("?", 1)[0];
        const jsonKey = JSON.stringify([
          fileOwnerScope(options) ?? null,
          Boolean(options?.debugResponses?.()),
          url,
          endpointPath === "/api/files" ? catalogReadIdentity(instance.fetchJson) : null,
        ]);
        const existing = inFlightJson.get(jsonKey);
        if (existing && !existing.controller.signal.aborted) {
          return waitShared(existing, signal);
        }
        const headers = buildRequestHeaders(options);
        const pageLoadId = options?.getPageLoadId?.();
        const endpoint = `GET ${endpointPath}`;
        const retryDelays =
          limits.catalog503RetryDelays ?? CATALOG_503_RETRY_DELAYS_MS;
        const controller = new AbortController();
        const entry: InFlightShared<unknown> = {
          controller,
          waiters: 0,
          complete: false,
          promise: (async () => {
            for (let attempt = 0; ; attempt += 1) {
              const start =
                typeof performance !== "undefined" ? performance.now() : Date.now();
              const noStore =
                url.includes("?") &&
                new URL(
                  url,
                  globalThis.location?.origin ?? "http://localhost",
                ).searchParams.get("fresh") === "1";
              const response = await fetchRetrying(baseUrl + url, {
                credentials: "same-origin",
                ...(headers ? { headers } : {}),
                ...(noStore ? { cache: "no-store" as const } : {}),
                signal: controller.signal,
              });
              const end =
                typeof performance !== "undefined" ? performance.now() : Date.now();
              const durationMs = Math.max(0, Math.round(end - start));
              const vcpuMs = parseVcpuMsHeader(response?.headers);
              options?.onApiCall?.({
                source: "Compute API",
                via: "compute",
                method: "GET",
                path: url,
                status: response?.status ?? null,
                duration_ms: durationMs,
                vcpu_ms: vcpuMs,
                endpoint,
                server_timing: parseServerTiming(
                  response?.headers?.get?.("server-timing"),
                ),
                page_load_id: pageLoadId,
              });
              emitDebugSubCalls(response, endpoint, pageLoadId, options?.onApiCall);
              if (callEpoch !== cacheEpoch) {
                throw controller.signal.reason ??
                  abortError();
              }
              if (!response.ok) {
                let code: string | undefined;
                if (response.status === 409 || response.status === 503) {
                  try {
                    const body = (await manifestJson(response)) as {
                      code?: unknown;
                      error?: unknown;
                      detail?: unknown;
                    };
                    if (typeof body.code === "string") code = body.code;
                    else if (typeof body.error === "string") code = body.error;
                    else if (typeof body.detail === "string") code = body.detail;
                  } catch {
                  }
                }
                if (
                  isRetryableCatalog503(endpointPath, response.status, code) &&
                  !controller.signal.aborted &&
                  attempt < retryDelays.length
                ) {
                  await sleepWithAbort(retryDelays[attempt], controller.signal);
                  continue;
                }
                throw new ManifestRequestError(response.status, code);
              }
              return endpointPath === "/api/files"
                ? manifestJson(response)
                : response.json();
            }
          })().finally(() => {
            entry.complete = true;
            if (inFlightJson.get(jsonKey) === entry) {
              inFlightJson.delete(jsonKey);
            }
            syncClosurePin();
          }),
        };
        entry.promise.catch(() => {});
        inFlightJson.set(jsonKey, entry);
        syncClosurePin();
        return waitShared(entry, signal);
      },
      {
        manifestCacheScope: () =>
          dashboardManifestCacheScope(
            baseUrl,
            options?.serviceId,
            limits.cacheScope ?? dashboardCacheScope(),
          ),
      },
    ),
    async fetchRange(file, start, end, signal, priority) {
      file = { ...file };
      assertStrongFileRevision(file);
      if (!(Number.isSafeInteger(start) && Number.isSafeInteger(end) &&
          start >= 0 && end > start && (file.size <= 0 || end <= file.size)))
        throw new Error(`Range ${start}-${end} is outside ${file.key}`);
      signal?.throwIfAborted();
      const missingKey = missingScopeKey(options, file.key, file.etag);
      if (knownMissing(missingKey)) throw new MissingCloudFileError(file.key);
      const missingEpoch = knownMissingEpoch;
      const callEpoch = cacheEpoch;
      const rangeKey = JSON.stringify([
        fileOwnerScope(options) ?? null,
        file.key,
        file.etag ?? "",
        file.size,
        start,
        end,
      ]);
      const cachedRange = memoryRanges.get(rangeKey);
      if (cachedRange) {
        memoryRanges.delete(rangeKey);
        memoryRanges.set(rangeKey, cachedRange);
        return cachedRange.slice(0);
      }
      const existing = inFlightRanges.get(rangeKey);
      if (existing && !existing.controller.signal.aborted) {
        const bytes = await waitShared(existing, signal);
        return bytes.slice(0);
      }
      const controller = new AbortController();
      const path = fileDisplayPath(file.key);
      const headers = fileHeaders(options, file.etag, `bytes=${start}-${end - 1}`);
      const begin = performance.now();
      const reqPath = fileRequestPath(file.key);
      // Immutable byte ranges carry a strong ETag and Cache-Control: immutable on /api/file
      // and /fos/, so letting the HTTP cache store them shares 206 spans across main and worker.
      const immutableRange = Boolean(file.etag) && (reqPath.startsWith("/api/file?") || reqPath.startsWith("/fos/"));
      const entry: InFlightShared<ArrayBuffer> = {
        controller,
        waiters: 0,
        complete: false,
        promise: (async () => {
          const response = await fetchHttpRetrying(
            `${baseUrl}${reqPath}`,
            {
              credentials: "same-origin",
              ...(immutableRange ? {} : { cache: "no-store" as const }),
              signal: controller.signal,
              ...(priority ? { priority } : {}),
              ...(headers ? { headers } : {}),
            },
            limits.catalog503RetryDelays ?? CATALOG_503_RETRY_DELAYS_MS,
          );
          noteDirectRead(baseUrl, file.key, response);
          try {
            if (response.status === 404) {
              rememberMissing(missingKey, missingEpoch);
              throw new MissingCloudFileError(file.key);
            }
            const range = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(
              response.headers.get("content-range") ?? "",
            );
            if (
              response.status !== 206 ||
              !range ||
              Number(range[1]) !== start ||
              Number(range[2]) !== end - 1 ||
              (file.size > 0 && Number(range[3]) !== file.size)
            )
              throw new Error(
                `Range read of ${file.key} failed (${response.status}): the exact 206 Content-Range is required`,
              );
            if (file.etag && response.headers.get("etag") !== file.etag)
              throw new Error(`Immutable file identity changed: ${file.key}`);
            const bytes = await response.arrayBuffer();
            if (bytes.byteLength !== end - start)
              throw new Error(`Range read of ${file.key} returned ${bytes.byteLength} bytes, not ${end - start}`);
            if (callEpoch !== cacheEpoch) throw new Error("Cache cleared");
            if (bytes.byteLength > 0 && bytes.byteLength <= MAX_MEMORY_RANGE_ENTRY_BYTES) {
              const prev = memoryRanges.get(rangeKey);
              if (prev) {
                memoryRangeBytes -= prev.byteLength;
                memoryRanges.delete(rangeKey);
              }
              while (memoryRanges.size > 0 && memoryRangeBytes + bytes.byteLength > MAX_MEMORY_RANGE_BYTES) {
                const oldestKey = memoryRanges.keys().next().value;
                if (oldestKey === undefined) break;
                const oldest = memoryRanges.get(oldestKey);
                memoryRanges.delete(oldestKey);
                if (oldest) memoryRangeBytes -= oldest.byteLength;
              }
              memoryRanges.set(rangeKey, bytes.slice(0));
              memoryRangeBytes += bytes.byteLength;
            }
            const cdn = response.headers.get("x-fla-cdn-cache");
            const cdnHit = isCdnHit(cdn);
            const vcpuMs = parseVcpuMsHeader(response.headers);
            const via = routeVia(cdn, vcpuMs);
            const directCdn = via === "cdn";
            if (limits.foldFileTelemetry && !directCdn) {
              folded.requests += 1;
              if (vcpuMs !== null) folded.vcpuMs += vcpuMs;
            }
            options?.onApiCall?.({
              source: cdnHit ? "CDN Cache" : directCdn ? "FOS S3" : "Compute API",
              via,
              method: "GET",
              path,
              status: 206,
              duration_ms: Math.max(0, Math.round(performance.now() - begin)),
              vcpu_ms: vcpuMs,
              bytes: bytes.byteLength,
              cache: cdnHit ? "cdn" : "miss",
              endpoint: "GET /api/file",
              server_timing: parseServerTiming(response.headers.get("server-timing")),
              page_load_id: options?.getPageLoadId?.(),
            });
            return bytes;
          } finally {
            if (!response.bodyUsed) await response.body?.cancel();
          }
        })().finally(() => {
          entry.complete = true;
          if (inFlightRanges.get(rangeKey) === entry) {
            inFlightRanges.delete(rangeKey);
          }
          syncClosurePin();
        }),
      };
      entry.promise.catch(() => {});
      inFlightRanges.set(rangeKey, entry);
      syncClosurePin();
      const bytes = await waitShared(entry, signal);
      return bytes.slice(0);
    },
    async fetchFile(key, signal, mode) {
      const callEpoch = cacheEpoch;
      const expectedEtag = mode?.expectedEtag;
      assertStrongFileRevision({ key, etag: expectedEtag });
      const identity = revisionIdentity(mode);
      const transfer = Boolean(mode?.transfer);
      const reqPath = fileRequestPath(key);
      const path = fileDisplayPath(key);
      const pageLoadId = options?.getPageLoadId?.();
      const ownerScope = fileOwnerScope(options);
      const requestScope = fileMemoryIdentity(options, identity);
      const inMemory = memoryFiles.get(key);
      if (inMemory && memoryFileIdentities.get(key) === requestScope) {
        if (transfer) {
          memoryFiles.delete(key);
          memoryFileIdentities.delete(key);
          memoryFileBytes -= inMemory.byteLength;
        } else {
          rememberFile(key, inMemory, requestScope);
        }
        options?.onApiCall?.({
          source: "Browser Cache",
          method: "GET",
          path,
          status: 200,
          duration_ms: 0,
          bytes: inMemory.byteLength,
          cache: "browser",
          endpoint: "GET /api/file",
          page_load_id: pageLoadId,
        });
        return { bytes: inMemory.slice(0), cached: true, cdn: null };
      }
      const url = `${baseUrl}${reqPath}`;
      const cacheUrl = scopedCacheUrl(url, ownerScope, identity);
      signal?.throwIfAborted();
      const derivedTarget = derivedWholeTarget(key, mode, options);
      const memDerived = derivedTarget ? matchMemoryDerivedWhole(derivedTarget) : null;
      if (memDerived) {
        touchStoreIndex(key, memDerived.bytes.byteLength, { keepMaxBytes: true });
        options?.onApiCall?.({
          source: "Browser Cache",
          method: "GET",
          path,
          status: 200,
          duration_ms: 0,
          bytes: memDerived.bytes.byteLength,
          cache: "browser",
          endpoint: "GET /api/file",
          page_load_id: pageLoadId,
        });
        return { bytes: memDerived.bytes.slice(0), cached: true, cdn: null };
      }
      const missingKey = missingScopeKey(options, key, expectedEtag);
      if (knownMissing(missingKey)) throw new MissingCloudFileError(key);
      const missingEpoch = knownMissingEpoch;
      let inFlight = inFlightFiles.get(cacheUrl);
      const cached = inFlight !== undefined;
      if (!inFlight) {
        const entryEpoch = callEpoch;
        const controller = new AbortController();
        const entry: InFlightFile = {
          controller,
          promise: undefined as unknown as InFlightFile["promise"],
          waiters: 0,
          networkDone: false,
          complete: false,
        };
        const finish = () => {
          if (inFlightFiles.get(cacheUrl) !== entry) return;
          entry.complete = true;
          if (entry.waiters === 0) {
            inFlightFiles.delete(cacheUrl);
            syncClosurePin();
          }
        };
        entry.promise = Promise.resolve().then(async () => {
          const cacheStart =
            typeof performance !== "undefined" ? performance.now() : Date.now();
          try {
            if (entryEpoch !== cacheEpoch) {
              throw controller.signal.reason ?? abortError();
            }
            const cache = await getFileCache();
            if (entryEpoch !== cacheEpoch) {
              throw controller.signal.reason ?? abortError();
            }
            let hit = await cache?.match(cacheUrl, { ignoreVary: true });
            if (hit && expectedEtag && hit.headers.get("etag") !== expectedEtag) {
              await hit.body?.cancel();
              await cache?.delete(cacheUrl);
              hit = undefined;
            }
            if (hit) {
              const bytes = await hit.arrayBuffer();
              if (entryEpoch !== cacheEpoch) {
                throw controller.signal.reason ?? abortError();
              }
              touchStoreIndex(key, bytes.byteLength);
              const cacheEnd =
                typeof performance !== "undefined"
                  ? performance.now()
                  : Date.now();
              if (!transfer && entryEpoch === cacheEpoch) rememberFile(key, bytes, requestScope);
              options?.onApiCall?.({
                source: "Browser Cache",
                method: "GET",
                path,
                status: 200,
                duration_ms: Math.max(0, Math.round(cacheEnd - cacheStart)),
                bytes: bytes.byteLength,
                cache: "browser",
                endpoint: "GET /api/file",
                page_load_id: pageLoadId,
              });
              entry.networkDone = true;
              finish();
              return { bytes, cached: true, cdn: null };
            }
            if (cache && derivedTarget) {
              const derivedHit = await cache.match(derivedTarget.url);
              if (entryEpoch !== cacheEpoch) {
                await derivedHit?.body?.cancel();
                throw controller.signal.reason ?? abortError();
              }
              if (isValidDerivedWholeResponse(derivedHit, derivedTarget.size)) {
                const bytes = await derivedHit!.arrayBuffer();
                if (entryEpoch !== cacheEpoch) {
                  throw controller.signal.reason ?? abortError();
                }
                if (bytes.byteLength === derivedTarget.size) {
                  touchStoreIndex(key, bytes.byteLength, { keepMaxBytes: true });
                  if (bytes.byteLength <= MAX_MEMORY_DERIVED_ENTRY_BYTES) {
                    rememberDerived(derivedTarget.url, key, ownerScope, bytes.slice(0), "whole");
                  }
                  const cacheEnd =
                    typeof performance !== "undefined"
                      ? performance.now()
                      : Date.now();
                  options?.onApiCall?.({
                    source: "Browser Cache",
                    method: "GET",
                    path,
                    status: 200,
                    duration_ms: Math.max(0, Math.round(cacheEnd - cacheStart)),
                    bytes: bytes.byteLength,
                    cache: "browser",
                    endpoint: "GET /api/file",
                    page_load_id: pageLoadId,
                  });
                  entry.networkDone = true;
                  finish();
                  return { bytes, cached: true, cdn: null };
                }
              } else {
                await derivedHit?.body?.cancel();
              }
            }
            const headers = fileHeaders(options, expectedEtag);
            const start =
              typeof performance !== "undefined"
                ? performance.now()
                : Date.now();
            // CacheStorage is the only persistent copy; skip the HTTP cache,
            // which would otherwise keep a second one because /api/file is immutable.
            const response = await fetchHttpRetrying(
              url,
              {
                credentials: "same-origin",
                cache: "no-store",
                ...(headers ? { headers } : {}),
                ...(mode?.priority ? { priority: mode.priority } : {}),
                signal: controller.signal,
              },
              limits.catalog503RetryDelays ?? CATALOG_503_RETRY_DELAYS_MS,
            );
            noteDirectRead(baseUrl, key, response);
            if (!response.ok) {
              const end =
                typeof performance !== "undefined"
                  ? performance.now()
                  : Date.now();
              options?.onApiCall?.({
                source: "Compute API",
                method: "GET",
                path,
                status: response.status,
                duration_ms: Math.max(0, Math.round(end - start)),
                endpoint: "GET /api/file",
                server_timing: parseServerTiming(response.headers.get("server-timing")),
                page_load_id: pageLoadId,
              });
              if (response.status === 404) {
                rememberMissing(missingKey, missingEpoch);
                throw new MissingCloudFileError(key);
              }
              throw new Error(`File ${key} failed (${response.status})`);
            }
            const bytes = await response.arrayBuffer();
            if (entryEpoch !== cacheEpoch) {
              throw controller.signal.reason ?? abortError();
            }
            const end =
              typeof performance !== "undefined"
                ? performance.now()
                : Date.now();
            const cdn = response.headers.get("x-fla-cdn-cache");
            const cdnHit = isCdnHit(cdn);
            const vcpuMs = parseVcpuMsHeader(response.headers);
            const via = routeVia(cdn, vcpuMs);
            const directCdn = via === "cdn";
            if (limits.foldFileTelemetry && !directCdn) {
              folded.requests += 1;
              if (vcpuMs !== null) folded.vcpuMs += vcpuMs;
            }
            options?.onApiCall?.({
              source: cdnHit
                ? "CDN Cache"
                : directCdn
                  ? "FOS S3"
                  : "Compute API",
              via,
              method: "GET",
              path,
              status: response.status,
              duration_ms: Math.max(0, Math.round(end - start)),
              vcpu_ms: vcpuMs,
              bytes: bytes.byteLength,
              cache: cdnHit ? "cdn" : "miss",
              endpoint: "GET /api/file",
              server_timing: parseServerTiming(response.headers.get("server-timing")),
              page_load_id: pageLoadId,
            });
            emitDebugSubCalls(
              response,
              "GET /api/file",
              pageLoadId,
              options?.onApiCall,
            );
            if (expectedEtag && response.headers.get("etag") !== expectedEtag) {
              throw new Error(`Immutable file identity changed: ${key}`);
            }
            if (cache && entryEpoch === cacheEpoch) {
              const byteLength = bytes.byteLength;
              const persistence = store(
                CACHE_NAME,
                cache,
                cacheUrl,
                key,
                async () => ({
                  data: bytes.slice(0),
                  bytes: byteLength,
                  headers: response.headers,
                }),
                true,
                entryEpoch,
              );
              void persistence.then(finish, finish);
            } else {
              entry.networkDone = true;
              finish();
              return { bytes, cached: false, cdn };
            }
            entry.networkDone = true;
            return { bytes, cached: false, cdn };
          } catch (error) {
            entry.networkDone = true;
            finish();
            throw error;
          }
        });
        inFlightFiles.set(cacheUrl, entry);
        syncClosurePin();
        inFlight = entry;
      }
      const request = inFlight;
      request.waiters += 1;
      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        request.waiters -= 1;
        if (request.waiters === 0) {
          if (!request.networkDone) {
            if (inFlightFiles.get(cacheUrl) === request) {
              inFlightFiles.delete(cacheUrl);
            }
            request.controller.abort();
          }
          if (
            request.complete &&
            inFlightFiles.get(cacheUrl) === request
          ) {
            inFlightFiles.delete(cacheUrl);
          }
          syncClosurePin();
        }
      };
      let onAbort: (() => void) | undefined;
      const aborted =
        signal &&
        new Promise<never>((_, reject) => {
          onAbort = () => {
            release();
            reject(signal.reason);
          };
          signal.addEventListener("abort", onAbort, { once: true });
        });
      try {
        const network = await (aborted
          ? Promise.race([request.promise, aborted])
          : request.promise);
        if (callEpoch !== cacheEpoch) {
          throw abortError();
        }
        if (!transfer) rememberFile(key, network.bytes.slice(0), requestScope);
        return {
          bytes: network.bytes.slice(0),
          cached: cached || network.cached,
          cdn: network.cdn,
        };
      } finally {
        if (signal && onAbort) signal.removeEventListener("abort", onAbort);
        release();
      }
    },
    async hasFile(key, mode) {
      const expectedEtag = mode?.expectedEtag;
      assertStrongFileRevision({ key, etag: expectedEtag });
      const callEpoch = cacheEpoch;
      const identity = revisionIdentity(mode);
      const requestScope = fileMemoryIdentity(options, identity);
      if (
        memoryFiles.has(key) &&
        memoryFileIdentities.get(key) === requestScope
      ) return true;
      const derivedTarget = derivedWholeTarget(key, mode, options);
      if (derivedTarget && matchMemoryDerivedWhole(derivedTarget)) return true;
      try {
        if (callEpoch !== cacheEpoch) return false;
        const cache = await getFileCache();
        if (!cache || callEpoch !== cacheEpoch) return false;
        const url = `${baseUrl}${fileRequestPath(key)}`;
        const hit = await cache.match(
          scopedCacheUrl(url, fileOwnerScope(options), identity),
          { ignoreVary: true },
        );
        if (callEpoch !== cacheEpoch) {
          await hit?.body?.cancel();
          return false;
        }
        if (hit) {
          if (expectedEtag && hit.headers.get("etag") !== expectedEtag) {
            await hit.body?.cancel();
          } else {
            return true;
          }
        }
        if (!derivedTarget) return false;
        const derivedHit = await cache.match(derivedTarget.url);
        if (callEpoch !== cacheEpoch) {
          await derivedHit?.body?.cancel();
          return false;
        }
        const ok = isValidDerivedWholeResponse(derivedHit, derivedTarget.size);
        await derivedHit?.body?.cancel();
        return ok;
      } catch {
        return false;
      }
    },
    async readRollup(key, variant = "") {
      const callEpoch = cacheEpoch;
      const rollupScope = fileScope(options);
      const inMemory = memoryRollups.get(rollupMemoryKey(key, rollupScope));
      if (inMemory?.variant === variant) {
        if (callEpoch === cacheEpoch) {
          rememberRollup(key, inMemory.rollup, variant, inMemory.bytes, rollupScope);
        }
        return inMemory.rollup;
      }
      try {
        if (rollupScope) {
          if (callEpoch !== cacheEpoch) return null;
          const access = await opfsStore(`rollup:${rollupScope}:${variant}`).open(key);
          if (access) {
            try {
              if (callEpoch !== cacheEpoch) return null;
              const file = await access.handle.getFile();
              const decoded = await decodeRollup(
                new Uint8Array(await file.arrayBuffer()),
              );
              if (decoded && decoded.key === key && callEpoch === cacheEpoch) {
                rememberRollup(key, decoded, variant, undefined, rollupScope);
                return decoded;
              }
            } finally {
              access.release();
            }
          }
        }
        if (callEpoch !== cacheEpoch) return null;
        const cache = await getRollupCache();
        if (!cache || callEpoch !== cacheEpoch) return null;
        const hit = await cache.match(
          scopedCacheUrl(rollupCacheUrl(baseUrl, key, variant), rollupScope),
        );
        if (!hit || callEpoch !== cacheEpoch) {
          await hit?.body?.cancel();
          return null;
        }
        const decoded = await decodeRollup(
          new Uint8Array(await hit.arrayBuffer()),
        );
        if (!decoded || decoded.key !== key || callEpoch !== cacheEpoch) return null;
        rememberRollup(key, decoded, variant, undefined, rollupScope);
        return decoded;
      } catch {
        return null;
      }
    },
    async writeRollup(key, rollup, variant = "") {
      const callEpoch = cacheEpoch;
      if (callEpoch !== cacheEpoch) return;
      const rollupScope = fileScope(options);
      rememberRollup(key, rollup, variant, undefined, rollupScope);
      if (rollupScope) {
        const controller = new AbortController();
        activeRangeControllers.add(controller);
        syncClosurePin();
        const op = (async () => {
          try {
            const body = await encodeRollup(rollup);
            if (callEpoch !== cacheEpoch || controller.signal.aborted) return;
            await opfsStore(`rollup:${rollupScope}:${variant}`).persist(
              key,
              body.byteLength,
              async () => {
                if (callEpoch !== cacheEpoch || controller.signal.aborted) {
                  throw abortError();
                }
                return new Response(body as BodyInit);
              },
              controller.signal,
            );
          } catch {
            /* The OPFS store records genuine failures; memory remains usable. */
          }
        })();
        activeOpfsWrites.add(op);
        syncClosurePin();
        try {
          await op;
        } finally {
          activeRangeControllers.delete(controller);
          activeOpfsWrites.delete(op);
          syncClosurePin();
        }
        return;
      }
      if (callEpoch !== cacheEpoch) return;
      const cache = await getRollupCache().catch(() => null);
      if (!cache || callEpoch !== cacheEpoch) return;
      await store(
        ROLLUP_CACHE_NAME,
        cache,
        scopedCacheUrl(rollupCacheUrl(baseUrl, key, variant), rollupScope),
        key,
        async () => {
          const body = await encodeRollup(rollup);
          return {
            data: body as BodyInit,
            bytes: body.byteLength,
            headers: { "content-type": "application/octet-stream" },
          };
        },
        false,
        callEpoch,
      );
    },
    async beacon(body) {
      if (folded.requests > 0) {
        body = {
          ...body,
          compute_requests: folded.requests,
          vcpu_ms: folded.vcpuMs,
        };
        folded.requests = 0;
        folded.vcpuMs = 0;
      }
      try {
        const headers = buildRequestHeaders(options, {
          "content-type": "application/json",
        }) ?? { "content-type": "application/json" };
        await fetch(`${baseUrl}/api/telemetry/query`, {
          method: "POST",
          credentials: "same-origin",
          headers,
          body: JSON.stringify(body),
          keepalive: true,
        });
      } catch {
      }
    },
    async pruneCache(manifest, fromMs, toMs) {
      const callEpoch = cacheEpoch;
      if (callEpoch !== cacheEpoch) return;
      pinManifestStoreIndex([
        ...manifest.files.map((file) => file.key),
        ...(manifest.summaryFiles ?? []).map((file) => file.key),
      ]);
      if (pruning) return;
      pruning = true;
      try {
        const [fileCache, rollupCache] = await Promise.all([
          getFileCache(),
          getRollupCache(),
        ]);
        if (callEpoch !== cacheEpoch) return;
        for (const key of fileCache
          ? await pruneRequestCache(fileCache, manifest, fromMs, toMs, {
              scope: fileOwnerScope(options),
            })
          : []) {
          if (callEpoch !== cacheEpoch) return;
          const ownerScope = fileOwnerScope(options);
          if (fileMemoryIdentityOwnedBy(memoryFileIdentities.get(key), options)) {
            forgetFile(key, ownerScope);
          } else {
            forgetDerived(key, ownerScope);
          }
          forgetStoreIndex(key);
        }
        for (const key of rollupCache
          ? await pruneRequestCache(rollupCache, manifest, fromMs, toMs, {
              scope: fileScope(options),
            })
          : []) {
          if (callEpoch !== cacheEpoch) return;
          forgetRollup(key, fileScope(options));
        }
      } catch {
      } finally {
        pruning = false;
      }
    },
    clearMemoryCache() {
      clearClosureMemory();
    },
    drainPendingStores() {
      return closureHandle.drainStoreQueue();
    },
    };
    sourceKeepAlive.set(instance, closureHandle);
    return instance;
  };
  return sourceWith(defaultOptions);
}
