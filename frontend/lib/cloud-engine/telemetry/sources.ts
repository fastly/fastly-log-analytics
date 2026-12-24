import { abortError } from "../abort";
import { isCdnHit } from "../dashboard/cdn-cache";
import { noteDirectRead } from "../direct-reads";
import { fetchHttpRetrying, HTTP_RETRY_DELAYS_MS } from "../fetch-retry";

const TRANSIENT_OPS_HTTP_STATUSES: ReadonlySet<number> = new Set([429, 502, 503, 504]);
import { parseServerTiming } from "../../call-timeline";
import {
  dashboardCacheIdentity,
  emitDebugSubCalls,
  fileDisplayPath,
  fileRequestPath,
  keyFromFileUrl,
  makeRoomForExternalStore,
  openCache,
  routeVia,
  type BrowserSourceOptions,
} from "../dashboard/sources";
import {
  currentStoreMetaEpoch,
  describeError,
  isQuotaExceededError,
  recordStoreError,
  storageEstimate,
} from "../dashboard/file-store";
import { createSharedRequests } from "../shared-request";
import {
  clearOpsDecodedCache,
  extractOpsDayDir,
  OpsRangeUnsupportedError,
} from "./decoded-cache";
import type { OpsSource } from "./engine";
import {
  deserializeFosDeletionsFold,
  deserializeIngestDayFold,
  deserializeIngestLifecycleFold,
  serializeFosDeletionsFold,
  serializeIngestDayFold,
  serializeIngestLifecycleFold,
} from "./ingest-lifecycle";

export const OPS_CACHE_PREFIX = "fla-ops-parquet-v1:";
export const OPS_FOLD_CACHE_PREFIX = "fla-ops-fold-v1:";

export const opsCacheName = (user: string, role: string) =>
  `${OPS_CACHE_PREFIX}${user}:${role}`;

export const opsFoldCacheName = (user: string, role: string) =>
  `${OPS_FOLD_CACHE_PREFIX}${user}:${role}`;

export type OpsIdentity = { user: string; role: string };

const KNOWN_IDENTITY_ROLES = new Set([
  "admin",
  "admin-no-pii",
  "analyst",
  "analyst-no-pii",
  "analyst_masked",
]);

const normalizeOpsRole = (role: string): string =>
  role === "analyst-no-pii" || role === "admin-no-pii" ? "analyst_masked" : role;

let activeUserId: string | null = null;
let activeUserRole: string | null = null;
let opsCacheEpoch = 0;
let volatileOpsScopeCounter = 0;
let volatileOpsScope = `volatile-ops-${++volatileOpsScopeCounter}`;
const activeOpsControllers = new Set<AbortController>();
const activeOpsWrites = new Set<Promise<unknown>>();

type OpsFileResult = {
  bytes: ArrayBuffer;
  cached: boolean;
  cdn?: string | null;
};

// Overlapping ops reads (e.g. 24h, 7d, and 30d windows on /usage) create separate
// browserOpsSource instances in the worker; share in-flight file fetches by epoch,
// cache partition, and URL so cold-cache files are downloaded once.
const sharedOpsFiles = createSharedRequests<OpsFileResult>();
const sharedOpsRanges = createSharedRequests<OpsFileResult>();

const OPS_RANGE_CACHE_MAX_BYTES = 16 * 1024 * 1024;
const OPS_RANGE_PERSIST_ENTRY_MAX_BYTES = 2 * 1024 * 1024;
const OPS_RANGE_PERSIST_MAX_ENTRIES = 256;
const OPS_RANGE_PRUNE_INTERVAL = 32;
const opsRangeCache = new Map<string, ArrayBuffer>();
let opsRangeCacheBytes = 0;
let persistedRangeWritesSincePrune = 0;

function getCachedOpsRange(key: string): ArrayBuffer | undefined {
  const hit = opsRangeCache.get(key);
  if (hit !== undefined) {
    opsRangeCache.delete(key);
    opsRangeCache.set(key, hit);
  }
  return hit;
}

function setCachedOpsRange(key: string, bytes: ArrayBuffer): void {
  if (bytes.byteLength > OPS_RANGE_CACHE_MAX_BYTES) return;
  const prev = opsRangeCache.get(key);
  if (prev) {
    opsRangeCacheBytes -= prev.byteLength;
    opsRangeCache.delete(key);
  }
  while (
    opsRangeCacheBytes + bytes.byteLength > OPS_RANGE_CACHE_MAX_BYTES &&
    opsRangeCache.size > 0
  ) {
    const oldest = opsRangeCache.entries().next().value as
      | [string, ArrayBuffer]
      | undefined;
    if (!oldest) break;
    opsRangeCache.delete(oldest[0]);
    opsRangeCacheBytes -= oldest[1].byteLength;
  }
  opsRangeCache.set(key, bytes);
  opsRangeCacheBytes += bytes.byteLength;
}

function clearOpsRangeCache(): void {
  opsRangeCache.clear();
  opsRangeCacheBytes = 0;
  persistedRangeWritesSincePrune = 0;
}

function deleteCachedOpsRangesForKey(name: string, url: string): void {
  for (const [key, bytes] of [...opsRangeCache.entries()]) {
    try {
      const parsed = JSON.parse(key) as [number, string, string];
      if (parsed[1] === name && parsed[2] === url) {
        opsRangeCache.delete(key);
        opsRangeCacheBytes -= bytes.byteLength;
      }
    } catch {
      // Skip malformed cache key.
    }
  }
}

async function prunePersistedOpsRanges(
  cache: Cache,
  baseUrl: string,
  callEpoch: number,
  signal: AbortSignal,
): Promise<void> {
  if (callEpoch !== opsCacheEpoch || signal.aborted) return;
  const prefix = `${baseUrl}/__fla_ops_range?`;
  const rangeKeys = (await cache.keys().catch(() => [])).filter((req) =>
    req.url.startsWith(prefix),
  );
  if (rangeKeys.length <= OPS_RANGE_PERSIST_MAX_ENTRIES) return;
  const excess = rangeKeys.length - OPS_RANGE_PERSIST_MAX_ENTRIES;
  for (let i = 0; i < excess; i++) {
    if (callEpoch !== opsCacheEpoch || signal.aborted) return;
    await cache.delete(rangeKeys[i].url).catch(() => {});
  }
}

async function putWithQuotaRecovery(params: {
  cache: Cache;
  cacheName: string;
  url: string;
  errorKey: string;
  bytes: number;
  buildResponse: () => Response;
  isCurrent: () => boolean;
  callMetaEpoch: number;
  onSuccess?: () => Promise<void>;
}): Promise<void> {
  const {
    cache,
    cacheName,
    url,
    errorKey,
    bytes,
    buildResponse,
    isCurrent,
    callMetaEpoch,
    onSuccess,
  } = params;
  let lastError: unknown;
  let wrote = false;
  try {
    await cache.put(url, buildResponse());
    wrote = true;
  } catch (error) {
    lastError = error;
    if (!isCurrent()) return;
    if (isQuotaExceededError(error)) {
      let evicted = 0;
      try {
        const room = await makeRoomForExternalStore(bytes);
        evicted = room.evicted;
      } catch (evictError) {
        lastError = new Error(
          `${describeError(error)} (eviction failed: ${describeError(evictError)})`,
        );
      }
      if (!isCurrent()) return;
      if (evicted > 0) {
        try {
          await cache.put(url, buildResponse());
          wrote = true;
        } catch (retryError) {
          lastError = retryError;
        }
      }
    }
  }
  if (wrote) {
    await onSuccess?.();
    return;
  }
  if (!isCurrent()) return;
  const estimate = await storageEstimate();
  if (!isCurrent()) return;
  await recordStoreError(
    {
      at: Date.now(),
      cache: cacheName,
      key: errorKey,
      bytes,
      message: describeError(lastError),
      usage: estimate.usage,
      quota: estimate.quota,
    },
    callMetaEpoch,
  );
}

const CONTENT_RANGE_RE = /^bytes (\d+)-(\d+)\/(\d+|\*)$/i;

/** The signed-in user whose session cookies the browser sends with ops reads. */
export const activeOpsUser = (): string | null => activeUserId;

export const currentOpsCacheEpoch = (): number => opsCacheEpoch;

export const currentVolatileOpsScope = (): string => volatileOpsScope;

export function assertOpsEpoch(
  entryOpsEpoch: number,
  signal?: AbortSignal,
): void {
  signal?.throwIfAborted();
  if (entryOpsEpoch !== opsCacheEpoch) {
    throw abortError();
  }
}

export function currentOpsIdentity(
  explicit?: { user?: string; role?: string } | null,
): OpsIdentity {
  const dashId = dashboardCacheIdentity();
  let dashUser: string | null = null;
  let dashRole: string | null = null;
  if (dashId && dashId !== "anonymous") {
    const sep = dashId.lastIndexOf(":");
    if (sep > 0) {
      const candidateRole = dashId.slice(sep + 1);
      if (KNOWN_IDENTITY_ROLES.has(candidateRole)) {
        dashUser = dashId.slice(0, sep);
        dashRole = normalizeOpsRole(candidateRole);
      } else {
        dashUser = dashId;
      }
    } else {
      dashUser = dashId;
    }
  }
  const rawExplicitUser =
    explicit?.user && explicit.user.trim().length > 0
      ? explicit.user.trim()
      : null;
  let explicitUser =
    rawExplicitUser && rawExplicitUser !== "anonymous"
      ? rawExplicitUser
      : null;
  let explicitRole =
    explicit?.role && explicit.role.trim().length > 0
      ? normalizeOpsRole(explicit.role.trim())
      : null;
  if (
    explicitUser &&
    explicitRole === null &&
    explicitUser !== activeUserId &&
    explicitUser !== dashUser
  ) {
    const sep = explicitUser.lastIndexOf(":");
    if (sep > 0) {
      const parsedRole = explicitUser.slice(sep + 1);
      if (KNOWN_IDENTITY_ROLES.has(parsedRole)) {
        const parsedUser = explicitUser.slice(0, sep);
        if (parsedUser === "anonymous") {
          explicitUser = null;
        } else {
          explicitUser = parsedUser;
          explicitRole = normalizeOpsRole(parsedRole);
        }
      }
    }
  }
  const user = explicitUser ?? activeUserId ?? dashUser ?? volatileOpsScope;
  const role =
    explicitRole ??
    (activeUserId !== null &&
    (explicitUser === null || explicitUser === activeUserId)
      ? activeUserRole
      : null) ??
    (explicitUser !== null
      ? explicitUser === dashUser
        ? dashRole
        : null
      : activeUserId === null || activeUserId === dashUser
        ? dashRole
        : null) ??
    "admin";
  return { user, role };
}

/** Deletes ops caches: all of them, or one user's (optionally keeping one partition). */
export async function clearOpsCaches(
  options: { user?: string; keep?: string } = {},
  assertCurrent?: () => void,
): Promise<void> {
  assertCurrent?.();
  if (!options.user) {
    activeUserId = null;
    activeUserRole = null;
  }
  const callEpoch = ++opsCacheEpoch;
  clearOpsDecodedCache();
  clearOpsRangeCache();
  volatileOpsScope = `volatile-ops-${++volatileOpsScopeCounter}`;
  for (const controller of activeOpsControllers) {
    controller.abort(abortError());
  }
  activeOpsControllers.clear();
  const pendingWrites = [...activeOpsWrites];
  if (pendingWrites.length > 0) {
    await Promise.allSettled(pendingWrites);
  }
  if (callEpoch !== opsCacheEpoch) return;
  assertCurrent?.();
  if (typeof caches === "undefined") return;
  const prefix = options.user
    ? `${OPS_CACHE_PREFIX}${options.user}:`
    : OPS_CACHE_PREFIX;
  const foldPrefix = options.user
    ? `${OPS_FOLD_CACHE_PREFIX}${options.user}:`
    : OPS_FOLD_CACHE_PREFIX;
  const keepFold =
    options.keep && options.keep.startsWith(OPS_CACHE_PREFIX)
      ? `${OPS_FOLD_CACHE_PREFIX}${options.keep.slice(OPS_CACHE_PREFIX.length)}`
      : undefined;
  if (!options.keep) {
    try {
      for (const name of await caches.keys()) {
        if (callEpoch !== opsCacheEpoch) return;
        assertCurrent?.();
        if (name.startsWith(prefix) || name.startsWith(foldPrefix)) {
          await caches.delete(name);
        }
      }
    } catch (error) {
      if (error instanceof DOMException && error.name === "AbortError") throw error;
    }
    return;
  }
  try {
    for (const name of await caches.keys()) {
      if (callEpoch !== opsCacheEpoch) return;
      assertCurrent?.();
      if (
        (name.startsWith(prefix) && name !== options.keep) ||
        (name.startsWith(foldPrefix) && name !== keepFold)
      ) {
        await caches.delete(name);
      }
    }
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") throw error;
  }
}

function dashboardRoleForUser(userId: string): string | null {
  const dashId = dashboardCacheIdentity();
  if (!dashId || dashId === "anonymous") return null;
  const sep = dashId.lastIndexOf(":");
  if (sep <= 0) return null;
  const candidate = dashId.slice(sep + 1);
  if (!KNOWN_IDENTITY_ROLES.has(candidate)) return null;
  return dashId.slice(0, sep) === userId ? normalizeOpsRole(candidate) : null;
}

export async function syncOpsCacheForSession(session: {
  userId?: string | null;
  role?: string | null;
  maskIps?: boolean;
  needsLogin?: boolean;
}, assertCurrent?: () => void): Promise<void> {
  assertCurrent?.();
  const nextUser = session.needsLogin ? null : (session.userId ?? null);
  const rawRole = session.needsLogin
    ? null
    : session.role && session.role.trim().length > 0
      ? session.role.trim()
      : null;
  const baseRole =
    nextUser === null
      ? null
      : (rawRole && KNOWN_IDENTITY_ROLES.has(rawRole)
          ? normalizeOpsRole(rawRole)
          : dashboardRoleForUser(nextUser)) ?? "analyst_masked";
  const nextRole =
    nextUser === null
      ? null
      : session.maskIps
        ? "analyst_masked"
        : baseRole;
  const effectivePrevRole =
    activeUserId !== null
      ? (activeUserRole ?? dashboardRoleForUser(activeUserId) ?? "analyst_masked")
      : null;
  const effectiveNextRole = nextUser !== null ? (nextRole ?? "analyst_masked") : null;
  const userChanged = activeUserId !== null && activeUserId !== nextUser;
  const roleChanged =
    activeUserId !== null &&
    nextUser !== null &&
    effectivePrevRole !== effectiveNextRole;
  const initialMismatch =
    activeUserId === null &&
    nextUser !== null &&
    dashboardRoleForUser(nextUser) !== effectiveNextRole;
  if (userChanged || roleChanged || initialMismatch || session.needsLogin) {
    await clearOpsCaches({}, assertCurrent);
  }
  assertCurrent?.();
  activeUserId = nextUser;
  activeUserRole = effectiveNextRole;
}

export function browserOpsSource(
  baseUrl: string,
  identityOrPageLoad?: OpsIdentity | (() => string | null),
  options?: BrowserSourceOptions,
): OpsSource {
  const explicitIdentity =
    typeof identityOrPageLoad === "object" && identityOrPageLoad !== null
      ? identityOrPageLoad
      : null;
  const identity = currentOpsIdentity(explicitIdentity);
  const resolvedOptions: BrowserSourceOptions | undefined =
    typeof identityOrPageLoad === "function"
      ? {
          ...options,
          getPageLoadId: () => identityOrPageLoad() ?? "",
        }
      : options;
  const name = opsCacheName(identity.user, identity.role);
  const foldName = opsFoldCacheName(identity.user, identity.role);
  const open = (callEpoch: number, aborted = false): Promise<Cache | null> =>
    callEpoch === opsCacheEpoch && !aborted
      ? openCache(name)
      : Promise.resolve(null);
  const openFold = (callEpoch: number, aborted = false): Promise<Cache | null> =>
    callEpoch === opsCacheEpoch && !aborted
      ? openCache(foldName)
      : Promise.resolve(null);
  const withService = (url: string) =>
    resolvedOptions?.serviceId && !/(?:[?&])service_id=/.test(url)
      ? `${url}${url.includes("?") ? "&" : "?"}service_id=${encodeURIComponent(resolvedOptions.serviceId)}`
      : url;
  const fileUrl = (key: string) => withService(`${baseUrl}${fileRequestPath(key)}`);
  const foldUrl = (key: string) =>
    withService(`${baseUrl}/__fla_ingest_fold?${new URLSearchParams({ v: "1", key })}`);
  const dayFoldUrl = (dir: string, mode: string) =>
    withService(`${baseUrl}/__fla_ingest_day_fold?${new URLSearchParams({ v: "1", dir, mode })}`);
  const fosDeletionsFoldUrl = (key: string, etag = "") => {
    const params = new URLSearchParams({ v: "1", key });
    if (etag) params.set("etag", etag);
    return withService(`${baseUrl}/__fla_fos_deletions_fold?${params}`);
  };
  const opsRangeUrl = (key: string, etag: string, start: number, end: number) =>
    withService(`${baseUrl}/__fla_ops_range?${new URLSearchParams({
      v: "1",
      key,
      etag,
      start: String(start),
      end: String(end),
    })}`);
  const readPersistedFold = async <T>(
    url: string,
    deserialize: (bytes: ArrayBuffer) => T | null,
    signal?: AbortSignal,
  ): Promise<T | null> => {
    signal?.throwIfAborted();
    const callEpoch = opsCacheEpoch;
    const cache = await openFold(callEpoch, signal?.aborted === true);
    if (!cache || callEpoch !== opsCacheEpoch || signal?.aborted) return null;
    const hit = await cache.match(url).catch(() => undefined);
    if (!hit || callEpoch !== opsCacheEpoch || signal?.aborted) return null;
    const bytes = await hit.arrayBuffer().catch(() => null);
    if (!bytes || callEpoch !== opsCacheEpoch || signal?.aborted) return null;
    return deserialize(bytes);
  };
  const writePersistedFold = async <T>(
    url: string,
    errorKey: string,
    fold: T,
    serialize: (value: T) => ArrayBuffer,
    signal?: AbortSignal,
  ): Promise<void> => {
    if (signal?.aborted) return;
    const callEpoch = opsCacheEpoch;
    const cache = await openFold(callEpoch, signal?.aborted === true);
    if (!cache || callEpoch !== opsCacheEpoch || signal?.aborted) return;
    let bytes: ArrayBuffer;
    try {
      bytes = serialize(fold);
    } catch {
      return;
    }
    const callMetaEpoch = currentStoreMetaEpoch();
    const writePromise = putWithQuotaRecovery({
      cache,
      cacheName: foldName,
      url,
      errorKey,
      bytes: bytes.byteLength,
      buildResponse: () =>
        new Response(bytes.slice(0), {
          headers: { "content-type": "application/json" },
        }),
      isCurrent: () =>
        callEpoch === opsCacheEpoch &&
        !signal?.aborted &&
        callMetaEpoch === currentStoreMetaEpoch(),
      callMetaEpoch,
    });
    activeOpsWrites.add(writePromise);
    writePromise.finally(() => activeOpsWrites.delete(writePromise));
    await writePromise;
  };
  const denied = async (response: Response) => {
    if (response.status === 401 || response.status === 403) {
      await clearOpsCaches({ user: identity.user });
    }
  };
  const buildRequestHeaders = () => {
    const headers: Record<string, string> = {};
    const pageLoadId = resolvedOptions?.getPageLoadId?.();
    if (pageLoadId) headers["X-Page-Load-ID"] = pageLoadId;
    if (resolvedOptions?.debugResponses?.()) headers["X-Debug-Responses"] = "1";
    return Object.keys(headers).length > 0 ? headers : undefined;
  };
  const withOpsController = async <T>(
    callerSignal: AbortSignal | undefined,
    work: (callEpoch: number, controller: AbortController) => Promise<T>,
  ): Promise<T> => {
    callerSignal?.throwIfAborted();
    const callEpoch = opsCacheEpoch;
    const controller = new AbortController();
    const onCallerAbort = () =>
      controller.abort(callerSignal?.reason ?? abortError());
    if (callerSignal) {
      callerSignal.addEventListener("abort", onCallerAbort, { once: true });
    }
    activeOpsControllers.add(controller);
    try {
      return await work(callEpoch, controller);
    } finally {
      callerSignal?.removeEventListener("abort", onCallerAbort);
      activeOpsControllers.delete(controller);
    }
  };
  const assertOpsActive = (
    callEpoch: number,
    controller: AbortController,
  ): void => {
    if (controller.signal.aborted) {
      throw controller.signal.reason ?? abortError();
    }
    if (callEpoch !== opsCacheEpoch) {
      throw abortError();
    }
  };
  const cacheScope = `${opsCacheEpoch}:${baseUrl}:${name}:${resolvedOptions?.serviceId ?? ""}`;
  return {
    cacheScope,
    async fetchJson(url, signal) {
      return withOpsController(signal, async (callEpoch, controller) => {
        const headers = buildRequestHeaders();
        const pageLoadId = resolvedOptions?.getPageLoadId?.();
        const start =
          typeof performance !== "undefined" ? performance.now() : Date.now();
        const response = await fetchHttpRetrying(withService(baseUrl + url), {
          credentials: "same-origin",
          ...(headers ? { headers } : {}),
          signal: controller.signal,
        }, HTTP_RETRY_DELAYS_MS, TRANSIENT_OPS_HTTP_STATUSES);
        assertOpsActive(callEpoch, controller);
        const end =
          typeof performance !== "undefined" ? performance.now() : Date.now();
        const endpoint = `GET ${url.split("?")[0]}`;
        const vcpuHeader = response?.headers?.get?.("x-fla-vcpu-ms");
        const vcpuMs =
          vcpuHeader != null && vcpuHeader !== "" ? Number(vcpuHeader) : null;
        resolvedOptions?.onApiCall?.({
          source: "Compute API",
          via: "compute",
          method: "GET",
          path: url,
          status: response?.status ?? null,
          duration_ms: Math.max(0, Math.round(end - start)),
          vcpu_ms: Number.isFinite(vcpuMs) ? vcpuMs : null,
          endpoint,
          server_timing: parseServerTiming(response?.headers?.get?.("server-timing")),
          page_load_id: pageLoadId,
        });
        emitDebugSubCalls(
          response,
          endpoint,
          pageLoadId,
          resolvedOptions?.onApiCall,
        );
        if (!response.ok) {
          await denied(response);
          const body = await response.json().catch(() => null);
          const detail = typeof body?.detail === "string" ? body.detail : null;
          throw new Error(
            detail
              ? `${detail} (${response.status})`
              : `Request failed (${response.status})`,
          );
        }
        const parsed = await response.json();
        assertOpsActive(callEpoch, controller);
        return parsed;
      });
    },
    async fetchFile(key, signal) {
      signal?.throwIfAborted();
      const entryEpoch = opsCacheEpoch;
      const url = fileUrl(key);
      const dedupKey = JSON.stringify([entryEpoch, name, url]);
      let started = false;
      const result = await sharedOpsFiles(
        dedupKey,
        (sharedSignal) => {
          started = true;
          return withOpsController(sharedSignal, async (callEpoch, controller) => {
            const path = fileDisplayPath(key);
            const pageLoadId = resolvedOptions?.getPageLoadId?.();
            const cacheStart =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            const cache = await open(callEpoch, controller.signal.aborted);
            assertOpsActive(callEpoch, controller);
            const hit =
              callEpoch === opsCacheEpoch && !controller.signal.aborted
                ? await cache?.match(url)
                : undefined;
            assertOpsActive(callEpoch, controller);
            if (hit) {
              const bytes = await hit.arrayBuffer();
              assertOpsActive(callEpoch, controller);
              const cacheEnd =
                typeof performance !== "undefined" ? performance.now() : Date.now();
              resolvedOptions?.onApiCall?.({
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
              return { bytes, cached: true };
            }
            const headers = buildRequestHeaders();
            const start =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            let onAbortRace!: () => void;
            const abortRace = new Promise<never>((_, reject) => {
              onAbortRace = () =>
                reject(controller.signal.reason ?? abortError());
              if (controller.signal.aborted) {
                onAbortRace();
                return;
              }
              controller.signal.addEventListener("abort", onAbortRace, {
                once: true,
              });
            });
            let response: Response;
            try {
              response = await Promise.race([
                fetchHttpRetrying(url, {
                  credentials: "same-origin",
                  cache: "no-store",
                  ...(headers ? { headers } : {}),
                  signal: controller.signal,
                }, HTTP_RETRY_DELAYS_MS, TRANSIENT_OPS_HTTP_STATUSES),
                abortRace,
              ]);
            } finally {
              controller.signal.removeEventListener("abort", onAbortRace);
            }
            noteDirectRead(baseUrl, key, response);
            assertOpsActive(callEpoch, controller);
            if (!response.ok) {
              const end =
                typeof performance !== "undefined" ? performance.now() : Date.now();
              resolvedOptions?.onApiCall?.({
                source: "Compute API",
                method: "GET",
                path,
                status: response.status,
                duration_ms: Math.max(0, Math.round(end - start)),
                endpoint: "GET /api/file",
                page_load_id: pageLoadId,
              });
              await denied(response);
              throw new Error(`File ${key} failed (${response.status})`);
            }
            const bytes = await response.arrayBuffer();
            assertOpsActive(callEpoch, controller);
            if (cache && callEpoch === opsCacheEpoch && !controller.signal.aborted) {
              const callMetaEpoch = currentStoreMetaEpoch();
              const cacheHeaders: Record<string, string> = {};
              const contentType = response.headers.get("content-type");
              if (contentType) cacheHeaders["content-type"] = contentType;
              const etag = response.headers.get("etag");
              if (etag) cacheHeaders.etag = etag;
              const writePromise = putWithQuotaRecovery({
                cache,
                cacheName: name,
                url,
                errorKey: key,
                bytes: bytes.byteLength,
                buildResponse: () =>
                  new Response(bytes.slice(0), {
                    status: 200,
                    headers: cacheHeaders,
                  }),
                isCurrent: () =>
                  callEpoch === opsCacheEpoch &&
                  !controller.signal.aborted &&
                  callMetaEpoch === currentStoreMetaEpoch(),
                callMetaEpoch,
              });
              activeOpsWrites.add(writePromise);
              writePromise.finally(() => activeOpsWrites.delete(writePromise));
              await writePromise;
            }
            assertOpsActive(callEpoch, controller);
            const end =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            const cdn = response.headers.get("x-fla-cdn-cache");
            const cdnHit = isCdnHit(cdn);
            const vcpuHeader = response?.headers?.get?.("x-fla-vcpu-ms");
            const rawVcpuMs =
              vcpuHeader != null && vcpuHeader !== "" ? Number(vcpuHeader) : null;
            const vcpuMs = Number.isFinite(rawVcpuMs) ? rawVcpuMs : null;
            const via = routeVia(cdn, vcpuMs);
            const directCdnMiss = via === "cdn";
            resolvedOptions?.onApiCall?.({
              source: cdnHit
                ? "CDN Cache"
                : directCdnMiss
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
              server_timing: parseServerTiming(response?.headers?.get?.("server-timing")),
              page_load_id: pageLoadId,
            });
            emitDebugSubCalls(
              response,
              "GET /api/file",
              pageLoadId,
              resolvedOptions?.onApiCall,
            );
            return {
              bytes,
              cached: false,
              cdn,
            };
          });
        },
        { signal },
      );
      assertOpsEpoch(entryEpoch, signal);
      if (!started) {
        return { bytes: result.bytes.slice(0), cached: true, cdn: null };
      }
      return result;
    },
    async fetchRange(file, start, end, signal) {
      signal?.throwIfAborted();
      if (
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start < 0 ||
        end <= start ||
        (file.size > 0 && end > file.size)
      ) {
        throw new OpsRangeUnsupportedError(
          `Invalid range ${start}-${end} for ${file.key}`,
        );
      }
      const entryEpoch = opsCacheEpoch;
      const url = fileUrl(file.key);
      const etag = file.etag ?? "";
      const dedupKey = JSON.stringify([entryEpoch, name, url, etag, start, end]);
      const rangeUrl = opsRangeUrl(file.key, etag, start, end);
      const memHit = getCachedOpsRange(dedupKey);
      if (memHit !== undefined) {
        return { bytes: memHit.slice(0), cached: true, cdn: null };
      }
      let started = false;
      const result = await sharedOpsRanges(
        dedupKey,
        (sharedSignal) => {
          started = true;
          return withOpsController(sharedSignal, async (callEpoch, controller) => {
            const path = fileDisplayPath(file.key);
            const pageLoadId = resolvedOptions?.getPageLoadId?.();
            const cacheStart =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            const cache = await open(callEpoch, controller.signal.aborted);
            assertOpsActive(callEpoch, controller);
            const hit =
              callEpoch === opsCacheEpoch && !controller.signal.aborted
                ? await cache?.match(url)
                : undefined;
            assertOpsActive(callEpoch, controller);
            if (hit) {
              const hitEtag = hit.headers.get("etag") ?? "";
              if (!etag || hitEtag === etag) {
                const fullBytes = await hit.arrayBuffer();
                assertOpsActive(callEpoch, controller);
                if (end <= fullBytes.byteLength) {
                  const bytes = fullBytes.slice(start, end);
                  const cacheEnd =
                    typeof performance !== "undefined" ? performance.now() : Date.now();
                  resolvedOptions?.onApiCall?.({
                    source: "Browser Cache",
                    method: "GET",
                    path,
                    status: 206,
                    duration_ms: Math.max(0, Math.round(cacheEnd - cacheStart)),
                    bytes: bytes.byteLength,
                    cache: "browser",
                    endpoint: "GET /api/file",
                    page_load_id: pageLoadId,
                  });
                  return { bytes, cached: true };
                }
              }
            }
            const foldCache = await openFold(callEpoch, controller.signal.aborted);
            assertOpsActive(callEpoch, controller);
            const rangeHit =
              callEpoch === opsCacheEpoch && !controller.signal.aborted
                ? await foldCache?.match(rangeUrl).catch(() => undefined)
                : undefined;
            assertOpsActive(callEpoch, controller);
            if (rangeHit) {
              const rangeBytes = await rangeHit.arrayBuffer().catch(() => null);
              assertOpsActive(callEpoch, controller);
              if (rangeBytes && rangeBytes.byteLength === end - start) {
                setCachedOpsRange(dedupKey, rangeBytes.slice(0));
                const cacheEnd =
                  typeof performance !== "undefined" ? performance.now() : Date.now();
                resolvedOptions?.onApiCall?.({
                  source: "Browser Cache",
                  method: "GET",
                  path,
                  status: 206,
                  duration_ms: Math.max(0, Math.round(cacheEnd - cacheStart)),
                  bytes: rangeBytes.byteLength,
                  cache: "browser",
                  endpoint: "GET /api/file",
                  page_load_id: pageLoadId,
                });
                return { bytes: rangeBytes, cached: true };
              }
            }
            const headers = {
              ...(buildRequestHeaders() ?? {}),
              Range: `bytes=${start}-${end - 1}`,
            };
            const reqStart =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            let onAbortRace!: () => void;
            const abortRace = new Promise<never>((_, reject) => {
              onAbortRace = () =>
                reject(controller.signal.reason ?? abortError());
              if (controller.signal.aborted) {
                onAbortRace();
                return;
              }
              controller.signal.addEventListener("abort", onAbortRace, {
                once: true,
              });
            });
            let response: Response;
            try {
              response = await Promise.race([
                fetchHttpRetrying(url, {
                  credentials: "same-origin",
                  cache: "no-store",
                  headers,
                  signal: controller.signal,
                }, HTTP_RETRY_DELAYS_MS, TRANSIENT_OPS_HTTP_STATUSES),
                abortRace,
              ]);
            } finally {
              controller.signal.removeEventListener("abort", onAbortRace);
            }
            noteDirectRead(baseUrl, file.key, response);
            assertOpsActive(callEpoch, controller);
            if (!response.ok) {
              const reqEnd =
                typeof performance !== "undefined" ? performance.now() : Date.now();
              resolvedOptions?.onApiCall?.({
                source: "Compute API",
                method: "GET",
                path,
                status: response.status,
                duration_ms: Math.max(0, Math.round(reqEnd - reqStart)),
                endpoint: "GET /api/file",
                page_load_id: pageLoadId,
              });
              await denied(response);
              throw new Error(`File ${file.key} failed (${response.status})`);
            }
            if (response.status !== 206) {
              throw new OpsRangeUnsupportedError(
                `File ${file.key} returned status ${response.status} for range request`,
              );
            }
            const contentRange = response.headers.get("content-range") ?? "";
            const match = CONTENT_RANGE_RE.exec(contentRange.trim());
            if (
              !match ||
              Number(match[1]) !== start ||
              Number(match[2]) !== end - 1 ||
              (match[3] !== "*" && file.size > 0 && Number(match[3]) !== file.size)
            ) {
              throw new OpsRangeUnsupportedError(
                `Unexpected Content-Range "${contentRange}" for ${file.key}`,
              );
            }
            const bytes = await response.arrayBuffer();
            assertOpsActive(callEpoch, controller);
            if (bytes.byteLength !== end - start) {
              throw new OpsRangeUnsupportedError(
                `Short range read for ${file.key}: expected ${end - start}, got ${bytes.byteLength}`,
              );
            }
            if (callEpoch === opsCacheEpoch && !controller.signal.aborted) {
              setCachedOpsRange(dedupKey, bytes.slice(0));
              if (
                foldCache &&
                bytes.byteLength <= OPS_RANGE_PERSIST_ENTRY_MAX_BYTES
              ) {
                const callMetaEpoch = currentStoreMetaEpoch();
                const rangeHeaders: Record<string, string> = {
                  "content-type": "application/octet-stream",
                };
                const respEtag = response.headers.get("etag") ?? etag;
                if (respEtag) rangeHeaders.etag = respEtag;
                const writePromise = putWithQuotaRecovery({
                  cache: foldCache,
                  cacheName: foldName,
                  url: rangeUrl,
                  errorKey: file.key,
                  bytes: bytes.byteLength,
                  buildResponse: () =>
                    new Response(bytes.slice(0), {
                      status: 200,
                      headers: rangeHeaders,
                    }),
                  isCurrent: () =>
                    callEpoch === opsCacheEpoch &&
                    !controller.signal.aborted &&
                    callMetaEpoch === currentStoreMetaEpoch(),
                  callMetaEpoch,
                  onSuccess: async () => {
                    persistedRangeWritesSincePrune += 1;
                    if (persistedRangeWritesSincePrune >= OPS_RANGE_PRUNE_INTERVAL) {
                      persistedRangeWritesSincePrune = 0;
                      await prunePersistedOpsRanges(
                        foldCache,
                        baseUrl,
                        callEpoch,
                        controller.signal,
                      );
                    }
                  },
                });
                activeOpsWrites.add(writePromise);
                writePromise.finally(() => activeOpsWrites.delete(writePromise));
                await writePromise;
                assertOpsActive(callEpoch, controller);
              }
            }
            const reqEnd =
              typeof performance !== "undefined" ? performance.now() : Date.now();
            const cdn = response.headers.get("x-fla-cdn-cache");
            const cdnHit = isCdnHit(cdn);
            const vcpuHeader = response?.headers?.get?.("x-fla-vcpu-ms");
            const rawVcpuMs =
              vcpuHeader != null && vcpuHeader !== "" ? Number(vcpuHeader) : null;
            const vcpuMs = Number.isFinite(rawVcpuMs) ? rawVcpuMs : null;
            const via = routeVia(cdn, vcpuMs);
            const directCdnMiss = via === "cdn";
            resolvedOptions?.onApiCall?.({
              source: cdnHit
                ? "CDN Cache"
                : directCdnMiss
                  ? "FOS S3"
                  : "Compute API",
              via,
              method: "GET",
              path,
              status: response.status,
              duration_ms: Math.max(0, Math.round(reqEnd - reqStart)),
              vcpu_ms: vcpuMs,
              bytes: bytes.byteLength,
              cache: cdnHit ? "cdn" : "miss",
              endpoint: "GET /api/file",
              server_timing: parseServerTiming(response?.headers?.get?.("server-timing")),
              page_load_id: pageLoadId,
            });
            emitDebugSubCalls(
              response,
              "GET /api/file",
              pageLoadId,
              resolvedOptions?.onApiCall,
            );
            return {
              bytes,
              cached: false,
              cdn,
            };
          });
        },
        { signal },
      );
      assertOpsEpoch(entryEpoch, signal);
      if (!started) {
        return { bytes: result.bytes.slice(0), cached: true, cdn: null };
      }
      return result;
    },
    readIngestFold(key, signal) {
      return readPersistedFold(foldUrl(key), deserializeIngestLifecycleFold, signal);
    },
    writeIngestFold(key, fold, signal) {
      return writePersistedFold(
        foldUrl(key),
        key,
        fold,
        serializeIngestLifecycleFold,
        signal,
      );
    },
    readIngestDayFold(dir, mode, expectedSig, signal) {
      return readPersistedFold(
        dayFoldUrl(dir, mode),
        (bytes) => deserializeIngestDayFold(bytes, expectedSig),
        signal,
      );
    },
    writeIngestDayFold(dir, mode, expectedSig, fold, signal) {
      return writePersistedFold(
        dayFoldUrl(dir, mode),
        `${dir}:${mode}`,
        fold,
        (value) => serializeIngestDayFold(expectedSig, value),
        signal,
      );
    },
    readFosDeletionsFold(key, signal, etag) {
      return readPersistedFold(
        fosDeletionsFoldUrl(key, etag),
        deserializeFosDeletionsFold,
        signal,
      );
    },
    writeFosDeletionsFold(key, fold, signal, etag) {
      return writePersistedFold(
        fosDeletionsFoldUrl(key, etag),
        key,
        fold,
        serializeFosDeletionsFold,
        signal,
      );
    },
    async cachedKeys() {
      const callEpoch = opsCacheEpoch;
      const cache = await open(callEpoch);
      if (!cache || callEpoch !== opsCacheEpoch) return [];
      return (await cache.keys()).map((request) =>
        keyFromFileUrl(request.url)!,
      );
    },
    async evict(key) {
      const callEpoch = opsCacheEpoch;
      const targetUrl = fileUrl(key);
      deleteCachedOpsRangesForKey(name, targetUrl);
      const foldCache = await openFold(callEpoch);
      const dayDir = extractOpsDayDir(key);
      const extraDeletes: Promise<unknown>[] = [];
      if (foldCache) {
        const rangePrefix = `${baseUrl}/__fla_ops_range?`;
        const fosFoldPrefix = `${baseUrl}/__fla_fos_deletions_fold?`;
        const foldKeys = await foldCache.keys().catch(() => []);
        for (const req of foldKeys) {
          if (
            !req.url.startsWith(rangePrefix) &&
            !req.url.startsWith(fosFoldPrefix)
          ) {
            continue;
          }
          try {
            if (new URL(req.url).searchParams.get("key") === key) {
              extraDeletes.push(foldCache.delete(req.url));
            }
          } catch {
            // Skip malformed cache entry URL.
          }
        }
      }
      await Promise.all([
        (await open(callEpoch))?.delete(fileUrl(key)),
        foldCache?.delete(foldUrl(key)),
        foldCache?.delete(foldUrl(`${key}\0raw-only`)),
        foldCache?.delete(foldUrl(`${key}\0raw-no-del`)),
        ...(dayDir
          ? ["full", "raw", "raw-no-del", "mixed"].map((mode) =>
              foldCache?.delete(dayFoldUrl(dayDir, mode)),
            )
          : []),
        foldCache?.delete(fosDeletionsFoldUrl(key)),
        ...extraDeletes,
      ]);
    },
  };
}
