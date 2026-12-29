import { abortError } from "../abort";
import { getPageLoadId } from "@/lib/api";
import { useDebugStore } from "@/stores/filterStore";
import { BaseWorkerRpcClient } from "../worker-rpc";
import { beginCloudLoading } from "../loading-progress";
import { resetCloudMetadataCache } from "../metadata-cache";
import { resetRangeLoaderCache } from "../range-loader";
import { clearSecurityRollupCache } from "../security-rollup";
import {
  canObserveCloudWorker,
  captureCloudQueryContext,
  publishCloudWorkerTelemetry,
  type CloudQueryContext,
} from "../readiness";
import { clearCloudSessionKeys } from "../sessions";
import { resetOpsLogsClient } from "../telemetry/client";
import { clearOpsCaches } from "../telemetry/sources";
import { resetUsageSettingsCache } from "../usage/summary";
import { resetComputeBillingCache } from "../usage/computeUsage";
import { clearServiceStatsCache } from "../value-stats";
import { getDuckDBEngine, arrowTableToRows } from "./duckdb";
import {
  clearDashboardMemo,
  runDashboard as runInline,
  searchFieldValues as searchInline,
  type DashboardResult,
  type EngineOptions,
  type RunProgress,
  type Scalar,
  type SearchFieldOptions,
} from "./engine";
import type {
  CatalogCommitEvent,
  WorkerMessage,
  WorkerRequest,
} from "./engine.worker";
import type { DashboardFilter } from "./filters";
import {
  clearManifestCache,
  invalidateManifestRecent,
  type Manifest,
} from "./manifest";
import {
  captureCatalogCacheState,
  seedRawManifestRecent,
  type CatalogCacheState,
} from "./catalog-manifest";
import type { PrefetchedRollupManifest } from "./rollup-query";
import { clearRollupQueryCache } from "./rollup-query";
import {
  IDENTITY_CACHE_KEY,
  READY_CACHE_KEY,
  SESSION_CACHE_KEY,
  browserSource,
  clearRequestLogCaches,
  dashboardCacheIdentity,
  dashboardCacheScope,
  updateDashboardCacheIdentity,
  type BrowserSourceTelemetry,
} from "./sources";
import type { CardField, CustomField } from "./summaries";

function debugTelemetry(): BrowserSourceTelemetry {
  return {
    getPageLoadId: () => getPageLoadId() ?? "",
    onApiCall: (call) => {
      const state = useDebugStore.getState();
      if (state.apiCallsEnabled) state.addApiCall(call);
    },
  };
}

let inlineSource: ReturnType<typeof browserSource> | null = null;
const getInlineSource = () =>
  (inlineSource ??= browserSource(
    typeof window !== "undefined" ? window.location.origin : "",
    debugTelemetry(),
  ));

let persistRequested = false;

/** Best effort: persistent storage keeps OPFS and Cache Storage files out of eviction. */
function requestPersistentStorage(): void {
  if (persistRequested) return;
  persistRequested = true;
  void globalThis.navigator?.storage?.persist?.().catch(() => false);
}

class DashboardWorkerClient extends BaseWorkerRpcClient<WorkerMessage> {
  private readonly callbacks = new Map<
    number,
    {
      resolve: (val: unknown) => void;
      reject?: (err: Error) => void;
      onProgress?: (progress: RunProgress) => void;
      serviceId?: string | null;
      origin?: CloudQueryContext;
      manifestState?: CatalogCacheState;
    }
  >();

  constructor() {
    super(() => {
      requestPersistentStorage();
      return new Worker(new URL("./engine.worker.ts", import.meta.url), {
        type: "module",
      });
    });
  }

  private handleMessage = (msg: WorkerMessage) => {
    const cb = this.callbacks.get(msg.id);
    if (!cb) return;
    if (msg.type === "progress") {
      cb.onProgress?.(msg.progress);
      return;
    }
    if (msg.type === "apiCall") {
      const state = useDebugStore.getState();
      if (state.apiCallsEnabled) state.addApiCall(msg.call);
      return;
    }
    if (msg.type === "rawManifests") {
      if (cb.manifestState) {
        const base = getInlineSource();
        const fetchJson = cb.serviceId ? base.withOptions({ serviceId: cb.serviceId }).fetchJson : base.fetchJson;
        for (const entry of msg.manifests) {
          seedRawManifestRecent(fetchJson, entry.from, entry.to, entry.manifest, cb.manifestState);
        }
      }
      return;
    }
    if (msg.type === "rollupTelemetry") {
      publishCloudWorkerTelemetry(msg.telemetry, cb.serviceId ?? null, cb.origin);
      return;
    }
    if (msg.type === "sqlArrowResult") {
      if (this.finishJob(msg.id)) {
        import("apache-arrow")
          .then(({ tableFromIPC }) => {
            cb.resolve(arrowTableToRows(tableFromIPC(msg.result) as Parameters<typeof arrowTableToRows>[0]));
          })
          .catch((err) => {
            cb.reject?.(err instanceof Error ? err : new Error(String(err)));
          });
      }
      return;
    }
    if (
      msg.type === "result" ||
      msg.type === "rollupResult" ||
      msg.type === "searchResult" ||
      msg.type === "sqlResult" ||
      msg.type === "presentColumnsResult"
    ) {
      if (this.finishJob(msg.id)) {
        cb.resolve(msg.result);
      }
    }
  };

  async run(options: EngineOptions): Promise<DashboardResult> {
    const loading = beginCloudLoading("files");
    let success = false;
    try {
      const result = await this.runWithProgress({
        ...options,
        onProgress: (progress) => {
          loading.update({ progress });
          options.onProgress?.(progress);
        },
      });
      success = true;
      return result;
    } finally {
      loading.finish(success);
    }
  }

  private runWithProgress(options: EngineOptions): Promise<DashboardResult> {
    if (options.signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const worker = this.getWorker(this.handleMessage);
    if (!worker) {
      const source = getInlineSource().withOptions({
        ...debugTelemetry(),
        serviceId: options.serviceId,
      });
      return runInline(source, options);
    }

    const id = this.allocateId();
    const {
      signal,
      onProgress,
      now: _now,
      wallNow: _wallNow,
      ...serializable
    } = options;
    return new Promise<DashboardResult>((resolve, reject) => {
      this.callbacks.set(id, {
        resolve: resolve as (val: unknown) => void,
        onProgress,
      });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: "run",
        options: serializable,
        pageLoadId: getPageLoadId(),
        reportApiCalls: useDebugStore.getState().apiCallsEnabled,
        cacheScope: dashboardCacheScope(),
      };
      worker.postMessage(req);
    });
  }

  search(
    options: SearchFieldOptions,
    mode: "search" = "search",
  ): Promise<unknown> {
    if (options.signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const worker = this.getWorker(this.handleMessage);
    if (!worker) {
      const source = getInlineSource().withOptions({
        ...debugTelemetry(),
        serviceId: options.serviceId,
      });
      return searchInline(source, options);
    }

    const id = this.allocateId();
    const { signal, now: _now, ...serializable } = options;
    return new Promise((resolve, reject) => {
      this.callbacks.set(id, { resolve });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: mode,
        options: serializable,
        pageLoadId: getPageLoadId(),
        reportApiCalls: useDebugStore.getState().apiCallsEnabled,
        cacheScope: dashboardCacheScope(),
      };
      worker.postMessage(req);
    });
  }

  answerRollup(
    path: string,
    params: Record<string, unknown>,
    serviceId: string | undefined,
    signal?: AbortSignal,
    options?: { rawManifest?: Manifest; rollupManifest?: PrefetchedRollupManifest },
  ): Promise<unknown> | null {
    const worker = this.getWorker(this.handleMessage);
    if (!worker) return null;
    if (signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const id = this.allocateId();
    const observe = canObserveCloudWorker();
    const origin = observe ? captureCloudQueryContext() : undefined;
    const base = getInlineSource();
    const fetchJson = serviceId ? base.withOptions({ serviceId }).fetchJson : base.fetchJson;
    const manifestState = captureCatalogCacheState(fetchJson);
    return new Promise((resolve, reject) => {
      this.callbacks.set(id, {
        resolve,
        serviceId: serviceId ?? null,
        manifestState,
        ...(observe ? { origin } : {}),
      });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: "rollup",
        path,
        params,
        serviceId,
        cacheScope: dashboardCacheScope(),
        ...(observe ? { reportTelemetry: true } : {}),
        ...(options?.rawManifest ? { rawManifest: options.rawManifest } : {}),
        ...(options?.rollupManifest ? { rollupManifest: options.rollupManifest } : {}),
      };
      worker.postMessage(req);
    });
  }

  async executeSql<T = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
    signal?: AbortSignal,
  ): Promise<T[]> {
    const loading = beginCloudLoading("files");
    let success = false;
    try {
      const result = await this.executeSqlWithProgress<T>(sql, params, signal);
      success = true;
      return result;
    } finally {
      loading.finish(success);
    }
  }

  private executeSqlWithProgress<T = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
    signal?: AbortSignal,
  ): Promise<T[]> {
    if (signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const worker = this.getWorker(this.handleMessage);
    if (!worker) {
      return getDuckDBEngine().executeSql<T>(sql, params, signal);
    }
    const id = this.allocateId();
    return new Promise<T[]>((resolve, reject) => {
      this.callbacks.set(id, {
        resolve: resolve as (val: unknown) => void,
        reject,
      });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: "execute_sql",
        sql,
        params,
      };
      worker.postMessage(req);
    });
  }

  querySql<T = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
    signal?: AbortSignal,
  ): Promise<T[]> {
    return this.executeSql<T>(sql, params, signal);
  }

  async getPresentColumns(
    scopedKeys?: readonly string[],
    signal?: AbortSignal,
  ): Promise<Set<string>> {
    if (signal?.aborted) {
      throw abortError("Aborted");
    }
    const worker = this.getWorker(this.handleMessage);
    if (!worker) {
      return getDuckDBEngine().getPresentColumns(scopedKeys);
    }
    const id = this.allocateId();
    const cols = await new Promise<string[]>((resolve, reject) => {
      this.callbacks.set(id, {
        resolve: resolve as (val: unknown) => void,
        reject,
      });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: "get_present_columns",
        scopedKeys,
      };
      worker.postMessage(req);
    });
    return new Set(cols);
  }

  async syncRumFiles(
    vitalsFiles: readonly {
      scopedKey?: string;
      key: string;
      bytes: ArrayBuffer;
    }[],
    errorFiles: readonly {
      scopedKey?: string;
      key: string;
      bytes: ArrayBuffer;
    }[] = [],
    signal?: AbortSignal,
  ): Promise<void> {
    if (signal?.aborted) {
      throw abortError("Aborted");
    }
    const worker = this.getWorker(this.handleMessage);
    if (!worker) {
      return getDuckDBEngine().syncRumFiles(vitalsFiles, errorFiles, signal);
    }
    const id = this.allocateId();
    await new Promise<void>((resolve, reject) => {
      this.callbacks.set(id, {
        resolve: () => resolve(),
      });
      this.registerJob(id, worker, signal, reject, () => {
        this.callbacks.delete(id);
      });
      const req: WorkerRequest = {
        id,
        type: "sync_rum_files",
        vitalsFiles,
        errorFiles,
      };
      worker.postMessage(req);
    });
  }

  prewarm(): void {
    const worker = this.getWorker(this.handleMessage);
    if (!worker) return;
    const id = this.allocateId();
    worker.postMessage({ id, type: "prewarm" } satisfies WorkerRequest);
  }

  prewarmRollup(): void {
    const worker = this.getWorker(this.handleMessage);
    if (!worker) return;
    const id = this.allocateId();
    worker.postMessage({ id, type: "prewarmRollup" } satisfies WorkerRequest);
  }

  catalogChanged(
    event?: CatalogCommitEvent,
    serviceId?: string | null,
  ): void {
    const worker = this.getWorker(this.handleMessage);
    if (!worker) return;
    const id = this.allocateId();
    worker.postMessage({
      id,
      type: "catalogChanged",
      cacheScope: dashboardCacheScope(),
      ...(serviceId ? { serviceId } : {}),
      ...(event ? { event } : {}),
    } satisfies WorkerRequest);
  }
}

let rpcClient: DashboardWorkerClient | null = null;
const getClient = () => (rpcClient ??= new DashboardWorkerClient());
export { DashboardWorkerClient as DashboardDuckDBClient };

export function executeSql<T = Record<string, unknown>>(
  sql: string,
  params: readonly unknown[] = [],
  signal?: AbortSignal,
): Promise<T[]> {
  return getClient().executeSql<T>(sql, params, signal);
}

export const querySql = executeSql;

export function getPresentColumns(
  scopedKeys?: readonly string[],
  signal?: AbortSignal,
): Promise<Set<string>> {
  return getClient().getPresentColumns(scopedKeys, signal);
}

export function syncRumFiles(
  vitalsFiles: readonly {
    scopedKey?: string;
    key: string;
    bytes: ArrayBuffer;
  }[],
  errorFiles: readonly {
    scopedKey?: string;
    key: string;
    bytes: ArrayBuffer;
  }[] = [],
  signal?: AbortSignal,
): Promise<void> {
  return getClient().syncRumFiles(vitalsFiles, errorFiles, signal);
}

/**
 * Answers a Cloud summary read (`answerFromRollup`) in the dashboard engine
 * worker, so decoding and merging summaries never blocks the page. Returns
 * null where there is no Worker; the caller then answers in-thread.
 */
export function answerRollupInWorker(
  path: string,
  params: Record<string, unknown>,
  serviceId: string | undefined,
  signal?: AbortSignal,
  options?: { rawManifest?: Manifest; rollupManifest?: PrefetchedRollupManifest },
): Promise<unknown> | null {
  return getClient().answerRollup(path, params, serviceId, signal, options);
}

export function prewarmDuckDB(): void {
  getClient().prewarm();
}
export const prewarmDashboardEngine = prewarmDuckDB;

/** Spawns the dashboard worker module early for rollup reads without initializing DuckDB-WASM. */
export function prewarmRollupWorker(): void {
  getClient().prewarmRollup();
}

export type { CatalogCommitEvent };

type CatalogCommitListener = (event?: CatalogCommitEvent, serviceId?: string | null) => void;
const catalogCommitListeners = new Set<CatalogCommitListener>();

/** Subscribes to Cloud catalog manifest/file commit notifications; returns an unsubscribe callback. */
export function subscribeCatalogCommit(listener: CatalogCommitListener): () => void {
  catalogCommitListeners.add(listener);
  return () => {
    catalogCommitListeners.delete(listener);
  };
}

export function notifyDashboardCatalogChange(
  event?: CatalogCommitEvent,
  serviceId?: string | null,
): void {
  if (event?.type !== "ready") {
    invalidateManifestRecent();
  }
  rpcClient?.catalogChanged(event, serviceId);
  if (event?.type !== "ready") {
    for (const listener of [...catalogCommitListeners]) {
      try {
        listener(event, serviceId);
      } catch {
        /* isolate subscriber errors from dashboard worker notifications */
      }
    }
  }
}

type IdentityTransitionTarget = {
  kind: "clear" | "set";
  identity: string | null;
  syncStorage: boolean;
  assertCurrent?: () => void;
};

type QueuedIdentityTransition = {
  key: string;
  target: IdentityTransitionTarget;
  promise: Promise<void>;
};

let appliedTabIdentity: string | null = null;
let tabTransitioned = false;

function readyCacheIdentity(): string | null {
  try {
    return typeof localStorage === "undefined" ? null : localStorage.getItem(READY_CACHE_KEY);
  } catch {
    return null;
  }
}
let activeIdentityTransition: Promise<void> | null = null;
let queuedIdentityTransition: QueuedIdentityTransition | null = null;
let inFlightIdentityTransition: Promise<void> | null = null;
let registeredStorageWindow: EventTarget | null = null;
let guardedTransitionId = 0;
let identityInvalidationGeneration = 0;

export function dashboardIdentityInvalidationGeneration(): number {
  return identityInvalidationGeneration;
}

async function executeIdentityTransition(
  target: IdentityTransitionTarget,
): Promise<void> {
  target.assertCurrent?.();
  appliedTabIdentity = null;
  tabTransitioned = true;
  rpcClient?.terminate();
  rpcClient = null;
  resetOpsLogsClient();
  inlineSource = null;
  clearDashboardMemo();
  clearManifestCache();
  clearRollupQueryCache();
  clearSecurityRollupCache();
  resetRangeLoaderCache();
  clearCloudSessionKeys();
  resetCloudMetadataCache();
  resetUsageSettingsCache();
  resetComputeBillingCache();
  clearServiceStatsCache();
  import("@/stores/filterStore")
    .then(({ useDebugStore }) => {
      const store = useDebugStore.getState();
      store.clearQueries();
      store.clearApiCalls();
    })
    .catch(() => {});
  updateDashboardCacheIdentity(target.identity, {
    syncStorage: target.syncStorage,
  });
  const settled = await Promise.allSettled([
    getDuckDBEngine().reset(),
    clearRequestLogCaches(),
    clearOpsCaches(),
  ]);
  const failed = settled.find(
    (item): item is PromiseRejectedResult => item.status === "rejected",
  );
  if (failed) {
    throw failed.reason;
  }
  if (target.kind === "clear") {
    try {
      const [
        { useServiceStore, useSessionRoleStore, useDebugStore },
        { setActiveServiceCookie },
        { setLatestBootstrapActiveServiceId },
      ] = await Promise.all([
        import("@/stores/filterStore"),
        import("@/lib/utils"),
        import("@/lib/cloud-engine/bootstrap-scope"),
      ]);
      useSessionRoleStore.getState().setRole("analyst_masked");
      setLatestBootstrapActiveServiceId(null);
      useServiceStore.setState({ activeServiceId: null, services: [], isInitialized: false });
      useServiceStore.persist?.clearStorage?.();
      useDebugStore.setState({ enabled: false, apiCallsEnabled: false, queries: [], apiCalls: [] });
      useDebugStore.persist?.clearStorage?.();
      setActiveServiceCookie(null);
    } catch {
    }
  }
  appliedTabIdentity = target.kind === "clear" ? null : target.identity;
  if (target.kind === "set" && target.syncStorage && target.identity !== null
    && dashboardCacheIdentity() === target.identity) {
    try {
      localStorage.setItem(READY_CACHE_KEY, target.identity);
    } catch {
      /* Without the marker a new tab clears again, which is only slower. */
    }
  }
}

function runIdentityTransition(
  target: IdentityTransitionTarget,
): Promise<void> {
  ensureStorageListenerRegistered();
  const key =
    target.assertCurrent ? `guarded:${++guardedTransitionId}`
      : target.kind === "clear" ? "clear" : `set:${target.identity ?? ""}`;
  if (activeIdentityTransition === null && queuedIdentityTransition === null) {
    if (
      target.kind === "set" &&
      appliedTabIdentity === target.identity &&
      (!target.syncStorage || dashboardCacheIdentity() === target.identity)
    ) {
      return Promise.resolve();
    }
    // A new tab or reload holds nothing in memory yet. When the stored identity is the
    // target and the transition that set it finished clearing, the persisted caches are
    // already that identity's, so the tab adopts them instead of wiping them.
    if (
      target.kind === "set" &&
      target.identity !== null &&
      !tabTransitioned &&
      dashboardCacheIdentity() === target.identity &&
      readyCacheIdentity() === target.identity
    ) {
      tabTransitioned = true;
      appliedTabIdentity = target.identity;
      return Promise.resolve();
    }
    const current = executeIdentityTransition(target);
    activeIdentityTransition = current;
    inFlightIdentityTransition = current;
    void current.then(
      () => {
        if (activeIdentityTransition === current) {
          activeIdentityTransition = null;
        }
        if (inFlightIdentityTransition === current) {
          inFlightIdentityTransition = null;
        }
      },
      () => {
        if (activeIdentityTransition === current) {
          activeIdentityTransition = null;
        }
        if (inFlightIdentityTransition === current) {
          inFlightIdentityTransition = null;
        }
      },
    );
    return current;
  }
  if (queuedIdentityTransition !== null && queuedIdentityTransition.key === key) {
    queuedIdentityTransition.target.syncStorage =
      queuedIdentityTransition.target.syncStorage || target.syncStorage;
    return queuedIdentityTransition.promise;
  }
  const predecessor =
    queuedIdentityTransition !== null
      ? queuedIdentityTransition.promise
      : activeIdentityTransition!;
  const mutableTarget: IdentityTransitionTarget = { ...target };
  const chained = predecessor
    .catch(() => {})
    .then(() => {
      if (queuedIdentityTransition?.target === mutableTarget) {
        queuedIdentityTransition = null;
      }
      try {
        mutableTarget.assertCurrent?.();
      } catch (error) {
        if (inFlightIdentityTransition === chained) inFlightIdentityTransition = null;
        throw error;
      }
      if (
        mutableTarget.kind === "set" &&
        appliedTabIdentity === mutableTarget.identity &&
        (!mutableTarget.syncStorage || dashboardCacheIdentity() === mutableTarget.identity)
      ) {
        if (inFlightIdentityTransition === chained) inFlightIdentityTransition = null;
        return;
      }
      const exec = executeIdentityTransition(mutableTarget);
      activeIdentityTransition = exec;
      return exec.then(
        () => {
          if (activeIdentityTransition === exec) {
            activeIdentityTransition = null;
          }
          if (inFlightIdentityTransition === chained) {
            inFlightIdentityTransition = null;
          }
        },
        (err) => {
          if (activeIdentityTransition === exec) {
            activeIdentityTransition = null;
          }
          if (inFlightIdentityTransition === chained) {
            inFlightIdentityTransition = null;
          }
          throw err;
        },
      );
    });
  queuedIdentityTransition = { key, target: mutableTarget, promise: chained };
  inFlightIdentityTransition = chained;
  return chained;
}

function handleCrossTabStorageEvent(event: Event): void {
  const storageEvent = event as StorageEvent;
  if (
    storageEvent.storageArea !== null &&
    storageEvent.storageArea !== undefined &&
    typeof localStorage !== "undefined" &&
    storageEvent.storageArea !== localStorage
  ) {
    return;
  }
  if (storageEvent.key === null) {
    identityInvalidationGeneration += 1;
    void runIdentityTransition({
      kind: "clear",
      identity: null,
      syncStorage: false,
    });
    return;
  }
  if (storageEvent.key === IDENTITY_CACHE_KEY) {
    const next = storageEvent.newValue;
    if (next === null || next === "") {
      identityInvalidationGeneration += 1;
      void runIdentityTransition({
        kind: "clear",
        identity: null,
        syncStorage: false,
      });
    } else if (next !== appliedTabIdentity) {
      identityInvalidationGeneration += 1;
      void runIdentityTransition({
        kind: "set",
        identity: next,
        syncStorage: false,
      });
    }
    return;
  }
  if (storageEvent.key === SESSION_CACHE_KEY && storageEvent.newValue === null) {
    const currentStored = dashboardCacheIdentity();
    if (currentStored === null || currentStored === "") {
      identityInvalidationGeneration += 1;
      void runIdentityTransition({
        kind: "clear",
        identity: null,
        syncStorage: false,
      });
    } else if (currentStored !== appliedTabIdentity) {
      identityInvalidationGeneration += 1;
      void runIdentityTransition({
        kind: "set",
        identity: currentStored,
        syncStorage: false,
      });
    }
  }
}

function ensureStorageListenerRegistered(): void {
  if (
    typeof window === "undefined" ||
    typeof window.addEventListener !== "function"
  ) {
    return;
  }
  if (registeredStorageWindow === window) return;
  registeredStorageWindow = window;
  window.addEventListener("storage", handleCrossTabStorageEvent);
}

ensureStorageListenerRegistered();

export async function clearDashboardData(): Promise<void> {
  identityInvalidationGeneration += 1;
  await runIdentityTransition({
    kind: "clear",
    identity: null,
    syncStorage: true,
  });
}

export async function setDashboardCacheIdentity(
  identity: string,
  assertCurrent?: () => void,
): Promise<void> {
  assertCurrent?.();
  if (!assertCurrent && dashboardCacheIdentity() !== identity) identityInvalidationGeneration += 1;
  await runIdentityTransition({
    kind: "set",
    identity,
    syncStorage: true,
    assertCurrent,
  });
}

export function runDashboard(options: EngineOptions): Promise<DashboardResult> {
  return getClient().run(options);
}

export function runInWorker(
  options: Omit<EngineOptions, "customFields"> & {
    customFields?: readonly CustomField[] | readonly string[];
    interval?: unknown;
    metric?: unknown;
  },
  signal?: AbortSignal,
): Promise<DashboardResult>;
export function runInWorker(
  from: string,
  to: string,
  filters: DashboardFilter[],
  options?: {
    edgeOnly?: boolean;
    manifest?: Manifest;
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
    customFields?: readonly CustomField[];
  },
): Promise<DashboardResult>;
export function runInWorker(
  fromOrOptions:
    | string
    | (Omit<EngineOptions, "customFields"> & {
        customFields?: readonly CustomField[] | readonly string[];
      }),
  toOrSignal?: string | AbortSignal,
  filters?: DashboardFilter[],
  options: {
    edgeOnly?: boolean;
    manifest?: Manifest;
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
    customFields?: readonly CustomField[];
  } = {},
): Promise<DashboardResult> {
  if (typeof fromOrOptions === "object" && fromOrOptions !== null) {
    const customFields: CustomField[] | undefined =
      fromOrOptions.customFields?.map((f) =>
        typeof f === "string" ? { id: f, type: "string" as const } : f,
      );
    return runDashboard({
      ...fromOrOptions,
      customFields,
      signal:
        (toOrSignal instanceof AbortSignal ? toOrSignal : undefined) ??
        fromOrOptions.signal,
    });
  }
  return runDashboard({
    from: fromOrOptions,
    to: toOrSignal as string,
    filters,
    ...options,
  });
}

export function searchFieldValues(
  options: SearchFieldOptions,
): Promise<{ value: Scalar; count: number }[]> {
  return getClient().search(options, "search") as Promise<
    { value: Scalar; count: number }[]
  >;
}

export function searchFieldValuesInWorker(
  from: string,
  to: string,
  column: CardField,
  query: string,
  filters: DashboardFilter[],
  options: {
    edgeOnly?: boolean;
    manifest?: Manifest;
    limit?: number;
    signal?: AbortSignal;
    customFields?: readonly CustomField[];
    serviceId?: string;
  } = {},
): Promise<{ value: Scalar; count: number }[]> {
  return searchFieldValues({
    from,
    to,
    column,
    query,
    filters,
    ...options,
  });
}

export { clearRequestLogCaches, getStoreStats } from "./sources";
