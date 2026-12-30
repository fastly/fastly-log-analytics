import { answerFromRollup } from "../rollup-answer";
import { clearSecurityRollupCache } from "../security-rollup";
import { createWorkerRpcHost } from "../worker-rpc";
import { getDuckDBEngine } from "./duckdb";
import {
  clearDashboardMemo,
  runDashboard,
  searchFieldValues,
  type DashboardResult,
  type EngineOptions,
  type RunProgress,
  type Scalar,
  type SearchFieldOptions,
} from "./engine";
import { captureCatalogCacheState, seedRawManifestRecent } from "./catalog-manifest";
import {
  clearManifestCache,
  invalidateManifestRecent,
  observeManifestCommit,
  type Manifest,
} from "./manifest";
import {
  clearRollupQueryCache,
  type PrefetchedRollupManifest,
  type RollupTelemetry,
} from "./rollup-query";
import { browserSource, type BrowserSourceCallEvent } from "./sources";

type RunMessage = {
  id: number;
  type: "run";
  options: Omit<EngineOptions, "signal" | "onProgress" | "now" | "wallNow">;
  pageLoadId?: string | null;
  reportApiCalls?: boolean;
  cacheScope?: string;
};

type SearchMessage = {
  id: number;
  type: "search";
  options: Omit<SearchFieldOptions, "signal" | "now">;
  pageLoadId?: string | null;
  reportApiCalls?: boolean;
  cacheScope?: string;
};

export type CatalogCommitEvent = {
  type: "ready" | "commit" | "resync";
  generation: number;
  manifest?: string | null;
};

type ControlMessage = {
  id: number;
  type: "prewarm" | "prewarmRollup" | "clearCache" | "catalogChanged";
  pageLoadId?: string | null;
  reportApiCalls?: boolean;
  cacheScope?: string;
  serviceId?: string;
  event?: CatalogCommitEvent;
};

type ExecuteSqlMessage = {
  id: number;
  type: "execute_sql";
  sql: string;
  params?: readonly unknown[];
};

type GetPresentColumnsMessage = {
  id: number;
  type: "get_present_columns";
  scopedKeys?: readonly string[];
};

type SyncRumFilesMessage = {
  id: number;
  type: "sync_rum_files";
  vitalsFiles: readonly {
    scopedKey?: string;
    key: string;
    bytes: ArrayBuffer;
  }[];
  errorFiles?: readonly {
    scopedKey?: string;
    key: string;
    bytes: ArrayBuffer;
  }[];
};

type RollupMessage = {
  id: number;
  type: "rollup";
  path: string;
  params: Record<string, unknown>;
  serviceId?: string;
  cacheScope?: string;
  reportTelemetry?: boolean;
  rawManifest?: Manifest;
  rollupManifest?: PrefetchedRollupManifest;
};

export type WorkerRequest =
  | RunMessage
  | RollupMessage
  | SearchMessage
  | ControlMessage
  | ExecuteSqlMessage
  | GetPresentColumnsMessage
  | SyncRumFilesMessage;

export type WorkerMessage =
  | { id: number; type: "progress"; progress: RunProgress }
  | { id: number; type: "apiCall"; call: BrowserSourceCallEvent }
  | { id: number; type: "result"; result: DashboardResult | null }
  | { id: number; type: "rollupResult"; result: unknown }
  | { id: number; type: "rawManifests"; manifests: Array<{ from: string; to: string; manifest: Manifest }> }
  | { id: number; type: "rollupTelemetry"; telemetry: RollupTelemetry }
  | {
      id: number;
      type: "searchResult";
      result: { value: Scalar; count: number }[];
    }
  | {
      id: number;
      type: "sqlResult";
      result: Record<string, unknown>[];
    }
  | {
      id: number;
      type: "sqlArrowResult";
      result: Uint8Array;
    }
  | {
      id: number;
      type: "presentColumnsResult";
      result: string[];
    }
  | { id: number; type: "error"; message: string };

// The page owns the cache scope (session + signed-in identity): a worker has no
// localStorage, so deriving it here would mint a fresh scope per worker and
// orphan every file persisted by the previous page load.
let sharedSource: ReturnType<typeof browserSource> | null = null;
let sharedScope: string | undefined;
const sourceForScope = (cacheScope: string | undefined) => {
  if (!sharedSource || sharedScope !== cacheScope) {
    sharedSource?.clearMemoryCache?.();
    sharedScope = cacheScope;
    sharedSource = browserSource(
      typeof self !== "undefined" && self.location ? self.location.origin : "",
      undefined,
      { foldFileTelemetry: true, cacheScope },
    );
  }
  return sharedSource;
};

// Summary reads use their own source, as the page's in-thread reads do: folded
// file telemetry is only flushed by a dashboard run's beacon, which a /network
// or /origin page never sends. The decoded summaries stay cached in this worker
// (`queryRollup`), so the page only ever receives the answer.
let rollupBase: ReturnType<typeof browserSource> | null = null;
let rollupScope: string | undefined;
const rollupSource = (cacheScope: string | undefined, serviceId: string | undefined) => {
  if (!rollupBase || rollupScope !== cacheScope) {
    rollupBase?.clearMemoryCache?.();
    rollupScope = cacheScope;
    rollupBase = browserSource(
      typeof self !== "undefined" && self.location ? self.location.origin : "",
      undefined,
      { cacheScope },
    );
  }
  const scoped = serviceId ? rollupBase.withOptions({ serviceId }) : rollupBase;
  // The page's `cloudFileSource` scope, so decoded summaries never cross services or identities.
  return { ...scoped, cacheScope: `${cacheScope}:${serviceId ?? ""}` };
};

const roundTelemetryMs = (ms: number) => Math.max(0, Math.round(ms * 10) / 10);

const mergeCountMap = <K extends string>(
  target: Partial<Record<K, number>> | undefined,
  source: Partial<Record<K, number>> | undefined,
): Partial<Record<K, number>> | undefined => {
  if (!source) return target;
  const next: Partial<Record<K, number>> = target ? { ...target } : {};
  for (const [key, value] of Object.entries(source) as [K, number | undefined][]) {
    if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) continue;
    next[key] = (next[key] ?? 0) + value;
  }
  return Object.keys(next).length > 0 ? next : target;
};

const createRollupTelemetryCollector = () => {
  let total: RollupTelemetry | null = null;
  const record = (sample: RollupTelemetry) => {
    const sampleCounts = mergeCountMap(undefined, sample.rejectedCounts);
    const sampleKinds = mergeCountMap(undefined, sample.rejectedKinds);
    if (!total) {
      total = {
        planMs: sample.planMs,
        cacheLookupMs: sample.cacheLookupMs,
        fetchWaitMs: sample.fetchWaitMs,
        decodeMs: sample.decodeMs,
        mergeMs: sample.mergeMs,
        replanCount: sample.replanCount,
        rejectedCount: sample.rejectedCount,
        rejectedReason: sample.rejectedReason,
        ...(sampleCounts ? { rejectedCounts: sampleCounts } : {}),
        ...(sampleKinds ? { rejectedKinds: sampleKinds } : {}),
      };
      return;
    }
    total.planMs = roundTelemetryMs(total.planMs + sample.planMs);
    total.cacheLookupMs = roundTelemetryMs(total.cacheLookupMs + sample.cacheLookupMs);
    total.fetchWaitMs = roundTelemetryMs(total.fetchWaitMs + sample.fetchWaitMs);
    total.decodeMs = roundTelemetryMs(total.decodeMs + sample.decodeMs);
    total.mergeMs = roundTelemetryMs(total.mergeMs + sample.mergeMs);
    total.replanCount += sample.replanCount;
    total.rejectedCount += sample.rejectedCount;
    total.rejectedReason ??= sample.rejectedReason;
    const nextCounts = mergeCountMap(total.rejectedCounts, sampleCounts);
    if (nextCounts) total.rejectedCounts = nextCounts;
    const nextKinds = mergeCountMap(total.rejectedKinds, sampleKinds);
    if (nextKinds) total.rejectedKinds = nextKinds;
  };
  return { record, snapshot: () => total };
};

self.onmessage = createWorkerRpcHost<WorkerRequest>(async (msg, ctx) => {
  if (msg.type === "prewarm") {
    await getDuckDBEngine().prewarm();
    ctx.post({ id: msg.id, type: "result", result: null });
    return;
  }
  if (msg.type === "prewarmRollup") {
    ctx.post({ id: msg.id, type: "result", result: null });
    return;
  }
  if (msg.type === "clearCache") {
    clearDashboardMemo();
    clearManifestCache();
    clearRollupQueryCache();
    clearSecurityRollupCache();
    sharedSource?.clearMemoryCache?.();
    rollupBase?.clearMemoryCache?.();
    await getDuckDBEngine().reset();
    ctx.post({ id: msg.id, type: "result", result: null });
    return;
  }
  if (msg.type === "catalogChanged") {
    if (msg.event) {
      const source = sourceForScope(msg.cacheScope ?? sharedScope).withOptions(
        msg.serviceId ? { serviceId: msg.serviceId } : undefined,
      );
      observeManifestCommit(source.fetchJson, msg.event);
      if (msg.event.type === "resync") {
        clearDashboardMemo();
      }
    } else {
      invalidateManifestRecent();
    }
    return;
  }
  if (msg.type === "execute_sql") {
    const engine = getDuckDBEngine();
    if (typeof engine.queryArrowIpc === "function") {
      const ipc = await engine.queryArrowIpc(msg.sql, msg.params ?? [], ctx.signal);
      const { toTransferableIpc } = await import("./arrow-ipc");
      const safeIpc = toTransferableIpc(ipc);
      ctx.post({ id: msg.id, type: "sqlArrowResult", result: safeIpc }, [safeIpc.buffer]);
      return;
    }
    const rows = await engine.executeSql(msg.sql, msg.params ?? [], ctx.signal);
    ctx.post({ id: msg.id, type: "sqlResult", result: rows });
    return;
  }
  if (msg.type === "get_present_columns") {
    const cols = await getDuckDBEngine().getPresentColumns(msg.scopedKeys);
    ctx.post({ id: msg.id, type: "presentColumnsResult", result: [...cols] });
    return;
  }
  if (msg.type === "rollup") {
    const collector = msg.reportTelemetry ? createRollupTelemetryCollector() : null;
    const baseSource = rollupSource(msg.cacheScope, msg.serviceId);
    if (msg.rollupManifest?.rawManifests?.length) {
      const expected = captureCatalogCacheState(baseSource.fetchJson);
      for (const entry of msg.rollupManifest.rawManifests) {
        seedRawManifestRecent(baseSource.fetchJson, entry.from, entry.to, entry.manifest, expected);
      }
    }
    const source = collector
      ? { ...baseSource, onRollupTelemetry: collector.record }
      : baseSource;
    const rawManifests: Array<{ from: string; to: string; manifest: Manifest }> = [];
    let result: unknown;
    try {
      result = await answerFromRollup(
        msg.path,
        msg.params,
        source,
        ctx.signal,
        {
          ...(msg.rawManifest ? { rawManifest: msg.rawManifest } : {}),
          ...(msg.rollupManifest ? { rollupManifest: msg.rollupManifest } : {}),
          onRawManifest: (entry) => rawManifests.push(entry),
        },
      );
    } finally {
      if (collector && !ctx.signal.aborted) {
        const telemetry = collector.snapshot();
        if (telemetry) {
          ctx.post({ id: msg.id, type: "rollupTelemetry", telemetry });
        }
      }
    }
    if (!ctx.signal.aborted) {
      await baseSource.drainPendingStores?.();
    }
    if (!ctx.signal.aborted && rawManifests.length > 0) {
      ctx.post({ id: msg.id, type: "rawManifests", manifests: rawManifests });
    }
    ctx.post({ id: msg.id, type: "rollupResult", result });
    return;
  }
  if (msg.type === "sync_rum_files") {
    await getDuckDBEngine().syncRumFiles(
      msg.vitalsFiles,
      msg.errorFiles ?? [],
      ctx.signal,
    );
    ctx.post({ id: msg.id, type: "result", result: null });
    return;
  }

  const source = sourceForScope(
    "cacheScope" in msg ? msg.cacheScope : sharedScope,
  ).withOptions({
    serviceId: "options" in msg ? msg.options.serviceId : undefined,
    getPageLoadId: () => msg.pageLoadId ?? "",
    onApiCall: msg.reportApiCalls
      ? (call: BrowserSourceCallEvent) =>
          ctx.post({ id: msg.id, type: "apiCall", call })
      : undefined,
  });

  if (msg.type === "run") {
    const result = await runDashboard(source, {
      ...msg.options,
      signal: ctx.signal,
      onProgress: (progress: RunProgress) =>
        ctx.post({ id: msg.id, type: "progress", progress }),
    });
    if (!ctx.signal.aborted) {
      await source.drainPendingStores?.();
    }
    ctx.post({ id: msg.id, type: "result", result });
  } else if (msg.type === "search") {
    const result = await searchFieldValues(source, {
      ...msg.options,
      signal: ctx.signal,
    });
    if (!ctx.signal.aborted) {
      await source.drainPendingStores?.();
    }
    ctx.post({ id: msg.id, type: "searchResult", result });
  }
});
