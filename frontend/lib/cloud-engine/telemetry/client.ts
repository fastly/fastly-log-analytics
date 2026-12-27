import { abortError } from "../abort";
import { getPageLoadId } from "@/lib/api";
import { useDebugStore, type ApiCallEntry } from "@/stores/filterStore";
import { BaseWorkerRpcClient } from "../worker-rpc";
import { beginCloudLoading } from "../loading-progress";
import type { RunProgress } from "../dashboard/engine";
import { dashboardCacheIdentity } from "../dashboard/sources";
import type { IngestConvertedEntry } from "./ingest-lifecycle";
import {
  normalizeOpsColumns,
  prefetchLive as prefetchLiveInline,
  readFosDeletions as readFosDeletionsInline,
  readIngestLifecycle as readIngestLifecycleInline,
  readLogs as readLogsInline,
  type FosDeletionsResult,
  type IngestLifecycleResult,
  type LogResult,
  type LogsRange,
  type LogsResult,
  type OpsKind,
  type ReadFosDeletionsOptions,
  type ReadIngestLifecycleOptions,
  type ReadLogsOptions,
} from "./engine";
import {
  activeOpsUser,
  browserOpsSource,
  currentOpsCacheEpoch,
  currentOpsIdentity,
  type OpsIdentity,
} from "./sources";

type WorkerRequest =
  | {
      id: number;
      op?: "logs";
      options: Omit<ReadLogsOptions, "signal" | "onProgress">;
      pageLoadId: string | null;
      identity: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      op: "ingestLifecycle";
      options: Omit<ReadIngestLifecycleOptions, "signal" | "onProgress">;
      pageLoadId: string | null;
      identity: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      op: "fosDeletions";
      options: Omit<ReadFosDeletionsOptions, "signal" | "onProgress">;
      pageLoadId: string | null;
      identity: OpsIdentity;
      reportApiCalls?: boolean;
    }
  | {
      id: number;
      op: "prefetchLive";
      options: { kind: OpsKind; fromMs: number; serviceId?: string };
      pageLoadId: string | null;
      identity: OpsIdentity;
      reportApiCalls?: boolean;
    };

type WorkerResult = LogResult | IngestLifecycleResult | FosDeletionsResult | undefined;

type WorkerMessage =
  | { id: number; type: "result"; result: WorkerResult }
  | { id: number; type: "progress"; progress: RunProgress }
  | { id: number; type: "apiCall"; call: ApiCallEntry }
  | { id: number; type: "error"; message: string };

class OpsWorkerClient extends BaseWorkerRpcClient<WorkerMessage> {
  private readonly resolvers = new Map<
    number,
    (result: WorkerResult) => void
  >();
  private readonly progressCallbacks = new Map<number, (progress: RunProgress) => void>();

  constructor() {
    super(
      () =>
        new Worker(new URL("./engine.worker.ts", import.meta.url), {
          type: "module",
        }),
    );
  }

  private handleMessage = (msg: WorkerMessage) => {
    if (msg.type === "progress") {
      this.progressCallbacks.get(msg.id)?.(msg.progress);
      return;
    }
    if (msg.type === "apiCall") {
      const state = useDebugStore.getState();
      if (state.apiCallsEnabled) state.addApiCall(msg.call);
      return;
    }
    if (msg.type === "result") {
      const resolve = this.resolvers.get(msg.id);
      if (this.finishJob(msg.id)) {
        resolve?.(msg.result);
      }
    }
  };

  async run(options: ReadLogsOptions, identity: OpsIdentity): Promise<LogResult> {
    const loading = beginCloudLoading("listing");
    let success = false;
    try {
      const result = await this.runWithProgress(
        {
          ...options,
          onProgress: (progress) => {
            loading.update({ stage: "files", progress });
            options.onProgress?.(progress);
          },
        },
        identity,
      );
      success = true;
      return result;
    } finally {
      loading.finish(success);
    }
  }

  async runIngestLifecycle(
    options: ReadIngestLifecycleOptions,
    identity: OpsIdentity,
  ): Promise<IngestLifecycleResult> {
    return this.runFoldWithLoading(
      options,
      identity,
      (opts) => this.runFoldWithProgress("ingestLifecycle", opts, identity, readIngestLifecycleInline),
    );
  }

  async runFosDeletions(
    options: ReadFosDeletionsOptions,
    identity: OpsIdentity,
  ): Promise<FosDeletionsResult> {
    return this.runFoldWithLoading(
      options,
      identity,
      (opts) => this.runFoldWithProgress("fosDeletions", opts, identity, readFosDeletionsInline),
    );
  }

  runPrefetchLive(
    options: { kind: OpsKind; fromMs: number; serviceId?: string; signal?: AbortSignal },
    identity: OpsIdentity,
  ): Promise<void> {
    if (options.signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const worker = this.getWorker(this.handleMessage);
    const reportApiCalls = useDebugStore.getState().apiCallsEnabled;
    if (!worker) {
      return prefetchLiveInline(
        browserOpsSource(
          typeof window !== "undefined" ? window.location.origin : "",
          identity,
          {
            getPageLoadId: () => getPageLoadId() ?? "",
            serviceId: options.serviceId,
            onApiCall: reportApiCalls
              ? (call) => {
                  const state = useDebugStore.getState();
                  if (state.apiCallsEnabled) state.addApiCall(call);
                }
              : undefined,
          },
        ),
        options.kind,
        options.fromMs,
        options.signal,
      );
    }
    const id = this.allocateId();
    const { signal, ...serializable } = options;
    return new Promise<void>((resolve, reject) => {
      this.resolvers.set(id, () => resolve());
      this.registerJob(id, worker, signal, reject, () => {
        this.resolvers.delete(id);
      });
      const req: WorkerRequest = {
        id,
        op: "prefetchLive",
        options: serializable,
        pageLoadId: getPageLoadId(),
        identity,
        reportApiCalls,
      };
      worker.postMessage(req);
    });
  }

  private async runFoldWithLoading<TOptions extends { onProgress?: (progress: RunProgress) => void }, TResult>(
    options: TOptions,
    _identity: OpsIdentity,
    exec: (opts: TOptions) => Promise<TResult>,
  ): Promise<TResult> {
    const loading = beginCloudLoading("listing");
    let success = false;
    try {
      const result = await exec({
        ...options,
        onProgress: (progress: RunProgress) => {
          loading.update({ stage: "files", progress });
          options.onProgress?.(progress);
        },
      });
      success = true;
      return result;
    } finally {
      loading.finish(success);
    }
  }

  private runWithProgress(
    options: ReadLogsOptions,
    identity: OpsIdentity,
  ): Promise<LogResult> {
    return this.runFoldWithProgress(undefined, options, identity, readLogsInline);
  }

  private runFoldWithProgress<
    TOptions extends { signal?: AbortSignal; onProgress?: (progress: RunProgress) => void },
    TResult extends WorkerResult,
  >(
    op: "ingestLifecycle" | "fosDeletions" | undefined,
    options: TOptions,
    identity: OpsIdentity,
    inlineFn: (source: ReturnType<typeof browserOpsSource>, opts: TOptions) => Promise<TResult>,
  ): Promise<TResult> {
    if (options.signal?.aborted) {
      return Promise.reject(abortError("Aborted"));
    }
    const worker = this.getWorker(this.handleMessage);
    const reportApiCalls = useDebugStore.getState().apiCallsEnabled;
    if (!worker) {
      return inlineFn(
        browserOpsSource(
          typeof window !== "undefined" ? window.location.origin : "",
          identity,
          {
            getPageLoadId: () => getPageLoadId() ?? "",
            onApiCall: reportApiCalls
              ? (call) => {
                  const state = useDebugStore.getState();
                  if (state.apiCallsEnabled) state.addApiCall(call);
                }
              : undefined,
          },
        ),
        options,
      );
    }

    const id = this.allocateId();
    const { signal, onProgress, ...serializable } = options;
    return new Promise<TResult>((resolve, reject) => {
      this.resolvers.set(id, resolve as (result: WorkerResult) => void);
      if (onProgress) this.progressCallbacks.set(id, onProgress);
      this.registerJob(id, worker, signal, reject, () => {
        this.resolvers.delete(id);
        this.progressCallbacks.delete(id);
      });
      const req = {
        id,
        ...(op ? { op } : {}),
        options: serializable,
        pageLoadId: getPageLoadId(),
        identity,
        reportApiCalls,
      } as unknown as WorkerRequest;
      worker.postMessage(req);
    });
  }
}

let rpcClient: OpsWorkerClient | null = null;
const getClient = () => (rpcClient ??= new OpsWorkerClient());

const OPS_READ_TTL_MS = 15_000;
const MAX_SETTLED_OPS_READS = 32;

interface Waiter {
  onProgress?: (progress: RunProgress) => void;
}

interface InFlightOpsRead {
  scopeKey: string;
  from: string;
  to: string;
  fromMs: number;
  toMs: number;
  columns: ReadonlySet<string> | null;
  dedupe: boolean;
  sort: boolean;
  slim: boolean;
  startEpoch: number;
  controller: AbortController;
  waiters: Set<Waiter>;
  promise: Promise<LogsResult>;
}

interface SettledOpsRead {
  scopeKey: string;
  from: string;
  to: string;
  fromMs: number;
  toMs: number;
  columns: ReadonlySet<string> | null;
  dedupe: boolean;
  sort: boolean;
  slim: boolean;
  at: number;
  result: LogsResult;
}

function coversReadOptions(
  entry: { columns: ReadonlySet<string> | null; dedupe: boolean; sort: boolean; slim: boolean },
  reqColumns: readonly string[] | null,
  reqDedupe: boolean,
  reqSort: boolean,
  reqSlim: boolean,
): boolean {
  if (reqDedupe && !entry.dedupe) return false;
  if (reqSort && !entry.sort) return false;
  if (!reqSlim && entry.slim) return false;
  if (entry.columns === null) return true;
  if (reqColumns === null) return false;
  for (const col of reqColumns) {
    if (!entry.columns.has(col)) return false;
  }
  return true;
}

const inFlightOpsReads = new Set<InFlightOpsRead>();
const settledOpsReads = new Map<string, SettledOpsRead>();

interface InFlightFoldRead<T> {
  key: string;
  identityKey: string;
  from: string;
  to: string;
  fromMs: number;
  toMs: number;
  controller: AbortController;
  waiters: Set<Waiter>;
  promise: Promise<T>;
}

interface SettledFoldRead<T> {
  identityKey: string;
  from: string;
  to: string;
  fromMs: number;
  toMs: number;
  at: number;
  result: T;
}

const inFlightIngestLifecycle = new Map<string, InFlightFoldRead<IngestLifecycleResult>>();
const settledIngestLifecycle = new Map<string, SettledFoldRead<IngestLifecycleResult>>();
const inFlightFosDeletions = new Map<string, InFlightFoldRead<FosDeletionsResult>>();
const settledFosDeletions = new Map<string, SettledFoldRead<FosDeletionsResult>>();

export function resetOpsReadCache(): void {
  settledOpsReads.clear();
  settledIngestLifecycle.clear();
  settledFosDeletions.clear();
}

export function resetOpsLogsClient(): void {
  rpcClient?.terminate();
  rpcClient = null;
  inFlightOpsReads.clear();
  settledOpsReads.clear();
  inFlightIngestLifecycle.clear();
  settledIngestLifecycle.clear();
  inFlightFosDeletions.clear();
  settledFosDeletions.clear();
}

function sliceLogsResult(
  result: LogsResult,
  from: string,
  to: string,
  fromMs: number,
  toMs: number,
): LogsResult {
  if (result.from === from && result.to === to) return result;
  if (!Array.isArray(result.rows) || !Number.isFinite(fromMs) || !Number.isFinite(toMs)) {
    return result;
  }
  return {
    ...result,
    from,
    to,
    rows: result.rows.filter((row) => {
      const ts = Number(row.timestamp);
      return Number.isFinite(ts) ? ts >= fromMs && ts < toMs : true;
    }),
  };
}

function pruneSettledReads(now: number): void {
  for (const [key, entry] of settledOpsReads) {
    if (now - entry.at >= OPS_READ_TTL_MS) settledOpsReads.delete(key);
  }
}

function findCoveringSettled(
  scopeKey: string,
  from: string,
  to: string,
  fromMs: number,
  toMs: number,
  columns: readonly string[] | null,
  columnsKey: string,
  dedupe: boolean,
  sort: boolean,
  slim: boolean,
  exactRangeOnly: boolean,
): SettledOpsRead | null {
  const now = Date.now();
  pruneSettledReads(now);
  const exact = settledOpsReads.get(
    `${scopeKey}|${from}|${to}|${columnsKey}|${dedupe ? 1 : 0}|${sort ? 1 : 0}|${slim ? 1 : 0}`,
  );
  if (exact) return exact;
  if (exactRangeOnly || !Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs < fromMs) {
    return null;
  }
  let best: SettledOpsRead | null = null;
  let bestSpan = Number.POSITIVE_INFINITY;
  for (const entry of settledOpsReads.values()) {
    if (entry.scopeKey !== scopeKey) continue;
    if (!coversReadOptions(entry, columns, dedupe, sort, slim)) continue;
    if (!Number.isFinite(entry.fromMs) || !Number.isFinite(entry.toMs)) continue;
    if (entry.fromMs <= fromMs && entry.toMs >= toMs) {
      const span = entry.toMs - entry.fromMs;
      if (span < bestSpan || (span === bestSpan && best?.slim && !entry.slim)) {
        best = entry;
        bestSpan = span;
      }
    }
  }
  return best;
}

function findCoveringInFlight(
  scopeKey: string,
  from: string,
  to: string,
  fromMs: number,
  toMs: number,
  columns: readonly string[] | null,
  dedupe: boolean,
  sort: boolean,
  slim: boolean,
  exactRangeOnly: boolean,
): InFlightOpsRead | null {
  let best: InFlightOpsRead | null = null;
  let bestSpan = Number.POSITIVE_INFINITY;
  for (const entry of inFlightOpsReads) {
    if (entry.scopeKey !== scopeKey) continue;
    if (!coversReadOptions(entry, columns, dedupe, sort, slim)) continue;
    if (entry.from === from && entry.to === to) return entry;
    if (exactRangeOnly) continue;
    if (
      Number.isFinite(fromMs) &&
      Number.isFinite(toMs) &&
      toMs >= fromMs &&
      Number.isFinite(entry.fromMs) &&
      Number.isFinite(entry.toMs) &&
      entry.fromMs <= fromMs &&
      entry.toMs >= toMs
    ) {
      const span = entry.toMs - entry.fromMs;
      if (span < bestSpan || (span === bestSpan && best?.slim && !entry.slim)) {
        best = entry;
        bestSpan = span;
      }
    }
  }
  return best;
}

function attachToInFlight(
  entry: InFlightOpsRead,
  signal: AbortSignal | undefined,
  onProgress: ((progress: RunProgress) => void) | undefined,
): Promise<LogsResult> {
  if (signal?.aborted) return Promise.reject(abortError("Aborted"));
  const waiter: Waiter = { onProgress };
  entry.waiters.add(waiter);
  return new Promise<LogsResult>((resolve, reject) => {
    const cleanup = () => {
      entry.waiters.delete(waiter);
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      cleanup();
      if (entry.waiters.size === 0) {
        inFlightOpsReads.delete(entry);
        entry.controller.abort(signal?.reason ?? abortError("Aborted"));
      }
      reject(abortError("Aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    entry.promise.then(
      (res) => {
        cleanup();
        resolve(res);
      },
      (err) => {
        cleanup();
        reject(err);
      },
    );
  });
}

function startOpsRead(
  kind: OpsKind,
  from: string,
  to: string,
  fromMs: number,
  toMs: number,
  scopeKey: string,
  startEpoch: number,
  identity: OpsIdentity,
  signal: AbortSignal | undefined,
  onProgress: ((progress: RunProgress) => void) | undefined,
  latestCompleteSnapshotOnly: boolean | undefined,
  columns: string[] | null,
  columnsKey: string,
  rangeProject: boolean,
  dedupe: boolean,
  sort: boolean,
  slim: boolean,
  useFosBilling: boolean,
): Promise<LogsResult> {
  const controller = new AbortController();
  const waiters = new Set<Waiter>();
  const columnSet = columns ? new Set(columns) : null;
  const entry: InFlightOpsRead = {
    scopeKey,
    from,
    to,
    fromMs,
    toMs,
    columns: columnSet,
    dedupe,
    sort,
    slim,
    startEpoch,
    controller,
    waiters,
    promise: null as unknown as Promise<LogsResult>,
  };
  entry.promise = getClient()
    .run(
      {
        kind,
        from,
        to,
        signal: controller.signal,
        ...(latestCompleteSnapshotOnly
          ? { latestCompleteSnapshotOnly: true }
          : {}),
        ...(columns ? { columns } : {}),
        ...(rangeProject ? {} : { rangeProject: false }),
        ...(dedupe ? {} : { dedupe: false }),
        ...(sort ? {} : { sort: false }),
        ...(slim ? { slim: true } : {}),
        ...(useFosBilling ? { useFosBilling: true } : {}),
        onProgress: (progress) => {
          for (const waiter of waiters) {
            waiter.onProgress?.(progress);
          }
        },
      },
      identity,
    )
    .then((res) => {
      if (
        startEpoch === currentOpsCacheEpoch() &&
        res.liveTruncated !== true &&
        Number.isFinite(fromMs) &&
        Number.isFinite(toMs)
      ) {
        const settledKey = `${scopeKey}|${from}|${to}|${columnsKey}|${dedupe ? 1 : 0}|${sort ? 1 : 0}|${slim ? 1 : 0}`;
        settledOpsReads.delete(settledKey);
        if (settledOpsReads.size >= MAX_SETTLED_OPS_READS) {
          const oldest = settledOpsReads.keys().next().value;
          if (oldest !== undefined) settledOpsReads.delete(oldest);
        }
        settledOpsReads.set(settledKey, {
          scopeKey,
          from,
          to,
          fromMs,
          toMs,
          columns: columnSet,
          dedupe,
          sort,
          slim,
          at: Date.now(),
          result: res,
        });
      }
      return res;
    })
    .finally(() => {
      inFlightOpsReads.delete(entry);
    });
  inFlightOpsReads.add(entry);
  return attachToInFlight(entry, signal, onProgress);
}

// Several panels often ask for the same kind and overlapping ranges at once
// (e.g. 30d storage billing, 7d prefill, 24h summary, 1h last-sync); share one
// read when an in-flight or recently settled read covers the requested window.
async function sharedRead(
  {
    kind,
    from,
    to,
    signal,
    onProgress,
    latestCompleteSnapshotOnly,
    columns,
    rangeProject: rawRangeProject,
    dedupe: rawDedupe,
    sort: rawSort,
    slim: rawSlim,
    useFosBilling: rawUseFosBilling,
  }: ReadLogsOptions,
  scope: { user?: string; role?: string } = {},
): Promise<LogsResult> {
  if (signal?.aborted) throw abortError("Aborted");
  const identity = currentOpsIdentity(scope);
  const startEpoch = currentOpsCacheEpoch();
  const rangeProject = rawRangeProject !== false;
  const dedupe = rawDedupe !== false;
  const sort = rawSort !== false;
  const slim = rawSlim === true;
  const normalizedColumns = normalizeOpsColumns(columns, dedupe);
  const columnsKey = normalizedColumns ? normalizedColumns.join(",") : "*";
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const useFosBilling =
    kind === "fos_usage" &&
    rawUseFosBilling === true &&
    Number.isFinite(fromMs) &&
    Number.isFinite(toMs) &&
    toMs - fromMs > 2 * 86_400_000;
  const scopeKey = JSON.stringify([
    kind,
    identity.user,
    identity.role,
    activeOpsUser(),
    dashboardCacheIdentity(),
    startEpoch,
    // A later cutoff may have skipped the files needed by an earlier query.
    latestCompleteSnapshotOnly ? to : false,
    ...(useFosBilling ? ["fos-billing"] : []),
  ]);

  const settled = findCoveringSettled(
    scopeKey,
    from,
    to,
    fromMs,
    toMs,
    normalizedColumns,
    columnsKey,
    dedupe,
    sort,
    slim,
    useFosBilling,
  );
  if (settled) {
    return settled.from === from && settled.to === to
      ? settled.result
      : sliceLogsResult(settled.result, from, to, fromMs, toMs);
  }

  const inflight = findCoveringInFlight(
    scopeKey,
    from,
    to,
    fromMs,
    toMs,
    normalizedColumns,
    dedupe,
    sort,
    slim,
    useFosBilling,
  );
  if (inflight) {
    const res = await attachToInFlight(inflight, signal, onProgress);
    const isStrictSubset = inflight.from !== from || inflight.to !== to;
    if (isStrictSubset && res.liveTruncated === true) {
      return startOpsRead(
        kind,
        from,
        to,
        fromMs,
        toMs,
        scopeKey,
        startEpoch,
        identity,
        signal,
        onProgress,
        latestCompleteSnapshotOnly,
        normalizedColumns,
        columnsKey,
        rangeProject,
        dedupe,
        sort,
        slim,
        useFosBilling,
      );
    }
    return isStrictSubset
      ? sliceLogsResult(res, from, to, fromMs, toMs)
      : res;
  }

  return startOpsRead(
    kind,
    from,
    to,
    fromMs,
    toMs,
    scopeKey,
    startEpoch,
    identity,
    signal,
    onProgress,
    latestCompleteSnapshotOnly,
    normalizedColumns,
    columnsKey,
    rangeProject,
    dedupe,
    sort,
    slim,
    useFosBilling,
  );
}

export function readLogs(options: ReadLogsOptions): Promise<LogsResult>;
export function readLogs(
  kind: OpsKind,
  range: LogsRange,
  options?: {
    serviceId?: string;
    user?: string;
    role?: string;
    signal?: AbortSignal;
    latestCompleteSnapshotOnly?: boolean;
    columns?: readonly string[];
    rangeProject?: boolean;
    dedupe?: boolean;
    sort?: boolean;
    slim?: boolean;
    useFosBilling?: boolean;
  },
): Promise<LogsResult>;
export function readLogs(
  kindOrOptions: OpsKind | ReadLogsOptions,
  range?: LogsRange,
  options?: {
    serviceId?: string;
    user?: string;
    role?: string;
    signal?: AbortSignal;
    latestCompleteSnapshotOnly?: boolean;
    columns?: readonly string[];
    rangeProject?: boolean;
    dedupe?: boolean;
    sort?: boolean;
    slim?: boolean;
    useFosBilling?: boolean;
  },
): Promise<LogsResult> {
  if (typeof kindOrOptions === "string") {
    return sharedRead(
      {
        kind: kindOrOptions,
        from: range!.from,
        to: range!.to,
        serviceId: options?.serviceId,
        signal: options?.signal,
        latestCompleteSnapshotOnly: options?.latestCompleteSnapshotOnly,
        columns: options?.columns,
        rangeProject: options?.rangeProject,
        dedupe: options?.dedupe,
        sort: options?.sort,
        slim: options?.slim,
        useFosBilling: options?.useFosBilling,
      },
      { user: options?.user, role: options?.role },
    );
  }
  return sharedRead(kindOrOptions);
}

export const queryOpsLogs = readLogs;

function sharedFoldRead<T extends { liveTruncated?: boolean }>(params: {
  op: "ingestLifecycle" | "fosDeletions";
  range: LogsRange;
  extraKey: unknown[];
  options?: {
    user?: string;
    role?: string;
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
  };
  inFlight: Map<string, InFlightFoldRead<T>>;
  settled: Map<string, SettledFoldRead<T>>;
  exec: (signal: AbortSignal, onProgress: (progress: RunProgress) => void, identity: OpsIdentity) => Promise<T>;
}): Promise<T> {
  const { op, range, extraKey, options, inFlight, settled, exec } = params;
  const signal = options?.signal;
  if (signal?.aborted) return Promise.reject(abortError("Aborted"));
  const identity = currentOpsIdentity({
    user: options?.user,
    role: options?.role,
  });
  const startEpoch = currentOpsCacheEpoch();
  const identityKey = JSON.stringify([
    op,
    identity.user,
    identity.role,
    activeOpsUser(),
    dashboardCacheIdentity(),
    startEpoch,
  ]);
  const key = JSON.stringify([
    op,
    identity.user,
    identity.role,
    activeOpsUser(),
    dashboardCacheIdentity(),
    startEpoch,
    range.from,
    range.to,
    ...extraKey,
  ]);
  const fromMs = Date.parse(range.from);
  const toMs = Date.parse(range.to);
  const now = Date.now();
  for (const [k, entry] of settled) {
    if (now - entry.at >= OPS_READ_TTL_MS) settled.delete(k);
  }
  const hit = settled.get(key);
  if (hit) return Promise.resolve(hit.result);

  let entry = inFlight.get(key);
  if (!entry) {
    const controller = new AbortController();
    const waiters = new Set<Waiter>();
    entry = {
      key,
      identityKey,
      from: range.from,
      to: range.to,
      fromMs,
      toMs,
      controller,
      waiters,
      promise: null as unknown as Promise<T>,
    };
    const active = entry;
    active.promise = exec(
      controller.signal,
      (progress) => {
        for (const waiter of waiters) {
          waiter.onProgress?.(progress);
        }
      },
      identity,
    )
      .then((res) => {
        if (startEpoch === currentOpsCacheEpoch() && res.liveTruncated !== true) {
          settled.delete(key);
          if (settled.size >= MAX_SETTLED_OPS_READS) {
            const oldest = settled.keys().next().value;
            if (oldest !== undefined) settled.delete(oldest);
          }
          settled.set(key, {
            identityKey,
            from: range.from,
            to: range.to,
            fromMs,
            toMs,
            at: Date.now(),
            result: res,
          });
        }
        return res;
      })
      .finally(() => {
        if (inFlight.get(key) === active) {
          inFlight.delete(key);
        }
      });
    inFlight.set(key, active);
  }

  const waiter: Waiter = { onProgress: options?.onProgress };
  entry.waiters.add(waiter);
  const activeEntry = entry;
  return new Promise<T>((resolve, reject) => {
    const cleanup = () => {
      activeEntry.waiters.delete(waiter);
      signal?.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      cleanup();
      if (activeEntry.waiters.size === 0) {
        if (inFlight.get(activeEntry.key) === activeEntry) {
          inFlight.delete(activeEntry.key);
        }
        activeEntry.controller.abort(signal?.reason ?? abortError("Aborted"));
      }
      reject(abortError("Aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    activeEntry.promise.then(
      (res) => {
        cleanup();
        resolve(res);
      },
      (err) => {
        cleanup();
        reject(err);
      },
    );
  });
}

export function readIngestLifecycle(
  range: LogsRange,
  options?: {
    user?: string;
    role?: string;
    minimumBilledDays?: number;
    outputsFromMs?: number | null;
    deletedParquetSinceMs?: number | null;
    omitIntervals?: boolean;
    convertedOnly?: boolean;
    billingWindow?: { fromMs: number; toMs: number };
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
  },
): Promise<IngestLifecycleResult> {
  const minimumBilledDays = options?.minimumBilledDays ?? 30;
  const outputsFromMs =
    typeof options?.outputsFromMs === "number" && Number.isFinite(options.outputsFromMs)
      ? options.outputsFromMs
      : undefined;
  const deletedParquetSinceMs =
    typeof options?.deletedParquetSinceMs === "number" && Number.isFinite(options.deletedParquetSinceMs)
      ? options.deletedParquetSinceMs
      : undefined;
  const omitIntervals = options?.omitIntervals === true;
  const convertedOnly = options?.convertedOnly === true;
  const billingWindow =
    options?.billingWindow &&
    Number.isFinite(options.billingWindow.fromMs) &&
    Number.isFinite(options.billingWindow.toMs)
      ? { fromMs: options.billingWindow.fromMs, toMs: options.billingWindow.toMs }
      : undefined;
  return sharedFoldRead({
    op: "ingestLifecycle",
    range,
    extraKey: [
      minimumBilledDays,
      outputsFromMs ?? null,
      deletedParquetSinceMs ?? null,
      ...(omitIntervals || billingWindow
        ? [omitIntervals ? 1 : 0, billingWindow?.fromMs ?? null, billingWindow?.toMs ?? null]
        : []),
      ...(convertedOnly ? ["converted"] : []),
    ],
    options,
    inFlight: inFlightIngestLifecycle,
    settled: settledIngestLifecycle,
    exec: (signal, onProgress, identity) =>
      getClient().runIngestLifecycle(
        {
          from: range.from,
          to: range.to,
          minimumBilledDays,
          ...(outputsFromMs !== undefined ? { outputsFromMs } : {}),
          ...(deletedParquetSinceMs !== undefined ? { deletedParquetSinceMs } : {}),
          ...(omitIntervals ? { omitIntervals: true } : {}),
          ...(convertedOnly ? { convertedOnly: true } : {}),
          ...(billingWindow ? { billingWindow } : {}),
          signal,
          onProgress,
        },
        identity,
      ),
  });
}

/**
 * Reads converted/split file summaries for `range`, reusing any covering settled
 * or in-flight `ingestLifecycle` fold under the same identity/epoch regardless of
 * `outputsFromMs` or `minimumBilledDays` because only `convertedFiles` is returned.
 */
export async function readIngestConvertedFiles(
  range: LogsRange,
  options?: {
    user?: string;
    role?: string;
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
  },
): Promise<IngestConvertedEntry[]> {
  const signal = options?.signal;
  if (signal?.aborted) throw abortError("Aborted");
  const identity = currentOpsIdentity({
    user: options?.user,
    role: options?.role,
  });
  const startEpoch = currentOpsCacheEpoch();
  const identityKey = JSON.stringify([
    "ingestLifecycle",
    identity.user,
    identity.role,
    activeOpsUser(),
    dashboardCacheIdentity(),
    startEpoch,
  ]);
  const inventoryPrefix = JSON.stringify([
    "storage_inventory",
    identity.user,
    identity.role,
    activeOpsUser(),
    dashboardCacheIdentity(),
    startEpoch,
  ]).slice(0, -1);
  const fromMs = Date.parse(range.from);
  const toMs = Date.parse(range.to);
  const sliceConverted = (
    res: IngestLifecycleResult,
    exact: boolean,
  ): IngestConvertedEntry[] => {
    const files = res.convertedFiles ?? [];
    if (exact || !Number.isFinite(fromMs) || !Number.isFinite(toMs)) return files;
    return files.filter((file) => file.timestamp >= fromMs && file.timestamp < toMs);
  };
  const findCovering = ():
    | { kind: "settled"; entry: SettledFoldRead<IngestLifecycleResult>; exact: boolean }
    | { kind: "inFlight"; entry: InFlightFoldRead<IngestLifecycleResult>; exact: boolean }
    | null => {
    if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs < fromMs) {
      return null;
    }
    const now = Date.now();
    for (const [k, entry] of settledIngestLifecycle) {
      if (now - entry.at >= OPS_READ_TTL_MS) settledIngestLifecycle.delete(k);
    }
    let bestSettled: SettledFoldRead<IngestLifecycleResult> | null = null;
    let bestSettledSpan = Number.POSITIVE_INFINITY;
    for (const candidate of settledIngestLifecycle.values()) {
      if (candidate.identityKey !== identityKey) continue;
      if (!Number.isFinite(candidate.fromMs) || !Number.isFinite(candidate.toMs)) continue;
      if (candidate.fromMs <= fromMs && candidate.toMs >= toMs) {
        const exact = candidate.from === range.from && candidate.to === range.to;
        if (!exact && candidate.result.liveTruncated === true) continue;
        const span = candidate.toMs - candidate.fromMs;
        if (span < bestSettledSpan) {
          bestSettled = candidate;
          bestSettledSpan = span;
        }
      }
    }
    if (bestSettled) {
      return {
        kind: "settled",
        entry: bestSettled,
        exact: bestSettled.from === range.from && bestSettled.to === range.to,
      };
    }
    let bestInFlight: InFlightFoldRead<IngestLifecycleResult> | null = null;
    let bestInFlightSpan = Number.POSITIVE_INFINITY;
    for (const candidate of inFlightIngestLifecycle.values()) {
      if (candidate.identityKey !== identityKey) continue;
      if (!Number.isFinite(candidate.fromMs) || !Number.isFinite(candidate.toMs)) continue;
      if (candidate.fromMs <= fromMs && candidate.toMs >= toMs) {
        const span = candidate.toMs - candidate.fromMs;
        if (span < bestInFlightSpan) {
          bestInFlight = candidate;
          bestInFlightSpan = span;
        }
      }
    }
    if (bestInFlight) {
      return {
        kind: "inFlight",
        entry: bestInFlight,
        exact: bestInFlight.from === range.from && bestInFlight.to === range.to,
      };
    }
    return null;
  };

  let match = findCovering();
  if (!match) {
    const activeInventories = [...inFlightOpsReads].filter(
      (entry) => entry.startEpoch === startEpoch && entry.scopeKey.startsWith(inventoryPrefix),
    );
    if (activeInventories.length > 0) {
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => {
          signal?.removeEventListener("abort", onAbort);
          reject(abortError("Aborted"));
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        Promise.allSettled(activeInventories.map((entry) => entry.promise)).then(() => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        });
      });
      await Promise.resolve();
      if (signal?.aborted) throw abortError("Aborted");
      if (startEpoch === currentOpsCacheEpoch()) {
        match = findCovering();
      }
    }
  }

  if (match?.kind === "settled") {
    return sliceConverted(match.entry.result, match.exact);
  }
  if (match?.kind === "inFlight") {
    const activeEntry = match.entry;
    const waiter: Waiter = { onProgress: options?.onProgress };
    activeEntry.waiters.add(waiter);
    let res: IngestLifecycleResult;
    try {
      res = await new Promise<IngestLifecycleResult>((resolve, reject) => {
        const onAbort = () => {
          activeEntry.waiters.delete(waiter);
          signal?.removeEventListener("abort", onAbort);
          if (activeEntry.waiters.size === 0) {
            if (inFlightIngestLifecycle.get(activeEntry.key) === activeEntry) {
              inFlightIngestLifecycle.delete(activeEntry.key);
            }
            activeEntry.controller.abort(signal?.reason ?? abortError("Aborted"));
          }
          reject(abortError("Aborted"));
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        activeEntry.promise.then(
          (value) => {
            activeEntry.waiters.delete(waiter);
            signal?.removeEventListener("abort", onAbort);
            resolve(value);
          },
          (err) => {
            activeEntry.waiters.delete(waiter);
            signal?.removeEventListener("abort", onAbort);
            reject(err);
          },
        );
      });
    } catch (err) {
      activeEntry.waiters.delete(waiter);
      throw err;
    }
    if (!match.exact && res.liveTruncated === true) {
      const standalone = await readIngestLifecycle(range, {
        ...options,
        convertedOnly: true,
        outputsFromMs: Number.isFinite(toMs) ? toMs : undefined,
      });
      return standalone.convertedFiles ?? [];
    }
    return sliceConverted(res, match.exact);
  }

  const standalone = await readIngestLifecycle(range, {
    ...options,
    convertedOnly: true,
    outputsFromMs: Number.isFinite(toMs) ? toMs : undefined,
  });
  return standalone.convertedFiles ?? [];
}

export function readFosDeletions(
  range: LogsRange,
  options?: {
    user?: string;
    role?: string;
    manifestTo?: string;
    signal?: AbortSignal;
    onProgress?: (progress: RunProgress) => void;
  },
): Promise<FosDeletionsResult> {
  return sharedFoldRead({
    op: "fosDeletions",
    range,
    extraKey: [],
    options,
    inFlight: inFlightFosDeletions,
    settled: settledFosDeletions,
    exec: (signal, onProgress, identity) =>
      getClient().runFosDeletions(
        {
          from: range.from,
          to: range.to,
          ...(options?.manifestTo !== undefined
            ? { manifestTo: options.manifestTo }
            : {}),
          signal,
          onProgress,
        },
        identity,
      ),
  });
}

export function prefetchLive(
  kind: OpsKind,
  fromMs: number,
  options?: {
    user?: string;
    role?: string;
    serviceId?: string;
    signal?: AbortSignal;
  },
): Promise<void> {
  if (options?.signal?.aborted) {
    return Promise.reject(abortError("Aborted"));
  }
  if (!Number.isFinite(fromMs)) {
    return Promise.resolve();
  }
  const identity = currentOpsIdentity({
    user: options?.user,
    role: options?.role,
  });
  return getClient().runPrefetchLive(
    {
      kind,
      fromMs,
      ...(options?.serviceId !== undefined ? { serviceId: options.serviceId } : {}),
      signal: options?.signal,
    },
    identity,
  );
}

export function opsLogRange(
  hours: number,
  nowMs = Date.now(),
): { from: string; to: string } {
  const end = Math.ceil(nowMs / 60_000) * 60_000;
  return {
    from: new Date(end - hours * 3_600_000).toISOString(),
    to: new Date(end).toISOString(),
  };
}
