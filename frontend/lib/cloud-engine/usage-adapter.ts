import type { EnsureCloudRangeOptions } from "./chunk-runner";
import type { DuckDBReadContext } from "./dashboard/duckdb";
import { queryOrHeaderServiceId } from "./query-params";
import type { CloudBudgetError } from "./range-loader";
import type { RumRollupSource } from "./rum-rollup";
import { cloudRumUsage, cloudRumUsageChunked } from "./rum-wire";
import { prefetchLive } from "./telemetry/client";
import {
  assertOpsEpoch,
  currentOpsCacheEpoch,
  currentOpsIdentity,
} from "./telemetry/sources";
import {
  computeUsage,
  currentBillingCacheEpoch,
  usageComputeBillingWithStatus,
} from "./usage/computeUsage";
import { fetchEstimatePrefill } from "./usage/estimatePrefill";
import * as usageEndpoints from "./usage/endpoints";
import { LIST_RATES } from "./usage/rates";
import {
  calculateStorageBilling,
  type StorageBillingInterval,
  type StorageBillingSummary,
} from "./usage/storageBilling";
import {
  liveSinceSnapshot,
  rawDeletionBytes,
  storageImpactBreakdown,
  type StorageImpactBreakdown,
} from "./usage/storageImpact";
import {
  DEFAULT_SETTINGS,
  deletedBytesAccountingSince,
  fetchCloudStorageInventory,
  fetchIngestDeletedIntervals,
  fetchUsageKindWithCoverage,
  fetchUsageSettings,
  fetchUsageSummary,
  type FosUsageRow,
} from "./usage/summary";

export type UsageChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};

export interface UsageDebugQuery {
  sql: string;
  duration_ms: number;
  engine?: string;
  vcpu_ms?: number | null;
  rows?: number;
}

export interface UsageAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  decodeUriStrict: (raw: string) => string;
  isAdapterAbortError: (error: unknown) => boolean;
  jsonResponse: (
    body: unknown,
    request: Request,
    debugQuery?: UsageDebugQuery,
    status?: number,
    streamedArray?: { field: string; values: Iterable<unknown> },
  ) => Response;
  chunkedScans: WeakMap<Request, UsageChunkedScanPlan>;
  runChunkedPlan: (
    plan: UsageChunkedScanPlan,
    signal: AbortSignal,
    onChunk: (read: DuckDBReadContext) => Promise<void>,
  ) => Promise<void>;
  getRumRollupSource?: (serviceId: string | undefined) => RumRollupSource;
}

type CachedUsageEndpoints = {
  input: unknown;
  summary: unknown;
  storageBilling: unknown;
  billing: unknown;
  cdnStatsReason: string | null;
  endpoints: ReturnType<typeof usageEndpoints.buildCloudUsageEndpoints>;
};
const USAGE_ENDPOINTS_CACHE_MAX = 8;
const usageEndpointsCache = new Map<string, CachedUsageEndpoints>();

type InFlightStorageBilling = {
  controller: AbortController;
  users: number;
  settled: boolean;
  promise: Promise<CloudStorageBillingResult>;
};
const inFlightStorageBilling = new Map<string, InFlightStorageBilling>();

function joinInFlightStorageBilling(
  key: string,
  entry: InFlightStorageBilling,
  signal: AbortSignal,
): Promise<CloudStorageBillingResult> {
  if (signal.aborted) {
    return Promise.reject(
      signal.reason ?? new DOMException("Aborted", "AbortError"),
    );
  }
  entry.users += 1;
  let left = false;
  const leave = () => {
    if (left) return;
    left = true;
    entry.users -= 1;
    if (entry.users === 0 && !entry.settled) {
      if (inFlightStorageBilling.get(key) === entry) {
        inFlightStorageBilling.delete(key);
      }
      entry.controller.abort(
        signal.reason ?? new DOMException("Aborted", "AbortError"),
      );
    }
  };
  return new Promise<CloudStorageBillingResult>((resolve, reject) => {
    const onAbort = () => {
      leave();
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    entry.promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        leave();
        resolve(value);
      },
      (err: unknown) => {
        signal.removeEventListener("abort", onAbort);
        leave();
        reject(err);
      },
    );
  });
}

export function resetUsageEndpointsCache(): void {
  usageEndpointsCache.clear();
  inFlightStorageBilling.clear();
}

type CloudStorageBillingResult = {
  intervals: StorageBillingInterval[];
  summary: StorageBillingSummary;
  observedAt: number | null;
  deletedBytes: number;
  deletedBytesComplete: boolean;
  deletedBytesProvenance: string;
  impact: StorageImpactBreakdown;
};

/**
 * Combines Cloud's latest complete live inventory snapshot with exact `ingest_files`
 * deletion intervals (and conservative incomplete `fos_usage` fallback for non-raw or
 * aggregate deletions) and integrates them once over `[fromMs, toMs)`.
 */
async function storageBillingIntervals(
  now: number,
  fromMs: number,
  toMs: number,
  getSummaryRead: () => ReturnType<typeof fetchUsageSummary>,
  signal: AbortSignal,
  checkUsageEpoch: () => void,
  omitIntervals = false,
): Promise<CloudStorageBillingResult> {
  const identity = currentOpsIdentity();
  const inventoryRead = fetchCloudStorageInventory({
    now: toMs,
    identity,
    signal,
  });
  inventoryRead.catch(() => {});

  const defaultMinDays = LIST_RATES.min_billed_days;
  const defaultMinWindowMs = defaultMinDays * 86_400_000;
  const historyWindow = (minimumMs: number) => ({ from: fromMs - minimumMs, to: Math.min(toMs, now) });
  const defaultWindow = historyWindow(defaultMinWindowMs);
  const histEndFor = (win: { from: number; to: number }) => Math.min(fromMs, win.to);
  const defaultHistEnd = histEndFor(defaultWindow);
  const defaultCovers = fromMs <= defaultWindow.from && toMs >= defaultWindow.to;

  // Start settingsRead, speculative historical fos_usage, and ingest_files/live prefetch
  // immediately alongside inventoryRead, scoping readFosDeletions strictly before [fromMs, toMs]
  // so it never duplicates the summary fos_usage scan. Wait for inventoryRead before dispatching
  // the full speculative ingest lifecycle scan (which depends on inventory outputsFromMs).
  const settingsRead = fetchUsageSettings(signal);
  settingsRead.catch(() => {});
  const speculativeController = new AbortController();
  const onParentAbort = () => speculativeController.abort(signal.reason);
  if (signal.aborted) {
    speculativeController.abort(signal.reason);
  } else {
    signal.addEventListener("abort", onParentAbort, { once: true });
  }
  const speculativeIngestLive = prefetchLive("ingest_files", defaultWindow.from, {
    ...identity,
    signal: speculativeController.signal,
  });
  speculativeIngestLive.catch(() => {});
  const speculativeFosRead =
    defaultCovers || !(defaultWindow.from < defaultHistEnd)
      ? null
      : fetchUsageKindWithCoverage(
          "fos_usage",
          { from: defaultWindow.from, to: defaultHistEnd },
          identity,
          undefined,
          speculativeController.signal,
          { deletionsOnly: true, manifestTo: new Date(toMs).toISOString() },
        );
  speculativeFosRead?.catch(() => {});

  let settings: Awaited<ReturnType<typeof fetchUsageSettings>>;
  let minWindowMs: number;
  let deletionWindow: { from: number; to: number };
  let inventory: Awaited<typeof inventoryRead>;
  let ingest: Awaited<ReturnType<typeof fetchIngestDeletedIntervals>>;
  let fosSource: { rows: FosUsageRow[]; complete: boolean };
  try {
    inventory = await inventoryRead;
    checkUsageEpoch();
    // A prefix already listed can acquire new objects before the terminal row arrives.
    const outputsFromMs = inventory.requestedAt ?? inventory.observedAt ?? undefined;
    const deletedParquetSinceMs =
      outputsFromMs !== undefined ? outputsFromMs - 3_600_000 : undefined;
    const speculativeIngestRead = fetchIngestDeletedIntervals(
      defaultWindow,
      identity,
      undefined,
      {
        minimumBilledDays: defaultMinDays,
        outputsFromMs,
        deletedParquetSinceMs,
        omitIntervals,
        billingWindow: { fromMs, toMs },
        signal: speculativeController.signal,
      },
    );
    speculativeIngestRead.catch(() => {});

    settings = await settingsRead;
    checkUsageEpoch();
    const minBilledDays = settings.min_billed_days;
    minWindowMs = minBilledDays * 86_400_000;
    deletionWindow = historyWindow(minWindowMs);
    const matchesDefault = minBilledDays === defaultMinDays;
    if (!matchesDefault) {
      speculativeController.abort();
    }
    const ingestRead = matchesDefault
      ? speculativeIngestRead
      : fetchIngestDeletedIntervals(deletionWindow, identity, undefined, {
          minimumBilledDays: minBilledDays,
          outputsFromMs,
          deletedParquetSinceMs,
          omitIntervals,
          billingWindow: { fromMs, toMs },
          signal,
        });
    ingestRead.catch(() => {});
    const coversBillingWindow =
      fromMs <= deletionWindow.from && toMs >= deletionWindow.to;
    const histEnd = histEndFor(deletionWindow);
    const needsHistFos = !coversBillingWindow && deletionWindow.from < histEnd;
    const needsSummaryFos = deletionWindow.to > fromMs;
    const histFosRead = !needsHistFos
      ? null
      : matchesDefault && speculativeFosRead
        ? speculativeFosRead
        : fetchUsageKindWithCoverage(
            "fos_usage",
            { from: deletionWindow.from, to: histEnd },
            identity,
            undefined,
            signal,
            { deletionsOnly: true, manifestTo: new Date(toMs).toISOString() },
          );
    const summaryFosRead = !needsSummaryFos
      ? null
      : getSummaryRead().then(({ input }) => ({
          rows: input.rows.fos_usage,
          complete: input.telemetryCoverage?.fos_usage === true,
        }));
    histFosRead?.catch(() => {});
    summaryFosRead?.catch(() => {});
    const fosSourceRead = (async () => {
      const [hist, curr] = await Promise.all([
        histFosRead ?? Promise.resolve({ rows: [] as FosUsageRow[], complete: true }),
        summaryFosRead ?? Promise.resolve({ rows: [] as FosUsageRow[], complete: true }),
      ]);
      const histRows = needsSummaryFos
        ? hist.rows.filter((row) => row.timestamp < fromMs)
        : hist.rows;
      return {
        rows: [...histRows, ...curr.rows],
        complete: hist.complete && curr.complete,
      };
    })();
    fosSourceRead.catch(() => {});

    [ingest, fosSource] = await Promise.all([ingestRead, fosSourceRead]);
    checkUsageEpoch();
  } catch (err) {
    speculativeController.abort();
    throw err;
  } finally {
    signal.removeEventListener("abort", onParentAbort);
  }

  const ingestCount = ingest.intervalCount ?? ingest.intervals.length;
  const deletedBytesByDataset = ingest.deletedBytesByDataset ?? rawDeletionBytes(ingest.intervals);
  const currentWindow = { from: deletionWindow.to - minWindowMs, to: deletionWindow.to };
  const currentExact = ingest.currentDeletedBytesByDataset ?? rawDeletionBytes(ingest.intervals, currentWindow);
  const recentExact = ingest.recentDeletedBytesByDataset ?? (ingest.intervals.length
    ? rawDeletionBytes(ingest.intervals, { ...currentWindow, includeExpired: true })
    : currentExact);
  const deletedIds = new Set(
    ingest.recentDeletedIds ?? ingest.intervals.map((interval) => interval.id),
  );
  const deletedParquetKeys = ingest.deletedParquetKeys ?? new Set<string>();
  const snapshotLive = inventory.intervals.filter((interval) => {
    if (deletedIds.has(interval.id)) return false;
    if (deletedParquetKeys.size === 0) return true;
    const prefix = `${interval.dataset}:`;
    const key = interval.id.startsWith(prefix)
      ? interval.id.slice(prefix.length)
      : interval.id;
    return !deletedParquetKeys.has(key);
  });
  // Between 6-hourly snapshots, Parquet that ingest or compaction wrote since the last one is live too.
  const liveIntervals = [
    ...snapshotLive,
    ...liveSinceSnapshot(
      ingest.outputs,
      snapshotLive,
      inventory.requestedAt ?? inventory.observedAt,
      toMs,
      deletedParquetKeys,
    ),
  ];

  const fosRows = fosSource.rows.filter((row) =>
    row.timestamp >= deletionWindow.from && row.timestamp <= deletionWindow.to &&
    (row.op === "DELETE_OBJECTS" || row.op === "DELETE"),
  );
  const fosAccounting = deletedBytesAccountingSince(
    fosRows.filter((row) => row.timestamp > currentWindow.from),
    currentWindow.from,
    settings.enabled && fosSource.complete,
  );
  // Match FOS by deletion time, not billing expiry: a recent delete may already be off the bill.
  const remainingRecent = new Map(Object.entries(recentExact));
  const remainingEarlier = new Map<string, number>();
  for (const [dataset, bytes] of Object.entries(deletedBytesByDataset)) {
    remainingEarlier.set(dataset, bytes - (recentExact[dataset] ?? 0));
  }
  const fosDeletionIntervals: StorageBillingInterval[] = [];
  let fosExtraBytes = 0;
  fosRows.sort((a, b) => a.timestamp - b.timestamp).forEach((row, index) => {
    const bytes = Number(row.bytes_deleted ?? 0);
    if (!Number.isFinite(bytes) || bytes <= 0) return;
    const current = row.timestamp > currentWindow.from;
    const remaining = current ? remainingRecent : remainingEarlier;
    const available = remaining.get(row.dataset) ?? 0;
    if (available > 0) remaining.set(row.dataset, Math.max(0, available - bytes));
    const bytesDeleted = Math.max(0, bytes - available);
    if (bytesDeleted === 0) return;
    const createdAt = row.created_at === undefined ? null : Math.min(row.created_at, row.timestamp);
    const billedUntil = createdAt === null
      ? row.timestamp + minWindowMs
      : Math.max(row.timestamp, createdAt + minWindowMs);
    if (current && billedUntil > currentWindow.to) fosExtraBytes += bytesDeleted;
    fosDeletionIntervals.push({
      id: `fos_usage:${row.dataset || "unknown"}:${row.timestamp}:${index}`,
      dataset: row.dataset || "unknown",
      kind: createdAt !== null && billedUntil > row.timestamp ? "minimum_billed" : "deleted",
      bytes: bytesDeleted,
      createdAt,
      deletedAt: row.timestamp,
      billedFrom: createdAt ?? row.timestamp,
      billedUntil,
      complete: false,
      provenance: "cloud:fos_usage",
    });
  });

  const intervals = [
    ...liveIntervals,
    ...ingest.intervals,
    ...fosDeletionIntervals,
  ];
  const baseCalculated = calculateStorageBilling(intervals, fromMs, toMs);
  const calculated =
    omitIntervals && ingest.billingSummary && ingest.intervals.length === 0 && toMs > fromMs
      ? {
          liveGbHours: baseCalculated.liveGbHours + ingest.billingSummary.liveGbHours,
          deletedGbHours: baseCalculated.deletedGbHours + ingest.billingSummary.deletedGbHours,
          minimumBilledGbHours:
            baseCalculated.minimumBilledGbHours + ingest.billingSummary.minimumBilledGbHours,
          totalGbHours: baseCalculated.totalGbHours + ingest.billingSummary.totalGbHours,
          complete: baseCalculated.complete && ingest.billingSummary.complete,
          provenance: Array.from(
            new Set([...baseCalculated.provenance, ...ingest.billingSummary.provenance]),
          ).sort(),
        }
      : baseCalculated;
  const provenanceSet = new Set(calculated.provenance);
  if (!inventory.complete) provenanceSet.add("cloud:inventory_incomplete");
  if (!ingest.complete) provenanceSet.add("cloud:ingest_files_incomplete");
  if (fosDeletionIntervals.length > 0) provenanceSet.add("cloud:fos_usage");

  const complete =
    calculated.complete &&
    inventory.complete &&
    ingest.complete &&
    fosDeletionIntervals.length === 0;

  const hasExactIngest = ingestCount > 0 && ingest.complete;
  const deletedBytes = Object.values(currentExact).reduce((sum, bytes) => sum + bytes, fosExtraBytes);
  const deletedBytesComplete =
    fosExtraBytes === 0 && (hasExactIngest || fosAccounting.complete);
  const deletedBytesProvenance =
    hasExactIngest && fosExtraBytes === 0
      ? "ingest_files_exact"
      : fosAccounting.complete && ingestCount === 0
        ? "fos_usage_exact"
        : ingestCount > 0
          ? "ingest_files_incomplete"
          : fosAccounting.provenance;

  return {
    intervals,
    summary: {
      ...calculated,
      complete,
      provenance: Array.from(provenanceSet).sort(),
    },
    observedAt: inventory.observedAt,
    deletedBytes,
    deletedBytesComplete,
    deletedBytesProvenance,
    impact: storageImpactBreakdown({
      live: liveIntervals,
      ingestDeleted: ingest.intervals,
      deletedBytesByDataset: currentExact,
      recentDeletedBytesByDataset: recentExact,
      fosRows,
      window: currentWindow,
    }),
  };
}

export async function dispatchCloudUsageRequest(
  request: Request,
  pathname: string,
  searchParams: URLSearchParams,
  method: string,
  read: DuckDBReadContext | undefined,
  entryMetaEpoch: number,
  deps: UsageAdapterDeps,
): Promise<Response | null> {
  if (pathname === "/api/usage/rum-breakdown" && method === "GET") {
    const startedAt = typeof performance !== "undefined" ? performance.now() : Date.now();
    const startOpsEpoch = currentOpsCacheEpoch();
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const settings = await fetchUsageSettings(request.signal);
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const chunkPlan = deps.chunkedScans.get(request);
    const serviceId = queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const rumUsage = chunkPlan
      ? await cloudRumUsageChunked(
          {
            start_time: searchParams.get("start_time")!,
            end_time: searchParams.get("end_time")!,
            ...(serviceId ? { service_id: serviceId } : {}),
            signal: request.signal,
          },
          settings.class_a_rate_per_1k,
          (onChunk) => deps.runChunkedPlan(chunkPlan, request.signal, onChunk),
        )
      : await cloudRumUsage(
          {
            start_time: searchParams.get("start_time")!,
            end_time: searchParams.get("end_time")!,
            ...(serviceId ? { service_id: serviceId } : {}),
            signal: request.signal,
            engine: read,
            ...(!read && deps.getRumRollupSource
              ? { rollupSource: deps.getRumRollupSource(serviceId) }
              : {}),
          },
          settings.class_a_rate_per_1k,
        );
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const elapsed = Math.max(
      0,
      Math.round((typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt),
    );
    return deps.jsonResponse(
      usageEndpoints.buildCloudRumBreakdownResponse(rumUsage),
      request,
      {
        sql: `cloud-usage: ${pathname}`,
        duration_ms: elapsed,
        rows: Array.isArray((rumUsage as { data?: unknown[] }).data)
          ? (rumUsage as { data: unknown[] }).data.length
          : 0,
        engine: "Ops-Worker",
      },
    );
  }

  const startedAt = typeof performance !== "undefined" ? performance.now() : Date.now();
  const usageDebug = (rows: number) => ({
    sql: `cloud-usage: ${pathname}`,
    duration_ms: Math.max(
      0,
      Math.round((typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt),
    ),
    rows,
    engine: "Ops-Worker",
  });
  const startOpsEpoch = currentOpsCacheEpoch();
  const checkUsageEpoch = () => {
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
  };
  checkUsageEpoch();
  const now = Date.now();
  const rawUsageServiceId = queryOrHeaderServiceId(request, searchParams);
  const usageServiceId = rawUsageServiceId ? deps.decodeUriStrict(rawUsageServiceId) : "";
  const days = Number(searchParams.get("days") ?? 30) || 30;
  const fromMs =
    searchParams.get("start_time") || searchParams.get("start")
      ? Date.parse((searchParams.get("start_time") ?? searchParams.get("start"))!)
      : now - days * 86_400_000;
  const toMs =
    searchParams.get("end_time") || searchParams.get("end")
      ? Date.parse((searchParams.get("end_time") ?? searchParams.get("end"))!)
      : now;

  if (pathname === "/api/usage/prefill/rates") {
    let ratesReason: string | null = null;
    const settings = await fetchUsageSettings(request.signal, usageServiceId || undefined).catch((err: unknown) => {
      checkUsageEpoch();
      if (deps.isAdapterAbortError(err)) throw err;
      ratesReason = usageEndpoints.extractSafeUsageReason(err, "settings_unavailable");
      return DEFAULT_SETTINGS;
    });
    checkUsageEpoch();
    return deps.jsonResponse(
      usageEndpoints.buildCloudPrefillRatesResponse({ settings, reason: ratesReason }),
      request,
      usageDebug(1),
    );
  }
  if (pathname === "/api/usage/prefill") {
    let prefillReason: string | null = null;
    const prefill = await fetchEstimatePrefill(
      currentOpsIdentity(),
      undefined,
      request.signal,
    ).catch((err: unknown) => {
      checkUsageEpoch();
      if (deps.isAdapterAbortError(err)) throw err;
      prefillReason = usageEndpoints.extractSafeUsageReason(err, "prefill_unavailable");
      return null;
    });
    checkUsageEpoch();
    return deps.jsonResponse(
      usageEndpoints.buildCloudPrefillResponse({ prefillEstimate: prefill, reason: prefillReason }),
      request,
      usageDebug(1),
    );
  }
  if (pathname === "/api/usage/compute") {
    const computed = await computeUsage({ from: fromMs, to: toMs }, request.signal, undefined, usageServiceId || undefined);
    checkUsageEpoch();
    return deps.jsonResponse(
      computed,
      request,
      usageDebug(computed.source === "fastly" ? computed.data.length : 0),
    );
  }

  // Shares the Compute and front CDN stats read; carries structured reason when unavailable.
  const costBilling = usageComputeBillingWithStatus(
    { from: fromMs, to: toMs },
    request.signal,
    undefined,
    usageServiceId || undefined,
  );
  const summaryRef: { current?: ReturnType<typeof fetchUsageSummary> } = {};
  const omitIntervals =
    searchParams.get("include_intervals") === "0" ||
    searchParams.get("include_intervals") === "false";
  // Start the extended lifecycle reads before fetchUsageSummary so their settings.then()
  // registers the wider fos_usage read first and fetchUsageSummary slices from it.
  let storageBillingRead: Promise<CloudStorageBillingResult> | null = null;
  if (pathname === "/api/usage/current-storage") {
    const storageIdentity = currentOpsIdentity();
    const storageBillingKey = JSON.stringify([
      storageIdentity.user,
      storageIdentity.role,
      usageServiceId,
      entryMetaEpoch,
      startOpsEpoch,
      fromMs,
      toMs,
      omitIntervals,
    ]);
    let entry = inFlightStorageBilling.get(storageBillingKey);
    if (!entry || entry.settled || entry.controller.signal.aborted) {
      const controller = new AbortController();
      const created: InFlightStorageBilling = {
        controller,
        users: 0,
        settled: false,
        promise: undefined as unknown as Promise<CloudStorageBillingResult>,
      };
      created.promise = storageBillingIntervals(
        now,
        fromMs,
        toMs,
        () => summaryRef.current!,
        controller.signal,
        () => assertOpsEpoch(startOpsEpoch, controller.signal),
        omitIntervals,
      ).finally(() => {
        created.settled = true;
        if (inFlightStorageBilling.get(storageBillingKey) === created) {
          inFlightStorageBilling.delete(storageBillingKey);
        }
      });
      inFlightStorageBilling.set(storageBillingKey, created);
      entry = created;
    }
    storageBillingRead = joinInFlightStorageBilling(
      storageBillingKey,
      entry,
      request.signal,
    );
  }
  storageBillingRead?.catch(() => {});
  const summaryRead = fetchUsageSummary({
    from: fromMs,
    to: toMs,
    signal: request.signal,
    serviceId: usageServiceId || undefined,
  });
  summaryRef.current = summaryRead;
  const usageRes = await summaryRead;
  checkUsageEpoch();
  const { input, summary } = usageRes;
  const requestedBucket = searchParams.get("by");
  const by =
    requestedBucket === "hour" || requestedBucket === "day"
      ? requestedBucket
      : toMs - fromMs <= 2 * 86_400_000
        ? "hour"
        : "day";
  const billingRes = await costBilling;
  checkUsageEpoch();
  const resolvedBilling = billingRes.billing;
  const cdnStatsReason = billingRes.reason;
  const resolvedStorageBilling = storageBillingRead ? await storageBillingRead : null;
  checkUsageEpoch();
  const endpointsCacheKey = JSON.stringify([
    usageServiceId,
    fromMs,
    toMs,
    by,
    omitIntervals,
    entryMetaEpoch,
    startOpsEpoch,
    currentBillingCacheEpoch(),
    pathname === "/api/usage/current-storage",
  ]);
  const cachedEndpoints = usageEndpointsCache.get(endpointsCacheKey);
  let endpoints: ReturnType<typeof usageEndpoints.buildCloudUsageEndpoints>;
  if (
    cachedEndpoints &&
    cachedEndpoints.input === input &&
    cachedEndpoints.summary === summary &&
    cachedEndpoints.storageBilling === resolvedStorageBilling &&
    cachedEndpoints.billing === resolvedBilling &&
    cachedEndpoints.cdnStatsReason === cdnStatsReason
  ) {
    usageEndpointsCache.delete(endpointsCacheKey);
    usageEndpointsCache.set(endpointsCacheKey, cachedEndpoints);
    endpoints = cachedEndpoints.endpoints;
  } else {
    endpoints = usageEndpoints.buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by,
      input,
      summary,
      storageBilling: resolvedStorageBilling,
      billing: resolvedBilling,
      cdnBandwidthByHour: resolvedBilling?.cdnBandwidthByHour,
      cdnRequestsByHour: resolvedBilling?.cdnRequestsByHour,
      cdnStatsReason,
      omitIntervals,
    });
    if (usageEndpointsCache.has(endpointsCacheKey)) {
      usageEndpointsCache.delete(endpointsCacheKey);
    }
    usageEndpointsCache.set(endpointsCacheKey, {
      input,
      summary,
      storageBilling: resolvedStorageBilling,
      billing: resolvedBilling,
      cdnStatsReason,
      endpoints,
    });
    while (usageEndpointsCache.size > USAGE_ENDPOINTS_CACHE_MAX) {
      usageEndpointsCache.delete(usageEndpointsCache.keys().next().value!);
    }
  }

  if (pathname === "/api/usage/current-storage") {
    const payload = endpoints.currentStorage(false);
    const debug = usageDebug(resolvedStorageBilling?.intervals.length ?? 0);
    return deps.jsonResponse(payload, request, debug, 200, omitIntervals
      ? undefined
      : { field: "storage_intervals", values: endpoints.storageIntervals() });
  }
  if (pathname === "/api/usage/operations") {
    const payload = endpoints.operations();
    return deps.jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  if (pathname === "/api/usage/bandwidth") {
    const payload = endpoints.bandwidth();
    return deps.jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  if (pathname === "/api/usage/log-activity") {
    const payload = endpoints.logActivity();
    return deps.jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  return null;
}
