import { abortError } from "./abort";
import { z } from "zod";
import { streamCloudRange, type EnsureCloudRangeOptions, type RangeChunkInfo } from "./chunk-runner";
import {
  answerRollupInWorker,
  dashboardIdentityInvalidationGeneration,
  prewarmRollupWorker,
  runInWorker,
  searchFieldValuesInWorker,
  setDashboardCacheIdentity,
} from "./dashboard/client";
import { cloudCacheIdentity } from "./cache-identity";
import type { components as CloudComponents } from "./cloud-api.generated";
import { SCOPED_BOOTSTRAP_HEADER } from "./bootstrap-scope";
import { isCloudConfigMutation } from "./mode";
import {
  GENERATED_INSIGHT_SUMMARY_CONTRACT,
  GENERATED_IP_PII_FIELDS,
  GENERATED_SESSION_PII_FIELDS,
  GENERATED_VIRTUAL_CSV_COLUMNS,
  GENERATED_VIRTUAL_FIELD_IDS,
} from "../generated/catalogMeta.generated";
import popLocations from "../../../catalog_data/pop_locations.json";

z.config({ jitless: true });
import { assetsScanColumns, handleAssetsRequest, isAllowedAssetFilterCol, queryAssetsAggregatesChunked, type AssetsQueryParams } from "./assets";
import { assetsRollupEligible } from "./assets-rollup";
import { bubbleupCloudChunked, DEFAULT_BUBBLEUP_DIMS } from "./bubbleup";
import { BOT_UA_CLASSIFY_LIMIT, classifyUserAgentCounts } from "./bots/classify";
import { CMCD_REQUIRED_ANY_COLUMNS, cmcdScanColumns, handleCmcdRequest, queryCmcdAggregatesChunked, type CmcdQueryParams } from "./cmcd";
import { cmcdRollupEligible } from "./cmcd-rollup";
import {
  formatAsnDisplayLabel,
  getCachedAsnName,
  loadAsnNames,
  matchesAsnSearch,
  matchesCountrySearch,
  matchesPopSearch,
} from "./asn-names";
import { fetchManifest, fetchManifestWithSummaries, type Manifest } from "./dashboard/manifest";
import { isCatalogHeadBehindError, ManifestRequestError } from "./manifest-error";
import { cacheOutcomeInSql, cacheRatio, cacheRatioPartsSql, cacheRatioSql } from "./cache-state";
import type { MinuteBucket } from "./dashboard/engine";
import { currentStoreMetaEpoch } from "./dashboard/file-store";
import { WHOLE_FALLBACK_HIGH_FANOUT_MAX_BYTES } from "./dashboard/parquet-projection";
import { parseVcpuMsHeader } from "./dashboard/sources";
import { CARD_FIELDS, CUSTOM_DUCKDB_TYPES, customCards, type CardField, type CustomField } from "./dashboard/summaries";
import { defineSummarySpec } from "./dashboard/summary-projection";
import { TDigest } from "./dashboard/tdigest";
import { sourceFieldCoverageSql } from "./source-coverage";
import {
  build_insights_envelope,
  CURRENT_WINDOW_INSIGHT_DETECTORS,
  fingerprintInputForInsight,
  handleInsightAvailability,
  INSIGHT_DEFINITIONS,
  type CacheCollapseDetailRequest,
  type InsightCard,
  type InsightsRequest,
} from "./insights";
import { CACHE_COLLAPSE_COLUMNS, insightFollowUpChunks, insightScanColumns, insightsOverBudget, queryCloudInsights, queryCloudCacheCollapse } from "./insight-scans";
import { insightsDeferredDetectors, insightsSchemaUnevaluatedDetectors } from "./insights-rollup";
import {
  CLOUD_SCORING_SCAN_ROUTES,
  cloudScoringPreflight,
  cloudScoringRead,
  queryCloudScoringChunked,
  scoringRequiredAnyColumns,
  scoringScanColumns,
  type ScoringRangeLoader,
} from "./scoring-reads";
import { buildNetworkWhereClause, handleNetworkRequest, handleNetworkRequestChunked, networkBundle, networkScanColumns, networkScans, type NetworkQueryParams } from "./network";
import { isNetworkPartial, isShieldingPartial, mergeNetworkPartial, networkRollupEligible, type ShieldingPartial } from "./network-rollup";
import { CACHE_V2_COLUMN, cacheOutcomesKnown, mergeTimeIntervals, queryRollup, rebucketSeries, rollupFilteredSeries, type PrefetchedRollupManifest, type RollupAgg, type RollupResult, type TimeInterval } from "./dashboard/rollup-query";
import { Histogram } from "./dashboard/histogram";
import { getOrCreateAgg } from "./residual-primitives";
import { answerFromRollup } from "./rollup-answer";
import { singleLowCardFilter } from "./rollup-sections";
import { enrichShieldingRouteWithPopDistance, handleOriginRequest, handleOriginRequestChunked, originScanColumns } from "./origin";
import { originRollupEligible, shapeShieldingRoutes } from "./origin-rollup";
import { handlePerformanceRequest, handlePerformanceRequestChunked, performanceScanColumns } from "./performance";
import { performanceRollupEligible } from "./performance-rollup";
import { securityRollupEligible } from "./security-rollup";
import {
  executeCloudQuery,
  getQueryPresets,
  isIpPiiColumn,
  isPiiSchemaColumn,
  isSessionPiiColumn,
  planCloudQueryScan,
  redactQueryRowsForPii,
  type CloudQueryScanPlan,
  type QueryRequest,
} from "./query";
import { UnsupportedRumFilterError, type RumQueryParams } from "./rum";
import { rumRollupEligible } from "./rum-rollup";
import {
  EdgeSidRestrictedError,
  cloudRumAnalytics,
  cloudRumAnalyticsChunked,
  cloudRumLiveEvents,
  cloudRumLiveEventsChunked,
  cloudRumRequestLog,
  cloudRumRequestLogChunked,
  cloudRumUsage,
  cloudRumUsageChunked,
  cloudRumWaterfall,
  queryRumResourceTimingsChunked,
  redactRumAnalytics,
  rumWaterfallColumns,
} from "./rum-wire";
import { maskIp } from "./pii-mask";
import { handlePatternsRequest } from "./drain";
import { compilePipeToDuckDBSql } from "../pipe-compiler";
import { buildZipBytes } from "../zip";
import { cloudLogFieldsCatalog, cloudSchema } from "./log-fields";
import { parseEpochMs } from "./engine-utils";
import { extractFilterFieldNames, serviceScopeSql } from "./query-params";
import { parquetColumns, sampleStats } from "./schema";
import { isNativeCloudRoute } from "./native-routes";
import { valueStatsDecorator } from "./value-stats";
import { cloudServiceStatus } from "./service-bridges";
import {
  cloudControlRoomCorrelate,
  cloudControlRoomRecentErrors,
  cloudRealtimeSeed,
} from "./control-room";
import {
  currentCloudMetadataEpoch,
  fetchCloudMetadata,
  invalidateCloudConfigMetadata,
  invalidateCloudMetadataCache,
  resetCloudMetadataCache,
  seedCloudMetadata,
} from "./metadata-cache";
import { cloudRumMutation } from "./rum-management";
import { cloudLoggingSettings } from "./logging-settings";
import { cloudCustomFields } from "./custom-fields";
import { cloudDeleteData } from "./delete-data";
import { cloudTeardown } from "./teardown";
import { cloudProvisionExecute } from "./provision";
import { cloudLogAccounting, cloudQuarantine } from "./admin-reads";
import { cloudAdminWire, resetCronWireCache } from "./admin-wire";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { beginCloudLoading, type LoadingStage } from "./loading-progress";
import {
  bindCloudReadContext, CloudBudgetError, cloudFileSource, cloudReadContext, ensureCloudRange,
  formatBudgetAmount, type CloudBudgetDetail,
} from "./range-loader";
import {
  bodyOrHeaderServiceId,
  bodyQueryOrHeaderServiceId,
  explicitBodyOrHeaderServiceId,
  FIXED_RANGE_TOKEN_MS,
  filtersPayloadToPredicates,
  queryOrHeaderServiceId,
  queryRange,
  readRequestParams,
  resolveRangeTokenWindow,
} from "./query-params";
import { sseResponse, type SseEmit } from "./sse-response";
import { sleepWithAbort } from "./fetch-retry";
import { captureCloudQueryContext, measureCloudQuery, publishCloudWorkerTelemetry, type CloudQueryContext } from "./readiness";
import { compileFiltersToSql, duckSqlString, FIELD_DUCKDB_TYPES, getDuckDBEngine, type DuckDBColumnType, type DuckDBReadContext } from "./dashboard/duckdb";
import { MAX_REGISTERED_BYTES } from "./dashboard/budget";
import type { RowGroupFilterPredicate } from "./dashboard/parquet-projection";
import type { components } from "@/types/api.generated";
import {
  handleSecurityRequest,
  handleSecurityRequestChunked,
  securityMaskIps,
  securityScanColumns,
  threatIntelScanColumns,
} from "./security";
import { cloudScoringControlBridge } from "./scoring-bridge";
import { buildCloudShareStatusPayload, shareAuditRows } from "./share-audit";
import {
  clearCloudSessionKeys,
  handleSessionsDetail,
  handleSessionsList,
  handleSessionsListChunked,
  isDuckDbOomError,
  openSessionToken,
  sessionsDetailColumns,
  sessionsListColumns,
  type SessionDetailRequest,
  type SessionsListRequest,
} from "./sessions";
import { sessionsLoadFrom, type SessionsRangeLoader, type SessionsRangeStreamer } from "./sessions-window";
import {
  adminRequest,
  deleteLogHistory,
  type LogsStatus,
  purgeQuarantine,
  reconcileStorage,
  startBackfill,
  sweepRetention,
} from "./telemetry/admin";
import { queryOpsLogs, resetOpsReadCache } from "./telemetry/client";
import type { OpsKind } from "./telemetry/kinds";
import {
  assertOpsEpoch,
  currentOpsCacheEpoch,
  currentOpsIdentity,
  syncOpsCacheForSession,
} from "./telemetry/sources";
import { evaluateCapacity } from "./usage/capacity";
import {
  computeUsage,
  currentBillingCacheEpoch,
  usageComputeBilling,
} from "./usage/computeUsage";
import { estimateMonthlyUsage } from "./usage/estimate";
import { fetchEstimatePrefill } from "./usage/estimatePrefill";
import { LIST_RATES } from "./usage/rates";
import * as usageEndpoints from "./usage/endpoints";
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
  resetUsageSettingsCache,
  fetchUsageSummary,
  reconcileSnapshot,
  type FosUsageRow,
} from "./usage/summary";
import { handleValueRequest, queryValueSummaryChunked, valueScanColumns, type ValueQueryParams } from "./value";
import { valueRollupEligible } from "./value-rollup";
import { hasFilterValues } from "./rollup-sections";
import {
  useDebugStore,
  useFilterStore,
  usePopGeoStore,
  useSessionRoleStore,
} from "@/stores/filterStore";
import {
  normalizeProductRole,
  productRoleIsAnalyst,
  productRoleMasksPii,
  type ProductRole,
} from "@/types/product-role";

export { parseVcpuMsHeader };
export { IS_CLOUD_MODE, isCloudMode, setCloudModeRuntime } from "./mode";

type BucketInterval = "1s" | "1m" | "5m" | "1h" | "1d";

const DASHBOARD_PATH = /^\/api\/(?:dashboard\/(?:bundle|aggregates)|aggregates|timeseries)$/;

function dashboardPanels(path: string, body: {
  sections?: string[];
  include_time_series?: boolean;
  include_map_data?: boolean;
}) {
  const sections = Array.isArray(body.sections) && body.sections.length ? body.sections : null;
  const chartOnly = path === "/api/timeseries";
  const core = sections?.includes("core");
  const top = !chartOnly && (sections?.includes("topten") ?? true);
  return {
    chart: chartOnly || (core ?? (body.include_time_series !== false)),
    map: !chartOnly && (core ?? (body.include_map_data !== false)),
    top,
    bundleAggregates: path === "/api/dashboard/bundle" && (top || core === true),
    bots: path === "/api/dashboard/bundle" && (sections?.includes("bots") ?? true),
  };
}

let _lastBootstrapSessionKey: string | null = null;
let _lastBootstrapRole: string | null = null;
let _lastBootstrapMaskIps = false;

type CachedUsageEndpoints = {
  input: unknown;
  summary: unknown;
  storageBilling: unknown;
  billing: unknown;
  endpoints: ReturnType<typeof usageEndpoints.buildCloudUsageEndpoints>;
};
const USAGE_ENDPOINTS_CACHE_MAX = 8;
const usageEndpointsCache = new Map<string, CachedUsageEndpoints>();
const SHIELDING_CACHE_MAX = 16;
const shieldingCache = new Map<string, Record<string, unknown>>();

export function resetCloudPlatformBundleCache(): void {
  usageEndpointsCache.clear();
  shieldingCache.clear();
  _lastBootstrapSessionKey = null;
  _lastBootstrapRole = null;
  _lastBootstrapMaskIps = false;
}

function controlRoomPrivacy(request: Request): { maskIps: boolean; isNoPiiRole: boolean } {
  const headerRole = request.headers.get("x-session-role") ?? request.headers.get("x-analyst-role");
  const storeMasksPii = (() => {
    try {
      return productRoleMasksPii(useSessionRoleStore.getState().role);
    } catch {
      return false;
    }
  })();
  const isNoPiiRole =
    (headerRole !== null && productRoleMasksPii(normalizeProductRole(headerRole))) ||
    (_lastBootstrapRole !== null && productRoleMasksPii(normalizeProductRole(_lastBootstrapRole)));
  const maskIps =
    isNoPiiRole ||
    request.headers.get("x-mask-ips") === "1" ||
    storeMasksPii ||
    _lastBootstrapMaskIps;
  return { maskIps, isNoPiiRole };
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

  // Start settingsRead and speculative historical fos_usage immediately alongside inventoryRead,
  // scoping readFosDeletions strictly before [fromMs, toMs] so it never duplicates the summary
  // fos_usage scan. Wait for inventoryRead before dispatching speculative ingest lifecycle scans.
  const settingsRead = fetchUsageSettings(signal);
  settingsRead.catch(() => {});
  const speculativeController = new AbortController();
  const onParentAbort = () => speculativeController.abort(signal.reason);
  if (signal.aborted) {
    speculativeController.abort(signal.reason);
  } else {
    signal.addEventListener("abort", onParentAbort, { once: true });
  }
  const speculativeFosRead =
    defaultCovers || !(defaultWindow.from < defaultHistEnd)
      ? null
      : fetchUsageKindWithCoverage(
          "fos_usage",
          { from: defaultWindow.from, to: defaultHistEnd },
          identity,
          undefined,
          speculativeController.signal,
          { deletionsOnly: true },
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
            { deletionsOnly: true },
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
    if (current) fosExtraBytes += bytesDeleted;
    fosDeletionIntervals.push({
      id: `fos_usage:${row.dataset || "unknown"}:${row.timestamp}:${index}`,
      dataset: row.dataset || "unknown",
      kind: "deleted",
      bytes: bytesDeleted,
      createdAt: null,
      deletedAt: row.timestamp,
      billedFrom: row.timestamp,
      billedUntil: row.timestamp + minWindowMs,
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

const ROLLUP_CHART_METRICS = new Map([
  ["requests", "COUNT(*)"],
  ["5xx", "COUNT(*) FILTER (WHERE status >= 500 AND status < 600)"],
  ["4xx", "COUNT(*) FILTER (WHERE status >= 400 AND status < 500)"],
  ["hit_rate", `ROUND(${cacheRatioSql("cache", "hit_ratio", 100)}, 2)`],
]);
const CHART_SOURCE_COLUMNS = new Set(["_fla_source_fields_v1"]);
const CAPTURED_CHART_METRICS = new Map([
  ["ttfb", { sample: "COALESCE(ottfb / 1000.0, ttfb * 1000.0)", q: 0.95, required: ["ttfb"] }],
  ["ttfb_ms", { sample: "ttfb * 1000.0", q: 0.5, required: ["ttfb"] }],
  ["req_size", { sample: "req_bytes + req_header_bytes", q: 0.5, required: ["req_bytes", "req_header_bytes"] }],
]);
const RAW_CHART_METRICS = new Map([
  ["p50_latency", "QUANTILE_CONT(elapsed, 0.5) / 1000.0"],
  ["p95_latency", "QUANTILE_CONT(elapsed, 0.95) / 1000.0"],
  ["p99_latency", "QUANTILE_CONT(elapsed, 0.99) / 1000.0"],
  ...Array.from(CAPTURED_CHART_METRICS, ([metric, { sample, q }]) => [metric, `QUANTILE_CONT(${sample}, ${q})`] as const),
  ["throughput", `SUM(CASE WHEN ${cacheOutcomeInSql("cache", ["hit"])} THEN COALESCE(resp_bytes, 0) ELSE 0 END)`],
]);

const DASHBOARD_FILTERED_ROLLUP_SPEC = defineSummarySpec({
  groups: ["filtered_rollups", "dim_totals"],
  columns: ["requests", "errors", "status_5xx", "cache_hits", "hit_requests", "miss_requests", CACHE_V2_COLUMN, "resp_bytes_sum", "elapsed_hist"],
  only: {
    requests: ["filtered_rollups"],
    errors: ["filtered_rollups"],
    status_5xx: ["filtered_rollups"],
    cache_hits: ["filtered_rollups"],
    miss_requests: ["filtered_rollups"],
    [CACHE_V2_COLUMN]: ["filtered_rollups"],
    hit_requests: ["filtered_rollups"],
    resp_bytes_sum: ["filtered_rollups"],
    elapsed_hist: ["filtered_rollups"],
  },
});

function dashboardChartScanColumns(
  metric: unknown,
  filters: unknown,
  customFilters?: unknown,
): string[] {
  const m = typeof metric === "string" ? metric : "requests";
  const metricCols: Record<string, readonly string[]> = {
    p50_latency: ["elapsed"],
    p95_latency: ["elapsed"],
    p99_latency: ["elapsed"],
    ttfb: ["ottfb"],
    throughput: ["cache", "resp_bytes"],
    "4xx": ["status"],
    "5xx": ["status"],
    hit_rate: ["cache"],
    requests: [],
  };
  const filterCols = filtersPayloadToPredicates(
    filters as Parameters<typeof filtersPayloadToPredicates>[0],
    customFilters as Parameters<typeof filtersPayloadToPredicates>[1],
  ).map((pred) => VIRTUAL_CSV_FIELDS[pred.field] ?? pred.field);
  const captured = CAPTURED_CHART_METRICS.get(m);
  const sourceCols = captured ? [...captured.required, ...CHART_SOURCE_COLUMNS] : [];
  return [...new Set(["timestamp", "ts_ms", ...(metricCols[m] ?? []), ...sourceCols, ...filterCols])];
}

function dashboardHitRate(hits: number, misses: number): number | null {
  const ratio = cacheRatio({ hit: hits, miss: misses });
  return ratio === null ? null : Math.round(ratio * 10_000) / 100;
}

async function dashboardTimeseriesFromFilteredRollup(
  serviceId: string | undefined,
  fromMs: number,
  toMs: number,
  bucketMs: number,
  metric: string,
  filter: { field: string; value: string },
  signal: AbortSignal,
): Promise<{ totalRows: number; timeSeries: Array<{ time: string; value: number; category: null }> } | null> {
  if (bucketMs < 300_000) return null;
  // Separate TTFB histograms cannot reconstruct the per-row origin fallback or prove filtered bucket coverage.
  if (![
    "requests", "5xx", "4xx", "hit_rate",
    "p50_latency", "p95_latency", "p99_latency",
  ].includes(metric)) return null;
  const result = await queryRollup(cloudFileSource(serviceId), {
    fromMs,
    toMs,
    signal,
    spec: DASHBOARD_FILTERED_ROLLUP_SPEC,
  });
  if (!result || result.dataFromMs > fromMs || result.dataThroughMs < toMs) return null;
  if (bucketMs % result.rollup.seriesStepMs !== 0) return null;
  const series = rollupFilteredSeries(result.rollup, filter.field, filter.value);
  if (!series) return null;
  if (series.size === 0 && result.rollup.truncated.has(`filtered_rollups/${filter.field}`)) {
    return null;
  }
  const rebucketed = new Map<number, ReturnType<typeof rebucketSeries> extends Map<string, infer V> | null ? (V extends Map<number, infer A> ? A : never) : never>();
  let totalRows = 0;
  for (const [t, agg] of series) {
    if (t < fromMs || t >= toMs) continue;
    if (metric === "hit_rate" && !cacheOutcomesKnown(agg)) return null;
    totalRows += agg.requests;
    const at = Math.floor(t / bucketMs) * bucketMs;
    const existing = rebucketed.get(at);
    if (!existing) {
      rebucketed.set(at, {
        ...agg,
        hists: {
          ttfb: null,
          elapsed: agg.hists.elapsed ? Object.assign(Object.create(Object.getPrototypeOf(agg.hists.elapsed)), agg.hists.elapsed, { buckets: new Map(agg.hists.elapsed.buckets) }) : null,
          rtt: null, ottfb: null, ottlb: null, obytes: null, overhead: null,
        },
        sketches: { authPath: null, notFoundPath: null },
      });
    } else {
      existing.requests += agg.requests;
      existing.errors += agg.errors;
      existing.status5xx += agg.status5xx;
      existing.cacheHits += agg.cacheHits;
      existing.missRequests += agg.missRequests;
      existing.respBytes += agg.respBytes;
      if (agg.hists.elapsed) {
        if (existing.hists.elapsed) existing.hists.elapsed.merge(agg.hists.elapsed);
        else existing.hists.elapsed = Object.assign(Object.create(Object.getPrototypeOf(agg.hists.elapsed)), agg.hists.elapsed, { buckets: new Map(agg.hists.elapsed.buckets) });
      }
    }
  }
  const timeSeries: Array<{ time: string; value: number; category: null }> = [];
  for (const [t, agg] of [...rebucketed.entries()].sort((a, b) => a[0] - b[0])) {
    let value: number | null = null;
    if (metric === "requests") value = agg.requests;
    else if (metric === "5xx") value = agg.status5xx;
    else if (metric === "4xx") value = Math.max(0, agg.errors - agg.status5xx);
    else if (metric === "hit_rate") value = dashboardHitRate(agg.cacheHits, agg.missRequests);
    else if (metric === "p50_latency") { const q = agg.hists.elapsed?.quantile(0.5); value = q == null ? null : q / 1000; }
    else if (metric === "p95_latency") { const q = agg.hists.elapsed?.quantile(0.95); value = q == null ? null : q / 1000; }
    else if (metric === "p99_latency") { const q = agg.hists.elapsed?.quantile(0.99); value = q == null ? null : q / 1000; }
    if (value !== null && Number.isFinite(value)) {
      timeSeries.push({ time: new Date(t).toISOString(), value, category: null });
    }
  }
  return { totalRows, timeSeries };
}

export interface CloudQueryTelemetryPayload {
  files_listed?: number;
  files_fetched?: number;
  files_cached?: number;
  cdn_hits?: number;
  cdn_misses?: number;
  compute_requests?: number;
  vcpu_ms?: number | null;
  bytes_scanned?: number;
  rows_scanned?: number;
  duration_ms?: number;
  surface?: string;
  outcome?: string;
  sql?: string;
  engine?: string;
  endpoint?: string;
}

export async function postCloudQueryTelemetry(
  payload: CloudQueryTelemetryPayload,
  serviceId: string | null = null,
  origin?: CloudQueryContext,
): Promise<void> {
  publishCloudWorkerTelemetry(payload, serviceId, origin);
  try {
    const debugState = useDebugStore.getState();
    if (debugState.enabled && payload.sql) {
      debugState.addQueries([
        {
          engine: payload.engine ?? "DuckDB-Wasm",
          sql: payload.sql,
          duration_ms: payload.duration_ms ?? 0,
          vcpu_ms: payload.vcpu_ms ?? null,
          rows_scanned: payload.rows_scanned,
          bytes_scanned: payload.bytes_scanned,
          endpoint: payload.endpoint ?? "/api/dashboard/bundle",
          timestamp: new Date().toISOString(),
        },
      ]);
    }
    if (typeof fetch !== "function") return;
    await fetch("/api/telemetry/query", {
      method: "POST",
      headers: {
        "content-type": "application/json",
      },
      body: JSON.stringify({
        files_listed: payload.files_listed ?? 0,
        files_fetched: payload.files_fetched ?? 0,
        files_cached: payload.files_cached ?? 0,
        cdn_hits: payload.cdn_hits ?? 0,
        cdn_misses: payload.cdn_misses ?? 0,
        compute_requests: payload.compute_requests ?? 0,
        vcpu_ms: payload.vcpu_ms ?? 0,
        bytes_scanned: payload.bytes_scanned ?? 0,
        rows_scanned: payload.rows_scanned ?? 0,
        duration_ms: payload.duration_ms ?? 0,
        surface: payload.surface ?? "dashboard",
        outcome: payload.outcome ?? "ok",
      }),
      keepalive: true,
    });
  } catch {
  }
}

function jsonResponse(
  body: unknown,
  request: Request,
  debugQuery?: {
    sql: string;
    duration_ms: number;
    engine?: string;
    vcpu_ms?: number | null;
    rows?: number;
  },
  status = 200,
  streamedArray?: { field: string; values: Iterable<unknown> },
): Response {
  const wantsDebug =
    request.headers.get("x-debug-responses") === "1" ||
    request.headers.get("X-Debug-Responses") === "1" ||
    request.headers.get("X-Debug-SQL") === "1";
  let payload = body;
  if (
    wantsDebug &&
    payload &&
    typeof payload === "object" &&
    !Array.isArray(payload) &&
    debugQuery
  ) {
    payload = {
      ...(payload as Record<string, unknown>),
      _debug_queries: [
        {
          label: debugQuery.engine ?? "DuckDB-Wasm",
          sql: debugQuery.sql,
          time_ms: debugQuery.duration_ms,
          duration_ms: debugQuery.duration_ms,
          rows: debugQuery.rows ?? 0,
          engine: debugQuery.engine ?? "DuckDB-Wasm",
          vcpu_ms: debugQuery.vcpu_ms ?? null,
        },
      ],
    };
  }
  const headers = { "content-type": "application/json" };
  if (streamedArray) {
    const prefix = JSON.stringify(payload);
    const iterator = streamedArray.values[Symbol.iterator]();
    const encoder = new TextEncoder();
    let started = false;
    let first = true;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        try {
          request.signal.throwIfAborted();
          let text = "";
          if (!started) {
            text = `${prefix.slice(0, -1)},"${streamedArray.field}":[`;
            started = true;
          }
          for (let i = 0; i < 128; i++) {
            const next = iterator.next();
            if (next.done) {
              controller.enqueue(encoder.encode(`${text}]}`));
              controller.close();
              return;
            }
            text += `${first ? "" : ","}${JSON.stringify(next.value)}`;
            first = false;
          }
          controller.enqueue(encoder.encode(text));
        } catch (error) {
          controller.error(error);
        }
      },
      cancel() {
        iterator.return?.();
      },
    });
    return new Response(stream, { status, headers });
  }
  return new Response(JSON.stringify(payload), {
    status,
    headers,
  });
}

function toBucketInterval(
  raw: string | undefined,
  fromMs: number,
  toMs: number,
): BucketInterval {
  const aliases: Record<string, BucketInterval> = {
    "1 second": "1s",
    "1 minute": "1m",
    "5 minutes": "5m",
    "1 hour": "1h",
    "1 day": "1d",
  };
  if (raw && aliases[raw]) return aliases[raw];
  if (raw === "1s" || raw === "1m" || raw === "5m" || raw === "1h" || raw === "1d") {
    return raw;
  }
  const spanHours = (toMs - fromMs) / 3_600_000;
  if (spanHours <= 2) return "1m";
  if (spanHours <= 12) return "5m";
  if (spanHours <= 72) return "1h";
  return "1d";
}

function unsupportedCloudEndpoint(request: Request): Response {
  return jsonResponse({
    detail: { error: "cloud_endpoint_unsupported", method: request.method,
      path: new URL(request.url).pathname },
  }, request, undefined, 501);
}

async function withLoading<T>(stage: LoadingStage, work: () => Promise<T>): Promise<T> {
  const loading = beginCloudLoading(stage);
  let success = false;
  try {
    const result = await work();
    success = true;
    return result;
  } finally {
    loading.finish(success);
  }
}

let bootstrapGeneration = 0;
let acceptedBootstrapGeneration = 0;

async function processNativeCloudBootstrap(
  response: Response,
  assertCurrent: () => void,
  acceptCurrent: () => void,
  scoped: boolean,
): Promise<Response> {
  assertCurrent();
  if (!response.ok) {
    return response;
  }
  const payload = await response.clone().json() as Record<string, unknown>;
  assertCurrent();
  const user = payload.user;
  const settings = payload.settings;
  const debugState = payload.debug_state;
  if (
    payload.runtime_mode !== "cloud" ||
    !(
      user === null ||
      (
        typeof user === "object" &&
        typeof (user as Record<string, unknown>).id === "string" &&
        typeof (user as Record<string, unknown>).role === "string"
      )
    ) ||
    !Array.isArray(payload.services) ||
    !(payload.active_service_id === null || typeof payload.active_service_id === "string") ||
    !Array.isArray(payload.active_log_field_ids) ||
    !("log_fields_catalog" in payload) ||
    !Array.isArray(payload.views) ||
    typeof payload.build_sha !== "string" ||
    payload.build_sha.length === 0 ||
    typeof payload.ngwaf_configured !== "boolean" ||
    typeof payload.fastly_bots_available !== "boolean" ||
    !settings ||
    typeof settings !== "object" ||
    typeof (settings as Record<string, unknown>).needs_login !== "boolean" ||
    !debugState ||
    typeof debugState !== "object"
  ) {
    throw new Error("Invalid Cloud bootstrap response");
  }
  if (scoped) {
    assertCurrent();
    return response;
  }
  acceptCurrent();
  const userObj =
    user && typeof user === "object"
      ? (user as { id?: string | null; role?: string | null })
      : null;
  const needsLogin = Boolean((settings as Record<string, unknown>).needs_login);
  const maskIps = Boolean((settings as Record<string, unknown>).mask_ips);
  const nextSessionKey = needsLogin
    ? null
    : `${userObj?.id ?? ""}|${userObj?.role ?? ""}|${maskIps ? "1" : "0"}`;
  if (
    needsLogin ||
    (_lastBootstrapSessionKey !== null && _lastBootstrapSessionKey !== nextSessionKey)
  ) {
    clearCloudSessionKeys();
  }
  _lastBootstrapSessionKey = nextSessionKey;
  _lastBootstrapRole = needsLogin ? null : (userObj?.role ?? null);
  _lastBootstrapMaskIps = needsLogin ? false : maskIps;
  await setDashboardCacheIdentity(cloudCacheIdentity(payload), assertCurrent);
  assertCurrent();
  if (!needsLogin) {
    seedCloudMetadata("/api/services", JSON.stringify({ services: payload.services }));
    if (
      payload.log_fields_catalog &&
      typeof payload.log_fields_catalog === "object" &&
      !Array.isArray(payload.log_fields_catalog)
    ) {
      const rawCatalog = payload.log_fields_catalog as Record<string, unknown>;
      const baseCatalog = Array.isArray(rawCatalog.fields)
        ? {
            ...rawCatalog,
            fields: rawCatalog.fields.filter(
              (f) => !Boolean((f as Record<string, unknown> | null | undefined)?.is_custom),
            ),
          }
        : rawCatalog;
      seedCloudMetadata("/api/log-fields/catalog", JSON.stringify(baseCatalog));
    }
  }
  await syncOpsCacheForSession({
    userId: needsLogin ? null : (userObj?.id ?? null),
    role: needsLogin ? null : (userObj?.role ?? null),
    maskIps,
    needsLogin,
  }, assertCurrent);
  assertCurrent();
  return response;
}

function isAdapterAbortError(error: unknown): boolean {
  return (error instanceof DOMException && error.name === "AbortError") ||
    (error instanceof Error && error.name === "AbortError");
}

class UnknownFilterFieldError extends Error {}

class InvalidUriEncodingError extends Error {
  constructor() {
    super("Malformed percent-encoded parameter");
    this.name = "InvalidUriEncodingError";
  }
}

function decodeUriStrict(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new InvalidUriEncodingError();
  }
}

function decodeUriOrRaw(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    return raw;
  }
}

function assertAdapterEpoch(request: Request, entryMetaEpoch: number): void {
  request.signal.throwIfAborted();
  if (entryMetaEpoch !== currentStoreMetaEpoch()) {
    throw abortError();
  }
}

async function loadCloudCatalog(
  request: Request,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
) {
  assertAdapterEpoch(request, entryMetaEpoch);
  const response = await fetchCloudMetadata("/api/log-fields/catalog", request.signal);
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!response.ok) return response;
  const catalogText = response.status === 204 ? "" : await response.text();
  assertAdapterEpoch(request, entryMetaEpoch);
  const catalog = (
    catalogText.trim()
      ? JSON.parse(catalogText)
      : { fields: [], groups: [] }
  ) as components["schemas"]["LogFieldsCatalogResponse"];
  const serviceId = queryOrHeaderServiceId(request, new URL(request.url).searchParams);
  if (!serviceId) return cloudLogFieldsCatalog(catalog);
  const services = await fetchCloudMetadata("/api/services", request.signal);
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!services.ok) return services;
  const servicesText = services.status === 204 ? "" : await services.text();
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!servicesText.trim()) return cloudLogFieldsCatalog(catalog);
  const payload = JSON.parse(servicesText) as {
    services?: Array<{ service_id: string; log_fields?: { custom_fields?: Array<Record<string, unknown>> } }>;
  };
  const service = payload.services?.find((item) => item.service_id === serviceId);
  if (!service) return jsonResponse({ detail: { error: "service_not_found" } }, request, undefined, 404);
  return cloudLogFieldsCatalog(catalog, service.log_fields);
}

function customFieldType(sqlType: unknown): CustomField["type"] {
  const type = String(sqlType).toUpperCase();
  if (type === "BIGINT" || type === "INT64") return "bigint";
  if (type.includes("BOOL")) return "boolean";
  return /INT|FLOAT|DOUBLE|DECIMAL|REAL/.test(type) ? "number" : "string";
}

/** Catalog types of the custom fields `ids` names; a 400 when one isn't in the catalog. */
async function catalogCustomFields(
  request: Request,
  ids: ReadonlySet<string>,
  unknownDetail: string,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
): Promise<CustomField[] | Response> {
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!ids.size) return [];
  const catalog = await loadCloudCatalog(request, entryMetaEpoch);
  assertAdapterEpoch(request, entryMetaEpoch);
  if (catalog instanceof Response) return catalog;
  const fields: CustomField[] = (catalog.fields ?? [])
    .filter((field) => field.is_custom && ids.has(field.id))
    .map((field) => ({
      id: field.id,
      type: customFieldType(field.sql_type),
    }));
  if ([...ids].some((id) => !fields.some((field) => field.id === id))) {
    return jsonResponse(
      { detail: { error: "unknown_filter_field", message: unknownDetail, messages: [unknownDetail] } },
      request,
      undefined,
      400,
    );
  }
  return fields;
}

let analyticalQueue = Promise.resolve();
/** Needed-column bytes a speculative Insights prefetch may load. */
const PREFETCH_PROJECTION_BYTES = 32 * 1024 * 1024;
const FOLLOWUP_PROJECTION_BYTES = 16 * 1024 * 1024;
const OOM_CHUNK_MAX_BYTES = 16 * 1024 * 1024;
const OOM_CHUNK_MIN_BYTES = 8 * 1024 * 1024;
const FOLLOWUP_MAX_FILES = 256;
/** What is left of one follow-up's byte budget while its detectors are read as several smaller scans. */
type FollowUpBudget = { remaining: number; measured: number };

function isReadOnlyCloudPost(path: string): boolean {
  return (
    DASHBOARD_PATH.test(path) ||
    path === "/api/dashboard/bubbleup" ||
    path === "/api/dashboard/field-values" ||
    path === "/api/field-values" ||
    path === "/api/web-vitals" ||
    path === "/api/ux-events" ||
    path === "/api/telemetry/query" ||
    path === "/api/provision/validate" ||
    path === "/api/admin/log-fields/preview" ||
    path === "/api/admin/log-fields/custom/validate" ||
    path === "/api/insights/patterns" ||
    path === "/api/query/pipe" ||
    path === "/api/mcp" ||
    /^\/api\/services\/[^/]+\/control-room\/correlate$/.test(path) ||
    /^\/api\/services\/[^/]+\/scoring\/exclude-regex\/validate$/.test(path) ||
    /^\/api\/services\/[^/]+\/custom-fields\/validate-vcl$/.test(path)
  );
}

function isLocalScan(path: string, method: string): boolean {
  if (!["GET", "POST"].includes(method)) return false;
  if (method === "GET" && /^\/api\/services\/[^/]+\/rum\/(?:request-log|waterfall)$/.test(path)) return true;
  if (method === "POST" && path === "/api/dashboard/bubbleup") return true;
  if (method === "POST" && path === "/api/network/bundle") return true;
  const scoring = path.match(/^\/api\/services\/[^/]+\/scoring\/(.+)$/);
  if (scoring) return method === "GET" && (CLOUD_SCORING_SCAN_ROUTES.has(scoring[1]) || /^sessions\/[^/]+\/events$/.test(scoring[1]));
  if (path === "/api/insight-availability") return method === "GET";
  return /^\/api\/(?:origin\/aggregates|performance(?:\/aggregates)?|security\/(?:aggregates|bundle|proxies\/export|threat-intel)|network(?:-health|-quality)|value\/summary|assets\/aggregates|cmcd\/aggregates|sessions(?:\/detail)?|query(?:\/pipe)?|insights(?:\/(?:cache-collapse-detail|patterns))?|usage\/rum-breakdown)$/.test(path) ||
    /^\/api\/services\/[^/]+\/rum\/(?:analytics|live-events)$/.test(path);
}

/**
 * An Insights scan covers the window plus the baseline the page selected, read
 * from summaries when they can answer it. A range over the browser budget is
 * reported, never compared against a shorter baseline.
 */
async function prepareInsightsScan(
  request: Request,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
  followUpBudget?: FollowUpBudget,
  preloadedBaseline?: RollupResult | null,
): Promise<Request> {
  assertAdapterEpoch(request, entryMetaEpoch);
  if (request.method !== "POST" || new URL(request.url).pathname !== "/api/insights") {
    return prepareCloudScan(request, undefined, entryMetaEpoch);
  }
  const baseline = preloadedBaseline !== undefined
    ? preloadedBaseline
    : await cloudInsightsBaseline(request, entryMetaEpoch);
  assertAdapterEpoch(request, entryMetaEpoch);
  return prepareCloudScan(request, baseline ?? undefined, entryMetaEpoch, followUpBudget);
}

async function cloudNetworkShieldingPreflight(
  request: Request,
): Promise<Response | null> {
  const params = await readRequestParams(request);
  const sections = params.sections;
  if (!Array.isArray(sections) || sections.length !== 1 || sections[0] !== "shielding_analysis") {
    return null;
  }
  const serviceId = bodyOrHeaderServiceId(request, params, decodeUriStrict);
  const edgeOnly = typeof params.edge_only === "boolean"
    ? params.edge_only
    : (await loadServiceRollupFlags(serviceId, request.signal)).edge_only;
  if (edgeOnly === true) {
    return jsonResponse(
      {
        available: true,
        shielding_analysis: {
          has_data: false,
          edge_only: true,
          rows: [],
          total_routes: 0,
          truncated: false,
        },
      },
      request,
    );
  }
  const enabled = await cloudActiveLogFieldIds(serviceId, request.signal).catch((error: unknown) => {
    if (request.signal.aborted) throw error;
    return null;
  });
  if (!enabled) return null;
  const missing = ["edge", "rid", "prid", "pop"].filter((field) => !enabled.has(field));
  if (!enabled.has("ottfb") && !enabled.has("ttfb")) missing.push("ttfb");
  if (missing.length > 0) {
    return jsonResponse(
      {
        available: true,
        shielding_analysis: {
          has_data: false,
          requires_fields: missing,
          rows: [],
          total_routes: 0,
          truncated: false,
        },
      },
      request,
    );
  }
  return null;
}

async function loadServiceRollupFlags(
  serviceId: string | undefined,
  signal: AbortSignal,
): Promise<{
  active_log_field_ids?: string[];
  edge_only?: boolean;
  cmcd_available?: boolean;
}> {
  try {
    const response = await fetchCloudMetadata("/api/services", signal);
    if (!response.ok) return {};
    const payload = (await response.json()) as {
      services?: Array<{
        service_id?: string;
        active_log_field_ids?: string[];
        edge_only?: boolean;
        cmcd?: { enabled?: boolean };
      }>;
    };
    const services = payload.services;
    if (!Array.isArray(services) || services.length === 0) return {};
    const service =
      serviceId === undefined
        ? services[0]
        : services.find((item) => item.service_id === serviceId);
    if (!service) return {};
    const activeIds = Array.isArray(service.active_log_field_ids)
      ? service.active_log_field_ids
      : undefined;
    return {
      ...(activeIds ? { active_log_field_ids: activeIds } : {}),
      ...(typeof service.edge_only === "boolean" ? { edge_only: service.edge_only } : {}),
      cmcd_available:
        Boolean(service.cmcd?.enabled) ||
        Boolean(activeIds?.includes("cmcd_sid")),
    };
  } catch (error) {
    if (signal.aborted) throw error;
    return {};
  }
}

/**
 * Answers a summary read (`answerFromRollup`) in the dashboard engine worker, so
 * decoding and merging summaries stays off the main thread, or in-thread over
 * the same range-loader source where there is no Worker (tests, SSR).
 */
function rollupAnswer(
  path: string,
  params: Record<string, unknown>,
  serviceId: string | undefined,
  signal: AbortSignal,
  options?: { rawManifest?: Manifest; rollupManifest?: PrefetchedRollupManifest },
): Promise<unknown> {
  return answerRollupInWorker(path, params, serviceId, signal, options)
    ?? answerFromRollup(path, params, cloudFileSource(serviceId), signal, options);
}

async function prefetchRollupManifest(
  serviceId: string | undefined,
  start: string,
  end: string,
  request: Request,
  entryMetaEpoch: number,
): Promise<PrefetchedRollupManifest | undefined> {
  if (typeof Worker === "undefined") return undefined;
  const startMs = Date.parse(start);
  const endMs = Date.parse(end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) {
    return undefined;
  }
  const listFrom = new Date(Math.floor(startMs / 1000) * 1000).toISOString();
  const listTo = new Date(Math.ceil(endMs / 1000) * 1000).toISOString();
  const rollupManifest = await fetchManifestWithSummaries(
    cloudFileSource(serviceId).fetchJson,
    listFrom,
    listTo,
    request.signal,
  ).catch((error: unknown) => {
    if (request.signal.aborted || isAdapterAbortError(error) || isCatalogHeadBehindError(error)) {
      throw error;
    }
    return undefined;
  });
  assertAdapterEpoch(request, entryMetaEpoch);
  return rollupManifest;
}

/**
 * Serves an unfiltered /network read from v3 summaries over the range and
 * service the raw scan would use, so it neither waits for queued scans nor
 * loads DuckDB. Null (or a summary failure) leaves the read to the raw scan. A
 * partial answer has only its missing parts read raw, over the summaries' range.
 */
async function cloudNetworkRollup(
  request: Request,
  path: string,
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
): Promise<Response | null> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const params = await readRequestParams(request) as NetworkQueryParams & Record<string, unknown>;
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!networkRollupEligible(path, params)) return null;
  prewarmRollupWorker();
  const tokenWindow = params.network_residual ? null : resolveRangeTokenWindow(params.range_token, params.anchor);
  let end = tokenWindow?.end ?? String(params.end_time ?? params.end ?? "");
  if (!end) {
    const response = await withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) return null;
    end = (await response.json() as { latest_log_at?: string | null }).latest_log_at ?? new Date().toISOString();
    assertAdapterEpoch(request, entryMetaEpoch);
  }
  const { start } = tokenWindow ?? queryRange({ ...params, end }, 24);
  const serviceId = bodyOrHeaderServiceId(request, params, decodeUriStrict);
  const serviceFlags = await loadServiceRollupFlags(serviceId, request.signal);
  assertAdapterEpoch(request, entryMetaEpoch);
  const isStandaloneShielding =
    path === "/api/network-health" &&
    Array.isArray(params.sections) &&
    params.sections.length === 1 &&
    params.sections[0] === "shielding_analysis";
  const rollupManifest = await prefetchRollupManifest(serviceId, start, end, request, entryMetaEpoch);
  let answer: unknown;
  try {
    answer = await rollupAnswer(path, {
      ...params,
      start_time: start,
      end_time: end,
      ...serviceId ? { service_id: serviceId } : {},
      ...(serviceFlags.active_log_field_ids ? { active_log_field_ids: serviceFlags.active_log_field_ids } : {}),
      ...(typeof serviceFlags.edge_only === "boolean" ? { edge_only: serviceFlags.edge_only } : {}),
    }, serviceId, request.signal, rollupManifest ? { rollupManifest } : undefined);
    assertAdapterEpoch(request, entryMetaEpoch);
  } catch (error) {
    if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || isAdapterAbortError(error) || error instanceof InvalidUriEncodingError || isCatalogHeadBehindError(error)) {
      throw error;
    }
    console.warn("fla: /network summaries failed; reading raw Parquet", error);
    return null;
  }
  if (isShieldingPartial(answer)) {
    return cloudNetworkShielding(request, path, entryMetaEpoch, { ...answer, start, end });
  }
  if (!isNetworkPartial(answer)) return answer ? jsonResponse(answer, request) : null;
  const residual = await handleCloudRequest(new Request(request.url, {
    method: "POST", headers: request.headers, signal: request.signal,
    body: JSON.stringify({ ...params, range_token: undefined, anchor: undefined, ...answer.residual, network_residual: true }),
  }), origin, entryMetaEpoch);
  assertAdapterEpoch(request, entryMetaEpoch);
  if (!residual?.ok) return residual;
  return jsonResponse(mergeNetworkPartial(answer, await residual.json()), request);
}

const SHIELDING_PHASE1_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "edge", "prid", "pop", "fastly_pop", "ottfb", "ttfb",
] as const;
const SHIELDING_PHASE2_BASE_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "edge", "rid", "pop", "fastly_pop", "ottfb", "ttfb",
] as const;
const SHIELDING_EXACT_LIMIT = 20_000;

function linearPercentile(sorted: readonly number[], q: number): number | null {
  const n = sorted.length;
  if (n === 0) return null;
  if (n === 1) return sorted[0];
  const idx = q * (n - 1);
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  if (lo === hi) return sorted[lo];
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (idx - lo);
}

/**
 * Two-phase raw `shielding_analysis` join: Phase 1 reads only shield rows
 * (`requireAnyColumns: ["prid"]`, omitting `rid`), and Phase 2 reads `rid`
 * only across the narrowed `[minShieldTs - 600s, maxShieldTs + 600s]` window.
 */
async function cloudNetworkShielding(
  request: Request,
  path: string,
  entryMetaEpoch: number,
  partial?: ShieldingPartial & { start: string; end: string },
): Promise<Response | null> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const params = await readRequestParams(request) as NetworkQueryParams & Record<string, unknown>;
  assertAdapterEpoch(request, entryMetaEpoch);
  const sections = params.sections;
  if (!Array.isArray(sections) || sections.length !== 1 || sections[0] !== "shielding_analysis") {
    return null;
  }
  const tokenWindow = params.network_residual ? null : resolveRangeTokenWindow(params.range_token, params.anchor);
  let end = partial?.end ?? tokenWindow?.end ?? String(params.end_time ?? params.end ?? "");
  if (!end) {
    const response = await withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) throw new Error(`Cloud range discovery failed (${response.status})`);
    const extents = await response.json() as { latest_log_at?: string | null };
    end = extents.latest_log_at ?? new Date().toISOString();
  }
  const { start } = partial ?? tokenWindow ?? queryRange({ ...params, end }, 24);
  const startMs = Date.parse(start);
  const endMs = Date.parse(end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs >= endMs) {
    throw new Error("Invalid Cloud query time range");
  }
  const scanEnd = tokenWindow ? new Date(endMs + 1).toISOString() : end;
  const serviceId = bodyOrHeaderServiceId(request, params, decodeUriStrict);
  const safeLimit = Math.max(1, Math.min(200, Math.trunc(Number(params.top_n ?? 30) || 30)));
  const isUnfiltered =
    !params.filter_country &&
    (params.filter_asn === undefined || params.filter_asn === "") &&
    !params.filter_pop &&
    !hasFilterValues(params.filters) &&
    !hasFilterValues(params.custom_filters);
  const cacheKey = isUnfiltered && !partial
    ? `${currentStoreMetaEpoch()}|${currentCloudMetadataEpoch()}|${dashboardIdentityInvalidationGeneration()}|${currentOpsCacheEpoch()}|${serviceId ?? ""}|${start}|${scanEnd}|${safeLimit}`
    : null;
  if (cacheKey) {
    const cached = shieldingCache.get(cacheKey);
    if (cached) {
      shieldingCache.delete(cacheKey);
      shieldingCache.set(cacheKey, cached);
      const body = path === "/api/network/bundle"
        ? networkBundle(cached, null, null, null)
        : cached;
      return jsonResponse(body, request);
    }
  }

  let customFields: CustomField[] = [];
  if (serviceId) {
    const catalogUrl = new URL("/api/log-fields/catalog", request.url);
    catalogUrl.searchParams.set("service_id", serviceId);
    const catalog = await loadCloudCatalog(new Request(catalogUrl, request), entryMetaEpoch);
    assertAdapterEpoch(request, entryMetaEpoch);
    if (catalog instanceof Response) throw new Error(`Cloud field discovery failed (${catalog.status})`);
    customFields = (catalog.fields ?? []).filter((field) => field.is_custom).map((field) => ({
      id: field.id,
      type: customFieldType(field.sql_type),
    }));
  }

  const previous = analyticalQueue;
  let release!: () => void;
  analyticalQueue = new Promise<void>((resolve) => { release = resolve; });
  const loading = beginCloudLoading("files");
  let success = false;
  let activeCols: readonly string[] | null = [...SHIELDING_PHASE1_COLUMNS];
  try {
    await previous;
    assertAdapterEpoch(request, entryMetaEpoch);
    const shieldByPrid = new Map<string, Array<{ pop: string; ottfbUs: number | null }>>();
    const edgeIntervals: TimeInterval[] = [];
    for (const iv of partial?.intervals ?? [{ startMs, endMs }]) {
      let minShieldTs = Infinity;
      let maxShieldTs = -Infinity;
      const collectShields = async (loaded: DuckDBReadContext, chunk: RangeChunkInfo) => {
        loaded.assertCurrent();
        assertAdapterEpoch(request, entryMetaEpoch);
        const present = await loaded.getPresentColumns();
        if (present.size > 0 && (!present.has("prid") || !present.has("edge"))) return;
        const timeWhere = buildNetworkWhereClause({
          start_time: Math.max(iv.startMs, chunk.fromMs), end_time: Math.min(iv.endMs, chunk.toMs), service_id: serviceId,
        });
        const popExpr = present.has("fastly_pop") && present.has("pop")
          ? 'COALESCE(NULLIF("pop", \'\'), "fastly_pop")'
          : present.has("fastly_pop")
            ? '"fastly_pop"'
            : present.has("pop") || present.size === 0
              ? '"pop"'
              : 'NULL::VARCHAR';
        const ottfbUsExpr = present.has("ottfb") && present.has("ttfb")
          ? 'COALESCE("ottfb", "ttfb" * 1000000.0)'
          : present.has("ottfb") || present.size === 0
            ? '"ottfb"'
            : present.has("ttfb")
              ? '("ttfb" * 1000000.0)'
              : 'NULL::DOUBLE';
        const sql = `SELECT "prid", ${popExpr} AS pop, ${ottfbUsExpr} AS ottfb_us, "ts_ms"
           FROM requests
           WHERE ${timeWhere} AND "edge" = false AND "prid" IS NOT NULL AND "prid" != ''`;
        await loaded.forEachRow(sql, r => {
          const prid = typeof r.prid === "string" ? r.prid : String(r.prid ?? "");
          if (!prid) return;
          const pop = r.pop == null ? "" : String(r.pop).toUpperCase();
          const ottfbRaw = r.ottfb_us != null ? Number(r.ottfb_us) : NaN;
          const ottfbUs = Number.isFinite(ottfbRaw) ? ottfbRaw : null;
          const list = shieldByPrid.get(prid);
          if (list) list.push({ pop, ottfbUs });
          else shieldByPrid.set(prid, [{ pop, ottfbUs }]);
          const tsVal = r.ts_ms != null ? Number(r.ts_ms) : NaN;
          if (Number.isFinite(tsVal)) {
            if (tsVal < minShieldTs) minShieldTs = tsVal;
            if (tsVal > maxShieldTs) maxShieldTs = tsVal;
          }
        }, request.signal);
      };
      await streamCloudRange(
        partial ? new Date(iv.startMs).toISOString() : start,
        partial ? new Date(iv.endMs).toISOString() : scanEnd,
        request.signal,
        ["request"],
        {
          serviceId, customFields,
          projection: { columns: [...SHIELDING_PHASE1_COLUMNS], requireAnyColumns: ["prid"] },
        },
        collectShields,
      );
      if (Number.isFinite(minShieldTs)) {
        edgeIntervals.push({
          startMs: Math.max(startMs, Math.floor(minShieldTs - 600_000)),
          endMs: Math.min(Date.parse(scanEnd), Math.ceil(maxShieldTs + 600_000)),
        });
      }
    }

    const mixed = partial ? new Map<string, RollupAgg>() : null;
    if (mixed && partial) {
      for (const [key, requests, hist] of partial.routes) {
        const agg = getOrCreateAgg(mixed, key);
        agg.requests = requests;
        agg.hists.overhead = hist ? Histogram.fromBytes(hist) : null;
      }
    }

    const routeAcc = new Map<string, {
      edgePop: string;
      shieldPop: string;
      requests: number;
      samples: number[] | null;
      digest: TDigest | null;
    }>();

    if (shieldByPrid.size > 0) {
      if (!edgeIntervals.length) edgeIntervals.push({ startMs, endMs: Date.parse(scanEnd) });
      for (const { startMs: edgeFromMs, endMs: edgeToMs } of mergeTimeIntervals(edgeIntervals)) {
        const filterCols = extractFilterFieldNames(params.filters, params.custom_filters);
        const whereCols: string[] = [];
        if (params.filter_country) whereCols.push("country", "geo_country");
        if (params.filter_asn !== undefined && params.filter_asn !== "" && Number.isFinite(Number(params.filter_asn))) {
          whereCols.push("asn", "client_asn");
        }
        const phase2Cols = filterCols === null
          ? null
          : [...new Set([...SHIELDING_PHASE2_BASE_COLUMNS, ...whereCols, ...filterCols])];
        activeCols = phase2Cols;
        const rowGroupFilters = extractRowGroupFilters(params);
        const ridFilterSql = shieldByPrid.size <= 5000
          ? ` AND "rid" IN (${[...shieldByPrid.keys()].map(duckSqlString).join(", ")})`
          : "";

        await streamCloudRange(
          new Date(edgeFromMs).toISOString(),
          new Date(edgeToMs).toISOString(),
          request.signal,
          ["request"],
          {
            serviceId,
            customFields,
            ...phase2Cols ? {
              projection: {
                columns: phase2Cols,
                ...rowGroupFilters.length ? { filters: rowGroupFilters } : {},
              },
            } : {},
          },
          async (loaded, chunk) => {
            loaded.assertCurrent();
            assertAdapterEpoch(request, entryMetaEpoch);
            const present = await loaded.getPresentColumns();
            if (present.size > 0 && (!present.has("rid") || !present.has("edge"))) return;
            const edgeWhere = buildNetworkWhereClause({
              ...params,
              start_time: Math.max(edgeFromMs, chunk.fromMs),
              end_time: Math.min(edgeToMs, endMs, chunk.toMs),
              ...(serviceId ? { service_id: serviceId } : {}),
              customColumnTypes: loaded.getCustomColumnTypes(),
            });
            const popExpr = present.has("fastly_pop") && present.has("pop")
              ? 'COALESCE(NULLIF("pop", \'\'), "fastly_pop")'
              : present.has("fastly_pop")
                ? '"fastly_pop"'
                : present.has("pop") || present.size === 0
                  ? '"pop"'
                  : 'NULL::VARCHAR';
            const ottfbUsExpr = present.has("ottfb") && present.has("ttfb")
              ? 'COALESCE("ottfb", "ttfb" * 1000000.0)'
              : present.has("ottfb") || present.size === 0
                ? '"ottfb"'
                : present.has("ttfb")
                  ? '("ttfb" * 1000000.0)'
                  : 'NULL::DOUBLE';
            const sql = `SELECT "rid", ${popExpr} AS pop, ${ottfbUsExpr} AS ottfb_us
               FROM requests
               WHERE ${edgeWhere} AND "edge" = true AND "rid" IS NOT NULL AND "rid" != ''${ridFilterSql}`;
            await loaded.forEachRow(sql, r => {
              const rid = typeof r.rid === "string" ? r.rid : String(r.rid ?? "");
              if (!rid) return;
              const shields = shieldByPrid.get(rid);
              if (!shields) return;
              const edgePop = r.pop == null ? "" : String(r.pop).toUpperCase();
              const eOttfbRaw = r.ottfb_us != null ? Number(r.ottfb_us) : NaN;
              const eOttfbUs = Number.isFinite(eOttfbRaw) ? eOttfbRaw : null;
              for (const shield of shields) {
                if (mixed) {
                  const agg = getOrCreateAgg(mixed, JSON.stringify([edgePop, shield.pop]));
                  agg.requests++;
                  if (eOttfbUs !== null && shield.ottfbUs !== null) {
                    (agg.hists.overhead ??= new Histogram()).add(Math.round(eOttfbUs - shield.ottfbUs));
                  }
                  continue;
                }
                const routeKey = `${edgePop}\0${shield.pop}`;
                let entry = routeAcc.get(routeKey);
                if (!entry) {
                  entry = { edgePop, shieldPop: shield.pop, requests: 0, samples: [], digest: null };
                  routeAcc.set(routeKey, entry);
                }
                entry.requests += 1;
                if (eOttfbUs !== null && shield.ottfbUs !== null) {
                  const overheadMs = (eOttfbUs - shield.ottfbUs) / 1000.0;
                  if (entry.samples !== null) {
                    if (entry.samples.length < SHIELDING_EXACT_LIMIT) {
                      entry.samples.push(overheadMs);
                    } else {
                      const td = new TDigest();
                      for (const sample of entry.samples) td.add(sample);
                      td.add(overheadMs);
                      entry.digest = td;
                      entry.samples = null;
                    }
                  } else {
                    entry.digest!.add(overheadMs);
                  }
                }
              }
            }, request.signal);
          },
        );
      }
    }

    if (mixed) {
      for (const { hists } of mixed.values()) {
        const h = hists.overhead;
        // The histogram collapses nonpositive samples. Let the raw join resolve ambiguous ranks.
        if (h && h.min < 0 && h.min !== h.max && h.under * 2 >= h.count()) return null;
      }
    }
    const allRoutes = [...routeAcc.values()].map((entry) => {
      let p50Ms: number | null = null;
      let p95Ms: number | null = null;
      let p99Ms: number | null = null;
      if (entry.samples !== null && entry.samples.length > 0) {
        entry.samples.sort((a, b) => a - b);
        p50Ms = linearPercentile(entry.samples, 0.5);
        p95Ms = linearPercentile(entry.samples, 0.95);
        p99Ms = linearPercentile(entry.samples, 0.99);
      } else if (entry.digest) {
        p50Ms = entry.digest.quantile(0.5);
        p95Ms = entry.digest.quantile(0.95);
        p99Ms = entry.digest.quantile(0.99);
      }
      return enrichShieldingRouteWithPopDistance({
        edge_pop: entry.edgePop,
        shield_pop: entry.shieldPop,
        requests: entry.requests,
        p50_ms: p50Ms,
        p95_ms: p95Ms,
        p99_ms: p99Ms,
      });
    });

    const byReqs = [...allRoutes].sort((a, b) => b.requests - a.requests).slice(0, safeLimit);
    const byOvh = [...allRoutes]
      .sort((a, b) => (b.p50_ms ?? -Infinity) - (a.p50_ms ?? -Infinity))
      .slice(0, safeLimit);
    const kept = new Map<string, (typeof allRoutes)[number]>();
    for (const r of [...byReqs, ...byOvh]) kept.set(`${r.edge_pop}\0${r.shield_pop}`, r);
    const rows = [...kept.values()].sort((a, b) => b.requests - a.requests);

    const healthPayload: Record<string, unknown> = {
      available: true,
      shielding_analysis: mixed ? shapeShieldingRoutes(mixed, safeLimit) : {
        has_data: rows.length > 0,
        rows,
        total_routes: allRoutes.length,
        truncated: allRoutes.length > rows.length,
      },
    };
    if (cacheKey) {
      if (shieldingCache.size >= SHIELDING_CACHE_MAX) {
        const oldestKey = shieldingCache.keys().next().value;
        if (oldestKey !== undefined) shieldingCache.delete(oldestKey);
      }
      shieldingCache.set(cacheKey, healthPayload);
    }
    success = true;
    const responseBody = path === "/api/network/bundle"
      ? networkBundle(healthPayload, null, null, null)
      : healthPayload;
    return jsonResponse(responseBody, request);
  } catch (error) {
    if (error instanceof CloudBudgetError) {
      throw networkBudgetError(error, ["shielding"], activeCols);
    }
    throw error;
  } finally {
    loading.finish(success);
    release();
  }
}

type SectionDispatchContext = {
  request: Request;
  pathname: string;
  url: URL;
  searchParams: URLSearchParams;
  method: string;
  entryMetaEpoch: number;
  read?: DuckDBReadContext;
  chunkPlan?: ChunkedScanPlan;
};

type SectionRollup = {
  label: string;
  eligible: (path: string, params: Record<string, unknown>) => boolean;
  loadsServiceFlags?: boolean;
  prefetchRollupManifest?: boolean;
  validateKnownFilterFields?: boolean;
  validateFilters?: (
    params: Record<string, unknown>,
    catalogCustomFieldNames: ReadonlySet<string>,
  ) => boolean;
  enrichParams?: (ctx: {
    request: Request;
    url: URL;
    params: Record<string, unknown>;
    body: Record<string, unknown>;
  }) => void;
  enrichRollupParams?: (
    params: Record<string, unknown>,
    serviceFlags: {
      active_log_field_ids?: string[];
      edge_only?: boolean;
      cmcd_available?: boolean;
    },
  ) => Record<string, unknown>;
  scanColumns?: (
    path: string,
    params: Record<string, unknown>,
    customFieldNames?: ReadonlySet<string>,
  ) => string[] | null;
  requireAnyColumns?: readonly string[];
  dispatch?: (ctx: SectionDispatchContext) => Promise<Response | null>;
  /** Starts side reads alongside the summaries and returns how to finish their answer. */
  decorate?: (
    start: string,
    end: string,
    params: Record<string, unknown>,
    signal?: AbortSignal,
  ) => (answer: unknown) => Promise<unknown>;
};

type NgwafBotsEdgePayload = CloudComponents["schemas"]["NgwafBotsResponse"];

function securityNgwafBotsDecorator(
  start: string,
  end: string,
  params: Record<string, unknown>,
  signal?: AbortSignal,
): (answer: unknown) => Promise<unknown> {
  const sections = Array.isArray(params.sections)
    ? params.sections.map(String)
    : typeof params.sections === "string"
      ? params.sections.split(",").map((s) => s.trim()).filter(Boolean)
      : null;
  const wantsNgwaf =
    sections === null ||
    sections.includes("ngwaf_verified_bots") ||
    sections.includes("ngwaf_verified_bots_ts") ||
    sections.includes("top_bots");
  if (!wantsNgwaf) return async (answer) => answer;

  const serviceId = typeof params.service_id === "string" ? params.service_id : undefined;
  const bucketSeconds = Math.max(60, Math.trunc(Number(params.bucket_seconds) || 60));
  const pending: Promise<NgwafBotsEdgePayload | null> = (async () => {
    try {
      const svcRes = await fetchCloudMetadata("/api/services", signal ?? new AbortController().signal);
      if (!svcRes.ok) return null;
      const payload = (await svcRes.json()) as {
        services?: Array<{ service_id?: string; ngwaf_workspace_id?: string | null; ngwaf_configured?: boolean }>;
      };
      const services = payload.services ?? [];
      const svc = serviceId ? services.find((s) => s.service_id === serviceId) : services[0];
      if (!svc?.ngwaf_workspace_id && svc?.ngwaf_configured !== true) return null;
      const qs = new URLSearchParams({
        from: start,
        to: end,
        bucket_seconds: String(bucketSeconds),
      });
      return await adminRequest<NgwafBotsEdgePayload>(`/api/security/ngwaf-bots?${qs.toString()}`, { signal });
    } catch {
      return null;
    }
  })();

  return async (answer: unknown) => {
    if (!answer || typeof answer !== "object") return answer;
    const ngwaf = await pending;
    if (!ngwaf || !ngwaf.ngwaf_configured) return answer;
    const record = answer as Record<string, unknown>;
    return {
      ...record,
      ngwaf_configured: true,
      ...(sections === null || sections.includes("ngwaf_verified_bots")
        ? { ngwaf_verified_bots: ngwaf.ngwaf_verified_bots ?? [] }
        : {}),
      ...(sections === null || sections.includes("ngwaf_verified_bots_ts")
        ? { ngwaf_verified_bots_ts: ngwaf.ngwaf_verified_bots_ts ?? [] }
        : {}),
      ...(sections === null || sections.includes("top_bots")
        ? { ngwaf_bots: ngwaf.ngwaf_bots ?? [] }
        : {}),
    };
  };
}

async function parseRequestParams(
  request: Request,
  searchParams: URLSearchParams,
  method: string,
): Promise<Record<string, unknown>> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of searchParams.entries()) {
    out[k] = v;
  }
  if (method === "POST" || method === "PUT" || method === "PATCH") {
    const body = (await request.clone().json().catch(() => ({}))) as Record<
      string,
      unknown
    >;
    if (body && typeof body === "object") {
      Object.assign(out, body);
    }
  }
  const headerSid = request.headers.get("x-service-id");
  if (headerSid && !out.service_id) {
    out.service_id = headerSid;
  }
  return out;
}

function enrichSecurityParams({
  request,
  url,
  params,
  body,
}: {
  request: Request;
  url: URL;
  params: Record<string, unknown>;
  body: Record<string, unknown>;
}): void {
  params.mask_ips =
    securityMaskIps(request, url, body) ||
    resolveRequestMaskIpsAndRole(request, body).maskIps;
}

function securityAnalyticsScanColumns(
  _path: string,
  params: Record<string, unknown>,
): string[] | null {
  return securityScanColumns(
    params.filters,
    Array.isArray(params.sections)
      ? params.sections.filter((s): s is string => typeof s === "string")
      : undefined,
    params.custom_filters,
  );
}

function withSecurityMaskIpsHeader(request: Request): Request {
  if (
    !controlRoomPrivacy(request).maskIps ||
    request.headers.get("x-mask-ips") === "1"
  ) {
    return request;
  }
  const headers = new Headers(request.headers);
  headers.set("x-mask-ips", "1");
  return new Request(request, { headers });
}

async function dispatchSecurity({
  request,
  pathname,
  url,
  searchParams,
  entryMetaEpoch,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  const secRequest = withSecurityMaskIpsHeader(request);
  if (pathname === "/api/security/threat-intel") {
    return chunkPlan
      ? handleSecurityRequestChunked(secRequest, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, url)
      : handleSecurityRequest(secRequest, pathname, url, read);
  }
  const secParams = await readRequestParams(secRequest);
  assertAdapterEpoch(secRequest, entryMetaEpoch);
  const secTokenWindow = resolveRangeTokenWindow(secParams.range_token, secParams.anchor);
  let end = secTokenWindow?.end ?? String(secParams.end_time ?? secParams.end ?? "");
  if (!end) {
    const extentsRes = await fetchCloudMetadata("/api/log-extents", secRequest.signal).catch(() => null);
    assertAdapterEpoch(secRequest, entryMetaEpoch);
    const extents = extentsRes?.ok
      ? ((await extentsRes.json().catch(() => null)) as { latest_log_at?: string | null } | null)
      : null;
    end = extents?.latest_log_at ?? new Date().toISOString();
  }
  const { start } = secTokenWindow ?? queryRange({ ...secParams, end }, 24);
  const secServiceId = bodyQueryOrHeaderServiceId(secRequest, secParams, searchParams);
  const finishNgwaf = securityNgwafBotsDecorator(start, end, {
    ...secParams,
    ...(secServiceId ? { service_id: secServiceId } : {}),
  });
  const rawRes = chunkPlan
    ? await handleSecurityRequestChunked(secRequest, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, url)
    : await handleSecurityRequest(secRequest, pathname, url, read);
  if (!rawRes || !rawRes.ok) return rawRes;
  const payload = (await rawRes.json()) as Record<string, unknown>;
  const decorated = (await finishNgwaf(payload)) as Record<string, unknown>;
  return jsonResponse(decorated, request);
}

async function dispatchPerformance({
  request,
  pathname,
  url,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  return chunkPlan
    ? handlePerformanceRequestChunked(request, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, url)
    : handlePerformanceRequest(request, pathname, url, read);
}

async function dispatchAssetsAggregates({
  request,
  pathname,
  searchParams,
  method,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  const params = await parseRequestParams(request, searchParams, method);
  const data = chunkPlan
    ? await queryAssetsAggregatesChunked(
        { ...params, signal: request.signal } as AssetsQueryParams,
        (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
      )
    : await handleAssetsRequest(pathname, {
        ...params,
        signal: request.signal,
        engine: read,
      } as AssetsQueryParams);
  return jsonResponse(data, request);
}

async function dispatchCmcdAggregates({
  request,
  pathname,
  searchParams,
  method,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  const params = await parseRequestParams(request, searchParams, method);
  const serviceId = String(params.service_id ?? "default");
  const cmcdFlags = await loadServiceRollupFlags(
    serviceId === "default" ? undefined : serviceId,
    request.signal,
  );
  const cmcdParams: CmcdQueryParams = {
    ...params,
    service_id: serviceId,
    ...(typeof cmcdFlags.cmcd_available === "boolean" && typeof params.available !== "boolean"
      ? { available: cmcdFlags.cmcd_available }
      : {}),
    signal: request.signal,
    engine: read,
  };
  const data = chunkPlan
    ? await queryCmcdAggregatesChunked(cmcdParams, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk))
    : await handleCmcdRequest(pathname, cmcdParams);
  return jsonResponse(data, request);
}

async function dispatchValueSummary({
  request,
  pathname,
  searchParams,
  method,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  const params = await parseRequestParams(request, searchParams, method);
  const data = chunkPlan
    ? await queryValueSummaryChunked(
        { ...params, signal: request.signal } as ValueQueryParams,
        (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
      )
    : await handleValueRequest(pathname, {
        ...params,
        signal: request.signal,
        engine: read,
      } as ValueQueryParams);
  return jsonResponse(data, request);
}

async function dispatchOriginAggregates({
  request,
  pathname,
  url,
  searchParams,
  method,
  read,
  chunkPlan,
}: SectionDispatchContext): Promise<Response | null> {
  const params = await (async () => {
    if (method !== "POST") return {} as Record<string, unknown>;
    return (await request.clone().json().catch(() => ({}))) as Record<string, unknown>;
  })();
  const originServiceId = bodyQueryOrHeaderServiceId(request, params, searchParams);
  const originFlags = await loadServiceRollupFlags(originServiceId, request.signal);
  if (originServiceId || typeof originFlags.edge_only === "boolean") {
    const enrichedUrl = new URL(request.url);
    if (originServiceId) enrichedUrl.searchParams.set("service_id", originServiceId);
    const bodyWithSvc =
      method === "POST"
        ? JSON.stringify({
            ...params,
            ...(originServiceId ? { service_id: originServiceId } : {}),
            ...(typeof originFlags.edge_only === "boolean" && typeof params.edge_only !== "boolean"
              ? { edge_only: originFlags.edge_only }
              : {}),
          })
        : undefined;
    const reqWithSvc = new Request(enrichedUrl, {
      method: request.method,
      headers: request.headers,
      signal: request.signal,
      ...(bodyWithSvc !== undefined ? { body: bodyWithSvc } : {}),
    });
    return chunkPlan
      ? handleOriginRequestChunked(reqWithSvc, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, enrichedUrl)
      : handleOriginRequest(reqWithSvc, pathname, enrichedUrl, read);
  }
  return chunkPlan
    ? handleOriginRequestChunked(request, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, url)
    : handleOriginRequest(request, pathname, url, read);
}

const SECTION_ROLLUPS: Record<string, SectionRollup> = {
  "/api/origin/aggregates": {
    label: "/origin",
    eligible: originRollupEligible,
    loadsServiceFlags: true,
    validateKnownFilterFields: true,
    scanColumns: originScanColumns,
    dispatch: dispatchOriginAggregates,
  },
  "/api/performance": {
    label: "/performance",
    eligible: performanceRollupEligible,
    scanColumns: (_path, params) => performanceScanColumns(params.filters, params.custom_filters),
    dispatch: dispatchPerformance,
  },
  "/api/performance/aggregates": {
    label: "/performance",
    eligible: performanceRollupEligible,
    scanColumns: (_path, params) => performanceScanColumns(params.filters, params.custom_filters),
    dispatch: dispatchPerformance,
  },
  "/api/security/aggregates": {
    label: "/security",
    eligible: securityRollupEligible,
    enrichParams: enrichSecurityParams,
    scanColumns: securityAnalyticsScanColumns,
    decorate: securityNgwafBotsDecorator,
    dispatch: dispatchSecurity,
  },
  "/api/security/bundle": {
    label: "/security",
    eligible: securityRollupEligible,
    enrichParams: enrichSecurityParams,
    scanColumns: securityAnalyticsScanColumns,
    decorate: securityNgwafBotsDecorator,
    dispatch: dispatchSecurity,
  },
  "/api/security/threat-intel": {
    label: "/security",
    eligible: securityRollupEligible,
    enrichParams: enrichSecurityParams,
    scanColumns: (_path, params) => threatIntelScanColumns(params.filters, params.custom_filters),
    dispatch: dispatchSecurity,
  },
  "/api/assets/aggregates": {
    label: "/assets",
    eligible: assetsRollupEligible,
    loadsServiceFlags: true,
    validateKnownFilterFields: true,
    validateFilters: (params, catalogCustomFieldNames) =>
      !Array.isArray(params.filters) ||
      params.filters.every(
        (clause) =>
          typeof clause?.column !== "string" ||
          isAllowedAssetFilterCol(clause.column, catalogCustomFieldNames),
      ),
    scanColumns: (_path, params, customFieldNames) =>
      assetsScanColumns(
        params.filters,
        params.sections,
        params.custom_filters,
        customFieldNames,
      ),
    dispatch: dispatchAssetsAggregates,
  },
  "/api/cmcd/aggregates": {
    label: "/cmcd",
    eligible: (_path, params) => cmcdRollupEligible(params as CmcdQueryParams),
    loadsServiceFlags: true,
    prefetchRollupManifest: false,
    enrichRollupParams: (params, serviceFlags) => ({
      ...params,
      ...(typeof serviceFlags.cmcd_available === "boolean"
        ? { available: serviceFlags.cmcd_available }
        : {}),
    }),
    scanColumns: (_path, params) =>
      cmcdScanColumns(params.filters, params.sections, params.custom_filters),
    requireAnyColumns: CMCD_REQUIRED_ANY_COLUMNS,
    dispatch: dispatchCmcdAggregates,
  },
  "/api/rum/analytics": { label: "/rum", eligible: (_path, params) => rumRollupEligible(params as RumQueryParams) },
  "/api/value/summary": {
    label: "/fastly-value",
    eligible: valueRollupEligible,
    decorate: valueStatsDecorator,
    scanColumns: (_path, params) => valueScanColumns(params),
    dispatch: dispatchValueSummary,
  },
};

const RUM_REQUEST_EDGE_COLUMNS = ["timestamp", "ts_ms", "service_id", "rid", "elapsed", "asn"] as const;

function assertEpochSignal(signal: AbortSignal, entryMetaEpoch: number): void {
  signal.throwIfAborted();
  if (entryMetaEpoch !== currentStoreMetaEpoch()) {
    throw abortError();
  }
}

async function loadRumRequestEdges(
  fromMs: number,
  toMs: number,
  rids: readonly string[],
  serviceId: string | undefined,
  signal: AbortSignal,
  entryMetaEpoch: number,
): Promise<Map<string, { edgeMs: number | null; asn: number | null }>> {
  const result = new Map<string, { edgeMs: number | null; asn: number | null }>();
  if (!rids.length || !(toMs > fromMs)) return result;
  assertEpochSignal(signal, entryMetaEpoch);

  const uniqueRids = [...new Set(rids.map((r) => String(r).trim()).filter(Boolean))];
  if (!uniqueRids.length) return result;
  const clauses = [
    serviceId && serviceId !== "default"
      ? serviceScopeSql(serviceId)
      : "1=1",
    "rid IS NOT NULL",
    "rid != ''",
    `ts_ms >= ${Math.floor(fromMs)}`,
    `ts_ms < ${Math.ceil(toMs)}`,
  ];
  if (uniqueRids.length <= 5000) {
    clauses.push(`rid IN (${uniqueRids.map(duckSqlString).join(", ")})`);
  }

  const acc = new Map<string, { edgeSum: number; edgeCnt: number; asn: number | null }>();
  await streamCloudRange(
    new Date(fromMs).toISOString(),
    new Date(toMs).toISOString(),
    signal,
    ["request"],
    {
      serviceId,
      projection: {
        columns: [...RUM_REQUEST_EDGE_COLUMNS],
        requireAnyColumns: ["rid"],
      },
    },
    async (loaded) => {
      loaded.assertCurrent();
      assertEpochSignal(signal, entryMetaEpoch);
      const rows = await loaded.executeSql<{
        rid: string;
        edge_ms: number | null;
        edge_cnt: number | null;
        req_asn: number | null;
      }>(
        `SELECT rid, AVG(TRY_CAST(elapsed AS DOUBLE) / 1000.0) AS edge_ms, COUNT(TRY_CAST(elapsed AS DOUBLE)) AS edge_cnt, ANY_VALUE(asn) AS req_asn
         FROM requests
         WHERE ${clauses.join(" AND ")}
         GROUP BY rid`,
        [],
        signal,
      );
      for (const row of rows) {
        const rid = typeof row.rid === "string" ? row.rid : "";
        if (!rid) continue;
        const cur = acc.get(rid) ?? { edgeSum: 0, edgeCnt: 0, asn: null };
        const cnt = row.edge_cnt != null ? Number(row.edge_cnt) : (row.edge_ms != null ? 1 : 0);
        const avg = row.edge_ms != null ? Number(row.edge_ms) : NaN;
        if (cnt > 0 && Number.isFinite(avg)) {
          cur.edgeSum += avg * cnt;
          cur.edgeCnt += cnt;
        }
        const rawAsn = row.req_asn != null ? Number(row.req_asn) : NaN;
        if (cur.asn === null && Number.isFinite(rawAsn) && rawAsn > 0) {
          cur.asn = Math.trunc(rawAsn);
        }
        acc.set(rid, cur);
      }
    },
  );
  for (const [rid, entry] of acc) {
    result.set(rid, {
      edgeMs: entry.edgeCnt > 0 ? entry.edgeSum / entry.edgeCnt : null,
      asn: entry.asn,
    });
  }
  return result;
}

async function enrichRumRollupResourceTimings(
  start: string,
  end: string,
  params: Record<string, unknown>,
  serviceId: string | undefined,
  signal: AbortSignal,
  entryMetaEpoch: number,
  prefetchedManifest?: { dataset: string; from: string; to: string; manifest: Manifest },
) {
  const previous = analyticalQueue;
  let releaseQueue!: () => void;
  analyticalQueue = new Promise<void>((resolve) => { releaseQueue = resolve; });
  const loading = beginCloudLoading("files");
  let success = false;
  try {
    await previous;
    assertEpochSignal(signal, entryMetaEpoch);
    const timings = await queryRumResourceTimingsChunked(
      {
        ...(params as RumQueryParams),
        start_time: start,
        end_time: end,
        ...(serviceId ? { service_id: serviceId } : {}),
        signal,
        loadRequestEdges: (fromMs, toMs, rids) =>
          loadRumRequestEdges(fromMs, toMs, rids, serviceId, signal, entryMetaEpoch),
      },
      async (onChunk) => {
        await streamCloudRange(
          start,
          end,
          signal,
          ["rum"],
          {
            serviceId,
            rumTables: ["vitals"],
            ...(prefetchedManifest ? { prefetchedManifest } : {}),
          },
          async (rumRead) => {
            rumRead.assertCurrent();
            assertEpochSignal(signal, entryMetaEpoch);
            await onChunk(rumRead);
          },
        );
      },
    );
    assertEpochSignal(signal, entryMetaEpoch);
    success = true;
    return timings;
  } finally {
    loading.finish(success);
    releaseQueue();
  }
}

async function cloudSectionRollup(
  request: Request,
  path: string,
  route: SectionRollup,
  entryMetaEpoch: number,
  pathServiceId?: string,
): Promise<Response | null> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const url = new URL(request.url);
  const params = await readRequestParams(request);
  assertAdapterEpoch(request, entryMetaEpoch);
  const body = request.method === "POST" ? params : {};
  route.enrichParams?.({ request, url, params, body });
  const truthyFlag = (v: unknown) => v === "1" || v === "true" || v === true || v === 1;
  const deferResources = path === "/api/rum/analytics" && truthyFlag(params.defer_resources);
  const resourcesOnly = path === "/api/rum/analytics" && truthyFlag(params.resources_only);
  if (!resourcesOnly && !route.eligible(path, params)) return null;
  if (!resourcesOnly) prewarmRollupWorker();
  const tokenWindow = resolveRangeTokenWindow(params.range_token, params.anchor);
  let end = tokenWindow?.end ?? String(params.end_time ?? params.end ?? "");
  if (!end) {
    const response = await withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) return null;
    end = (await response.json() as { latest_log_at?: string | null }).latest_log_at ?? new Date().toISOString();
    assertAdapterEpoch(request, entryMetaEpoch);
  }
  const { start } = tokenWindow ?? queryRange({ ...params, end }, 24);
  const serviceId = pathServiceId ?? bodyOrHeaderServiceId(request, params, decodeUriStrict);
  const serviceFlags = route.loadsServiceFlags
    ? await loadServiceRollupFlags(serviceId, request.signal)
    : {};
  assertAdapterEpoch(request, entryMetaEpoch);
  const finish = route.decorate?.(
    start,
    end,
    { ...params, ...serviceId ? { service_id: serviceId } : {} },
    request.signal,
  );
  try {
    // Share the main-thread catalog-manifest + fetchJson cache with concurrent
    // rum/live-events scans so the rollup worker does not issue a duplicate
    // GET /api/files?dataset=rum&view=raw request across threads.
    let rawManifest: Manifest | undefined;
    let rawPrefetched: { dataset: string; from: string; to: string; manifest: Manifest } | undefined;
    let rollupManifest: PrefetchedRollupManifest | undefined;
    if (path === "/api/rum/analytics") {
      const startMs = Date.parse(start);
      const endMs = Date.parse(end);
      if (Number.isFinite(startMs) && Number.isFinite(endMs) && endMs > startMs) {
        const listFrom = new Date(Math.floor(startMs / 1000) * 1000).toISOString();
        const listTo = new Date(Math.ceil(endMs / 1000) * 1000).toISOString();
        rawManifest = await fetchManifest(
          cloudFileSource(serviceId).fetchJson,
          listFrom,
          listTo,
          request.signal,
          "rum",
          "raw",
        );
        assertAdapterEpoch(request, entryMetaEpoch);
        rawPrefetched = { dataset: "rum", from: listFrom, to: listTo, manifest: rawManifest };
      }
    } else if (route.prefetchRollupManifest !== false) {
      rollupManifest = await prefetchRollupManifest(serviceId, start, end, request, entryMetaEpoch);
    }
    const hasVitalsFiles = rawManifest
      ? rawManifest.files.some(
          (file) =>
            file.key.includes("/client_vitals/") &&
            (file.rows === undefined || file.rows > 0),
        )
      : true;
    if (resourcesOnly) {
      if (!hasVitalsFiles) {
        return jsonResponse({ slowest_urls: [], slowest_networks: [] }, request);
      }
      try {
        const timings = await enrichRumRollupResourceTimings(
          start,
          end,
          params,
          serviceId,
          request.signal,
          entryMetaEpoch,
          rawPrefetched,
        );
        const maskRum = resolveRequestMaskIpsAndRole(request, params).maskIps;
        const rawSlowestUrls = timings?.slowest_urls ?? [];
        const slowestUrls = maskRum
          ? redactRumAnalytics({ worst_pages: [], errors: [], slowest_urls: rawSlowestUrls }).slowest_urls
          : rawSlowestUrls;
        return jsonResponse(
          {
            slowest_urls: slowestUrls,
            slowest_networks: timings?.slowest_networks ?? [],
            ...(timings?.capped ? { capped: true } : {}),
          },
          request,
        );
      } catch (enrichError) {
        if (enrichError instanceof UnsupportedRumFilterError) {
          return jsonResponse(
            { detail: { error: "rum_filters_unsupported", message: enrichError.message } },
            request,
            undefined,
            400,
          );
        }
        throw enrichError;
      }
    }
    const baseRollupParams: Record<string, unknown> = {
      ...params,
      start_time: start,
      end_time: end,
      ...serviceId ? { service_id: serviceId } : {},
      ...(serviceFlags.active_log_field_ids ? { active_log_field_ids: serviceFlags.active_log_field_ids } : {}),
      ...(typeof serviceFlags.edge_only === "boolean" ? { edge_only: serviceFlags.edge_only } : {}),
    };
    const rollupParams = route.enrichRollupParams
      ? route.enrichRollupParams(baseRollupParams, serviceFlags)
      : baseRollupParams;
    const answer = await rollupAnswer(
      path,
      rollupParams,
      serviceId,
      request.signal,
      rawManifest ? { rawManifest } : rollupManifest ? { rollupManifest } : undefined,
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!answer) return null;
    let enriched = answer;
    if (
      !deferResources &&
      path === "/api/rum/analytics" &&
      typeof answer === "object" &&
      !(answer as { no_data?: boolean }).no_data
    ) {
      if (hasVitalsFiles) {
        const timings = await enrichRumRollupResourceTimings(
          start,
          end,
          params,
          serviceId,
          request.signal,
          entryMetaEpoch,
          rawPrefetched,
        );
        if (timings) {
          enriched = { ...(answer as Record<string, unknown>), ...timings };
        }
      }
    }
    const rawDecorated = finish ? await finish(enriched) : enriched;
    const decorated =
      path === "/api/rum/analytics" &&
      resolveRequestMaskIpsAndRole(request, params).maskIps &&
      rawDecorated &&
      typeof rawDecorated === "object" &&
      Array.isArray((rawDecorated as { worst_pages?: unknown }).worst_pages) &&
      Array.isArray((rawDecorated as { slowest_urls?: unknown }).slowest_urls) &&
      Array.isArray((rawDecorated as { errors?: unknown }).errors)
        ? redactRumAnalytics(
            rawDecorated as {
              worst_pages: Array<{ path: string }>;
              slowest_urls: Array<{ url?: unknown }>;
              errors: Array<{ message: string; file: string }>;
            } & Record<string, unknown>,
          )
        : rawDecorated;
    assertAdapterEpoch(request, entryMetaEpoch);
    return jsonResponse(decorated, request);
  } catch (error) {
    if (
      resourcesOnly ||
      request.signal.aborted ||
      entryMetaEpoch !== currentStoreMetaEpoch() ||
      isAdapterAbortError(error) ||
      error instanceof InvalidUriEncodingError ||
      isCatalogHeadBehindError(error)
    ) {
      throw error;
    }
    console.warn(`fla: ${route.label} summaries failed; reading raw Parquet`, error);
    return null;
  }
}

const insightBaselines = new WeakMap<Request, RollupResult>();

const QUERY_TABLES = ["logs", "requests", "client_vitals", "client_errors"];
const QUERY_FIRST_WINDOW_MS = 3_600_000;

/**
 * A `/api/query` scan by the prepared request: its plan, the newest-window
 * start its read covers (null for the whole range), and how to load the next
 * wider window.
 */
type QueryScan = {
  plan: CloudQueryScanPlan;
  windowFrom: number | null;
  widen(): Promise<{ read: DuckDBReadContext; windowFrom: number | null }>;
};
const queryScans = new WeakMap<Request, QueryScan>();
const sessionScans = new WeakMap<
  Request,
  { loadedFromMs: number; loadRange: SessionsRangeLoader; streamRange: SessionsRangeStreamer; fullStart: string; fullEnd: string }
>();
const scoringScans = new WeakMap<Request, ScoringRangeLoader>();
const rumRequestEdgesScans = new WeakMap<Request, NonNullable<RumQueryParams["loadRequestEdges"]>>();
const rumLiveEventsScans = new WeakMap<
  Request,
  { windowFrom: number | null; fullStart: string; fullEnd: string; widen: () => Promise<{ read: DuckDBReadContext; windowFrom: number | null }> }
>();

type ChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};
const chunkedScans = new WeakMap<Request, ChunkedScanPlan>();
const oomChunkPlans = new WeakMap<Request, Omit<ChunkedScanPlan, "initialError" | "initialSplit">>();

function createEmptyReadContext(signal: AbortSignal): DuckDBReadContext {
  return {
    assertCurrent: () => { signal.throwIfAborted(); },
    release: () => {},
    getPresentColumns: async () => new Set<string>(),
    getCustomColumnTypes: () => new Map(),
    getFileMeta: () => undefined,
    querySql: async () => [],
    executeSql: async () => [],
    forEachRow: async () => { signal.throwIfAborted(); },
  };
}

async function runChunkedPlan(
  plan: ChunkedScanPlan,
  signal: AbortSignal,
  onChunk: (read: DuckDBReadContext) => Promise<void>,
  extra?: { newestFirst?: boolean; shouldStop?: () => boolean },
): Promise<void> {
  await streamCloudRange(
    plan.from,
    plan.to,
    signal,
    plan.datasets,
    plan.options,
    async (read) => {
      await onChunk(read);
    },
    { ...extra, ...(plan.initialSplit ? { initialSplit: true } : {}) },
  );
}

function queryBudgetError(error: CloudBudgetError, columns: readonly string[] | null): CloudBudgetError {
  const { detail } = error;
  if (!detail) return error;
  const reads = detail.unit === "files" ? `${formatBudgetAmount(detail.unit, detail.needed)} of log data`
    : `${formatBudgetAmount(detail.unit, detail.needed)} of log data (${columns ? `columns: ${columns.join(", ")}` : "every column"})`;
  return new CloudBudgetError(`Cloud query over this time range needs ${reads} but the browser scan budget is ${
    formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter time range${detail.unit === "bytes" ? " or select fewer columns" : ""}`, detail);
}

function networkBudgetError(error: CloudBudgetError, scans: readonly string[] | null, columns: readonly string[] | null) {
  const { detail } = error;
  if (!detail) return error;
  const reads = detail.unit === "files" ? `${formatBudgetAmount(detail.unit, detail.needed)} of log data`
    : `${formatBudgetAmount(detail.unit, detail.needed)} of log data (${columns ? `columns: ${columns.join(", ")}` : "every column"})`;
  return new CloudBudgetError(`Cloud /network ${scans?.join(", ").replaceAll("_", " ") ?? "scan"} over this time range needs ${
    reads} but the browser scan budget is ${formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter time range`, detail);
}

/**
 * Windows (service and end) whose /insights answer came from summaries, so no
 * raw pass loaded them with every insight column for a follow-up to reuse.
 */
const insightsSummaryWindows: string[] = [];
const insightsWindowKey = (serviceId: unknown, end: unknown) =>
  `${currentStoreMetaEpoch()}|${serviceId == null ? "" : decodeUriOrRaw(String(serviceId))}|${Date.parse(String(end))}`;

/**
 * Serves an unfiltered /api/insights read (without explicit `detectors`) from
 * v3 summaries for both window and baseline, deferring only IP detectors to
 * the raw follow-up. Null (or a summary failure) falls back to the raw path.
 */
async function cloudInsightsRollup(
  request: Request,
  entryMetaEpoch: number,
): Promise<Response | null> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const body = await request.clone().json() as Record<string, unknown>;
  assertAdapterEpoch(request, entryMetaEpoch);
  if (Array.isArray(body.detectors)) return null;
  const filters = filtersPayloadToPredicates(body.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined);
  if (filters.length) return null;
  let end = String(body.end_time ?? body.end ?? body.clamp_end ?? "");
  let earliestLogAt: string | null =
    typeof body.earliest_log_at === "string" && body.earliest_log_at
      ? body.earliest_log_at
      : null;
  const hasEarliestBound = Object.hasOwn(body, "earliest_log_at");
  const serviceId = bodyOrHeaderServiceId(request, body, decodeUriStrict);
  prewarmRollupWorker();
  const activeFieldsPromise = cloudActiveLogFieldIds(serviceId, request.signal);
  activeFieldsPromise.catch(() => {});
  const serviceFlagsPromise = loadServiceRollupFlags(serviceId, request.signal);
  serviceFlagsPromise.catch(() => {});
  if (!end || !hasEarliestBound) {
    const extentsRes = await withLoading("range", () =>
      fetchCloudMetadata("/api/log-extents", request.signal),
    ).catch((error: unknown) => {
      if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || isAdapterAbortError(error)) {
        throw error;
      }
      return null;
    });
    assertAdapterEpoch(request, entryMetaEpoch);
    if (extentsRes?.ok) {
      const extents = (await extentsRes.json().catch(() => null)) as {
        earliest_log_at?: string | null;
        latest_log_at?: string | null;
      } | null;
      assertAdapterEpoch(request, entryMetaEpoch);
      if (!hasEarliestBound) earliestLogAt = extents?.earliest_log_at ?? null;
      if (!end) end = extents?.latest_log_at ?? new Date().toISOString();
    } else if (!end) {
      return null;
    }
  }
  const maskIps = Boolean(body.mask_ips) || request.headers.get("x-mask-ips") === "1" ||
    productRoleMasksPii(useSessionRoleStore.getState().role);
  try {
    const [enabledLogFields, serviceFlags] = await Promise.all([
      activeFieldsPromise.then((fields) => [...fields]),
      serviceFlagsPromise,
    ]);
    assertAdapterEpoch(request, entryMetaEpoch);
    const answer = await rollupAnswer("/api/insights/rollup", {
      ...body,
      clamp_end: end,
      ...(earliestLogAt ? { earliest_log_at: earliestLogAt } : {}),
      ...(serviceId ? { service_id: serviceId } : {}),
      mask_ips: maskIps,
      ...(typeof serviceFlags.edge_only === "boolean" ? { edge_only: serviceFlags.edge_only } : {}),
      enabled_log_fields: enabledLogFields,
    }, serviceId, request.signal);
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!answer) return null;
    const windowEnd = (answer as { window_end?: string }).window_end;
    if (windowEnd) {
      insightsSummaryWindows.push(insightsWindowKey(serviceId, windowEnd));
      if (insightsSummaryWindows.length > 8) insightsSummaryWindows.shift();
    }
    return jsonResponse(answer, request);
  } catch (error) {
    if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || isAdapterAbortError(error) || error instanceof InvalidUriEncodingError || isCatalogHeadBehindError(error)) {
      throw error;
    }
    console.warn("fla: /insights summaries failed; reading raw Parquet", error);
    return null;
  }
}

function needsRawFingerprintBaseline(detectors: readonly string[] | null | undefined): boolean {
  return Boolean(detectors?.some((id) => INSIGHT_DEFINITIONS.some((definition) =>
    definition.id === id && fingerprintInputForInsight(definition, "ja4") !== null
    && !CURRENT_WINDOW_INSIGHT_DETECTORS.has(id))));
}

function boundedInsightsRequest(request: Request, detectors: readonly string[] | null | undefined): boolean {
  return request.headers.get("x-fla-insights-followup") === "1"
    || request.headers.get("x-fla-insights-window-only") === "1"
    || needsRawFingerprintBaseline(detectors);
}

/**
 * Merges the v3 summaries for an /insights baseline over the range the raw
 * scan would use, so only the window needs raw Parquet. A detector follow-up
 * uses it only when the summaries keep every requested detector's baseline
 * (the IP detectors' `ins_ip`), since their window still needs raw rows. Null
 * (or a summary failure) leaves the baseline to the raw scan.
 */
async function loadInsightsBaselineRollup(
  request: Request,
  body: Record<string, unknown>,
  entryMetaEpoch: number,
): Promise<RollupResult | null> {
  const filters = filtersPayloadToPredicates(body.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined);
  if (filters.length) return null;
  let end = String(body.end_time ?? body.end ?? body.clamp_end ?? "");
  if (!end) {
    const response = await withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) return null;
    end = (await response.json() as { latest_log_at?: string | null }).latest_log_at ?? new Date().toISOString();
    assertAdapterEpoch(request, entryMetaEpoch);
  }
  const serviceId = bodyOrHeaderServiceId(request, body, decodeUriStrict);
  try {
    const baseline = await rollupAnswer("/api/insights", { ...body, clamp_end: end }, serviceId,
      request.signal) as RollupResult | null;
    assertAdapterEpoch(request, entryMetaEpoch);
    return baseline;
  } catch (error) {
    if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || isAdapterAbortError(error) || error instanceof InvalidUriEncodingError || isCatalogHeadBehindError(error)) {
      throw error;
    }
    console.warn("fla: /insights baseline summaries failed; reading raw Parquet", error);
    return null;
  }
}

async function cloudInsightsBaseline(
  request: Request,
  entryMetaEpoch: number,
): Promise<RollupResult | null> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const body = await request.clone().json() as Record<string, unknown>;
  assertAdapterEpoch(request, entryMetaEpoch);
  const detectors = Array.isArray(body.detectors) ? body.detectors as string[] : null;
  if (needsRawFingerprintBaseline(detectors)) return null;
  if (detectors && detectors.length > 0 &&
    detectors.every((id) => CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery")) {
    return null;
  }
  const baseline = await loadInsightsBaselineRollup(request, body, entryMetaEpoch);
  if (baseline && detectors) {
    const deferred = insightsDeferredDetectors(baseline.rollup);
    const schemaUnevaluated = insightsSchemaUnevaluatedDetectors(baseline.rollup);
    if (detectors.some((id) => deferred.has(id) || schemaUnevaluated.has(id))) return null;
  }
  return baseline;
}

/** Insights availability from the service's log field settings; no raw file is read. */
async function cloudInsightAvailability(request: Request, entryMetaEpoch: number): Promise<Response> {
  const params = await readRequestParams(request);
  assertAdapterEpoch(request, entryMetaEpoch);
  const decodedServiceId = bodyOrHeaderServiceId(request, params, decodeUriStrict);
  const [enabled, serviceFlags] = await Promise.all([
    cloudActiveLogFieldIds(decodedServiceId, request.signal),
    loadServiceRollupFlags(decodedServiceId, request.signal),
  ]);
  assertAdapterEpoch(request, entryMetaEpoch);
  return jsonResponse(
    handleInsightAvailability(decodedServiceId, enabled, { edgeOnly: serviceFlags.edge_only }),
    request,
  );
}

function extractRowGroupFilters(params: Record<string, unknown>): RowGroupFilterPredicate[] {
  for (const raw of [params.filters, params.custom_filters]) {
    let obj: unknown = raw;
    if (typeof obj === "string" && obj.trim()) {
      try { obj = JSON.parse(obj); } catch { obj = null; }
    }
    if (obj && typeof obj === "object" && !Array.isArray(obj) && (obj as { filter_mode?: unknown }).filter_mode === "or") {
      return [];
    }
  }
  const grouped = new Map<string, { field: string; mode: "include" | "exclude"; values: string[] }>();
  const add = (field: string, mode: "include" | "exclude", value: string) => {
    if (!value) return;
    const key = `${field}\0${mode}`;
    const entry = grouped.get(key) ?? { field, mode, values: [] };
    if (!entry.values.includes(value)) entry.values.push(value);
    grouped.set(key, entry);
  };
  for (const pred of filtersPayloadToPredicates(
    params.filters as Parameters<typeof filtersPayloadToPredicates>[0],
    params.custom_filters as Parameters<typeof filtersPayloadToPredicates>[1],
  )) {
    if ((pred.mode === "include" || pred.mode === "exclude") && !Object.hasOwn(VIRTUAL_CSV_FIELDS, pred.field)) {
      add(pred.field, pred.mode, pred.value);
    }
  }
  const scalarMap: readonly [string, string][] = [
    ["filter_country", "country"],
    ["filter_pop", "pop"],
    ["filter_asn", "asn"],
  ];
  for (const [paramKey, col] of scalarMap) {
    const val = params[paramKey];
    if (val !== undefined && val !== null && String(val) !== "") {
      add(col, "include", String(val));
    }
  }
  return [...grouped.values()];
}

const BUBBLEUP_SCAN_COLUMNS = [
  "ts_ms",
  ...DEFAULT_BUBBLEUP_DIMS,
  "ip",
  "edge_sid",
] as const;

const BUBBLEUP_PII_COLUMNS = new Set([...GENERATED_IP_PII_FIELDS, ...GENERATED_SESSION_PII_FIELDS]);
const VIRTUAL_DASHBOARD_FIELDS = new Set<string>(GENERATED_VIRTUAL_FIELD_IDS);
const VIRTUAL_CSV_FIELDS = GENERATED_VIRTUAL_CSV_COLUMNS as Readonly<Record<string, string>>;

function resolveRequestMaskIpsAndRole(
  request: Request,
  params: Record<string, unknown>,
): {
  maskIps: boolean;
  role: ProductRole;
} {
  const storeRole = useSessionRoleStore.getState().role;
  const bootstrapRole =
    _lastBootstrapRole !== null ? normalizeProductRole(_lastBootstrapRole) : null;
  const role =
    bootstrapRole !== null && productRoleMasksPii(bootstrapRole)
      ? bootstrapRole
      : storeRole;
  const isNoPii =
    Boolean(params.mask_ips) ||
    request.headers.get("x-mask-ips") === "1" ||
    productRoleMasksPii(role) ||
    _lastBootstrapMaskIps;
  return {
    maskIps: isNoPii,
    role,
  };
}

function maskDashboardCardTop<T extends { value: unknown; count: number; label?: string }>(
  field: string,
  top: T[],
  maskIps: boolean,
  limit: number,
): T[] {
  if (!maskIps || top.length === 0) return top;
  if (isSessionPiiColumn(field)) {
    const count = top.reduce((sum, row) => sum + row.count, 0);
    return [{ value: "[redacted]", count } as T];
  }
  if (!isIpPiiColumn(field)) return top;
  const merged = new Map<string, number>();
  for (const row of top) {
    const masked = maskIp(String(row.value ?? ""));
    merged.set(masked, (merged.get(masked) ?? 0) + row.count);
  }
  return [...merged.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, limit)
    .map(([value, count]) => ({ value, count } as T));
}

function bubbleupScanColumns(
  filters: unknown,
  customFilters?: unknown,
  maskIps = false,
  dimensions?: unknown,
): string[] | null {
  if (
    filters !== undefined &&
    filters !== null &&
    filters !== "" &&
    ((typeof filters !== "object" && typeof filters !== "string") || Array.isArray(filters))
  ) {
    return null;
  }
  const requestedDims = Array.isArray(dimensions)
    ? dimensions
        .filter((d): d is string => typeof d === "string" && (d in VIRTUAL_CSV_FIELDS || !VIRTUAL_DASHBOARD_FIELDS.has(d)))
        .map((d) => VIRTUAL_CSV_FIELDS[d] ?? (d === "client_ip" ? "ip" : d))
    : BUBBLEUP_SCAN_COLUMNS;
  const baseCols = (maskIps
    ? requestedDims.filter((col) => !BUBBLEUP_PII_COLUMNS.has(col) && !isPiiSchemaColumn(col))
    : requestedDims);
  const filterCols = filtersPayloadToPredicates(
    filters as Parameters<typeof filtersPayloadToPredicates>[0],
    customFilters as Parameters<typeof filtersPayloadToPredicates>[1],
  )
    .map((pred) => VIRTUAL_CSV_FIELDS[pred.field] ?? pred.field)
    .filter((field) => !maskIps || !isPiiSchemaColumn(field));
  return [...new Set(["ts_ms", ...baseCols, ...filterCols])];
}

async function prepareCloudScan(
  request: Request,
  insightBaseline?: RollupResult,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
  followUpBudget?: FollowUpBudget,
  allowWider = true,
): Promise<Request> {
  assertAdapterEpoch(request, entryMetaEpoch);
  const engine = getDuckDBEngine();
  const generation = await engine.beginRequest();
  generation.assertCurrent();
  assertAdapterEpoch(request, entryMetaEpoch);
  const url = new URL(request.url);
  const params = await readRequestParams(request);
  generation.assertCurrent();
  assertAdapterEpoch(request, entryMetaEpoch);
  const token = typeof params.session_token === "string" ? openSessionToken(params.session_token) : null;
  const dataset = params.dataset;
  const rumRequestLog = url.pathname.endsWith("/rum/request-log");
  const rumWaterfall = /^\/api\/services\/[^/]+\/rum\/waterfall$/.test(url.pathname);
  const rum = !rumRequestLog && !rumWaterfall && (
    /\/rum\//.test(url.pathname) || url.pathname === "/api/usage/rum-breakdown" ||
    dataset === "client_vitals" || dataset === "client_errors"
  );
  const rawServiceId = url.pathname.match(/^\/api\/services\/([^/]+)\//)?.[1] ??
    params.service_id ?? request.headers.get("x-service-id") ?? token?.svc ?? undefined;
  const decodedServiceId = rawServiceId ? decodeUriStrict(String(rawServiceId)) : undefined;
  // The field catalog doesn't depend on the range, so it loads alongside the range lookup.
  let catalogLoad: ReturnType<typeof loadCloudCatalog> | null = null;
  if (!rum && !rumRequestLog && decodedServiceId) {
    const catalogUrl = new URL("/api/log-fields/catalog", request.url);
    catalogUrl.searchParams.set("service_id", decodedServiceId);
    catalogLoad = loadCloudCatalog(new Request(catalogUrl, request), entryMetaEpoch);
    catalogLoad.catch(() => {});
  }
  const bubbleup = url.pathname === "/api/dashboard/bubbleup";
  const finiteEpochMs = (value: unknown): number | null =>
    typeof value === "string" || typeof value === "number" ? parseEpochMs(value) : null;
  const bubbleupStarts = bubbleup
    ? [params.start_time, params.start, params.baseline_start_time]
        .map(finiteEpochMs)
        .filter((ms): ms is number => ms !== null && Number.isFinite(ms))
    : [];
  const bubbleupEnds = bubbleup
    ? [params.end_time, params.end, params.clamp_end, params.baseline_end_time]
        .map(finiteEpochMs)
        .filter((ms): ms is number => ms !== null && Number.isFinite(ms))
    : [];
  const tsAnchorMs = (rumRequestLog || rumWaterfall) && typeof params.timestamp === "string" ? Date.parse(params.timestamp) : NaN;
  const scoring = /\/scoring\//.test(url.pathname);
  const tokenWindow =
    !Number.isFinite(tsAnchorMs) &&
    !bubbleup &&
    !params.network_residual &&
    !scoring &&
    !url.pathname.startsWith("/api/insights")
      ? resolveRangeTokenWindow(params.range_token, params.anchor)
      : null;
  let end = tokenWindow?.end ?? (Number.isFinite(tsAnchorMs)
    ? new Date(tsAnchorMs + 7_200_000).toISOString()
    : bubbleupEnds.length > 0
      ? new Date(Math.max(...bubbleupEnds)).toISOString()
      : String(params.end_time ?? params.end ?? params.clamp_end ?? token?.e ?? ""));
  if (!end) {
    const response = await withLoading("range", () =>
      fetchCloudMetadata("/api/log-extents", request.signal));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) throw new Error(`Cloud range discovery failed (${response.status})`);
    const extents = await response.json() as { latest_log_at?: string | null };
    generation.assertCurrent();
    assertAdapterEpoch(request, entryMetaEpoch);
    end = extents.latest_log_at ?? new Date().toISOString();
  }
  const detectorsList = Array.isArray(params.detectors) ? params.detectors.map(String) : undefined;
  const strictWindowOnly = url.pathname === "/api/insights" && (
    request.headers.get("x-fla-insights-window-only") === "1" ||
    Boolean(detectorsList?.length && detectorsList.every((id) => CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery"))
  );
  const defaultWindowHours =
    typeof params.range_token === "string" && Object.hasOwn(FIXED_RANGE_TOKEN_MS, params.range_token)
      ? FIXED_RANGE_TOKEN_MS[params.range_token] / 3_600_000
      : 24;
  const historyHours = url.pathname.startsWith("/api/insights")
    ? Number(params.window_size_hrs ?? 24) + (insightBaseline || strictWindowOnly ? 0 : Number(params.baseline_hours ?? 168))
    : scoring ? Number(params.since_hours ?? (url.pathname.includes("/sessions/") ? Number(params.since_days ?? 30) * 24 : 24)) : defaultWindowHours;
  const start = tokenWindow?.start ?? (Number.isFinite(tsAnchorMs)
    ? new Date(tsAnchorMs - 7_200_000).toISOString()
    : bubbleupStarts.length > 0
      ? new Date(Math.min(...bubbleupStarts)).toISOString()
      : String((!bubbleup ? params.start_time ?? params.start : undefined) ?? token?.s ??
        new Date(Date.parse(end) - historyHours * 3_600_000).toISOString()));
  if (!Number.isFinite(Date.parse(start)) || !Number.isFinite(Date.parse(end)) ||
      Date.parse(start) > Date.parse(end) || !token && Date.parse(start) === Date.parse(end)) {
    throw new Error("Invalid Cloud query time range");
  }
  const scanStart = url.pathname.startsWith("/api/insights")
    ? new Date(Math.min(Date.parse(start), Date.parse(end) - historyHours * 3_600_000)).toISOString() : start;
  let customFields: CustomField[] = [];
  if (catalogLoad) {
    const catalog = await catalogLoad;
    generation.assertCurrent();
    assertAdapterEpoch(request, entryMetaEpoch);
    if (catalog instanceof Response) throw new Error(`Cloud field discovery failed (${catalog.status})`);
    customFields = (catalog.fields ?? []).filter((field) => field.is_custom).map((field) => ({
      id: field.id,
      type: customFieldType(field.sql_type),
    }));
  }
  const sectionRoute = Object.hasOwn(SECTION_ROLLUPS, url.pathname)
    ? SECTION_ROLLUPS[url.pathname]
    : undefined;
  if (sectionRoute?.validateKnownFilterFields ||
      sectionRoute?.validateFilters ||
      (catalogLoad && DASHBOARD_PATH.test(url.pathname))) {
    const names = new Set(customFields.map(f => f.id));
    const invalidSectionFilter = sectionRoute?.validateFilters
      ? !sectionRoute.validateFilters(params, names)
      : false;
    const predicates =
      !invalidSectionFilter &&
      (sectionRoute?.validateKnownFilterFields || (catalogLoad && DASHBOARD_PATH.test(url.pathname)))
        ? filtersPayloadToPredicates(
            params.filters as Parameters<typeof filtersPayloadToPredicates>[0],
            params.custom_filters as Parameters<typeof filtersPayloadToPredicates>[1],
          )
        : [];
    if (invalidSectionFilter || predicates.some(({ field }) => !Object.hasOwn(FIELD_DUCKDB_TYPES, field) &&
      !VIRTUAL_DASHBOARD_FIELDS.has(field) && !names.has(field))) {
      throw new UnknownFilterFieldError("Unknown field in Cloud analytics filter");
    }
  }
  if (url.pathname === "/api/query/pipe" && typeof params.pipe === "string") {
    const customNumericCols = new Set<string>([
      ...customFields.filter((field) => field.type === "number" || field.type === "bigint").map((field) => field.id),
      ...[...getDuckDBEngine().getCustomColumnTypes().entries()]
        .filter(([, colType]) => colType === "BIGINT" || colType === "DOUBLE")
        .map(([colName]) => colName),
    ]);
    params.sql = compilePipeToDuckDBSql(
      params.pipe,
      dataset === "client_vitals" || dataset === "client_errors" ? String(dataset) : "requests",
      customNumericCols,
    );
  }
  // Detail and arbitrary SQL may explicitly include their upper endpoint.
  const scanEnd = token || url.pathname === "/api/query" || url.pathname === "/api/query/pipe" ? new Date(Date.parse(end) + 1).toISOString() : end;
  const insights = url.pathname === "/api/insights";
  const isCacheCollapse = url.pathname === "/api/insights/cache-collapse-detail";
  const isDashboard = DASHBOARD_PATH.test(url.pathname);
  const filters = insights
    ? filtersPayloadToPredicates(params.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined) : [];
  const network = /^\/api\/network(?:\/bundle|-health|-quality)$/.test(url.pathname);
  const scoringRoute = url.pathname.match(/^\/api\/services\/[^/]+\/scoring\/(.+)$/)?.[1];
  const scanColumns = url.pathname === "/api/insights/patterns" ? ["url", "rid", "ts_ms", "service_id"]
    : isCacheCollapse ? [...CACHE_COLLAPSE_COLUMNS]
    : isDashboard ? dashboardChartScanColumns(params.chart_metric ?? params.metric, params.filters, params.custom_filters)
    : bubbleup ? bubbleupScanColumns(params.filters, params.custom_filters, resolveRequestMaskIpsAndRole(request, params).maskIps, params.dimensions)
    : network ? networkScanColumns(url.pathname, params)
    : sectionRoute?.scanColumns
      ? sectionRoute.scanColumns(
          url.pathname,
          params,
          new Set([
            ...customFields.map((f) => f.id),
            ...getDuckDBEngine().getCustomColumnTypes().keys(),
          ]),
        )
    : url.pathname === "/api/sessions" ? sessionsListColumns(params.filters, params.sort_by, params.custom_filters)
    : url.pathname === "/api/sessions/detail" ? sessionsDetailColumns()
    : url.pathname === "/api/security/proxies/export"
      ? securityScanColumns(params.filters, ["proxies"], params.custom_filters)
    : rumRequestLog ? [
        "timestamp", "ts_ms", "service_id", "rid", "method", "url", "host", "status", "cache",
        "pop", "country", "city", "region", "asn", "elapsed", "ttfb", "resp_bytes", "ip", "ua", "proto", "tls",
      ]
    : rumWaterfall ? rumWaterfallColumns(resolveRequestMaskIpsAndRole(request, params).maskIps)
    : scoringRoute ? scoringScanColumns(scoringRoute) : null;
  const detectors = Array.isArray(params.detectors) ? params.detectors as string[] : undefined;
  const queryPlan = (url.pathname === "/api/query" || url.pathname === "/api/query/pipe") ? await planCloudQueryScan(params as unknown as QueryRequest, {
    tableName: rum ? String(dataset) : "requests",
    allowedTables: QUERY_TABLES,
    customColumns: Object.fromEntries(customFields.map((field) => [field.id, CUSTOM_DUCKDB_TYPES[field.type]])),
    runSql: (sql) => generation.executeSql(sql, [], request.signal),
    signal: request.signal,
  }) : null;
  generation.assertCurrent();
  assertAdapterEpoch(request, entryMetaEpoch);
  // Newest-first windows end at the range end: 1h, then 4x wider until the whole range.
  const endMs = Date.parse(end);
  const windowFromIso = (windowMs: number, minFromMs: number): string | null => {
    const from = Math.floor((endMs - windowMs) / 1000) * 1000;
    return from > minFromMs ? new Date(from).toISOString() : null;
  };
  const queryWindow = (step: number): string | null =>
    windowFromIso(QUERY_FIRST_WINDOW_MS * 4 ** step, Date.parse(scanStart));
  const loadQuery = async (from: string) => {
    assertAdapterEpoch(request, entryMetaEpoch);
    return ensureCloudRange(from, scanEnd, request.signal, rum ? ["rum"] : ["request"], {
      serviceId: decodedServiceId, customFields,
      ...queryPlan?.columns && !rum ? { projection: { columns: queryPlan.columns } } : {},
    }).catch((error: unknown) => {
      throw error instanceof CloudBudgetError ? queryBudgetError(error, rum ? null : queryPlan?.columns ?? null) : error;
    });
  };
  const firstQueryWindow = queryPlan?.newestFirst ? queryWindow(0) : null;
  const rowGroupFilters: RowGroupFilterPredicate[] = isCacheCollapse && typeof params.url === "string" && params.url
    ? [{ field: "url", mode: "include", values: [params.url] }]
    : !insights && scanColumns ? extractRowGroupFilters(params) : [];
  const loadSessions = async (fromMs: number, toMs: number, columns: readonly string[] | null) => {
    assertAdapterEpoch(request, entryMetaEpoch);
    return ensureCloudRange(
      new Date(fromMs).toISOString(), new Date(toMs).toISOString(), request.signal, ["request"], {
        serviceId: decodedServiceId, customFields,
        ...columns ? { projection: {
          columns: [...columns],
          preferWholeUpToBytes: WHOLE_FALLBACK_HIGH_FANOUT_MAX_BYTES,
          ...rowGroupFilters.length ? { filters: rowGroupFilters } : {},
        } } : {},
      });
  };
  const sessionsFrom = url.pathname === "/api/sessions"
    ? sessionsLoadFrom(params, Date.parse(scanStart), Date.parse(end)) : Date.parse(scanStart);
  const followUp = Boolean(detectors) && url.pathname === "/api/insights";
  const widenFollowUp = allowWider && followUp && !insightsSummaryWindows.includes(insightsWindowKey(decodedServiceId, end));
  const scoringRequireAny = scoringRoute ? scoringRequiredAnyColumns(scoringRoute) : [];
  const rumLiveEvents = url.pathname.endsWith("/rum/live-events");
  const firstRumLiveWindow = rumLiveEvents && !params.since ? queryWindow(0) : null;
  const firstFrom =
    firstRumLiveWindow ??
    (sessionsFrom > Date.parse(scanStart) ? new Date(sessionsFrom).toISOString() : scanStart);
  const isBoundedFollowUp = insights && (
    Boolean(followUpBudget) ||
    boundedInsightsRequest(request, detectorsList)
  );
  const buildEnsureOptions = (wider: boolean): EnsureCloudRangeOptions => ({
    serviceId: decodedServiceId, customFields,
    ...insights ? { projection: {
      columns: insightScanColumns(filters, detectors),
      ...(isBoundedFollowUp || hasFilterValues(filters) ? { maxFiles: FOLLOWUP_MAX_FILES } : {}),
      ...request.headers.get("x-fla-cloud-prefetch") === "1" ? { maxBytes: PREFETCH_PROJECTION_BYTES } : {},
      ...isBoundedFollowUp ? {
        maxBytes: Math.min(FOLLOWUP_PROJECTION_BYTES, followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES),
        ...followUpBudget ? { onMeasured: (bytes: number) => { followUpBudget.measured = bytes; } } : {},
      } : {},
      // A detector follow-up reuses the window its summary pass already loaded with every insight column.
      ...wider ? { wider: {
        from: new Date(Date.parse(end) - Number(params.window_size_hrs ?? 24) * 3_600_000).toISOString(),
        columns: insightScanColumns(filters),
      } } : {},
    } } : scanColumns ? { projection: {
      columns: scanColumns,
      ...url.pathname === "/api/sessions" ? { preferWholeUpToBytes: WHOLE_FALLBACK_HIGH_FANOUT_MAX_BYTES } : {},
      ...sectionRoute?.requireAnyColumns?.length
        ? { requireAnyColumns: sectionRoute.requireAnyColumns }
        : rumRequestLog
          ? { requireAnyColumns: ["rid"] }
          : scoringRequireAny.length > 0
            ? { requireAnyColumns: scoringRequireAny }
            : {},
      ...rowGroupFilters.length ? { filters: rowGroupFilters } : {},
    } } : {},
  });
  const datasets = rumWaterfall ? ["request", "rum"] : rum ? ["rum"] : ["request"];
  const loadRange = (wider: boolean, from = firstFrom) => ensureCloudRange(
    from, scanEnd, request.signal, datasets, buildEnsureOptions(wider),
  );
  const chunkable = !insights && !isCacheCollapse && !queryPlan && !token && !rumWaterfall && !params.network_residual;
  let chunkPlan: ChunkedScanPlan | null = null;
  const fallbackOptions = buildEnsureOptions(false);
  const oomFallbackPlan = chunkable
    ? {
        from: (url.pathname === "/api/sessions" || rumLiveEvents) ? scanStart : firstFrom,
        to: scanEnd,
        datasets,
        options: fallbackOptions,
      }
    : null;
  const read = queryPlan ? await loadQuery(firstQueryWindow ?? scanStart) : await loadRange(widenFollowUp).catch((error: unknown) => {
    // When no earlier pass loaded the window wide, its every-column read can outgrow the budget alone;
    // file-count overflows apply to the whole range regardless of column projection, so don't retry them.
    if (widenFollowUp && error instanceof CloudBudgetError && error.detail?.unit !== "files") return loadRange(false);
    if (chunkable && error instanceof CloudBudgetError) {
      chunkPlan = {
        ...oomFallbackPlan!,
        initialError: error,
      };
      return createEmptyReadContext(request.signal);
    }
    throw error;
  }).catch((error: unknown) => {
    throw network && error instanceof CloudBudgetError
      ? networkBudgetError(error, networkScans(url.pathname, params.sections), scanColumns) : error;
  });
  try {
    generation.assertCurrent();
    assertAdapterEpoch(request, entryMetaEpoch);
    let rumStep = 0;
    const attachRumScans = (prepared: Request) => {
      if (url.pathname.endsWith("/rum/analytics")) {
        rumRequestEdgesScans.set(prepared, (fromMs, toMs, rids) =>
          loadRumRequestEdges(fromMs, toMs, rids, decodedServiceId, request.signal, entryMetaEpoch));
      }
      if (rumLiveEvents && firstRumLiveWindow !== null && !chunkPlan) {
        rumLiveEventsScans.set(prepared, {
          windowFrom: Date.parse(firstRumLiveWindow),
          fullStart: scanStart,
          fullEnd: scanEnd,
          widen: async () => {
            const nextFrom = queryWindow(++rumStep);
            assertAdapterEpoch(request, entryMetaEpoch);
            return {
              read: await loadRange(false, nextFrom ?? scanStart),
              windowFrom: nextFrom === null ? null : Date.parse(nextFrom),
            };
          },
        });
      }
    };
    if (request.method === "POST") {
      const prepared = bindCloudReadContext(new Request(request, { body: JSON.stringify({ ...params,
        start_time: tokenWindow ? start : (params.start_time ?? start),
        end_time: tokenWindow ? end : (params.end_time ?? end),
        ...(decodedServiceId ? { service_id: decodedServiceId } : {}),
        ...(url.pathname.startsWith("/api/insights") ? { clamp_end: end } : {}),
      }) }), read);
      if (insightBaseline) insightBaselines.set(prepared, insightBaseline);
      if (chunkPlan) chunkedScans.set(prepared, chunkPlan);
      else if (oomFallbackPlan) oomChunkPlans.set(prepared, oomFallbackPlan);
      attachRumScans(prepared);
      if (url.pathname === "/api/sessions") {
        sessionScans.set(prepared, {
          loadedFromMs: sessionsFrom,
          fullStart: scanStart,
          fullEnd: scanEnd,
          loadRange: async (fromMs, toMs, columns) => {
            const loaded = await loadSessions(fromMs, toMs, columns);
            return {
              runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], request.signal),
              release: () => loaded.release?.(),
              presentColumns: () => loaded.getPresentColumns(),
            };
          },
          streamRange: async (fromMs, toMs, columns, onChunk) => {
            assertAdapterEpoch(request, entryMetaEpoch);
            await streamCloudRange(
              new Date(fromMs).toISOString(),
              new Date(toMs).toISOString(),
              request.signal,
              ["request"],
              {
                serviceId: decodedServiceId,
                customFields,
                ...columns ? { projection: {
                  columns: [...columns],
                  preferWholeUpToBytes: WHOLE_FALLBACK_HIGH_FANOUT_MAX_BYTES,
                  ...rowGroupFilters.length ? { filters: rowGroupFilters } : {},
                } } : {},
              },
              async (loaded) => {
                await onChunk({
                  runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], request.signal),
                  presentColumns: () => loaded.getPresentColumns(),
                });
              },
            );
          },
        });
      }
      if (queryPlan) {
        let step = 0;
        queryScans.set(prepared, {
          plan: queryPlan,
          windowFrom: firstQueryWindow === null ? null : Date.parse(firstQueryWindow),
          widen: async () => {
            const from = queryWindow(++step);
            return { read: await loadQuery(from ?? scanStart), windowFrom: from === null ? null : Date.parse(from) };
          },
        });
      }
      return prepared;
    }
    if (tokenWindow || !url.searchParams.has("start_time")) url.searchParams.set("start_time", start);
    if (tokenWindow || !url.searchParams.has("end_time")) url.searchParams.set("end_time", end);
    if (decodedServiceId && !url.searchParams.has("service_id")) url.searchParams.set("service_id", decodedServiceId);
    const prepared = bindCloudReadContext(new Request(url, request), read);
    if (chunkPlan) chunkedScans.set(prepared, chunkPlan);
    else if (oomFallbackPlan) oomChunkPlans.set(prepared, oomFallbackPlan);
    attachRumScans(prepared);
    if (/^\/api\/services\/[^/]+\/scoring\/(?:analytics|top-flagged)$/.test(url.pathname)) {
      scoringScans.set(prepared, async (fromMs, toMs, columns) => {
        assertAdapterEpoch(request, entryMetaEpoch);
        const loaded = await ensureCloudRange(
          new Date(fromMs).toISOString(), new Date(toMs).toISOString(), request.signal, ["request"], {
            serviceId: decodedServiceId, customFields,
            ...columns ? { projection: {
              columns: [...columns],
              ...scoringRequireAny.length > 0 ? { requireAnyColumns: scoringRequireAny } : {},
              ...rowGroupFilters.length ? { filters: rowGroupFilters } : {},
            } } : {},
          });
        return {
          runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], request.signal),
          release: () => loaded.release?.(),
          presentColumns: () => loaded.getPresentColumns(),
        };
      });
    }
    return prepared;
  } catch (error) {
    read.release?.();
    throw error;
  }
}

export async function handleCloudAnalyticalRequest(
  request: Request,
): Promise<Response | null> {
  const entryMetaEpoch = currentStoreMetaEpoch();
  const url = new URL(request.url);
  const serviceId = queryOrHeaderServiceId(request, url.searchParams);
  const origin = captureCloudQueryContext();
  const handle = () => handleCloudRequest(request, origin, entryMetaEpoch).catch((error: unknown) => {
    if (error instanceof UnknownFilterFieldError) {
      return Response.json(
        { detail: { error: "unknown_filter_field", message: error.message, messages: [error.message] } },
        { status: 400 },
      );
    }
    if (error instanceof InvalidUriEncodingError) {
      return Response.json(
        { detail: { error: "invalid_uri_encoding", message: error.message } },
        { status: 400 },
      );
    }
    if (isCatalogHeadBehindError(error)) {
      return Response.json(
        { detail: { error: error.code, message: "The catalog is catching up. Retry this query.", retryable: true } },
        { status: 503 },
      );
    }
    if (error instanceof ManifestRequestError) {
      return Response.json(
        { detail: { error: error.code ?? "upstream_request_failed", message: error.message } },
        { status: error.status >= 400 && error.status < 600 ? error.status : 502 },
      );
    }
    if (!(error instanceof CloudBudgetError)) throw error;
    return Response.json(
      { detail: { error: "cloud_scan_budget_exceeded", message: error.message, messages: [error.message] } },
      { status: 413 },
    );
  });
  // A speculative prefetch is not part of the page's selected result; its budget miss is expected.
  if (request.headers.get("x-fla-cloud-prefetch") === "1") return handle();
  return measureCloudQuery(`api.${url.pathname}`, handle, undefined, serviceId);
}

async function handleCloudRequest(
  request: Request,
  origin?: CloudQueryContext,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
): Promise<Response | null> {
  const url = new URL(request.url);
  const path = url.pathname;
  const configMutation = isCloudConfigMutation(request.method, path);
  if (
    !configMutation &&
    !["GET", "HEAD"].includes(request.method) &&
    !isLocalScan(path, request.method) &&
    !(request.method === "POST" && isReadOnlyCloudPost(path))
  ) {
    invalidateCloudMetadataCache();
    resetUsageSettingsCache({ abortActive: false });
  }
  const response = await handleCloudRequestInner(request, origin, entryMetaEpoch);
  const isEventStream =
    response?.headers.get("content-type")?.includes("text/event-stream") === true;
  if (configMutation && response?.ok && !isEventStream) {
    invalidateCloudConfigMetadata();
  }
  return response;
}

export { isCloudConfigMutation };

async function handleCloudRequestInner(
  request: Request,
  origin?: CloudQueryContext,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
): Promise<Response | null> {
  const url = new URL(request.url);
  const path = url.pathname;
  const runJobStream = (jobId: string, signal: AbortSignal) => {
    return sseResponse((emit) => {
      let invalidated = false;
      const emitAndInvalidate: SseEmit = (payload) => {
        emit(payload);
        if (
          !invalidated &&
          (payload.type === "done" || payload.type === "error")
        ) {
          invalidated = true;
          invalidateCloudConfigMetadata();
        }
      };
      return stepJobToCompletion(jobId, emitAndInvalidate, signal);
    }, signal);
  };
  if (request.method === "POST" && /^\/api\/services\/[^/]+\/rum\/(?:enable|disable|upgrade|settings)$/.test(path)) {
    return cloudRumMutation(request, runJobStream);
  }
  if (/^\/api\/services\/[^/]+\/(?:logging-settings(?:\/update)?|log-fields)$/.test(path)) {
    const bridged = await cloudLoggingSettings(request, runJobStream);
    if (bridged) return bridged;
  }
  if (/^\/api\/services\/[^/]+\/custom-fields(?:\/|$)/.test(path)) {
    const bridged = await cloudCustomFields(request);
    if (bridged) return bridged;
  }
  if (path === "/api/admin/reset-logs") {
    const bridged = await cloudDeleteData(request);
    if (bridged) return bridged;
  }
  if (path === "/api/provision/teardown") {
    const bridged = await cloudTeardown(request, runJobStream);
    if (bridged) return bridged;
  }
  if (path === "/api/provision/execute") {
    const bridged = await cloudProvisionExecute(request, runJobStream);
    if (bridged) return bridged;
  }
  if (path === "/api/provision/terraform/export" && request.method === "POST") {
    const res = await fetch("/api/provision/terraform/preview", {
      method: "POST",
      credentials: "include",
      headers: { "content-type": "application/json" },
      body: await request.text(),
      signal: request.signal,
    });
    if (!res.ok) return res;
    const files = (await res.json()) as Record<string, string>;
    const zipBytes = buildZipBytes(files, { sortNames: false, dosDate: 0 });
    return new Response(zipBytes, {
      status: 200,
      headers: {
        "content-type": "application/zip",
        "content-disposition": 'attachment; filename="fastly-log-analysis-terraform.zip"',
      },
    });
  }
  const svcTfExportMatch = path.match(/^\/api\/services\/([^/]+)\/terraform\/export$/);
  if (svcTfExportMatch && request.method === "GET") {
    const sid = decodeUriStrict(svcTfExportMatch[1]);
    const res = await fetch(`/api/services/${encodeURIComponent(sid)}/terraform/preview`, {
      credentials: "include",
      signal: request.signal,
    });
    if (!res.ok) return res;
    const files = (await res.json()) as Record<string, string>;
    const zipBytes = buildZipBytes(files, { sortNames: false, dosDate: 0 });
    return new Response(zipBytes, {
      status: 200,
      headers: {
        "content-type": "application/zip",
        "content-disposition": `attachment; filename="fastly-log-analysis-${sid}-terraform.zip"`,
      },
    });
  }
  if (/^\/api\/(?:cron-runs|cron-schedule|audit-logs|admin\/(?:usage-log(?:\/export)?|raw-tree|storage-tree|ingested-files|quarantine\/purge))$/.test(path)) {
    assertAdapterEpoch(request, entryMetaEpoch);
    const startOpsEpoch = currentOpsCacheEpoch();
    const administrative = await withLoading("listing", () =>
      cloudAdminWire(request, entryMetaEpoch, startOpsEpoch),
    );
    if (administrative) {
      assertAdapterEpoch(request, entryMetaEpoch);
      assertOpsEpoch(startOpsEpoch, request.signal);
      return administrative;
    }
  }
  if (request.method === "GET" && path === "/api/admin/log-accounting") {
    assertAdapterEpoch(request, entryMetaEpoch);
    const startOpsEpoch = currentOpsCacheEpoch();
    const response = await cloudLogAccounting(request);
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    return response;
  }
  if (request.method === "GET" && ["/api/admin/quarantine", "/api/admin/quarantine/summary"].includes(path)) {
    assertAdapterEpoch(request, entryMetaEpoch);
    const startOpsEpoch = currentOpsCacheEpoch();
    const response = await withLoading("listing", () => cloudQuarantine(request));
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    return response;
  }
  const matrixVersionsMatch = path.match(/^\/api\/services\/([^/]+)\/scoring\/matrix-versions$/);
  if (matrixVersionsMatch && request.method === "GET") {
    const sid = decodeUriStrict(matrixVersionsMatch[1]);
    const res = await fetch(`/api/services/${encodeURIComponent(sid)}/scoring/matrix/versions`, {
      credentials: "include",
      signal: request.signal,
    });
    if (!res.ok) return res;
    const data = (await res.json()) as {
      versions?: Array<string | Record<string, unknown>>;
      active_version?: string | null;
      current_version?: string | null;
    };
    const versions = (data.versions ?? []).map((entry) =>
      typeof entry === "string" ? { version: entry } : entry,
    );
    return jsonResponse(
      {
        versions,
        current_version: data.current_version ?? data.active_version ?? null,
      },
      request,
    );
  }
  const matrixRestoreMatch = path.match(/^\/api\/services\/([^/]+)\/scoring\/matrix-versions\/([^/]+)\/restore$/);
  if (matrixRestoreMatch && request.method === "POST") {
    const sid = decodeUriStrict(matrixRestoreMatch[1]);
    const version = decodeUriStrict(matrixRestoreMatch[2]);
    const res = await fetch(
      `/api/services/${encodeURIComponent(sid)}/scoring/matrix/versions/restore?confirm=true`,
      {
        method: "POST",
        credentials: "include",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ version }),
        signal: request.signal,
      },
    );
    if (!res.ok) return res;
    const data = (await res.json()) as {
      ok?: boolean;
      version?: string;
      restored_version?: string;
      generation?: string;
      deploy_hint?: string | null;
    };
    const restoredVersion = data.restored_version ?? data.version ?? version;
    return jsonResponse(
      {
        ok: data.ok !== false,
        restored_version: restoredVersion,
        current_version: restoredVersion,
        generation: data.generation,
        deploy_hint: data.deploy_hint ?? null,
      },
      request,
    );
  }
  if (/^\/api\/services\/[^/]+\/scoring\//.test(path) && !isLocalScan(path, request.method)) {
    const control = await cloudScoringControlBridge(request);
    assertAdapterEpoch(request, entryMetaEpoch);
    if (control) return control;
    if (isNativeCloudRoute(request.method, path)) return null;
    assertAdapterEpoch(request, entryMetaEpoch);
    const response = await cloudScoringRead(request, { maskIps: controlRoomPrivacy(request).maskIps });
    assertAdapterEpoch(request, entryMetaEpoch);
    return response ?? unsupportedCloudEndpoint(request);
  }
  if (/^\/api\/services\/[^/]+\/(?:rum|cmcd)\/(?:status|versions)$/.test(path)) {
    assertAdapterEpoch(request, entryMetaEpoch);
    const role = useSessionRoleStore.getState().role;
    const response = await withLoading("session", () =>
      cloudServiceStatus(request, { role, isAnalyst: productRoleIsAnalyst(role) }),
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    return response ?? unsupportedCloudEndpoint(request);
  }
  if (/^\/api\/(?:origin|performance|security|network|value|assets|cmcd|rum)(?:\/|-)/.test(path) &&
      !isLocalScan(path, request.method) && !isNativeCloudRoute(request.method, path)) {
    return unsupportedCloudEndpoint(request);
  }
  if (request.method === "GET" && path === "/api/admin/pop-locations") {
    return Response.json({
      pops: Object.entries(popLocations).map(([code, coordinates]) => ({
        code,
        name: code,
        coordinates: { latitude: coordinates[0], longitude: coordinates[1] },
      })),
      source: "bundled_fastly_pop_coordinates",
      version: "2026-11",
      refresh_supported: false,
      read_only: true,
    });
  }
  if (/^\/api\/admin\/(?:health-snapshot|system-jobs|pop-locations)$/.test(path) && !isNativeCloudRoute(request.method, path)) {
    return unsupportedCloudEndpoint(request);
  }
  if (request.method === "GET" && ["/api/log-fields/catalog", "/api/schema"].includes(path)) {
    const catalog = await withLoading("listing", () => loadCloudCatalog(request, entryMetaEpoch));
    assertAdapterEpoch(request, entryMetaEpoch);
    if (catalog instanceof Response) return catalog;
    if (path === "/api/schema") {
      const schemaServiceId = queryOrHeaderServiceId(request, url.searchParams) ?? undefined;
      let activeIds: ReadonlySet<string> | undefined;
      const servicesRes = await fetchCloudMetadata("/api/services", request.signal).catch(() => null);
      if (servicesRes?.ok) {
        const servicesPayload = (await servicesRes.json().catch(() => null)) as {
          services?: Array<{ service_id?: string; active_log_field_ids?: string[] }>;
        } | null;
        const service = schemaServiceId
          ? servicesPayload?.services?.find((item) => item.service_id === schemaServiceId)
          : servicesPayload?.services?.[0];
        if (Array.isArray(service?.active_log_field_ids)) {
          activeIds = new Set(service.active_log_field_ids);
        }
      }
      const isNoPii =
        url.searchParams.get("mask_ips") === "1" ||
        request.headers.get("x-mask-ips") === "1" ||
        productRoleMasksPii(useSessionRoleStore.getState().role);
      return jsonResponse(cloudSchema(catalog, activeIds, isNoPii), request);
    }
    return jsonResponse(catalog, request);
  }
  const stage = path === "/api/bootstrap" || path === "/api/auth/session" || path === "/api/services"
    ? "session" : path === "/api/log-extents" ? "range" : path === "/api/files" ? "listing" : null;
  if (stage && isNativeCloudRoute(request.method, path)) {
    if (path === "/api/bootstrap") {
      return withLoading(stage, async () => {
        const scoped = request.headers.get(SCOPED_BOOTSTRAP_HEADER) === "1";
        const generation = scoped ? 0 : ++bootstrapGeneration;
        const identityGeneration = dashboardIdentityInvalidationGeneration();
        const assertCurrent = () => {
          request.signal.throwIfAborted();
          if ((!scoped && generation < acceptedBootstrapGeneration) ||
              identityGeneration !== dashboardIdentityInvalidationGeneration()) {
            throw abortError();
          }
        };
        const acceptCurrent = () => {
          assertCurrent();
          if (!scoped) acceptedBootstrapGeneration = generation;
        };
        request.signal.throwIfAborted();
        const headers = new Headers(request.headers);
        headers.delete(SCOPED_BOOTSTRAP_HEADER);
        const response = await fetch(`${url.pathname}${url.search}`, {
          headers,
          credentials: "include",
          signal: request.signal,
        });
        try {
          return await processNativeCloudBootstrap(response, assertCurrent, acceptCurrent, scoped);
        } catch (error) {
          if (!scoped && !request.signal.aborted && generation >= acceptedBootstrapGeneration &&
              identityGeneration === dashboardIdentityInvalidationGeneration()) {
            acceptedBootstrapGeneration = generation;
            resetCloudMetadataCache();
          }
          throw error;
        }
      });
    }
    // The server answers extents for its one active service, so the page's
    // own read can share the lookup its scans make.
    if (path === "/api/log-extents" && !url.search) {
      return withLoading(stage, async () => {
        assertAdapterEpoch(request, entryMetaEpoch);
        const res = await fetchCloudMetadata(path, request.signal);
        assertAdapterEpoch(request, entryMetaEpoch);
        return res;
      });
    }
    return withLoading(stage, () => fetch(request));
  }
  if ((request.method !== "GET" && (
    /^\/api\/services\/[^/]+\/(?:rum|cmcd)\//.test(path) && !isLocalScan(path, request.method)
  )) || /^\/api\/services\/[^/]+\/(?:rum|cmcd)\/(?:enable|disable|upgrade|settings)$/.test(path)) {
    return unsupportedCloudEndpoint(request);
  }

  const work = async () => {
    assertAdapterEpoch(request, entryMetaEpoch);
    let localScan = isLocalScan(path, request.method);
    if (request.method === "POST" && DASHBOARD_PATH.test(path)) {
      const body = await request.clone().json().catch(() => ({})) as {
        start_time?: string | number;
        end_time?: string | number;
        chart_metric?: string;
        metric?: string;
        chart_interval?: string;
        interval?: string;
        filters?: Record<string, { mode?: string; values?: string[] }>;
        custom_filters?: Record<string, { mode?: string; values?: string[] }>;
        fields?: string[];
        sections?: string[];
        include_time_series?: boolean;
        include_map_data?: boolean;
        service_id?: string;
      };
      assertAdapterEpoch(request, entryMetaEpoch);
      const { maskIps: fastPathMaskIps } = resolveRequestMaskIpsAndRole(
        request,
        body as Record<string, unknown>,
      );
      if (
        fastPathMaskIps &&
        filtersPayloadToPredicates(body.filters, body.custom_filters).some((f) => isPiiSchemaColumn(f.field))
      ) {
        return jsonResponse(
          { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
          request,
          undefined,
          403,
        );
      }
      const chartInterval = body.chart_interval ?? body.interval;
      const metric = body.chart_metric ?? body.metric ?? "requests";
      const panels = dashboardPanels(path, body);
      const isChartOnly =
        path === "/api/timeseries" ||
        (path === "/api/dashboard/aggregates" &&
          Array.isArray(body.fields) &&
          body.fields.length === 0 &&
          panels.chart && !panels.map &&
          body.include_time_series === true &&
          body.include_map_data === false);
      if (isChartOnly) {
        const startedAt = typeof performance !== "undefined" ? performance.now() : Date.now();
        const now = Date.now();
        const fromMs = parseEpochMs(body.start_time) ?? now - 86_400_000;
        const toMs = parseEpochMs(body.end_time) ?? now;
        const interval = toBucketInterval(chartInterval, fromMs, toMs);
        if (interval !== "1s") {
          const filter = singleLowCardFilter(body.filters, body.custom_filters, body);
          if (filter && Number.isFinite(fromMs) && Number.isFinite(toMs) && fromMs < toMs) {
            const bucketMs = { "1m": 60_000, "5m": 300_000, "1h": 3_600_000, "1d": 86_400_000 }[interval];
            const serviceId =
              url.searchParams.get("service_id") ??
              request.headers.get("x-service-id") ??
              (typeof body.service_id === "string" && body.service_id ? body.service_id : undefined);
            const filteredRollupAnswer = await dashboardTimeseriesFromFilteredRollup(
              serviceId,
              fromMs,
              toMs,
              bucketMs,
              metric,
              filter,
              request.signal,
            ).catch((error: unknown) => {
              if (isCatalogHeadBehindError(error)) throw error;
              return null;
            });
            assertAdapterEpoch(request, entryMetaEpoch);
            if (filteredRollupAnswer) {
              const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
              const whereClause = compileFiltersToSql(filters, false, [], new Map());
              const durationMs = Math.max(1, Math.round(
                (typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt,
              ));
              const sqlText = `ROLLUP_FILTERED_SLICE(${filter.field}=${filter.value})`;
              useFilterStore.getState().setLastFetchMeta({
                vcpuMs: null,
                engine: "Rollups",
                cachedFiles: 0,
                fetchedFiles: 0,
              });
              void postCloudQueryTelemetry({
                files_listed: 0,
                files_fetched: 0,
                files_cached: 0,
                cdn_hits: 0,
                vcpu_ms: null,
                bytes_scanned: 0,
                rows_scanned: filteredRollupAnswer.totalRows,
                duration_ms: durationMs,
                surface: "dashboard",
                outcome: "ok",
                sql: sqlText,
                engine: "Rollups",
                endpoint: path,
              }, serviceId, origin);
              return jsonResponse({
                _is_cached: false,
                earliest_log_at: filteredRollupAnswer.totalRows > 0 ? new Date(fromMs).toISOString() : null,
                latest_log_at: filteredRollupAnswer.totalRows > 0 ? new Date(toMs).toISOString() : null,
                data: {},
                map_data: [],
                total_rows: filteredRollupAnswer.totalRows,
                total_rows_total: filteredRollupAnswer.totalRows,
                where_clause: whereClause,
                interval: { "1m": "1 minute", "5m": "5 minutes", "1h": "1 hour", "1d": "1 day" }[interval],
                metric,
                time_series: filteredRollupAnswer.timeSeries,
              }, request, {
                sql: sqlText,
                duration_ms: durationMs,
                engine: "Rollups",
                vcpu_ms: null,
                rows: filteredRollupAnswer.totalRows,
              });
            }
          }
        }
      }
      localScan ||= panels.chart && (RAW_CHART_METRICS.has(metric) ||
        chartInterval === "1 second" || chartInterval === "1s");
    }
    if (localScan && (path === "/api/network-health" || path === "/api/network/bundle")) {
      const shortCircuit = await cloudNetworkShieldingPreflight(request);
      assertAdapterEpoch(request, entryMetaEpoch);
      if (shortCircuit) return shortCircuit;
    }
    if (localScan && /^\/api\/network(?:-health|-quality|\/bundle)$/.test(path)) {
      const answer = await cloudNetworkRollup(request, path, origin, entryMetaEpoch);
      if (answer) return answer;
    }
    if (localScan && (path === "/api/network-health" || path === "/api/network/bundle")) {
      const shieldingAnswer = await cloudNetworkShielding(request, path, entryMetaEpoch);
      if (shieldingAnswer) return shieldingAnswer;
    }
    const rumServiceAnalyticsMatch = path.match(/^\/api\/services\/([^/]+)\/rum\/analytics$/);
    const sectionRollupPath = rumServiceAnalyticsMatch ? "/api/rum/analytics" : path;
    const sectionRollup = localScan ? SECTION_ROLLUPS[sectionRollupPath] : undefined;
    if (sectionRollup) {
      const answer = await cloudSectionRollup(
        request,
        sectionRollupPath,
        sectionRollup,
        entryMetaEpoch,
        rumServiceAnalyticsMatch ? decodeUriStrict(rumServiceAnalyticsMatch[1]) : undefined,
      );
      if (answer) return answer;
    }
    if (localScan && path === "/api/sessions/detail") {
      const params = await readRequestParams(request);
      assertAdapterEpoch(request, entryMetaEpoch);
      const explicitSid = explicitBodyOrHeaderServiceId(request, params);
      if (typeof params.session_token === "string" && params.session_token.length > 0 && !openSessionToken(params.session_token, explicitSid)) {
        return jsonResponse(
          { detail: { error: "session_token_invalid", message: "Invalid or malformed session token." } },
          request,
          undefined,
          400,
        );
      }
    }
    if (localScan && path === "/api/insight-availability") {
      return cloudInsightAvailability(request, entryMetaEpoch);
    }
    if (localScan && path === "/api/insights" && request.method === "POST") {
      const answer = await cloudInsightsRollup(request, entryMetaEpoch);
      if (answer) return answer;
    }
    if (localScan && /\/scoring\//.test(path)) {
      const shortCircuit = await cloudScoringPreflight(request);
      assertAdapterEpoch(request, entryMetaEpoch);
      if (shortCircuit) return shortCircuit;
    }
    if (localScan) {
      const previous = analyticalQueue;
      let release!: () => void;
      analyticalQueue = new Promise<void>((resolve) => { release = resolve; });
      // Registered before waiting so the panel stays mounted across back-to-back scans.
      const loading = beginCloudLoading("files");
      let success = false;
      let read: DuckDBReadContext | undefined;
      try {
        await previous;
        assertAdapterEpoch(request, entryMetaEpoch);
        const insightParams = path === "/api/insights" ? await readRequestParams(request) : null;
        const insightDetectors = Array.isArray(insightParams?.detectors) ? insightParams.detectors.map(String) : undefined;
        const insightBudget: FollowUpBudget | undefined = path === "/api/insights"
          && boundedInsightsRequest(request, insightDetectors)
          ? { remaining: FOLLOWUP_PROJECTION_BYTES, measured: 0 } : undefined;
        const prelimInsights = insightBudget && insightDetectors ? insightFollowUpChunks(insightDetectors) : null;
        const hasAlwaysRawBaseline = Boolean(
          insightDetectors?.some((id) =>
            needsRawFingerprintBaseline([id]) ||
            Boolean(
              GENERATED_INSIGHT_SUMMARY_CONTRACT[id]?.raw_only &&
              !GENERATED_INSIGHT_SUMMARY_CONTRACT[id]?.window_only,
            ),
          ),
        );
        const shouldPreSplitInsights = Boolean(
          insightBudget &&
          prelimInsights &&
          hasAlwaysRawBaseline &&
          prelimInsights.length > 1 &&
          prelimInsights.some((c) => c.windowOnly || c.summaryCovered),
        );
        let prepared: Request;
        try {
          if (shouldPreSplitInsights) {
            throw new CloudBudgetError("Follow-up split by detector group", {
              unit: "bytes",
              needed: FOLLOWUP_PROJECTION_BYTES + 1,
              limit: FOLLOWUP_PROJECTION_BYTES,
            });
          }
          prepared = await prepareInsightsScan(request, entryMetaEpoch, insightBudget);
        } catch (error) {
          const skipped = error instanceof CloudBudgetError
            ? await insightsFollowUpOverBudget(request, error, origin, entryMetaEpoch, insightBudget)
            : null;
          if (!skipped) throw error;
          success = true;
          return skipped;
        }
        assertAdapterEpoch(request, entryMetaEpoch);
        read = cloudReadContext(prepared);
        let activePlan: ChunkedScanPlan | undefined = chunkedScans.get(prepared);
        const oomPlan = activePlan ?? oomChunkPlans.get(prepared);
        const retryBase = oomPlan ? prepared.clone() : null;
        const scoringRouteName = path.match(/^\/api\/services\/[^/]+\/scoring\/(.+)$/)?.[1];
        const runPrepared = async (
          targetReq: Request,
          activeRead: DuckDBReadContext,
          activeChunkPlan: ChunkedScanPlan | undefined,
        ): Promise<Response | null> => {
          if (/\/scoring\//.test(path) && activeChunkPlan && scoringRouteName) {
            return jsonResponse(
              await queryCloudScoringChunked(
                targetReq,
                scoringRouteName,
                (onChunk) => runChunkedPlan(activeChunkPlan, targetReq.signal, onChunk),
                { loadRange: scoringScans.get(targetReq), maskIps: controlRoomPrivacy(targetReq).maskIps },
              ),
              targetReq,
            );
          }
          if (/\/scoring\//.test(path)) {
            return cloudScoringRead(targetReq, {
              loadRange: scoringScans.get(targetReq),
              maskIps: controlRoomPrivacy(targetReq).maskIps,
            });
          }
          if (path === "/api/insights") {
            return dispatchInsightsWithFallback(targetReq, origin, activeRead, entryMetaEpoch, insightBudget);
          }
          return dispatchCloudRequest(targetReq, origin, activeRead, entryMetaEpoch);
        };
        let response: Response | null;
        let oomRetries = 0;
        const maxOomRetries = 2;
        for (;;) {
          try {
            if (path === "/api/insights") {
              const initialRead = read!;
              read = undefined;
              response = await runPrepared(prepared, initialRead, activePlan);
            } else {
              response = await runPrepared(prepared, read!, activePlan);
            }
            break;
          } catch (execError) {
            if (path === "/api/insights" && isDuckDbOomError(execError)) {
              if (insightBudget) insightBudget.measured = 0;
              const oomBudgetErr = new CloudBudgetError(
                execError instanceof Error ? execError.message : "Out of Memory Error",
                { unit: "bytes", needed: FOLLOWUP_PROJECTION_BYTES + 1, limit: FOLLOWUP_PROJECTION_BYTES },
              );
              const skipped = await insightsFollowUpOverBudget(
                request,
                oomBudgetErr,
                origin,
                entryMetaEpoch,
                insightBudget,
              );
              if (!skipped) throw execError;
              success = true;
              return skipped;
            }
            const currentCap = activePlan
              ? Math.min(
                  activePlan.options?.maxBytes ?? MAX_REGISTERED_BYTES,
                  activePlan.options?.projection?.maxBytes ?? MAX_REGISTERED_BYTES,
                  MAX_REGISTERED_BYTES,
                )
              : MAX_REGISTERED_BYTES;
            const nextCap = !activePlan
              ? Math.min(
                  oomPlan?.options?.maxBytes ?? MAX_REGISTERED_BYTES,
                  oomPlan?.options?.projection?.maxBytes ?? MAX_REGISTERED_BYTES,
                  OOM_CHUNK_MAX_BYTES,
                )
              : currentCap > OOM_CHUNK_MAX_BYTES
                ? OOM_CHUNK_MAX_BYTES
                : Math.max(OOM_CHUNK_MIN_BYTES, Math.floor(currentCap / 2));
            if (
              isDuckDbOomError(execError) &&
              oomPlan &&
              retryBase &&
              oomRetries < maxOomRetries &&
              (!activePlan || nextCap < currentCap)
            ) {
              oomRetries += 1;
              const wasUnchunked = !activePlan;
              read?.release?.();
              read = undefined;
              const retryReq = retryBase.clone();
              const emptyRead = createEmptyReadContext(retryReq.signal);
              bindCloudReadContext(retryReq, emptyRead);
              if (sessionScans.has(prepared)) sessionScans.set(retryReq, sessionScans.get(prepared)!);
              if (scoringScans.has(prepared)) scoringScans.set(retryReq, scoringScans.get(prepared)!);
              if (rumRequestEdgesScans.has(prepared)) rumRequestEdgesScans.set(retryReq, rumRequestEdgesScans.get(prepared)!);
              const baseOptions = (activePlan ?? oomPlan).options ?? {};
              const retryChunkPlan: ChunkedScanPlan = {
                ...(activePlan ?? oomPlan),
                options: {
                  ...baseOptions,
                  maxBytes: nextCap,
                  ...(baseOptions.projection
                    ? {
                        projection: {
                          ...baseOptions.projection,
                          maxBytes: nextCap,
                        },
                      }
                    : {}),
                },
                initialSplit: wasUnchunked,
                initialError: new CloudBudgetError(
                  "Cloud query exceeded the browser DuckDB memory budget; choose a shorter time range",
                  { unit: "bytes", needed: nextCap + 1, limit: nextCap },
                ),
              };
              chunkedScans.set(retryReq, retryChunkPlan);
              prepared = retryReq;
              read = emptyRead;
              activePlan = retryChunkPlan;
              continue;
            }
            throw execError;
          }
        }
        if (path !== "/api/insights") cloudReadContext(prepared).assertCurrent();
        assertAdapterEpoch(prepared, entryMetaEpoch);
        success = Boolean(response?.ok);
        return response ?? unsupportedCloudEndpoint(request);
      } finally {
        read?.release?.();
        loading.finish(success);
        release();
      }
    }
    if (
      (request.method === "GET" &&
        /^\/api\/services\/[^/]+\/control-room\/recent-errors$/.test(path)) ||
      (request.method === "POST" &&
        /^\/api\/services\/[^/]+\/control-room\/correlate$/.test(path))
    ) {
      const previous = analyticalQueue;
      let release!: () => void;
      analyticalQueue = new Promise<void>((resolve) => {
        release = resolve;
      });
      const loading = beginCloudLoading("files");
      let success = false;
      try {
        await previous;
        assertAdapterEpoch(request, entryMetaEpoch);
        const response = await dispatchCloudRequest(request, origin, undefined, entryMetaEpoch);
        assertAdapterEpoch(request, entryMetaEpoch);
        success = Boolean(response?.ok);
        return response ?? unsupportedCloudEndpoint(request);
      } finally {
        loading.finish(success);
        release();
      }
    }
    assertAdapterEpoch(request, entryMetaEpoch);
    const response = await dispatchCloudRequest(request, origin, undefined, entryMetaEpoch);
    assertAdapterEpoch(request, entryMetaEpoch);
    if (response) return response;
    return !path.startsWith("/api/") || isNativeCloudRoute(request.method, path)
      ? null : unsupportedCloudEndpoint(request);
  };
  return stage ? withLoading(stage, work) : work();
}

async function dispatchInsightsWithFallback(
  prepared: Request,
  origin: CloudQueryContext | undefined,
  initialRead: DuckDBReadContext,
  entryMetaEpoch: number,
  budget?: FollowUpBudget,
): Promise<Response | null> {
  let read: DuckDBReadContext | undefined = initialRead;
  try {
    const response = await dispatchCloudRequest(prepared, origin, read, entryMetaEpoch);
    read.assertCurrent();
    assertAdapterEpoch(prepared, entryMetaEpoch);
    if (!response?.ok || !insightBaselines.has(prepared)) return response;
    const body = await prepared.clone().json() as Parameters<typeof insightsOverBudget>[0];
    if (!body.detectors?.includes("low_and_slow")) return response;
    type FallbackEnvelope = {
      insights: InsightCard[];
      deferred_detectors?: string[];
      unevaluated_detectors?: Array<{ id: string } & Record<string, unknown>>;
      unsupported_detectors?: Array<{ id: string } & Record<string, unknown>>;
      unavailable_detectors?: Array<{ id: string } & Record<string, unknown>>;
      estimates?: { approximate?: string[]; deferred?: string[]; lower_bound?: string[] };
      sampling?: { weighted: boolean; min_sample_prob: number };
      _approx?: boolean;
      _approx_note?: string;
    };
    const data = await response.clone().json() as FallbackEnvelope;
    if (!data.insights.some((card) => card.id === "low_and_slow" && card.placeholder)) return response;

    if (budget) {
      budget.remaining -= budget.measured;
      budget.measured = 0;
    }
    read.release?.();
    read = undefined;
    const headers = new Headers(prepared.headers);
    headers.delete("x-fla-insights-window-only");
    const rawRequest = new Request(prepared.url, {
      method: prepared.method,
      headers,
      signal: prepared.signal,
      body: JSON.stringify({ ...body, detectors: ["low_and_slow"] }),
    });
    const merge = (replacement: FallbackEnvelope) => {
      const card = replacement.insights.find((item) => item.id === "low_and_slow");
      if (!card) throw new Error("Low-and-slow retry returned no detector result");
      const mergeIds = (original: string[] | undefined, updated: string[] | undefined) =>
        [...(original ?? []).filter((id) => id !== "low_and_slow"),
          ...(updated?.includes("low_and_slow") ? ["low_and_slow"] : [])];
      const mergeEntries = (
        original: Array<{ id: string } & Record<string, unknown>> | undefined,
        updated: Array<{ id: string } & Record<string, unknown>> | undefined,
      ) => [...(original ?? []).filter((item) => item.id !== "low_and_slow"),
        ...(updated ?? []).filter((item) => item.id === "low_and_slow")];
      const estimates = data.estimates || replacement.estimates ? {
        approximate: mergeIds(data.estimates?.approximate, replacement.estimates?.approximate),
        deferred: mergeIds(data.estimates?.deferred, replacement.estimates?.deferred),
        lower_bound: mergeIds(data.estimates?.lower_bound, replacement.estimates?.lower_bound),
      } : undefined;
      const notes = [...new Set([data._approx_note, replacement._approx_note].filter((note): note is string => Boolean(note)))];
      return jsonResponse({
        ...data,
        insights: data.insights.map((item) => item.id === "low_and_slow" ? card : item),
        deferred_detectors: mergeIds(data.deferred_detectors, replacement.deferred_detectors),
        unevaluated_detectors: mergeEntries(data.unevaluated_detectors, replacement.unevaluated_detectors),
        unsupported_detectors: mergeEntries(data.unsupported_detectors, replacement.unsupported_detectors),
        unavailable_detectors: mergeEntries(data.unavailable_detectors, replacement.unavailable_detectors),
        ...(estimates ? { estimates } : {}),
        ...(replacement.sampling ? { sampling: data.sampling ? {
          weighted: data.sampling.weighted || replacement.sampling.weighted,
          min_sample_prob: Math.min(data.sampling.min_sample_prob, replacement.sampling.min_sample_prob),
        } : replacement.sampling } : {}),
        ...(replacement._approx ? { _approx: true } : {}),
        ...(notes.length ? { _approx_note: notes.join(" ") } : {}),
      }, prepared);
    };
    try {
      const rawPrepared = await prepareCloudScan(rawRequest, undefined, entryMetaEpoch, budget, false);
      read = cloudReadContext(rawPrepared);
      const rawResponse = await dispatchCloudRequest(rawPrepared, origin, read, entryMetaEpoch);
      read.assertCurrent();
      assertAdapterEpoch(rawPrepared, entryMetaEpoch);
      if (!rawResponse?.ok) return rawResponse;
      return merge(await rawResponse.json() as FallbackEnvelope);
    } catch (error) {
      const budgetError = error instanceof CloudBudgetError
        ? error
        : isDuckDbOomError(error)
          ? new CloudBudgetError(
              error instanceof Error ? error.message : "Out of Memory Error",
              { unit: "bytes", needed: FOLLOWUP_PROJECTION_BYTES + 1, limit: FOLLOWUP_PROJECTION_BYTES },
            )
          : null;
      if (!budgetError || !budgetError.detail) throw error;
      const detail = budget && budgetError.detail.unit === "bytes"
        ? {
          unit: "bytes" as const,
          needed: FOLLOWUP_PROJECTION_BYTES - budget.remaining + budgetError.detail.needed,
          limit: FOLLOWUP_PROJECTION_BYTES,
        }
        : budgetError.detail;
      const skipped = insightsOverBudget({ ...body, detectors: ["low_and_slow"] }, detail);
      return merge(skipped);
    }
  } finally {
    read?.release?.();
  }
}

/**
 * A detector follow-up is one section of an /insights page already rendered
 * from summaries: when its raw scan stays over budget after the baseline
 * ladder, it is retried as one smaller follow-up per coalesced scan. The scans
 * share the budget of the one follow-up they replace, so the split never reads
 * more than that follow-up could have; the detectors of scans that no longer
 * fit come back marked not evaluated instead of failing.
 */
async function insightsFollowUpOverBudget(
  request: Request,
  error: CloudBudgetError,
  origin?: CloudQueryContext,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
  followUpBudget?: FollowUpBudget,
): Promise<Response | null> {
  if (request.method !== "POST" || new URL(request.url).pathname !== "/api/insights" || !error.detail) return null;
  const body = await request.clone().json() as Record<string, unknown>;
  if (!Array.isArray(body.detectors) || body.detectors.length === 0) return null;
  type OverBudgetBody = Parameters<typeof insightsOverBudget>[0];
  type FollowUpEnvelope = {
    window_start: string;
    window_end: string;
    baseline_start: string;
    baseline_end: string;
    window_hours: number;
    baseline_hours: number;
    window_total_requests?: number;
    insights: InsightCard[];
    unevaluated_detectors?: Array<{ id: string } & Record<string, unknown>>;
    unsupported_detectors?: Array<{ id: string; reason: string }>;
    unavailable_detectors?: unknown[];
  };
  const insServiceId = bodyOrHeaderServiceId(request, body, decodeUriStrict);
  const hasEnd = Boolean(body.end_time ?? body.end ?? body.clamp_end);
  const hasEarliest = Object.hasOwn(body, "earliest_log_at");
  const hasEdgeOnly = typeof body.edge_only === "boolean";
  const [extentsRes, insightFlags] = await Promise.all([
    !hasEnd || !hasEarliest
      ? withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal)).catch((err: unknown) => {
          if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || isAdapterAbortError(err)) {
            throw err;
          }
          return null;
        })
      : Promise.resolve(null),
    !hasEdgeOnly
      ? loadServiceRollupFlags(insServiceId, request.signal)
      : Promise.resolve(null),
  ]);
  assertAdapterEpoch(request, entryMetaEpoch);
  const sharedBody: Record<string, unknown> = { ...body };
  if (extentsRes?.ok) {
    const extents = (await extentsRes.json().catch(() => null)) as {
      earliest_log_at?: string | null;
      latest_log_at?: string | null;
    } | null;
    assertAdapterEpoch(request, entryMetaEpoch);
    if (!hasEnd && extents?.latest_log_at) sharedBody.clamp_end = extents.latest_log_at;
    if (!hasEarliest) sharedBody.earliest_log_at = extents?.earliest_log_at ?? null;
  }
  if (!hasEdgeOnly && typeof insightFlags?.edge_only === "boolean") {
    sharedBody.edge_only = insightFlags.edge_only;
  }
  const detectorIds = body.detectors.map(String);
  const preliminaryChunks = insightFollowUpChunks(detectorIds);
  const hasBaselineEligible = preliminaryChunks.some((chunk) => !chunk.windowOnly && chunk.summaryCovered);
  const baselineResult = hasBaselineEligible
    ? await loadInsightsBaselineRollup(request, sharedBody, entryMetaEpoch)
    : null;
  const baselineDeferred = baselineResult ? insightsDeferredDetectors(baselineResult.rollup) : null;
  const baselineSchemaUnevaluated = baselineResult
    ? insightsSchemaUnevaluatedDetectors(baselineResult.rollup)
    : null;
  const chunks = baselineResult
    ? insightFollowUpChunks(detectorIds, {
        deferred: baselineDeferred ?? undefined,
        schemaUnevaluated: baselineSchemaUnevaluated ?? undefined,
        hasBaseline: true,
      })
    : insightFollowUpChunks(detectorIds, { hasBaseline: false });
  type FollowUpQueueEntry = {
    ids: string[];
    windowOnly: boolean;
    fallbackChunks?: FollowUpQueueEntry[];
  };
  const windowChunks: FollowUpQueueEntry[] = chunks.filter((c) => c.windowOnly);
  const summaryChunks: FollowUpQueueEntry[] = chunks.filter((c) => !c.windowOnly && c.summaryCovered);
  const rawChunks: FollowUpQueueEntry[] = chunks.filter((c) => !c.windowOnly && !c.summaryCovered);
  const colInfoFor = (ids: readonly string[]) => {
    const cols = insightScanColumns([], ids);
    return { key: cols.join(","), count: cols.length, set: new Set(cols) };
  };
  const splitRawByColumns = (chunk: { ids: string[] }): FollowUpQueueEntry[] => {
    if (chunk.ids.length <= 1) return [{ ids: chunk.ids, windowOnly: false }];
    const byCols = new Map<string, { ids: string[]; count: number }>();
    for (const id of chunk.ids) {
      const { key, count } = colInfoFor([id]);
      const group = byCols.get(key);
      if (group) group.ids.push(id);
      else byCols.set(key, { ids: [id], count });
    }
    return [...byCols.values()]
      .sort((a, b) => a.count - b.count)
      .map(({ ids }) => ({ ids, windowOnly: false }));
  };
  const queue: FollowUpQueueEntry[] = [];
  if (chunks.length > 1) {
    if (windowChunks.length > 1 && (summaryChunks.length > 0 || rawChunks.length > 0)) {
      queue.push({ ids: windowChunks.flatMap((c) => c.ids), windowOnly: true, fallbackChunks: windowChunks });
    } else {
      queue.push(...windowChunks);
    }
    if (summaryChunks.length > 1) {
      queue.push({ ids: summaryChunks.flatMap((c) => c.ids), windowOnly: false, fallbackChunks: summaryChunks });
    } else {
      queue.push(...summaryChunks);
    }
    for (const raw of rawChunks) {
      const sub = splitRawByColumns(raw);
      queue.push(sub.length > 1 ? { ids: raw.ids, windowOnly: false, fallbackChunks: sub } : raw);
    }
  } else if (chunks.length === 1 && !chunks[0].windowOnly && !chunks[0].summaryCovered) {
    const sub = splitRawByColumns(chunks[0]);
    if (sub.length > 1) queue.push(...sub);
  }
  const evaluated: FollowUpEnvelope[] = [];
  const skipped: ReturnType<typeof insightsOverBudget>[] = [];
  const failedColSets: Array<{ windowOnly: boolean; cols: Set<string>; detail: CloudBudgetDetail }> = [];
  const initialUsedBaseline = baselineResult !== null
    && !needsRawFingerprintBaseline(detectorIds)
    && !detectorIds.some((id) => baselineDeferred?.has(id) || baselineSchemaUnevaluated?.has(id));
  let failedFullRangeFilesDetail: CloudBudgetDetail | null =
    !initialUsedBaseline && error.detail.unit === "files" ? error.detail : null;
  const budget: FollowUpBudget | undefined = boundedInsightsRequest(request, detectorIds)
    ? { remaining: (followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES) - (followUpBudget?.measured ?? 0), measured: 0 }
    : undefined;
  while (queue.length > 0) {
    const chunk = queue.shift()!;
    let detail = error.detail;
    let read: DuckDBReadContext | undefined;
    if (budget && budget.remaining <= 0) {
      skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, detail));
      continue;
    }
    const chunkBaseline: RollupResult | null =
      chunk.windowOnly || !baselineResult || needsRawFingerprintBaseline(chunk.ids) ||
      chunk.ids.some((id) => baselineDeferred?.has(id) || baselineSchemaUnevaluated?.has(id))
        ? null
        : baselineResult;
    if (!chunk.windowOnly && chunkBaseline === null && failedFullRangeFilesDetail) {
      skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, failedFullRangeFilesDetail));
      continue;
    }
    const chunkCols = colInfoFor(chunk.ids).set;
    const supersetFailure = failedColSets.find(
      (f) => (!chunk.windowOnly || f.windowOnly) && [...f.cols].every((col) => chunkCols.has(col)),
    );
    if (supersetFailure) {
      if (chunk.fallbackChunks && chunk.fallbackChunks.length > 1 && supersetFailure.detail.unit !== "files") {
        queue.unshift(...chunk.fallbackChunks);
        continue;
      }
      skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, supersetFailure.detail));
      continue;
    }
    let chargeBudget = true;
    try {
      const headers = new Headers(request.headers);
      if (chunk.windowOnly) headers.set("x-fla-insights-window-only", "1");
      if (budget) budget.measured = 0;
      const prepared = await prepareInsightsScan(new Request(request.url, {
        method: request.method,
        headers,
        signal: request.signal,
        body: JSON.stringify({ ...sharedBody, detectors: chunk.ids }),
      }), entryMetaEpoch, budget, chunkBaseline);
      assertAdapterEpoch(prepared, entryMetaEpoch);
      read = cloudReadContext(prepared);
      const initialRead = read;
      read = undefined;
      const response = await dispatchInsightsWithFallback(prepared, origin, initialRead, entryMetaEpoch, budget);
      assertAdapterEpoch(prepared, entryMetaEpoch);
      if (response?.ok) {
        evaluated.push((await response.json()) as FollowUpEnvelope);
        continue;
      }
    } catch (chunkError) {
      const budgetError = chunkError instanceof CloudBudgetError
        ? chunkError
        : isDuckDbOomError(chunkError)
          ? new CloudBudgetError(
              chunkError instanceof Error ? chunkError.message : "Out of Memory Error",
              { unit: "bytes", needed: FOLLOWUP_PROJECTION_BYTES + 1, limit: FOLLOWUP_PROJECTION_BYTES },
            )
          : null;
      if (!budgetError) throw chunkError;
      if (!chunk.windowOnly && chunkBaseline === null && budgetError.detail?.unit === "files") {
        failedFullRangeFilesDetail = budgetError.detail;
      }
      if (chunk.fallbackChunks && chunk.fallbackChunks.length > 1) {
        if (!chunk.windowOnly && budgetError.detail?.unit === "files" && chunkBaseline === null) {
          chargeBudget = false;
          for (const sub of chunk.fallbackChunks) {
            skipped.push(insightsOverBudget({ ...sharedBody, detectors: sub.ids } as OverBudgetBody, budgetError.detail));
          }
          continue;
        }
        chargeBudget = false;
        if (chunkError instanceof CloudBudgetError && chunkError.detail) {
          failedColSets.push({ windowOnly: chunk.windowOnly, cols: chunkCols, detail: chunkError.detail });
        }
        queue.unshift(...chunk.fallbackChunks);
        continue;
      }
      // What this scan needs on top of the scans already read, against the whole follow-up budget.
      detail = budget && budgetError.detail?.unit === "bytes"
        ? {
          unit: "bytes",
          needed: FOLLOWUP_PROJECTION_BYTES - budget.remaining + budgetError.detail.needed,
          limit: FOLLOWUP_PROJECTION_BYTES,
        }
        : budgetError.detail ?? detail;
      if (chunkError instanceof CloudBudgetError && detail) {
        failedColSets.push({ windowOnly: chunk.windowOnly, cols: chunkCols, detail });
      }
    } finally {
      read?.release?.();
      if (budget && chargeBudget) budget.remaining -= budget.measured;
    }
    skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, detail));
  }
  if (evaluated.length === 0 && skipped.length === 0) {
    console.warn(`fla: /insights ${body.detectors.join(", ")} not evaluated: ${error.message}`);
    return jsonResponse(insightsOverBudget(sharedBody as OverBudgetBody, error.detail), request);
  }
  // Every scan covers the same selected window and baseline, so any envelope frames the answer.
  const frame = evaluated[0] ?? skipped[0];
  const envelopes = evaluated;
  const byId = new Map<string, InsightCard>();
  for (const card of [...envelopes, ...skipped].flatMap((envelope) => envelope.insights)) byId.set(card.id, card);
  const unsupported = envelopes.flatMap((envelope) => envelope.unsupported_detectors ?? []);
  const unavailable = envelopes.flatMap((envelope) => envelope.unavailable_detectors ?? []);
  const unevaluated = new Map([...envelopes, ...skipped].flatMap((envelope) =>
    (envelope.unevaluated_detectors ?? []).map((detector) => [detector.id, detector] as const)));
  const unevaluatedIds = skipped.flatMap((envelope) => envelope.insights.map((card) => card.id));
  if (unevaluatedIds.length) {
    console.warn(`fla: /insights ${unevaluatedIds.join(", ")} not evaluated (evaluated ${
      envelopes.flatMap((envelope) => envelope.insights.map((card) => card.id)).join(", ")}): ${error.message}`);
  }
  return jsonResponse({
    ...build_insights_envelope(
      INSIGHT_DEFINITIONS.map((d) => byId.get(d.id)).filter((c): c is InsightCard => Boolean(c)),
      frame.window_start,
      frame.window_end,
      frame.baseline_start,
      frame.baseline_end,
      frame.window_hours,
      frame.baseline_hours,
      frame.window_total_requests ?? 0,
    ),
    unevaluated_detectors: INSIGHT_DEFINITIONS.flatMap(({ id }) => {
      const detector = unevaluated.get(id);
      return detector ? [detector] : [];
    }),
    ...(unsupported.length ? { unsupported_detectors: unsupported } : {}),
    ...(unavailable.length ? { unavailable_detectors: unavailable } : {}),
  }, request);
}

async function dispatchCloudUsageRequest(
  request: Request,
  pathname: string,
  searchParams: URLSearchParams,
  method: string,
  read: DuckDBReadContext | undefined,
  entryMetaEpoch: number,
): Promise<Response | null> {
  if (pathname === "/api/usage/rum-breakdown" && method === "GET") {
    const startedAt = typeof performance !== "undefined" ? performance.now() : Date.now();
    const startOpsEpoch = currentOpsCacheEpoch();
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const settings = await fetchUsageSettings(request.signal);
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const chunkPlan = chunkedScans.get(request);
    const rumUsage = chunkPlan
      ? await cloudRumUsageChunked(
          {
            start_time: searchParams.get("start_time")!,
            end_time: searchParams.get("end_time")!,
            signal: request.signal,
          },
          settings.class_a_rate_per_1k,
          (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
        )
      : await cloudRumUsage(
          {
            start_time: searchParams.get("start_time")!,
            end_time: searchParams.get("end_time")!,
            signal: request.signal,
            engine: read,
          },
          settings.class_a_rate_per_1k,
        );
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const elapsed = Math.max(
      0,
      Math.round((typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt),
    );
    return jsonResponse(rumUsage, request, {
      sql: `cloud-usage: ${pathname}`,
      duration_ms: elapsed,
      rows: Array.isArray((rumUsage as { data?: unknown[] }).data)
        ? (rumUsage as { data: unknown[] }).data.length
        : 0,
      engine: "Ops-Worker",
    });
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
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
  };
  checkUsageEpoch();
  const now = Date.now();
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
    const settings = await fetchUsageSettings(request.signal).catch((err: unknown) => {
      checkUsageEpoch();
      if (isAdapterAbortError(err)) throw err;
      return DEFAULT_SETTINGS;
    });
    checkUsageEpoch();
    return jsonResponse(
      usageEndpoints.buildCloudPrefillRatesResponse({ settings }),
      request,
      usageDebug(1),
    );
  }
  if (pathname === "/api/usage/prefill") {
    const prefill = await fetchEstimatePrefill(
      currentOpsIdentity(),
      undefined,
      request.signal,
    ).catch((err: unknown) => {
      checkUsageEpoch();
      if (isAdapterAbortError(err)) throw err;
      return null;
    });
    checkUsageEpoch();
    return jsonResponse(
      usageEndpoints.buildCloudPrefillResponse({ prefillEstimate: prefill }),
      request,
      usageDebug(1),
    );
  }
  if (pathname === "/api/usage/compute") {
    const computed = await computeUsage({ from: fromMs, to: toMs }, request.signal);
    checkUsageEpoch();
    return jsonResponse(
      computed,
      request,
      usageDebug(computed.source === "fastly" ? computed.data.length : 0),
    );
  }

  // Shares the Compute and front CDN stats read; resolves to null on failure.
  const costBilling = usageComputeBilling({ from: fromMs, to: toMs }, request.signal);
  const summaryRef: { current?: ReturnType<typeof fetchUsageSummary> } = {};
  const omitIntervals =
    searchParams.get("include_intervals") === "0" ||
    searchParams.get("include_intervals") === "false";
  // Start the extended lifecycle reads before fetchUsageSummary so their settings.then()
  // registers the wider fos_usage read first and fetchUsageSummary slices from it.
  const storageBillingRead =
    pathname === "/api/usage/current-storage"
      ? storageBillingIntervals(
          now,
          fromMs,
          toMs,
          () => summaryRef.current!,
          request.signal,
          checkUsageEpoch,
          omitIntervals,
        )
      : null;
  storageBillingRead?.catch(() => {});
  const summaryRead = fetchUsageSummary({
    from: fromMs,
    to: toMs,
    signal: request.signal,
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
  const resolvedBilling = await costBilling;
  checkUsageEpoch();
  const resolvedStorageBilling = storageBillingRead ? await storageBillingRead : null;
  checkUsageEpoch();
  const rawUsageServiceId = queryOrHeaderServiceId(request, searchParams);
  const usageServiceId = rawUsageServiceId ? decodeUriStrict(rawUsageServiceId) : "";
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
    cachedEndpoints.billing === resolvedBilling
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
      endpoints,
    });
    while (usageEndpointsCache.size > USAGE_ENDPOINTS_CACHE_MAX) {
      usageEndpointsCache.delete(usageEndpointsCache.keys().next().value!);
    }
  }

  if (pathname === "/api/usage/current-storage") {
    const payload = endpoints.currentStorage(false);
    const debug = usageDebug(resolvedStorageBilling?.intervals.length ?? 0);
    return jsonResponse(payload, request, debug, 200, omitIntervals
      ? undefined
      : { field: "storage_intervals", values: endpoints.storageIntervals() });
  }
  if (pathname === "/api/usage/operations") {
    const payload = endpoints.operations();
    return jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  if (pathname === "/api/usage/bandwidth") {
    const payload = endpoints.bandwidth();
    return jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  if (pathname === "/api/usage/log-activity") {
    const payload = endpoints.logActivity();
    return jsonResponse(payload, request, usageDebug(payload.data.length));
  }
  return null;
}

async function dispatchCloudRequest(
  request: Request,
  origin?: CloudQueryContext,
  read?: DuckDBReadContext,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
): Promise<Response | null> {
  const executeSql = (sql: string, params: readonly unknown[] = [], signal?: AbortSignal) =>
    (read ?? cloudReadContext(request)).executeSql<Record<string, unknown>>(sql, params, signal);
  const getPresentColumns = (keys?: readonly string[], signal?: AbortSignal) => {
    signal?.throwIfAborted();
    return (read ?? cloudReadContext(request)).getPresentColumns(keys);
  };
  const url = new URL(request.url, "http://localhost");
  const { pathname, searchParams } = url;
  const method = (request.method || "GET").toUpperCase();

  if (pathname === "/api/file" || pathname === "/api/files") {
    try {
      request.headers.set("x-fla-fold-telemetry", "1");
    } catch {
      /* immutable headers in synthetic test requests */
    }
    return null;
  }

  if (pathname === "/api/web-vitals" || pathname === "/api/ux-events") {
    return jsonResponse({ ok: true }, request);
  }

  const controlRoomSeedMatch = pathname.match(/^\/api\/services\/([^/]+)\/realtime-seed$/);
  if (controlRoomSeedMatch && method === "GET") {
    return cloudRealtimeSeed(request, decodeUriStrict(controlRoomSeedMatch[1]));
  }
  const controlRoomErrorsMatch = pathname.match(
    /^\/api\/services\/([^/]+)\/control-room\/recent-errors$/,
  );
  if (controlRoomErrorsMatch && method === "GET") {
    return cloudControlRoomRecentErrors(
      request,
      decodeUriStrict(controlRoomErrorsMatch[1]),
      controlRoomPrivacy(request),
    );
  }
  const controlRoomCorrelateMatch = pathname.match(
    /^\/api\/services\/([^/]+)\/control-room\/correlate$/,
  );
  if (controlRoomCorrelateMatch && method === "POST") {
    return cloudControlRoomCorrelate(
      request,
      decodeUriStrict(controlRoomCorrelateMatch[1]),
      controlRoomPrivacy(request),
    );
  }

  if (pathname === "/api/admin/debug-settings" && method === "GET") {
    const res = await fetch("/api/auth/session", {
      credentials: "include",
      signal: request.signal,
    }).catch(() => null);
    const session = res?.ok
      ? ((await res.json().catch(() => null)) as Record<string, unknown> | null)
      : null;
    return jsonResponse(
      {
        query_debug_visibility:
          typeof session?.query_debug_visibility === "string"
            ? session.query_debug_visibility
            : "disabled",
        api_call_debug_visibility:
          typeof session?.api_call_debug_visibility === "string"
            ? session.api_call_debug_visibility
            : "disabled",
      },
      request,
    );
  }
  if (pathname === "/api/admin/debug-settings" && method === "PATCH") {
    const body = (await request.clone().json().catch(() => ({}))) as Record<
      string,
      unknown
    >;
    const res = await fetch("/api/admin/usage-logging", {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      credentials: "include",
      body: JSON.stringify(body),
      signal: request.signal,
    });
    if (!res.ok) return res;
    const updated = res.ok
      ? ((await res.json().catch(() => ({}))) as Record<string, unknown>)
      : {};
    return jsonResponse(
      {
        query_debug_visibility:
          (body.query_debug_visibility as string | undefined) ?? "disabled",
        api_call_debug_visibility:
          (body.api_call_debug_visibility as string | undefined) ?? "disabled",
        ...updated,
      },
      request,
    );
  }
  if (pathname === "/api/admin/ingest-logs" && method === "POST") {
    const startTime = searchParams.get("start_time");
    const endTime = searchParams.get("end_time");
    let run = { run_id: "cloud-tick", status: "started" };
    if (startTime !== null || endTime !== null) {
      const from = parseEpochMs(startTime ?? undefined);
      const to = parseEpochMs(endTime ?? undefined);
      if ((startTime !== null && from === null) || (endTime !== null && to === null) ||
          (from !== null && to !== null && from > to)) {
        return jsonResponse({ detail: { error: "invalid_backfill_range" } }, request, undefined, 400);
      }
      const { backfill } = await startBackfill({
        from_ts: from === null ? undefined : Math.floor(from / 1000),
        to_ts: to === null ? undefined : Math.floor(to / 1000),
      });
      if (!Number.isSafeInteger(backfill?.started_at)) {
        throw new Error("Cloud did not return a backfill job.");
      }
      run = { run_id: `cloud-backfill-${backfill.started_at}`, status: backfill.status };
    } else {
      const triggered = await fetch("/api/cron-runs/trigger", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
        credentials: "include",
        signal: request.signal,
      });
      if (!triggered.ok) return triggered;
    }
    resetCronWireCache();
    resetOpsReadCache();
    return jsonResponse(run, request);
  }
  if (pathname === "/api/admin/share/banner" && method === "GET") {
    return jsonResponse({ sharing_active: false, public_url: null }, request);
  }
  if (pathname === "/api/admin/share/oauth-providers" && method === "GET") {
    return jsonResponse({ providers: [] }, request);
  }
  if (
    (pathname === "/api/admin/share/status" ||
      pathname === "/api/admin/share/live") &&
    method === "GET"
  ) {
    const [invitesRes, usersRes, servicesRes] = await Promise.all([
      fetch("/api/admin/invites", {
        credentials: "include",
        signal: request.signal,
      }).catch(() => null),
      fetch("/api/admin/users", {
        credentials: "include",
        signal: request.signal,
      }).catch(() => null),
      fetch("/api/services", {
        credentials: "include",
        signal: request.signal,
      }).catch(() => null),
    ]);
    const invitesJson = invitesRes?.ok
      ? ((await invitesRes.json().catch(() => ({ invites: [] }))) as Parameters<
          typeof buildCloudShareStatusPayload
        >[0])
      : { invites: [] };
    const usersJson = usersRes?.ok
      ? ((await usersRes.json().catch(() => ({ users: [] }))) as Parameters<
          typeof buildCloudShareStatusPayload
        >[1])
      : { users: [] };
    const servicesJson = servicesRes?.ok
      ? ((await servicesRes.json().catch(() => ({ services: [] }))) as Parameters<
          typeof buildCloudShareStatusPayload
        >[2])
      : { services: [] };
    const originUrl =
      typeof window !== "undefined" ? window.location.origin : null;
    return jsonResponse(
      buildCloudShareStatusPayload(invitesJson, usersJson, servicesJson, originUrl),
      request,
    );
  }
  if (pathname === "/api/admin/share/invites" && method === "POST") {
    const body = (await request.clone().json().catch(() => ({}))) as {
      name?: string;
      role?: string;
      pii_policy?: { mask_ips?: boolean };
    };
    const role = normalizeProductRole(
      body.role ?? (body.pii_policy?.mask_ips ? "analyst_masked" : "analyst"),
    );
    const res = await fetch("/api/admin/invites", {
      method: "POST",
      headers: { "content-type": "application/json" },
      credentials: "include",
      body: JSON.stringify({
        display_name: body.name || "Analyst",
        role,
      }),
      signal: request.signal,
    });
    const data = await res.json().catch(() => ({}));
    return jsonResponse(data, request, undefined, res.status);
  }
  const revokeInviteMatch = pathname.match(
    /^\/api\/admin\/share\/invites\/([^/]+)$/,
  );
  if (revokeInviteMatch && method === "DELETE") {
    const inviteId = decodeUriStrict(revokeInviteMatch[1]);
    const res = await fetch(
      `/api/admin/invites/${encodeURIComponent(inviteId)}/revoke`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        credentials: "include",
        body: "{}",
        signal: request.signal,
      },
    );
    const data = await res.json().catch(() => ({ ok: res.ok }));
    return jsonResponse(data, request, undefined, res.status);
  }
  const bootSessionMatch = pathname.match(
    /^\/api\/admin\/share\/sessions\/([^/]+)\/boot$/,
  );
  if (bootSessionMatch && method === "POST") {
    const userId = decodeUriStrict(bootSessionMatch[1]);
    const res = await fetch(
      `/api/admin/users/${encodeURIComponent(userId)}/revoke`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        credentials: "include",
        body: "{}",
        signal: request.signal,
      },
    );
    const data = await res.json().catch(() => ({ ok: res.ok }));
    return jsonResponse(data, request, undefined, res.status);
  }
  if (pathname === "/api/admin/share/audit-logs" && method === "GET") {
    const until = url.searchParams.get("until");
    const since = url.searchParams.get("since");
    const to = until ? Date.parse(until) : Date.now();
    const from = since ? Date.parse(since) : to - 30 * 86_400_000;
    const limit = Number(url.searchParams.get("limit") ?? 200);
    if (!Number.isInteger(limit) || limit < 1 || limit > 2000) {
      return jsonResponse(
        { detail: { error: "invalid_audit_limit" } }, request, undefined, 422,
      );
    }
    if (!Number.isFinite(from) || !Number.isFinite(to) || from > to) {
      return jsonResponse(
        { detail: { error: "invalid_time_range" } }, request, undefined, 400,
      );
    }
    const eventType = url.searchParams.get("event_type");
    const email = url.searchParams.get("email");
    const startOpsEpoch = currentOpsCacheEpoch();
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    const res = await queryOpsLogs(
      "admin_audit",
      {
        from: new Date(from).toISOString(),
        to: new Date(to + 1).toISOString(),
      },
      { signal: request.signal },
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    assertOpsEpoch(startOpsEpoch, request.signal);
    if (res.liveTruncated) {
      throw new Error("Cloud audit-log history is incomplete; choose a smaller range");
    }
    const audit_logs = shareAuditRows(res.rows, { from, to, eventType, email, limit });
    return jsonResponse({ audit_logs }, request);
  }

  const resolveMaskIpsAndRole = (
    params: Record<string, unknown>,
  ): {
    maskIps: boolean;
    role: ProductRole;
  } => resolveRequestMaskIpsAndRole(request, params);

  if (
    (pathname === "/api/dashboard/bundle" ||
      pathname === "/api/dashboard/aggregates" ||
      pathname === "/api/aggregates" ||
      pathname === "/api/timeseries") &&
    method === "POST"
  ) {
    assertAdapterEpoch(request, entryMetaEpoch);
    const startedAt =
      typeof performance !== "undefined" ? performance.now() : Date.now();
    const body = (await request.clone().json().catch(() => ({}))) as {
      start_time?: string;
      end_time?: string;
      interval?: string;
      metric?: string;
      chart_interval?: string;
      chart_metric?: string;
      filters?: Record<string, { mode?: string; values?: string[] }>;
      custom_filters?: Record<string, { mode?: string; values?: string[] }>;
      fields?: string[];
      sections?: string[];
      include_time_series?: boolean;
      include_map_data?: boolean;
    };
    assertAdapterEpoch(request, entryMetaEpoch);
    const now = Date.now();
    const fromMs = body.start_time ? Date.parse(body.start_time) : now - 86_400_000;
    const toMs = body.end_time ? Date.parse(body.end_time) : now;
    const interval = toBucketInterval(body.chart_interval ?? body.interval, fromMs, toMs);
    const metric = body.chart_metric ?? body.metric ?? "requests";
    if (!ROLLUP_CHART_METRICS.has(metric) && !RAW_CHART_METRICS.has(metric)) {
      return jsonResponse({ detail: { error: "unsupported_chart_metric" } }, request, undefined, 400);
    }
    const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
    const { maskIps } = resolveMaskIpsAndRole(body as Record<string, unknown>);
    if (maskIps && filters.some((f) => isPiiSchemaColumn(f.field))) {
      return jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const panels = dashboardPanels(pathname, body);
    const requestedFields = new Set(panels.top ? body.fields ?? CARD_FIELDS : []);
    const builtinFields = CARD_FIELDS.filter((id) =>
      requestedFields.has(id) ||
      (id === "ip" && panels.bundleAggregates) ||
      (id === "country" && panels.map) ||
      (id === "ua" && panels.bots),
    );
    const customRequestedIds = [...requestedFields].filter(
      (id) =>
        !Object.hasOwn(FIELD_DUCKDB_TYPES, id) &&
        !VIRTUAL_DASHBOARD_FIELDS.has(id) &&
        !CARD_FIELDS.includes(id),
    );
    let customFields = [] as ReturnType<typeof customCards>;
    const resolvedCustomIds = new Set<string>();
    if (customRequestedIds.length > 0) {
      const resolvedCatalog = await loadCloudCatalog(request, entryMetaEpoch);
      assertAdapterEpoch(request, entryMetaEpoch);
      if (resolvedCatalog instanceof Response) {
        if (resolvedCatalog.status >= 400) return resolvedCatalog;
      }
      const catalogFields = resolvedCatalog instanceof Response ? [] : (resolvedCatalog.fields ?? []);
      const byId = new Map(
        catalogFields
          .filter((f) => f.is_custom)
          .map((f) => [f.id, f]),
      );
      customFields = customCards(
        customRequestedIds.map((id) => {
          const cf = byId.get(id);
          if (cf) resolvedCustomIds.add(id);
          return { id, label: cf?.label || id, type: customFieldType(cf?.sql_type) };
        }),
      );
    }
    const filterFields = await catalogCustomFields(
      request,
      new Set(
        filters
          .map((filter) => filter.field)
          .filter(
            (id) =>
              !Object.hasOwn(FIELD_DUCKDB_TYPES, id) &&
              !VIRTUAL_DASHBOARD_FIELDS.has(id) &&
              !resolvedCustomIds.has(id),
          ),
      ),
      "Unknown field in Cloud dashboard filter",
      entryMetaEpoch,
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    if (filterFields instanceof Response) return filterFields;

    const bundleServiceId =
      queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const finishBundleBots = panels.bots
      ? securityNgwafBotsDecorator(
          new Date(fromMs).toISOString(),
          new Date(toMs).toISOString(),
          { ...(bundleServiceId ? { service_id: bundleServiceId } : {}), sections: ["top_bots"] },
        )
      : null;

    assertAdapterEpoch(request, entryMetaEpoch);
    const asnNamesReady = requestedFields.has("asn") || requestedFields.has("client_asn") ? loadAsnNames() : null;
    const result = await runInWorker(
      {
        from: new Date(fromMs).toISOString(),
        to: new Date(toMs).toISOString(),
        serviceId: bundleServiceId,
        filters,
        builtinFields,
        customFields,
        filterFields,
      },
      request.signal,
    );
    assertAdapterEpoch(request, entryMetaEpoch);

    const totalReqs = result.totalRequests;
    let totalBytes = 0;
    let total4xx = 0;
    let total5xx = 0;
    let totalHits = 0;
    let totalMisses = 0;
    let cacheUnknown = false;
    for (const b of result.buckets) {
      if (b.cacheUnknown) cacheUnknown = true;
      totalBytes += b.bytes;
      total4xx += b.s4xx;
      total5xx += b.s5xx;
      totalHits += b.hits;
      totalMisses += b.misses;
    }

    const bucketMs = { "1s": 1000, "1m": 60_000, "5m": 300_000, "1h": 3_600_000, "1d": 86_400_000 }[interval];
    const series = new Map<number, MinuteBucket>();
    for (const point of panels.chart ? result.buckets : []) {
      const time = Math.floor(point.t / bucketMs) * bucketMs;
      const bucket = series.get(time);
      if (!bucket) {
        series.set(time, { ...point, t: time });
      } else {
        bucket.requests += point.requests;
        bucket.bytes += point.bytes;
        bucket.s4xx += point.s4xx;
        bucket.s5xx += point.s5xx;
        bucket.hits += point.hits;
        bucket.misses += point.misses;
        bucket.cacheRows += point.cacheRows;
        if (point.cacheUnknown) bucket.cacheUnknown = (bucket.cacheUnknown ?? 0) + point.cacheUnknown;
      }
    }

    const rawMetric = panels.chart ? RAW_CHART_METRICS.get(metric) ??
      (interval === "1s" ? ROLLUP_CHART_METRICS.get(metric) : undefined) : undefined;

    const filterTypes = new Map<string, DuckDBColumnType>();
    const readCustomTypes = read?.getCustomColumnTypes();
    if (readCustomTypes) {
      for (const [k, v] of readCustomTypes) filterTypes.set(k, v);
    }
    for (const cf of [...customFields, ...filterFields]) {
      filterTypes.set(cf.id, CUSTOM_DUCKDB_TYPES[cf.type]);
    }
    const needsDescribe = rawMetric && filters.some(
      (f) => !Object.hasOwn(FIELD_DUCKDB_TYPES, f.field) && !filterTypes.has(f.field),
    );
    if (needsDescribe && !chunkedScans.has(request)) {
      const columns = await executeSql("DESCRIBE requests", [], request.signal);
      for (const column of columns) {
        filterTypes.set(
          String(column.column_name),
          CUSTOM_DUCKDB_TYPES[customFieldType(column.column_type)],
        );
      }
    }
    const whereClause = compileFiltersToSql(filters, false, [], filterTypes);
    const captured = CAPTURED_CHART_METRICS.get(metric);
    const coverage = captured?.required.map(field =>
      sourceFieldCoverageSql(CHART_SOURCE_COLUMNS, field),
    ).join(" AND ");
    const rawSql = `
      SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
        ${rawMetric}${metric === "throughput" ? ` / ${bucketMs / 1000}` : ""} AS value
      FROM requests
      WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause})
      GROUP BY 1${coverage ? ` HAVING BOOL_AND(${coverage})` : ""} ORDER BY 1
    `;
    const chunkPlan = chunkedScans.get(request);
    let rawSeries: Record<string, unknown>[] | null = null;
    if (rawMetric && chunkPlan) {
      if (captured || ["p50_latency", "p95_latency", "p99_latency"].includes(metric)) {
        const valExpr = captured?.sample ?? "elapsed / 1000.0";
        const byBucket = new Map<number, TDigest>();
        const uncovered = new Set<number>();
        await runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(
            `SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
              ${coverage ? `BOOL_AND(${coverage}) AS covered,` : ""}
              COUNT(${valExpr}) AS n, MIN(${valExpr}) AS min_v,
              QUANTILE_CONT(${valExpr}, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS qs,
              MAX(${valExpr}) AS max_v
             FROM requests
             WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause})
             GROUP BY 1`,
            [fromMs, toMs],
            request.signal,
          );
          for (const r of rows) {
            const b = Number(r.bucket_ms);
            if (coverage && !r.covered) {
              uncovered.add(b);
              byBucket.delete(b);
            }
            const n = Number(r.n ?? 0);
            if (!Number.isFinite(b) || n <= 0 || uncovered.has(b)) continue;
            const d = byBucket.get(b) ?? new TDigest();
            const qs = r.qs as unknown[] | undefined;
            d.addQuantileSummary({
              count: n,
              min: r.min_v != null ? Number(r.min_v) : null,
              p10: qs?.[0] != null ? Number(qs[0]) : null,
              p25: qs?.[1] != null ? Number(qs[1]) : null,
              p50: qs?.[2] != null ? Number(qs[2]) : null,
              p75: qs?.[3] != null ? Number(qs[3]) : null,
              p90: qs?.[4] != null ? Number(qs[4]) : null,
              p95: qs?.[5] != null ? Number(qs[5]) : null,
              p99: qs?.[6] != null ? Number(qs[6]) : null,
              max: r.max_v != null ? Number(r.max_v) : null,
            });
            byBucket.set(b, d);
          }
        });
        const q = captured?.q ?? (metric === "p50_latency" ? 0.5 : metric === "p99_latency" ? 0.99 : 0.95);
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, d]) => ({ bucket_ms, value: d.quantile(q) }));
      } else if (metric === "hit_rate") {
        const byBucket = new Map<number, { num: number; total: number }>();
        const { numerator, denominator } = cacheRatioPartsSql("cache", "hit_ratio");
        await runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(
            `SELECT FLOOR(ts_ms / ${bucketMs}) * ${bucketMs} AS bucket_ms,
              COUNT(*) FILTER (WHERE ${numerator}) AS num,
              COUNT(*) FILTER (WHERE ${denominator}) AS total
             FROM requests WHERE ts_ms >= ? AND ts_ms < ? AND (${whereClause}) GROUP BY 1`,
            [fromMs, toMs],
            request.signal,
          );
          for (const r of rows) {
            const b = Number(r.bucket_ms);
            const cur = byBucket.get(b) ?? { num: 0, total: 0 };
            cur.num += Number(r.num ?? 0);
            cur.total += Number(r.total ?? 0);
            byBucket.set(b, cur);
          }
        });
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, v]) => ({
            bucket_ms,
            value: v.total > 0 ? Math.round((100.0 * v.num / v.total) * 100) / 100 : null,
          }));
      } else {
        const byBucket = new Map<number, number>();
        await runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
          const rows = await chunkRead.executeSql<Record<string, unknown>>(rawSql, [fromMs, toMs], request.signal);
          for (const r of rows) {
            if (r.value == null) continue;
            const b = Number(r.bucket_ms);
            byBucket.set(b, (byBucket.get(b) ?? 0) + Number(r.value));
          }
        });
        rawSeries = [...byBucket.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([bucket_ms, value]) => ({ bucket_ms, value }));
      }
    } else if (rawMetric) {
      rawSeries = await executeSql(rawSql, [fromMs, toMs], request.signal);
    }
    assertAdapterEpoch(request, entryMetaEpoch);
    const durationMs = Math.max(1, Math.round(
      (typeof performance !== "undefined" ? performance.now() : Date.now()) - startedAt,
    ));
    const engineName = rawMetric || result.stats.fetched > 0 ? "DuckDB-Wasm" : "Rollups";
    const vcpuMs: number | null = null;
    const sqlText = rawMetric ? rawSql : result.stats.fetched > 0
      ? `SELECT time_bucket('${interval}', timestamp), ... FROM read_parquet(${result.stats.fetched} window files)`
      : `ROLLUP_FAST_PATH(${result.stats.cached} summary files)`;

    useFilterStore.getState().setLastFetchMeta({
      vcpuMs,
      engine: engineName,
      cachedFiles: result.stats.cached,
      fetchedFiles: result.stats.fetched,
    });
    void postCloudQueryTelemetry({
      files_listed: result.stats.listed,
      files_fetched: result.stats.fetched,
      files_cached: result.stats.cached,
      cdn_hits: result.stats.cdnHits,
      vcpu_ms: vcpuMs,
      bytes_scanned: result.stats.bytes,
      rows_scanned: result.totalRequests,
      duration_ms: durationMs,
      surface: "dashboard",
      outcome: "ok",
      sql: sqlText,
      engine: engineName,
      endpoint: pathname,
    }, queryOrHeaderServiceId(request, searchParams), origin);
    await asnNamesReady;
    const decorateCardTop = <T extends { value: unknown; count: number; label?: string }>(field: string, top: T[]): T[] => {
      if (field !== "asn" && field !== "client_asn") return top;
      return top.map((row) => {
        const val = typeof row.value === "string" || typeof row.value === "number" ? row.value : null;
        return row.label || val == null || !getCachedAsnName(val)
          ? row
          : { ...row, label: formatAsnDisplayLabel(val) };
      });
    };
    const maskedCards = Object.entries(result.cards ?? {}).filter(([field]) => requestedFields.has(field)).map(([field, card]) => {
      const limit = card.topNLimit ?? 10;
      const top = maskDashboardCardTop(field, card.top ?? [], maskIps, limit);
      const total = maskIps && isSessionPiiColumn(field) ? (top.length > 0 ? 1 : 0) : card.total;
      return [field, card, top, total] as const;
    });
    const aggregates = {
      _is_cached: false,
      ...(result.sampling
        ? {
            _approx: true,
            _approx_note: "Request counts are inverse-probability estimates from sample_prob.",
            sampling: result.sampling,
          }
        : {}),
      earliest_log_at: totalReqs > 0 ? (result.from ?? null) : null,
      latest_log_at: totalReqs > 0 ? (result.to ?? null) : null,
      data: Object.fromEntries(maskedCards.map(([field, card, top, total]) =>
        [field, {
          top: decorateCardTop(field, top),
          total,
          top_n_limit: card.topNLimit ?? 10,
          top_n_cutoff_count: card.topNCutoffCount ?? top.at(-1)?.count ?? null,
          top_n_tie_count: card.topNTieCount ?? (
            top.at(-1) ? top.filter((row) => row.count === top.at(-1)?.count).length : 0
          ),
          top_n_order: card.topNOrder ?? "count_desc_value_asc",
        }],
      )),
      map_data: panels.map ? (result.cards.country?.all ?? result.cards.country?.top ?? [])
        .map((row) => ({ country: String(row.value), count: row.count })) : [],
      total_rows: totalReqs,
      total_rows_total: result.stats.rows,
      where_clause: whereClause,
      interval: { "1s": "1 second", "1m": "1 minute", "5m": "5 minutes", "1h": "1 hour", "1d": "1 day" }[interval],
      metric,
      time_series: !panels.chart ? [] : rawSeries ? rawSeries.filter((row) => row.value !== null).map((row) => ({
        time: new Date(Number(row.bucket_ms)).toISOString(),
        value: Number(row.value),
        category: null,
      })) : [...series.values()]
        .filter((pt) => metric !== "hit_rate" || !pt.cacheUnknown)
        .sort((a, b) => a.t - b.t).flatMap((pt) => {
          let value: number | null = pt.requests;
          if (metric === "5xx") value = pt.s5xx;
          else if (metric === "4xx") value = pt.s4xx;
          else if (metric === "hit_rate") value = dashboardHitRate(pt.hits, pt.misses);
          return value === null ? [] : [{ time: new Date(pt.t).toISOString(), value, category: null }];
        }),
    };

    if (pathname !== "/api/dashboard/bundle") {
      return jsonResponse(aggregates, request, {
        sql: sqlText,
        duration_ms: durationMs,
        engine: engineName,
        vcpu_ms: vcpuMs,
        rows: totalReqs,
      });
    }

    const fields: Record<
      string,
      {
        field: string;
        rows: Array<{ value: string; count: number; pct: number }>;
        total_count: number;
      }
    > = {};
    for (const [fieldKey, , topRows, cardTotal] of maskedCards) {
      fields[fieldKey] = {
        field: fieldKey,
        rows: topRows.map((r) => ({
          value: String(r.value),
          count: r.count,
          pct: totalReqs > 0 ? (r.count / totalReqs) * 100 : 0,
        })),
        total_count: cardTotal ?? topRows.length,
      };
    }
    const uaCounts = (result.cards?.ua?.ranked ?? [])
      .map((row) => [String(row.value), row.count] as const);

    return jsonResponse(
      {
        _is_cached: false,
        ...(panels.bundleAggregates
          ? {
              summary: {
                total_requests: totalReqs,
                error_rate: totalReqs > 0 ? ((total4xx + total5xx) / totalReqs) * 100 : 0,
                error_5xx_rate: totalReqs > 0 ? (total5xx / totalReqs) * 100 : 0,
                error_4xx_rate: totalReqs > 0 ? (total4xx / totalReqs) * 100 : 0,
                avg_latency_ms: 0,
                p95_latency_ms: 0,
                p99_latency_ms: 0,
                cache_hit_ratio: cacheUnknown ? null : cacheRatio({ hit: totalHits, miss: totalMisses }, "hit_ratio", 100),
                total_bandwidth_bytes: totalBytes,
                unique_visitors: result.cards?.ip?.distinct ?? result.cards?.client_ip?.distinct ?? 0,
              },
              aggregates,
              fields,
            }
          : {}),
        ...(panels.bots
          ? {
              top_bots: await (async () => {
                const classified = await classifyUserAgentCounts(uaCounts, 10);
                const decorated = finishBundleBots
                  ? ((await finishBundleBots({ ngwaf_bots: [] })) as { ngwaf_bots?: unknown[] })
                  : { ngwaf_bots: [] };
                return { bots: classified, ngwaf_bots: decorated.ngwaf_bots ?? [] };
              })(),
            }
          : {}),
      },
      request,
      {
        sql: sqlText,
        duration_ms: durationMs,
        engine: engineName,
        vcpu_ms: vcpuMs,
        rows: totalReqs,
      },
    );
  }

  if (pathname === "/api/dashboard/bubbleup" && method === "POST") {
    assertAdapterEpoch(request, entryMetaEpoch);
    const body = (await request.clone().json().catch(() => ({}))) as Record<string, unknown>;
    const { maskIps } = resolveMaskIpsAndRole(body);
    const hasBaseline =
      (typeof body.baseline_start_time === "string" || typeof body.baseline_start_time === "number") &&
      (typeof body.baseline_end_time === "string" || typeof body.baseline_end_time === "number") &&
      parseEpochMs(body.baseline_start_time) !== null &&
      parseEpochMs(body.baseline_end_time) !== null;
    const normalizedBody = hasBaseline
      ? body
      : { ...body, baseline_start_time: undefined, baseline_end_time: undefined };
    const engineCustomTypes = getDuckDBEngine().getCustomColumnTypes();
    const chunkPlan = chunkedScans.get(request);
    if (chunkPlan) {
      const result = await bubbleupCloudChunked(
        { ...normalizedBody, maskIps },
        (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
        request.signal,
        false,
        engineCustomTypes,
      );
      return jsonResponse(result, request);
    }
    const { bubbleupCloud } = await import("./bubbleup");
    const result = await bubbleupCloud(
      { ...normalizedBody, maskIps },
      executeSql,
      getPresentColumns,
      request.signal,
      engineCustomTypes,
    );
    return jsonResponse(result, request);
  }

  if (
    (pathname === "/api/dashboard/field-values" ||
      pathname === "/api/field-values") &&
    (method === "POST" || method === "GET")
  ) {
    assertAdapterEpoch(request, entryMetaEpoch);
    const body =
      method === "POST"
        ? ((await request.clone().json().catch(() => ({}))) as {
            field?: string;
            fields?: string[];
            search?: string;
            start_time?: string;
            end_time?: string;
            limit?: number;
            filters?: Record<string, { mode?: string; values?: string[] }>;
            custom_filters?: Record<string, { mode?: string; values?: string[] }>;
          })
        : {
            field: searchParams.get("field") ?? undefined,
            search: searchParams.get("search") ?? undefined,
            start_time: searchParams.get("start_time") ?? undefined,
            end_time: searchParams.get("end_time") ?? undefined,
            limit: Number(searchParams.get("limit") ?? 50),
          };
    assertAdapterEpoch(request, entryMetaEpoch);
    const now = Date.now();
    const fromIso = body.start_time ?? new Date(now - 86_400_000).toISOString();
    const toIso = body.end_time ?? new Date(now).toISOString();
    const filters = filtersPayloadToPredicates(body.filters, body.custom_filters);
    const { maskIps } = resolveRequestMaskIpsAndRole(request, body as Record<string, unknown>);
    if (maskIps && filters.some((f) => isPiiSchemaColumn(f.field))) {
      return jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const serviceId = queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const fieldName = (body.fields?.[0] ?? body.field ?? "url") as CardField;
    const customIds = new Set([fieldName, ...filters.map((filter) => filter.field)]
      .filter((id) => !Object.hasOwn(FIELD_DUCKDB_TYPES, id) && !VIRTUAL_DASHBOARD_FIELDS.has(id)));
    const customFields = await catalogCustomFields(
      request,
      customIds,
      "Unknown field in Cloud field search",
      entryMetaEpoch,
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    if (customFields instanceof Response) return customFields;
    if (maskIps && isPiiSchemaColumn(fieldName)) {
      return jsonResponse(
        { detail: { error: "pii_policy_violation", message: "Forbidden by PII masking policy" } },
        request,
        undefined,
        403,
      );
    }
    const searchFilters = filters.filter((f) => f.field !== fieldName);
    const workerFilters = searchFilters.filter(
      (f) => !VIRTUAL_DASHBOARD_FIELDS.has(f.field) || Object.hasOwn(VIRTUAL_CSV_FIELDS, f.field),
    );
    const requestedLimit = body.limit ?? 50;
    const rawSearch = body.search ?? "";
    const trimmedSearch = rawSearch.trim();
    const needle = trimmedSearch.toLowerCase();

    if (fieldName === "_bot_name") {
      assertAdapterEpoch(request, entryMetaEpoch);
      const uaItems = await searchFieldValuesInWorker(
        fromIso,
        toIso,
        "ua",
        "",
        workerFilters,
        {
          limit: needle ? BOT_UA_CLASSIFY_LIMIT : 500,
          signal: request.signal,
          serviceId,
          customFields,
        },
      );
      assertAdapterEpoch(request, entryMetaEpoch);
      const classified = await classifyUserAgentCounts(
        uaItems.map((i) => [String(i.value), i.count] as const),
        500,
      );
      assertAdapterEpoch(request, entryMetaEpoch);
      const botValues = classified
        .map((b) => ({
          value: b.id || b.name,
          count: b.request_count,
          label: b.name,
        }))
        .filter((entry) =>
          needle === "" ||
          String(entry.value).toLowerCase().includes(needle) ||
          entry.label.toLowerCase().includes(needle),
        )
        .slice(0, requestedLimit);
      return jsonResponse({ field: fieldName, values: botValues }, request);
    }

    if (fieldName === "_ngwaf_bot_name") {
      assertAdapterEpoch(request, entryMetaEpoch);
      const decorated = (await securityNgwafBotsDecorator(fromIso, toIso, {
        ...(serviceId ? { service_id: serviceId } : {}),
        sections: ["top_bots"],
      })({ ngwaf_bots: [] })) as { ngwaf_bots?: Array<{ name: string; request_count: number }> };
      assertAdapterEpoch(request, entryMetaEpoch);
      const ngwafValues = (decorated.ngwaf_bots ?? [])
        .map((b) => ({
          value: b.name,
          count: b.request_count,
          label: b.name,
        }))
        .filter((entry) => needle === "" || entry.label.toLowerCase().includes(needle))
        .slice(0, requestedLimit);
      return jsonResponse({ field: fieldName, values: ngwafValues }, request);
    }

    if (Object.hasOwn(VIRTUAL_CSV_FIELDS, fieldName)) {
      const backingCol = VIRTUAL_CSV_FIELDS[fieldName] as CardField;
      assertAdapterEpoch(request, entryMetaEpoch);
      const rawItems = await searchFieldValuesInWorker(
        fromIso,
        toIso,
        backingCol,
        "",
        workerFilters,
        {
          limit: 100_000,
          signal: request.signal,
          serviceId,
          customFields,
        },
      );
      assertAdapterEpoch(request, entryMetaEpoch);
      const splitCounts = new Map<string, number>();
      for (const item of rawItems) {
        for (const part of String(item.value).split(",")) {
          const token = part.trim();
          if (!token) continue;
          splitCounts.set(token, (splitCounts.get(token) ?? 0) + item.count);
        }
      }
      const splitValues = [...splitCounts.entries()]
        .filter(([val]) => needle === "" || val.toLowerCase().includes(needle))
        .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
        .slice(0, requestedLimit)
        .map(([value, count]) => ({ value, count }));
      return jsonResponse({ field: fieldName, values: splitValues }, request);
    }

    const isAsnField = fieldName === "asn" || fieldName === "client_asn";
    const isLabelMatchedGeoField = fieldName === "country" || fieldName === "pop";
    const clientFilteredSearch = (isAsnField || isLabelMatchedGeoField) && trimmedSearch !== "";
    const asnNamesReady = isAsnField ? loadAsnNames() : null;
    assertAdapterEpoch(request, entryMetaEpoch);
    const items = await searchFieldValuesInWorker(
      fromIso,
      toIso,
      fieldName,
      isAsnField || isLabelMatchedGeoField ? "" : rawSearch,
      workerFilters,
      {
        limit: clientFilteredSearch ? (isAsnField ? 100_000 : 1000) : requestedLimit,
        signal: request.signal,
        serviceId,
        customFields,
      },
    );
    assertAdapterEpoch(request, entryMetaEpoch);
    if (isAsnField) {
      await asnNamesReady;
      assertAdapterEpoch(request, entryMetaEpoch);
      const enriched = items
        .map((i) => ({
          value: i.value,
          count: i.count,
          label: formatAsnDisplayLabel(i.value as string | number),
        }))
        .filter((entry) =>
          trimmedSearch === "" ||
          matchesAsnSearch(entry.value as string | number, entry.label, trimmedSearch),
        )
        .slice(0, requestedLimit);
      return jsonResponse({ field: fieldName, values: enriched }, request);
    }
    if (fieldName === "country") {
      const matchedCountries = items
        .filter((i) => matchesCountrySearch(i.value as string | number, trimmedSearch))
        .slice(0, requestedLimit)
        .map((i) => ({ value: i.value, count: i.count }));
      return jsonResponse({ field: fieldName, values: matchedCountries }, request);
    }
    if (fieldName === "pop") {
      const popGeoMap = usePopGeoStore.getState().map;
      const matchedPops = items
        .filter((i) => matchesPopSearch(i.value as string | number, trimmedSearch, popGeoMap))
        .slice(0, requestedLimit)
        .map((i) => ({ value: i.value, count: i.count }));
      return jsonResponse({ field: fieldName, values: matchedPops }, request);
    }
    return jsonResponse(
      {
        field: fieldName,
        values: items.map((i) => ({ value: i.value, count: i.count })),
      },
      request,
    );
  }

  if (pathname.startsWith("/api/usage/")) {
    const usageResponse = await dispatchCloudUsageRequest(
      request,
      pathname,
      searchParams,
      method,
      read,
      entryMetaEpoch,
    );
    if (usageResponse) return usageResponse;
  }

  if (pathname === "/api/cron-runs" && method === "DELETE") {
    const res = await deleteLogHistory("cron_runs");
    resetCronWireCache();
    resetOpsReadCache();
    return jsonResponse(res, request);
  }
  if (pathname === "/api/admin/metadata-storage" && method === "GET") {
    return jsonResponse(
      {
        tables: {},
        db_bytes: 0,
        db_path: "cloud://fos",
        retention: {},
        supported: false,
        reason: "cloud_postgres_storage_unavailable",
      },
      request,
    );
  }
  if (pathname === "/api/admin/metadata-cleanup" && method === "POST") {
    const body = (await request.clone().json().catch(() => ({}))) as {
      action?: string;
      kind?: OpsKind;
      target?: string;
      record?: string;
    };
    if (body.action === "sweep_retention") {
      return jsonResponse(await sweepRetention(), request);
    }
    if (body.action === "reconcile_storage") {
      return jsonResponse(await reconcileStorage(), request);
    }
    if (body.action === "purge_quarantine") {
      const target =
        body.target && body.record
          ? { target: body.target, record: body.record }
          : ({ target: "all" } as const);
      return jsonResponse(await purgeQuarantine(target), request);
    }
    if (body.action === "backfill") {
      return jsonResponse(await startBackfill(), request);
    }
    if (body.kind) {
      return jsonResponse(await deleteLogHistory(body.kind), request);
    }
    return jsonResponse({ detail: { error: "unsupported_cleanup_action" } }, request, undefined, 400);
  }
  if (pathname === "/api/admin/metadata-retention" && method === "PATCH") {
    return unsupportedCloudEndpoint(request);
  }
  const sectionDispatch = Object.hasOwn(SECTION_ROLLUPS, pathname)
    ? SECTION_ROLLUPS[pathname].dispatch
    : undefined;
  if (sectionDispatch) {
    return sectionDispatch({
      request,
      pathname,
      url,
      searchParams,
      method,
      entryMetaEpoch,
      read,
      chunkPlan: chunkedScans.get(request),
    });
  }

  // Compute serves /api/security/ngwaf-bots at the edge.
  if (pathname.startsWith("/api/security/") && pathname !== "/api/security/ngwaf-bots") {
    const secRequest = withSecurityMaskIpsHeader(request);
    const chunkPlan = chunkedScans.get(request);
    return chunkPlan
      ? handleSecurityRequestChunked(secRequest, (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk), pathname, url)
      : handleSecurityRequest(secRequest, pathname, url, read);
  }

  if (
    (pathname === "/api/network/bundle" && method === "POST") ||
    pathname === "/api/network-health" ||
    pathname === "/api/network-quality"
  ) {
    const params = await parseRequestParams(request, searchParams, method);
    const netServiceId =
      typeof params.service_id === "string" && params.service_id ? params.service_id : undefined;
    const netFlags =
      typeof params.edge_only === "boolean"
        ? {}
        : await loadServiceRollupFlags(netServiceId, request.signal);
    const enrichedParams = {
      ...params,
      ...(typeof netFlags.edge_only === "boolean" && typeof params.edge_only !== "boolean"
        ? { edge_only: netFlags.edge_only }
        : {}),
      signal: request.signal,
    } as NetworkQueryParams;
    const chunkPlan = chunkedScans.get(request);
    try {
      const data = chunkPlan
        ? await handleNetworkRequestChunked(
            pathname,
            enrichedParams,
            (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
          )
        : await handleNetworkRequest(pathname, {
            ...enrichedParams,
            engine: read,
          });
      return jsonResponse(data, request);
    } catch (error) {
      if (error instanceof CloudBudgetError && chunkPlan) {
        throw networkBudgetError(
          error,
          networkScans(pathname, params.sections),
          chunkPlan.options?.projection?.columns ?? null,
        );
      }
      throw error;
    }
  }

  if (pathname.startsWith("/api/assets/")) {
    return dispatchAssetsAggregates({
      request,
      pathname,
      url,
      searchParams,
      method,
      entryMetaEpoch,
      read,
      chunkPlan: chunkedScans.get(request),
    });
  }

  const rumServiceMatch = pathname.match(
    /^\/api\/services\/([^/]+)\/rum\/(analytics|live-events|request-log|waterfall)$/,
  );
  if (rumServiceMatch) {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const serviceId = decodeUriStrict(rumServiceMatch[1]);
    const rumParams = {
      ...params,
      service_id: serviceId,
      maskIps,
      signal: request.signal,
      engine: read,
    } as RumQueryParams & { req_id?: string; timestamp?: string };
    const chunkPlan = chunkedScans.get(request);
    try {
      if (pathname.endsWith("/request-log")) {
        const res = chunkPlan
          ? await cloudRumRequestLogChunked(
              rumParams,
              (onChunk, shouldStop) => runChunkedPlan(chunkPlan, request.signal, onChunk, { shouldStop }),
            )
          : await cloudRumRequestLog(rumParams);
        if (res.found && res.request && maskIps) {
          res.request = redactQueryRowsForPii([res.request], true)[0];
        }
        return jsonResponse(res, request);
      }
      if (pathname.endsWith("/waterfall")) {
        try {
          const res = await cloudRumWaterfall({ ...rumParams, maskIps });
          return jsonResponse(res, request);
        } catch (err) {
          if (err instanceof EdgeSidRestrictedError) {
            return jsonResponse({ detail: { error: "edge_sid_restricted", message: err.message } }, request, undefined, 403);
          }
          throw err;
        }
      }
      let data: unknown;
      if (pathname.endsWith("/analytics")) {
        data = chunkPlan
          ? await cloudRumAnalyticsChunked(
              { ...rumParams, maskIps, loadRequestEdges: rumRequestEdgesScans.get(request) },
              (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
            )
          : await cloudRumAnalytics({ ...rumParams, maskIps, loadRequestEdges: rumRequestEdgesScans.get(request) });
      } else if (chunkPlan) {
        data = await cloudRumLiveEventsChunked(
          { ...rumParams, maskIps },
          (onChunk, shouldStop) => runChunkedPlan(chunkPlan, request.signal, onChunk, { newestFirst: true, shouldStop }),
        );
      } else {
        let events = await cloudRumLiveEvents({ ...rumParams, maskIps });
        const liveScan = rumLiveEventsScans.get(request);
        const targetLimit = Math.min(200, Math.max(1, Number(rumParams.limit ?? 50)));
        let currentWindowFrom = liveScan?.windowFrom ?? null;
        while (liveScan && currentWindowFrom !== null && events.length < targetLimit) {
          let widened: { read: DuckDBReadContext; windowFrom: number | null };
          try {
            widened = await liveScan.widen();
          } catch (widenError) {
            if (!(widenError instanceof CloudBudgetError)) throw widenError;
            const remainingEvents = await cloudRumLiveEventsChunked(
              { ...rumParams, limit: Math.max(1, targetLimit - events.length), maskIps },
              (onChunk, shouldStop) => streamCloudRange(
                liveScan.fullStart,
                new Date(currentWindowFrom!).toISOString(),
                request.signal,
                ["rum"],
                { serviceId },
                async (chunkRead) => onChunk(chunkRead),
                { newestFirst: true, shouldStop },
              ).then(() => undefined),
            );
            events = [...events, ...remainingEvents]
              .sort((a, b) => b.time.localeCompare(a.time))
              .slice(0, targetLimit);
            break;
          }
          try {
            events = await cloudRumLiveEvents({ ...rumParams, engine: widened.read, maskIps });
            currentWindowFrom = widened.windowFrom;
          } finally {
            widened.read.release?.();
          }
        }
        data = events;
      }
      return jsonResponse(data, request);
    } catch (error) {
      if (!(error instanceof UnsupportedRumFilterError)) throw error;
      return jsonResponse({
        detail: { error: "rum_filters_unsupported", message: error.message },
      }, request, undefined, 400);
    }
  }

  if (pathname.startsWith("/api/cmcd/")) {
    return dispatchCmcdAggregates({
      request,
      pathname,
      url,
      searchParams,
      method,
      entryMetaEpoch,
      read,
      chunkPlan: chunkedScans.get(request),
    });
  }

  if (pathname === "/api/sessions" && method === "POST") {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps, role } = resolveMaskIpsAndRole(params);
    const serviceId = String(params.service_id ?? "default");
    const sessCtx = {
      serviceId,
      signal: request.signal,
      maskIps,
      role,
      customColumnTypes: read?.getCustomColumnTypes(),
      ...sessionScans.get(request),
    };
    const chunkPlan = chunkedScans.get(request);
    if (chunkPlan) {
      const res = await handleSessionsListChunked(
        params as unknown as SessionsListRequest,
        sessCtx,
        (onChunk) => runChunkedPlan(chunkPlan, request.signal, onChunk),
      );
      return jsonResponse(res.body, request, undefined, res.status);
    }
    const cols = await getPresentColumns(undefined, request.signal);
    try {
      const res = await handleSessionsList(
        params as unknown as SessionsListRequest,
        {
          ...sessCtx,
          availableColumns: cols && cols.size > 0 ? cols : undefined,
          runSql: (sql) => executeSql(sql, [], request.signal),
        },
      );
      return jsonResponse(res.body, request, undefined, res.status);
    } catch (error) {
      const sessScan = sessionScans.get(request);
      if ((!(error instanceof CloudBudgetError) && !isDuckDbOomError(error)) || !sessScan) throw error;
      const listCols = sessionsListColumns(params.filters, params.sort_by, params.custom_filters);
      const rgFilters = listCols ? extractRowGroupFilters(params) : [];
      const res = await handleSessionsListChunked(
        params as unknown as SessionsListRequest,
        sessCtx,
        async (onChunk) => {
          await streamCloudRange(
            sessScan.fullStart,
            sessScan.fullEnd,
            request.signal,
            ["request"],
            {
              serviceId: serviceId === "default" ? undefined : serviceId,
              ...(listCols ? {
                projection: {
                  columns: listCols,
                  preferWholeUpToBytes: WHOLE_FALLBACK_HIGH_FANOUT_MAX_BYTES,
                  ...(rgFilters.length ? { filters: rgFilters } : {}),
                },
              } : {}),
            },
            async (chunkRead) => onChunk(chunkRead),
          );
        },
      );
      return jsonResponse(res.body, request, undefined, res.status);
    }
  }

  if (pathname === "/api/sessions/detail" && method === "POST") {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps, role } = resolveMaskIpsAndRole(params);
    const explicitSid = explicitBodyOrHeaderServiceId(request, params);
    const cols = await getPresentColumns(undefined, request.signal);
    const res = await handleSessionsDetail(
      params as unknown as SessionDetailRequest,
      {
        serviceId: explicitSid,
        maskIps,
        role,
        availableColumns: cols && cols.size > 0 ? cols : undefined,
        runSql: (sql) => executeSql(sql, [], request.signal),
      },
    );
    return jsonResponse(res.body, request, undefined, res.status);
  }

  if (pathname === "/api/presets" && method === "GET") {
    const serviceId = queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const fields = await loadServiceRollupFlags(serviceId, request.signal);
    return jsonResponse(getQueryPresets(serviceId, "logs", fields.active_log_field_ids), request);
  }

  if ((pathname === "/api/query" || pathname === "/api/query/pipe") && method === "POST") {
    const params = await parseRequestParams(request, searchParams, method);
    if (pathname === "/api/query/pipe" && typeof params.pipe === "string" && !params.sql) {
      const customNumericCols = [...getDuckDBEngine().getCustomColumnTypes().entries()]
        .filter(([, colType]) => colType === "BIGINT" || colType === "DOUBLE")
        .map(([colName]) => colName);
      params.sql = compilePipeToDuckDBSql(
        params.pipe,
        params.dataset === "client_vitals" || params.dataset === "client_errors" ? String(params.dataset) : "requests",
        customNumericCols,
      );
    }
    const { maskIps, role } = resolveMaskIpsAndRole(params);
    const scan = queryScans.get(request);
    const newest = scan?.plan.newestFirst;
    const wider: DuckDBReadContext[] = [];
    try {
      let windowFrom = scan?.windowFrom ?? null;
      for (;;) {
        const windowRead = wider.at(-1);
        const res = await executeCloudQuery(params as unknown as QueryRequest, {
          serviceId: String(params.service_id ?? "default"),
          maskIps,
          role,
          allowedTables: QUERY_TABLES,
          tableName: params.dataset === "client_vitals" || params.dataset === "client_errors"
            ? params.dataset : "requests",
          runSql: (sql) => windowRead
            ? windowRead.executeSql<Record<string, unknown>>(sql, [], request.signal) : executeSql(sql, [], request.signal),
          // Every file holding a row at or after the window start is loaded, so those rows are exact.
          ...newest?.ordered && windowFrom !== null ? { since: { table: newest.table, ms: windowFrom } } : {},
        });
        // A window answers once it fills the LIMIT or truncates; until then older rows may belong.
        if (!scan || !newest || windowFrom === null || res.status !== 200 || !("data" in res.body) ||
            res.body.truncated || newest.limit !== null && res.body.row_count >= newest.limit) {
          return jsonResponse(res.body, request, undefined, res.status);
        }
        const next = await scan.widen();
        wider.push(next.read);
        windowFrom = next.windowFrom;
      }
    } finally {
      for (const read of wider) read.release?.();
    }
  }

  if (pathname === "/api/insights" && (method === "POST" || method === "GET")) {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const insightServiceId =
      typeof params.service_id === "string" && params.service_id ? params.service_id : undefined;
    const hasEarliest = Object.hasOwn(params, "earliest_log_at");
    let earliestLogAtMs: number | null = null;
    const [extentsRes, insightFlags] = await Promise.all([
      hasEarliest
        ? Promise.resolve(null)
        : fetchCloudMetadata("/api/log-extents", request.signal).catch(() => null),
      typeof params.edge_only === "boolean"
        ? Promise.resolve({ edge_only: params.edge_only })
        : loadServiceRollupFlags(insightServiceId, request.signal),
    ]);
    if (hasEarliest) {
      const parsed = typeof params.earliest_log_at === "string" ? Date.parse(params.earliest_log_at) : Number.NaN;
      if (Number.isFinite(parsed)) earliestLogAtMs = parsed;
    } else if (extentsRes?.ok) {
      const extents = (await extentsRes.json().catch(() => null)) as { earliest_log_at?: string | null } | null;
      const parsed = extents?.earliest_log_at ? Date.parse(extents.earliest_log_at) : Number.NaN;
      if (Number.isFinite(parsed)) earliestLogAtMs = parsed;
    }
    const data = await queryCloudInsights(params as unknown as InsightsRequest, {
      signal: request.signal,
      maskIps,
      edgeOnly: insightFlags.edge_only,
      filters: filtersPayloadToPredicates(params.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined),
      engine: read,
      baseline: insightBaselines.get(request),
      earliestLogAtMs,
      windowOnly: request.headers.get("x-fla-insights-window-only") === "1",
    });
    return jsonResponse(data, request);
  }

  if (pathname === "/api/insights/cache-collapse-detail" && method === "POST") {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const data = await queryCloudCacheCollapse(
      params as unknown as CacheCollapseDetailRequest,
      { maskIps, signal: request.signal, engine: read },
    );
    return jsonResponse(data, request);
  }

  if (pathname === "/api/insights/patterns" && method === "POST") {
    const params = await parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const serviceId =
      typeof params.service_id === "string" && params.service_id
        ? params.service_id
        : url.searchParams.get("service_id");
    const windowHrs = Number(params.window_size_hrs ?? params.windowSizeHrs ?? 1) || 1;
    const baselineHrs = Number(params.baseline_hours ?? params.baselineHours ?? 24) || 24;
    const endIso = String(params.end_time ?? params.clamp_end ?? params.clampEnd ?? new Date().toISOString());
    const windowEndMs = Number.isFinite(Date.parse(endIso)) ? Date.parse(endIso) : Date.now();
    const windowStartMs = windowEndMs - windowHrs * 3_600_000;
    const baselineStartMs = windowStartMs - baselineHrs * 3_600_000;
    const chunkPlan = chunkedScans.get(request);

    let normalizedRows: Array<{
      url: string;
      w_count: number;
      b_count: number;
      sample_timestamps: number[];
      sample_req_ids: string[];
    }>;
    if (chunkPlan) {
      const byUrl = new Map<string, { w: number; b: number; ts: number[]; rids: string[] }>();
      await runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
        const presentCols = await chunkRead.getPresentColumns();
        const svcClause =
          serviceId && presentCols.has("service_id")
            ? ` AND service_id = ${duckSqlString(serviceId)}`
            : "";
        const rows = await chunkRead.executeSql<Record<string, unknown>>(
          `SELECT
            url,
            COUNT(*) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})::BIGINT AS w_count,
            COUNT(*) FILTER (WHERE ts_ms >= ${Math.floor(baselineStartMs)} AND ts_ms < ${Math.floor(windowStartMs)})::BIGINT AS b_count,
            list(ts_ms) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})[1:20] AS sample_timestamps,
            list(rid) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})[1:20] AS sample_req_ids
          FROM requests
          WHERE ts_ms >= ${Math.floor(baselineStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)} AND url IS NOT NULL${svcClause}
          GROUP BY url`,
          [],
          request.signal,
        );
        for (const r of rows) {
          const u = String(r.url ?? "");
          const cur = byUrl.get(u) ?? { w: 0, b: 0, ts: [], rids: [] };
          cur.w += Number(r.w_count ?? 0);
          cur.b += Number(r.b_count ?? 0);
          if (cur.ts.length < 20 && Array.isArray(r.sample_timestamps)) {
            for (const t of r.sample_timestamps) if (cur.ts.length < 20) cur.ts.push(Number(t));
          }
          if (cur.rids.length < 20 && Array.isArray(r.sample_req_ids)) {
            for (const id of r.sample_req_ids) if (cur.rids.length < 20) cur.rids.push(String(id));
          }
          byUrl.set(u, cur);
        }
      });
      normalizedRows = [...byUrl.entries()]
        .sort((a, b) => (b[1].w + b[1].b) - (a[1].w + a[1].b))
        .slice(0, 50000)
        .map(([u, v]) => ({ url: u, w_count: v.w, b_count: v.b, sample_timestamps: v.ts, sample_req_ids: v.rids }));
    } else {
      const presentCols = await getPresentColumns();
      const svcClause =
        serviceId && presentCols.has("service_id")
          ? ` AND service_id = ${duckSqlString(serviceId)}`
          : "";
      const rows = await executeSql(
        `SELECT
          url,
          COUNT(*) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})::BIGINT AS w_count,
          COUNT(*) FILTER (WHERE ts_ms >= ${Math.floor(baselineStartMs)} AND ts_ms < ${Math.floor(windowStartMs)})::BIGINT AS b_count,
          list(ts_ms) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})[1:20] AS sample_timestamps,
          list(rid) FILTER (WHERE ts_ms >= ${Math.floor(windowStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)})[1:20] AS sample_req_ids
        FROM requests
        WHERE ts_ms >= ${Math.floor(baselineStartMs)} AND ts_ms < ${Math.ceil(windowEndMs)} AND url IS NOT NULL${svcClause}
        GROUP BY url
        ORDER BY COUNT(*) DESC
        LIMIT 50000`,
        [],
        request.signal,
      );
      normalizedRows = rows.map((r) => ({
        url: String(r.url ?? ""),
        w_count: Number(r.w_count ?? 0),
        b_count: Number(r.b_count ?? 0),
        sample_timestamps: Array.isArray(r.sample_timestamps) ? r.sample_timestamps.map(Number) : [],
        sample_req_ids: Array.isArray(r.sample_req_ids) ? r.sample_req_ids.map(String) : [],
      }));
    }
    const data = handlePatternsRequest(
      { windowSizeHrs: windowHrs, baselineHours: baselineHrs },
      normalizedRows,
      maskIps,
      windowStartMs,
      windowEndMs,
      normalizedRows.length >= 50000,
    );
    return jsonResponse(data, request);
  }

  return null;
}

const TRANSIENT_JOB_ERRORS = new Set([
  "service_locked",
  "job_leased",
  "generation_conflict",
  "state_propagating",
  "state_write_failed",
  "state_unavailable",
]);

async function stepJobToCompletion(
  jobId: string,
  emit: SseEmit,
  signal?: AbortSignal,
): Promise<void> {
  let transientRetries = 0;
  let secretRetries = 0;
  while (!signal?.aborted) {
    const res = await fetch(
      `/api/admin/jobs/${encodeURIComponent(jobId)}/step`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
        credentials: "include",
        signal,
      },
    );

    if (!res.ok) {
      const errBody = (await res.json().catch(() => ({}))) as {
        error?: string;
        detail?: string;
      };
      const code = errBody.error ?? errBody.detail ?? "";
      if (code === "credentials_pending" && secretRetries < 40) {
        if (secretRetries === 0) {
          emit({ type: "status", message: "Waiting for Fastly secret store propagation…" });
        }
        secretRetries += 1;
        await new Promise((r) => setTimeout(r, 3000));
        continue;
      }
      if (TRANSIENT_JOB_ERRORS.has(code) && transientRetries < 12) {
        transientRetries += 1;
        await new Promise((r) => setTimeout(r, 350));
        continue;
      }
      emit({
        type: "error",
        status: "failed",
        error: code || `Job step failed (${res.status})`,
        message: code || `Job step failed (${res.status})`,
      });
      return;
    }

    transientRetries = 0;
    secretRetries = 0;
    const data = (await res.json()) as {
      job?: {
        id: string;
        status: string;
        step?: string;
        completed_steps?: string[];
        error?: string | null;
        retry_at?: number | null;
      };
    };
    const job = data.job;
    if (!job) {
      emit({
        type: "error",
        status: "failed",
        error: "Missing job payload from step endpoint",
      });
      return;
    }

    emit({
      type: "status",
      status: job.status,
      step: job.step ?? "running",
      completed_steps: job.completed_steps ?? [],
      message: job.step ? `Step: ${job.step}` : "Running...",
    });

    if (job.status === "complete") {
      emit({ type: "result", data: job });
      emit({ type: "done", status: "complete", job });
      return;
    }
    if (job.status === "failed" || job.status === "error") {
      emit({
        type: "error",
        status: "failed",
        error: job.error ?? "Job failed",
        message: job.error ?? "Job failed",
      });
      return;
    }

    const waitMs = job.retry_at
      ? Math.max(350, job.retry_at * 1000 - Date.now())
      : 350;
    await new Promise((r) => setTimeout(r, Math.min(waitMs, 2_000)));
  }
}

const BRIDGED_NATIVE_STREAMS = new Set(["/api/provision/teardown", "/api/provision/execute"]);

async function streamBackfill(runId: string, emit: SseEmit, signal?: AbortSignal) {
  let lastMessage = "";
  while (!signal?.aborted) {
    const { backfill } = await adminRequest<LogsStatus>("/api/admin/logs/status", { signal, cache: "no-store" });
    if (signal?.aborted) return;
    if (!backfill || `cloud-backfill-${backfill.started_at}` !== runId) {
      throw new Error("Status is no longer available for this backfill scan.");
    }
    const { status, scanned, planned } = backfill;
    if (status !== "queued" && status !== "running" && status !== "complete") {
      throw new Error(`Backfill scan ${status}.`);
    }
    const message = `Backfill scan ${status}: ${scanned} files scanned, ${planned} planned for ingestion.`;
    if (lastMessage !== message) emit({ type: "status", status, message });
    lastMessage = message;
    if (status === "complete") {
      resetCronWireCache();
      resetOpsReadCache();
      emit({ type: "done", status, message: "Scan complete. Ingestion may still be running." });
      return;
    }
    await sleepWithAbort(5_000, signal);
  }
}

export async function cloudStreamFetch(
  input: RequestInfo | URL,
  init?: RequestInit,
): Promise<Response> {
  const rawUrl =
    typeof input === "string"
      ? input
      : input instanceof URL
        ? input.toString()
        : input.url;
  const url = new URL(rawUrl, typeof window === "undefined" ? "http://localhost" : window.location.origin);
  const { pathname } = url;
  const method = (init?.method ?? (input instanceof Request ? input.method : "GET")).toUpperCase();
  const localRequest = () => input instanceof Request
    ? new Request(input, init) : new Request(url, { ...init, method });

  const backfillRun = method === "GET" && /^\/api\/cron-runs\/(cloud-backfill-\d+)\/stream$/.exec(pathname)?.[1];
  if (method === "GET" && !backfillRun && pathname !== "/api/cron-runs/cloud-tick/stream") {
    if (isNativeCloudRoute(method, pathname)) return fetch(input, init);
    return (await handleCloudAnalyticalRequest(localRequest())) ??
      unsupportedCloudEndpoint(localRequest());
  }
  // Native routes whose dialogs speak the self-hosted body; the bridges translate it.
  if (BRIDGED_NATIVE_STREAMS.has(pathname) ||
      (!backfillRun && !isNativeCloudRoute(method, pathname) &&
      !["/api/cron-runs/cloud-tick/stream", "/api/admin/ingest-logs", "/api/provision/ingest"].includes(pathname))) {
    return (await handleCloudAnalyticalRequest(localRequest())) ??
      unsupportedCloudEndpoint(localRequest());
  }

  const signal = init?.signal ?? (input instanceof Request ? input.signal : undefined);

  return sseResponse(async (emit) => {
    try {
        if (backfillRun) {
          await streamBackfill(backfillRun, emit, signal);
          return;
        }
        if (
          pathname === "/api/provision/ingest" ||
          pathname === "/api/cron-runs/cloud-tick/stream"
        ) {
          if (pathname === "/api/provision/ingest") {
            const triggered = await fetch("/api/cron-runs/trigger", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: "{}",
              credentials: "include",
              signal,
            });
            if (!triggered.ok) throw new Error(`Ingest trigger failed (${triggered.status})`);
            resetCronWireCache();
            resetOpsReadCache();
          }
          emit({ type: "status", status: "complete", message: "Triggered ingest tick" });
          emit({ type: "done", status: "complete" });
          return;
        }

        const initRes = isNativeCloudRoute(method, pathname)
          ? await fetch(input, { ...init, credentials: "include" })
          : (await handleCloudAnalyticalRequest(localRequest())) ??
            unsupportedCloudEndpoint(localRequest());
        if (!initRes.ok) {
          const errJson = (await initRes.json().catch(() => ({}))) as {
            detail?: string;
            error?: string;
          };
          emit({
            type: "error",
            status: "failed",
            error:
              errJson.detail ??
              errJson.error ??
              `Request failed (${initRes.status})`,
          });
          return;
        }

        const initPayload = (await initRes.json().catch(() => ({}))) as {
          job?: { id: string; status?: string };
          run_id?: string;
        };
        if (pathname === "/api/admin/ingest-logs" && initPayload.run_id?.startsWith("cloud-backfill-")) {
          await streamBackfill(initPayload.run_id, emit, signal);
        } else if (initPayload.job?.id) {
          let invalidated = false;
          const emitAndInvalidate: SseEmit = (payload) => {
            emit(payload);
            if (!invalidated && (payload.type === "done" || payload.type === "error")) {
              invalidated = true;
              invalidateCloudConfigMetadata();
            }
          };
          await stepJobToCompletion(
            initPayload.job.id,
            emitAndInvalidate,
            signal,
          );
        } else {
          invalidateCloudConfigMetadata();
          emit({ type: "result", data: initPayload });
          emit({ type: "done", status: "complete", data: initPayload });
        }
      } catch (err) {
        if (!signal?.aborted) {
          const message = err instanceof Error ? err.message : String(err);
          emit({
            type: "error",
            status: "failed",
            error: message,
            message,
          });
        }
    }
  }, signal);
}

export {
  evaluateCapacity,
  estimateMonthlyUsage,
  parquetColumns,
  reconcileSnapshot,
  resetCloudMetadataCache,
  sampleStats,
  setDashboardCacheIdentity,
};
