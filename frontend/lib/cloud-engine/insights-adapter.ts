import { GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../generated/catalogMeta.generated";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import type { EnsureCloudRangeOptions } from "./chunk-runner";
import { prewarmRollupWorker } from "./dashboard/client";
import { duckSqlString, type DuckDBReadContext } from "./dashboard/duckdb";
import { currentStoreMetaEpoch } from "./dashboard/file-store";
import type { RollupResult } from "./dashboard/rollup-query";
import { handlePatternsRequest } from "./drain";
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
import {
  CLOUD_INSIGHT_DETECTORS,
  hasBaselineFingerprintCoverage,
  insightFollowUpChunks,
  insightScanColumns,
  insightsOverBudget,
  queryCloudCacheCollapse,
  queryCloudInsights,
} from "./insight-scans";
import { INSIGHTS_PATCH_MAX_BYTES, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import { insightsDeferredDetectors, insightsSchemaUnevaluatedDetectors, isExactWeightedRollup } from "./insights-rollup";
import type { LoadingStage } from "./loading-progress";
import { isCatalogHeadBehindError } from "./manifest-error";
import { fetchCloudMetadata } from "./metadata-cache";
import { bodyOrHeaderServiceId, filtersPayloadToPredicates, readRequestParams } from "./query-params";
import {
  CloudBudgetError,
  cloudReadContext,
  type CloudBudgetDetail,
} from "./range-loader";
import type { CloudQueryContext } from "./readiness";
import { isDuckDbOomError } from "./sessions";
import { useSessionRoleStore } from "@/stores/filterStore";
import { productRoleMasksPii } from "@/types/product-role";

/** Needed-column bytes a speculative Insights prefetch may load. */
export const PREFETCH_PROJECTION_BYTES = 32 * 1024 * 1024;
export const FOLLOWUP_PROJECTION_BYTES = INSIGHTS_PATCH_MAX_BYTES;
export const FOLLOWUP_MAX_FILES = 256;

/** What is left of one follow-up's byte budget while its detectors are read as several smaller scans. */
export type FollowUpBudget = { remaining: number; measured: number };

export type InsightsChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};

export interface InsightsServiceFlags {
  active_log_field_ids?: string[];
  edge_only?: boolean;
  cmcd_available?: boolean;
}

export interface InsightsAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  decodeUriStrict: (raw: string) => string;
  decodeUriOrRaw: (raw: string) => string;
  isAdapterAbortError: (error: unknown) => boolean;
  isInvalidUriEncodingError: (error: unknown) => boolean;
  jsonResponse: (body: unknown, request: Request, debugQuery?: undefined, status?: number) => Response;
  loadServiceRollupFlags: (serviceId: string | undefined, signal: AbortSignal) => Promise<InsightsServiceFlags>;
  withLoading: <T>(stage: LoadingStage, work: () => Promise<T>) => Promise<T>;
  rollupAnswer: (
    path: string,
    params: Record<string, unknown>,
    serviceId: string | undefined,
    signal: AbortSignal,
  ) => Promise<unknown>;
  prepareCloudScan: (
    request: Request,
    insightBaseline?: RollupResult,
    entryMetaEpoch?: number,
    followUpBudget?: FollowUpBudget,
    allowWider?: boolean,
  ) => Promise<Request>;
  dispatchInsightsRead: (
    prepared: Request,
    origin: CloudQueryContext | undefined,
    read: DuckDBReadContext,
    entryMetaEpoch: number,
  ) => Promise<Response | null>;
  parseRequestParams: (
    request: Request,
    searchParams: URLSearchParams,
    method: string,
  ) => Promise<Record<string, unknown>>;
  resolveRequestMaskIpsAndRole: (
    request: Request,
    params: Record<string, unknown>,
  ) => { maskIps: boolean };
  chunkedScans: WeakMap<Request, InsightsChunkedScanPlan>;
  runChunkedPlan: (
    plan: InsightsChunkedScanPlan,
    signal: AbortSignal,
    onChunk: (read: DuckDBReadContext) => Promise<void>,
  ) => Promise<void>;
}

const insightBaselines = new WeakMap<Request, RollupResult>();

/**
 * Windows (service and end) whose /insights answer came from summaries, so no
 * raw pass loaded them with every insight column for a follow-up to reuse.
 */
const insightsSummaryWindows: string[] = [];

function insightsWindowKey(
  serviceId: unknown,
  end: unknown,
  decodeUriOrRaw: (raw: string) => string,
): string {
  return `${currentStoreMetaEpoch()}|${serviceId == null ? "" : decodeUriOrRaw(String(serviceId))}|${Date.parse(String(end))}`;
}

export function recordInsightBaseline(prepared: Request, baseline: RollupResult): void {
  insightBaselines.set(prepared, baseline);
}

export function getRecordedInsightBaseline(prepared: Request): RollupResult | undefined {
  return insightBaselines.get(prepared);
}

export function shouldWidenInsightsFollowUp(
  serviceId: string | undefined,
  end: string,
  followUp: boolean,
  allowWider: boolean,
  decodeUriOrRaw: (raw: string) => string,
): boolean {
  return allowWider && followUp && !insightsSummaryWindows.includes(insightsWindowKey(serviceId, end, decodeUriOrRaw));
}

export function isWindowOnlyInsightsDetectors(detectors: readonly string[] | null | undefined): boolean {
  return Boolean(
    detectors &&
    detectors.length > 0 &&
    detectors.every((id) => CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery"),
  );
}

function isFingerprintBaselineDetector(id: string): boolean {
  return INSIGHT_DEFINITIONS.some((definition) =>
    definition.id === id && fingerprintInputForInsight(definition, "ja4") !== null
    && !CURRENT_WINDOW_INSIGHT_DETECTORS.has(id));
}

function fingerprintBaselineNeedsRaw(
  id: string,
  baseline: RollupResult,
  enabledFields?: ReadonlySet<string>,
): boolean {
  if (!isFingerprintBaselineDetector(id)) return false;
  if (enabledFields && enabledFields.size > 0) {
    if (enabledFields.has("ja4") && hasBaselineFingerprintCoverage(baseline.rollup, id, "ja4")) return false;
    if (enabledFields.has("ja3") && hasBaselineFingerprintCoverage(baseline.rollup, id, "ja3")) return false;
    return true;
  }
  if (hasBaselineFingerprintCoverage(baseline.rollup, id, "ja4")) return false;
  if (hasBaselineFingerprintCoverage(baseline.rollup, id, "ja3")) return false;
  return true;
}

function isBaselineIneligibleDetector(
  id: string,
  baseline: RollupResult,
  deferred: ReadonlySet<string>,
  schemaUnevaluated: ReadonlySet<string>,
  enabledFields?: ReadonlySet<string>,
): boolean {
  if (CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery") return false;
  return id === "shield_path_degradation"
    || deferred.has(id)
    || schemaUnevaluated.has(id)
    || fingerprintBaselineNeedsRaw(id, baseline, enabledFields);
}

function classifyBaselineDetectors(
  detectors: readonly string[],
  baseline: RollupResult,
  enabledFields?: ReadonlySet<string>,
): {
  deferred: ReadonlySet<string>;
  schemaUnevaluated: ReadonlySet<string>;
  rawFingerprintBaseline: ReadonlySet<string>;
  ineligible: string[];
} {
  const deferred = insightsDeferredDetectors(baseline.rollup);
  const schemaUnevaluated = insightsSchemaUnevaluatedDetectors(baseline.rollup);
  const rawFingerprintBaseline = new Set(
    detectors.filter((id) => fingerprintBaselineNeedsRaw(id, baseline, enabledFields)),
  );
  const ineligible: string[] = [];
  for (const id of detectors) {
    if (CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) && id !== "content_discovery") continue;
    if (isBaselineIneligibleDetector(id, baseline, deferred, schemaUnevaluated, enabledFields)) {
      ineligible.push(id);
    }
  }
  return { deferred, schemaUnevaluated, rawFingerprintBaseline, ineligible };
}

const SAMPLED_BASELINE_UNEVALUATED = new Set([
  "latency_regression", "tail_latency", "city_latency_regressions", "pop_latency_regression",
  "region_latency", "metro_delivery_degradation", "asn_metro_performance", "connection_abuse",
  "shield_path_degradation", "origin_latency_spike", "timeout_split", "repeated_patterns", "repeated_patterns_fp",
  "crawler_disparity", "low_and_slow",
]);

function applySampledBaselineGuard<
  T extends {
    insights: InsightCard[];
    sampling?: { weighted: boolean; min_sample_prob: number };
    _approx_note?: string;
    unevaluated_detectors?: Array<{ id: string } & Record<string, unknown>>;
  },
>(data: T, baseline: RollupResult | undefined): T {
  if (!baseline || baseline.rollup.present?.has(UNSAMPLED_INSIGHT_COVERAGE) === true) return data;
  if (!isExactWeightedRollup(baseline.rollup) || baseline.rollup.minSampleProb! >= 1) return data;
  if (data._approx_note?.includes("capture sampling is unknown")) return data;
  const baselineMin = baseline.rollup.minSampleProb!;
  const insights = data.insights.map((card) => {
    const needsBaseline = !CURRENT_WINDOW_INSIGHT_DETECTORS.has(card.id) || card.id === "content_discovery";
    if (!needsBaseline || card.placeholder || card.not_evaluated) return card;
    if (SAMPLED_BASELINE_UNEVALUATED.has(card.id)) {
      return {
        ...card,
        severity: "info" as const,
        summary: "Not evaluated: this detector requires statistics that are not weighted for sampled requests.",
        items: [],
        placeholder: false,
        not_evaluated: { reason: "sampling" as const },
      };
    }
    if (card.severity === "clean") {
      return {
        ...card,
        severity: "info" as const,
        summary: "Not evaluated: sampled observations cannot rule out this detector.",
        items: [],
        placeholder: false,
        not_evaluated: { reason: "sampling" as const },
      };
    }
    return card;
  });
  const unevaluated = insights
    .filter((card): card is InsightCard & { not_evaluated: NonNullable<InsightCard["not_evaluated"]> } =>
      card.not_evaluated !== undefined)
    .map((card) => ({ id: card.id, ...card.not_evaluated }));
  return {
    ...data,
    insights,
    sampling: {
      weighted: true,
      min_sample_prob: Math.min(data.sampling?.min_sample_prob ?? 1, baselineMin),
    },
    ...(unevaluated.length ? { unevaluated_detectors: unevaluated } : {}),
  };
}

export function isBoundedInsightsRequest(
  request: Request,
  detectors: readonly string[] | null | undefined,
): boolean {
  return request.headers.get("x-fla-insights-followup") === "1"
    || request.headers.get("x-fla-insights-window-only") === "1"
    || Boolean(detectors?.some(isFingerprintBaselineDetector));
}

/**
 * An Insights scan covers the window plus the baseline the page selected, read
 * from summaries when they can answer it. A range over the browser budget is
 * reported, never compared against a shorter baseline.
 */
export async function prepareInsightsScan(
  request: Request,
  entryMetaEpoch: number = currentStoreMetaEpoch(),
  deps: Pick<
    InsightsAdapterDeps,
    | "assertAdapterEpoch"
    | "decodeUriStrict"
    | "isAdapterAbortError"
    | "isInvalidUriEncodingError"
    | "loadServiceRollupFlags"
    | "prepareCloudScan"
    | "rollupAnswer"
    | "withLoading"
  >,
  followUpBudget?: FollowUpBudget,
  preloadedBaseline?: RollupResult | null,
  onBaselineResolved?: (resolved: { end: string; result: RollupResult | null }) => void,
): Promise<Request> {
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (request.method !== "POST" || new URL(request.url).pathname !== "/api/insights") {
    return deps.prepareCloudScan(request, undefined, entryMetaEpoch);
  }
  let resolvedBaseline: { result: RollupResult | null } | undefined;
  const baseline = preloadedBaseline !== undefined
    ? preloadedBaseline
    : await cloudInsightsBaseline(request, entryMetaEpoch, deps, (resolved) => {
        resolvedBaseline = resolved;
        onBaselineResolved?.(resolved);
      });
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (preloadedBaseline === undefined && followUpBudget && baseline === null) {
    const body = await request.clone().json() as Record<string, unknown>;
    const detectors = Array.isArray(body.detectors) ? body.detectors.map(String) : null;
    const loaded = resolvedBaseline ? (resolvedBaseline as { result: RollupResult | null }).result : null;
    if (detectors && detectors.length > 1 && (loaded !== null || detectors.some(isFingerprintBaselineDetector))) {
      const enabledFields = Array.isArray(body.enabled_log_fields)
        ? new Set((body.enabled_log_fields as unknown[]).map(String))
        : undefined;
      const chunks = loaded
        ? (() => {
            const { deferred, schemaUnevaluated, rawFingerprintBaseline } =
              classifyBaselineDetectors(detectors, loaded, enabledFields);
            return insightFollowUpChunks(detectors, {
              deferred,
              schemaUnevaluated,
              rawFingerprintBaseline,
              hasBaseline: true,
            });
          })()
        : insightFollowUpChunks(detectors, { hasBaseline: false });
      if (chunks.length > 1 && chunks.some((c) => c.windowOnly || c.summaryCovered)) {
        throw new CloudBudgetError("Follow-up split by detector group", {
          unit: "bytes",
          needed: FOLLOWUP_PROJECTION_BYTES + 1,
          limit: FOLLOWUP_PROJECTION_BYTES,
        });
      }
    }
  }
  return deps.prepareCloudScan(request, baseline ?? undefined, entryMetaEpoch, followUpBudget);
}

/**
 * Serves an unfiltered /api/insights read (without explicit `detectors`) from
 * v3 summaries for both window and baseline, deferring only IP detectors to
 * the raw follow-up. Null (or a summary failure) falls back to the raw path.
 */
export async function cloudInsightsRollup(
  request: Request,
  entryMetaEpoch: number,
  deps: Pick<
    InsightsAdapterDeps,
    | "assertAdapterEpoch"
    | "decodeUriOrRaw"
    | "decodeUriStrict"
    | "isAdapterAbortError"
    | "isInvalidUriEncodingError"
    | "jsonResponse"
    | "loadServiceRollupFlags"
    | "rollupAnswer"
    | "withLoading"
  >,
): Promise<Response | null> {
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const body = await request.clone().json() as Record<string, unknown>;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (Array.isArray(body.detectors)) return null;
  const filters = filtersPayloadToPredicates(body.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined);
  if (filters.length) return null;
  let end = String(body.end_time ?? body.end ?? body.clamp_end ?? "");
  let earliestLogAt: string | null =
    typeof body.earliest_log_at === "string" && body.earliest_log_at
      ? body.earliest_log_at
      : null;
  const hasEarliestBound = Object.hasOwn(body, "earliest_log_at");
  const serviceId = bodyOrHeaderServiceId(request, body, deps.decodeUriStrict);
  prewarmRollupWorker();
  const activeFieldsPromise = cloudActiveLogFieldIds(serviceId, request.signal);
  activeFieldsPromise.catch(() => {});
  const serviceFlagsPromise = deps.loadServiceRollupFlags(serviceId, request.signal);
  serviceFlagsPromise.catch(() => {});
  if (!end || !hasEarliestBound) {
    const extentsRes = await deps.withLoading("range", () =>
      fetchCloudMetadata("/api/log-extents", request.signal),
    ).catch((error: unknown) => {
      if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || deps.isAdapterAbortError(error)) {
        throw error;
      }
      return null;
    });
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (extentsRes?.ok) {
      const extents = (await extentsRes.json().catch(() => null)) as {
        earliest_log_at?: string | null;
        latest_log_at?: string | null;
      } | null;
      deps.assertAdapterEpoch(request, entryMetaEpoch);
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
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    const answer = await deps.rollupAnswer("/api/insights/rollup", {
      ...body,
      clamp_end: end,
      ...(earliestLogAt ? { earliest_log_at: earliestLogAt } : {}),
      ...(serviceId ? { service_id: serviceId } : {}),
      mask_ips: maskIps,
      ...(typeof serviceFlags.edge_only === "boolean" ? { edge_only: serviceFlags.edge_only } : {}),
      enabled_log_fields: enabledLogFields,
    }, serviceId, request.signal);
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (!answer) return null;
    const windowEnd = (answer as { window_end?: string }).window_end;
    if (windowEnd) {
      insightsSummaryWindows.push(insightsWindowKey(serviceId, windowEnd, deps.decodeUriOrRaw));
      if (insightsSummaryWindows.length > 8) insightsSummaryWindows.shift();
    }
    return deps.jsonResponse(answer, request);
  } catch (error) {
    if (
      request.signal.aborted ||
      entryMetaEpoch !== currentStoreMetaEpoch() ||
      deps.isAdapterAbortError(error) ||
      deps.isInvalidUriEncodingError(error) ||
      isCatalogHeadBehindError(error)
    ) {
      throw error;
    }
    console.warn("fla: /insights summaries failed; reading raw Parquet", error);
    return null;
  }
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
  deps: Pick<
    InsightsAdapterDeps,
    | "assertAdapterEpoch"
    | "decodeUriStrict"
    | "isAdapterAbortError"
    | "isInvalidUriEncodingError"
    | "rollupAnswer"
    | "withLoading"
  >,
  onBaselineResolved?: (resolved: { end: string; result: RollupResult | null }) => void,
): Promise<RollupResult | null> {
  const filters = filtersPayloadToPredicates(body.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined);
  if (filters.length) return null;
  let end = String(body.end_time ?? body.end ?? body.clamp_end ?? "");
  if (!end) {
    const response = await deps.withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) return null;
    end = (await response.json() as { latest_log_at?: string | null }).latest_log_at ?? new Date().toISOString();
    deps.assertAdapterEpoch(request, entryMetaEpoch);
  }
  const serviceId = bodyOrHeaderServiceId(request, body, deps.decodeUriStrict);
  try {
    const baseline = await deps.rollupAnswer("/api/insights", { ...body, clamp_end: end }, serviceId,
      request.signal) as RollupResult | null;
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    onBaselineResolved?.({ end, result: baseline });
    return baseline;
  } catch (error) {
    if (
      request.signal.aborted ||
      entryMetaEpoch !== currentStoreMetaEpoch() ||
      deps.isAdapterAbortError(error) ||
      deps.isInvalidUriEncodingError(error) ||
      isCatalogHeadBehindError(error)
    ) {
      throw error;
    }
    console.warn("fla: /insights baseline summaries failed; reading raw Parquet", error);
    return null;
  }
}

async function cloudInsightsBaseline(
  request: Request,
  entryMetaEpoch: number,
  deps: Pick<
    InsightsAdapterDeps,
    | "assertAdapterEpoch"
    | "decodeUriStrict"
    | "isAdapterAbortError"
    | "isInvalidUriEncodingError"
    | "rollupAnswer"
    | "withLoading"
  >,
  onBaselineResolved?: (resolved: { end: string; result: RollupResult | null }) => void,
): Promise<RollupResult | null> {
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const body = await request.clone().json() as Record<string, unknown>;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const detectors = Array.isArray(body.detectors) ? body.detectors as string[] : null;
  if (isWindowOnlyInsightsDetectors(detectors)) {
    return null;
  }
  const baseline = await loadInsightsBaselineRollup(request, body, entryMetaEpoch, deps, onBaselineResolved);
  if (baseline && detectors) {
    const enabledFields = Array.isArray(body.enabled_log_fields)
      ? new Set((body.enabled_log_fields as unknown[]).map(String))
      : undefined;
    const { ineligible } = classifyBaselineDetectors(detectors, baseline, enabledFields);
    if (ineligible.length > 0) {
      return null;
    }
  }
  return baseline;
}

/** Insights availability from the service's log field settings; no raw file is read. */
export async function cloudInsightAvailability(
  request: Request,
  entryMetaEpoch: number,
  deps: Pick<
    InsightsAdapterDeps,
    "assertAdapterEpoch" | "decodeUriStrict" | "jsonResponse" | "loadServiceRollupFlags"
  >,
): Promise<Response> {
  const params = await readRequestParams(request);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const decodedServiceId = bodyOrHeaderServiceId(request, params, deps.decodeUriStrict);
  const [enabled, serviceFlags] = await Promise.all([
    cloudActiveLogFieldIds(decodedServiceId, request.signal),
    deps.loadServiceRollupFlags(decodedServiceId, request.signal),
  ]);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  return deps.jsonResponse(
    handleInsightAvailability(decodedServiceId, enabled, { edgeOnly: serviceFlags.edge_only }),
    request,
  );
}

export async function prepareInsightsWorkScan(
  request: Request,
  path: string,
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
  deps: InsightsAdapterDeps,
): Promise<{ response: Response } | { prepared: Request; insightBudget: FollowUpBudget | undefined }> {
  const insightParams = path === "/api/insights" ? await readRequestParams(request) : null;
  const insightDetectors = Array.isArray(insightParams?.detectors) ? insightParams.detectors.map(String) : undefined;
  const insightBudget: FollowUpBudget | undefined = path === "/api/insights"
    && isBoundedInsightsRequest(request, insightDetectors)
    ? { remaining: FOLLOWUP_PROJECTION_BYTES, measured: 0 } : undefined;
  const prelimInsights = insightBudget && insightDetectors ? insightFollowUpChunks(insightDetectors) : null;
  const hasAlwaysRawBaseline = Boolean(
    insightDetectors?.some((id) =>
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
  let loadedBaseline: { end?: string; result: RollupResult | null } | undefined;
  try {
    if (shouldPreSplitInsights) {
      throw new CloudBudgetError("Follow-up split by detector group", {
        unit: "bytes",
        needed: FOLLOWUP_PROJECTION_BYTES + 1,
        limit: FOLLOWUP_PROJECTION_BYTES,
      });
    }
    const prepared = await prepareInsightsScan(
      request,
      entryMetaEpoch,
      deps,
      insightBudget,
      undefined,
      (resolved) => {
        loadedBaseline = resolved;
      },
    );
    return { prepared, insightBudget };
  } catch (error) {
    const budgetError = error instanceof CloudBudgetError
      ? error
      : path === "/api/insights" && isDuckDbOomError(error)
        ? new CloudBudgetError(
            error instanceof Error ? error.message : "Out of Memory Error",
            { unit: "bytes", needed: FOLLOWUP_PROJECTION_BYTES + 1, limit: FOLLOWUP_PROJECTION_BYTES },
          )
        : null;
    const skipped = budgetError
      ? await insightsFollowUpOverBudget(
          request,
          budgetError,
          origin,
          entryMetaEpoch,
          deps,
          insightBudget,
          loadedBaseline,
          !(error instanceof CloudBudgetError),
        )
      : null;
    if (!skipped) throw error;
    return { response: skipped };
  }
}

export async function handleInsightsWorkOom(
  request: Request,
  execError: unknown,
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
  insightBudget: FollowUpBudget | undefined,
  deps: InsightsAdapterDeps,
  preloadedBaseline?: RollupResult | null,
): Promise<Response | null> {
  if (insightBudget) insightBudget.measured = 0;
  const oomBudgetErr = new CloudBudgetError(
    execError instanceof Error ? execError.message : "Out of Memory Error",
    { unit: "bytes", needed: FOLLOWUP_PROJECTION_BYTES + 1, limit: FOLLOWUP_PROJECTION_BYTES },
  );
  return insightsFollowUpOverBudget(
    request,
    oomBudgetErr,
    origin,
    entryMetaEpoch,
    deps,
    insightBudget,
    preloadedBaseline !== undefined ? { result: preloadedBaseline } : undefined,
    true,
  );
}

export async function dispatchInsightsWithFallback(
  prepared: Request,
  origin: CloudQueryContext | undefined,
  initialRead: DuckDBReadContext,
  entryMetaEpoch: number,
  deps: Pick<
    InsightsAdapterDeps,
    "assertAdapterEpoch" | "dispatchInsightsRead" | "jsonResponse" | "prepareCloudScan"
  >,
  budget?: FollowUpBudget,
): Promise<Response | null> {
  let read: DuckDBReadContext | undefined = initialRead;
  try {
    const response = await deps.dispatchInsightsRead(prepared, origin, read, entryMetaEpoch);
    read.assertCurrent();
    deps.assertAdapterEpoch(prepared, entryMetaEpoch);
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
      return deps.jsonResponse({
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
      const rawPrepared = await deps.prepareCloudScan(rawRequest, undefined, entryMetaEpoch, budget, false);
      read = cloudReadContext(rawPrepared);
      const rawResponse = await deps.dispatchInsightsRead(rawPrepared, origin, read, entryMetaEpoch);
      read.assertCurrent();
      deps.assertAdapterEpoch(rawPrepared, entryMetaEpoch);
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
      const detail = budgetError.detail;
      const skipped = insightsOverBudget(
        { ...body, detectors: ["low_and_slow"] },
        detail,
        budget && detail.unit === "bytes" && detail.limit < FOLLOWUP_PROJECTION_BYTES
          ? { remaining: true, totalBudgetBytes: FOLLOWUP_PROJECTION_BYTES }
          : undefined,
      );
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
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
  deps: InsightsAdapterDeps,
  followUpBudget?: FollowUpBudget,
  preloadedBaseline?: { end?: string; result: RollupResult | null },
  allowPrimaryFallback = false,
): Promise<Response | null> {
  if (request.method !== "POST" || new URL(request.url).pathname !== "/api/insights" || !error.detail) return null;
  const body = await request.clone().json() as Record<string, unknown>;
  const hasExplicitDetectors = Array.isArray(body.detectors) && body.detectors.length > 0;
  if (!hasExplicitDetectors && !allowPrimaryFallback) return null;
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
  const insServiceId = bodyOrHeaderServiceId(request, body, deps.decodeUriStrict);
  const hasEnd = Boolean(body.end_time ?? body.end ?? body.clamp_end);
  const hasEarliest = Object.hasOwn(body, "earliest_log_at");
  const hasEdgeOnly = typeof body.edge_only === "boolean";
  const [extentsRes, insightFlags] = await Promise.all([
    !hasEnd || !hasEarliest
      ? deps.withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal)).catch((err: unknown) => {
          if (request.signal.aborted || entryMetaEpoch !== currentStoreMetaEpoch() || deps.isAdapterAbortError(err)) {
            throw err;
          }
          return null;
        })
      : Promise.resolve(null),
    !hasEdgeOnly
      ? deps.loadServiceRollupFlags(insServiceId, request.signal)
      : Promise.resolve(null),
  ]);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const sharedBody: Record<string, unknown> = { ...body };
  if (extentsRes?.ok) {
    const extents = (await extentsRes.json().catch(() => null)) as {
      earliest_log_at?: string | null;
      latest_log_at?: string | null;
    } | null;
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (!hasEnd && extents?.latest_log_at) sharedBody.clamp_end = extents.latest_log_at;
    if (!hasEarliest) sharedBody.earliest_log_at = extents?.earliest_log_at ?? null;
  }
  if (!hasEdgeOnly && typeof insightFlags?.edge_only === "boolean") {
    sharedBody.edge_only = insightFlags.edge_only;
  }
  if (!hasExplicitDetectors) {
    return deps.jsonResponse(
      insightsOverBudget(
        { ...sharedBody, detectors: [...CLOUD_INSIGHT_DETECTORS] } as OverBudgetBody,
        error.detail,
      ),
      request,
    );
  }
  const detectorIds = (body.detectors as unknown[]).map(String);
  const preliminaryChunks = insightFollowUpChunks(detectorIds);
  const hasBaselineEligible = preliminaryChunks.some((chunk) => !chunk.windowOnly && chunk.summaryCovered);
  const sharedEnd = String(sharedBody.end_time ?? sharedBody.end ?? sharedBody.clamp_end ?? "");
  const canReusePreloaded =
    preloadedBaseline !== undefined &&
    (preloadedBaseline.end === undefined ||
      (sharedEnd !== "" && Date.parse(preloadedBaseline.end) === Date.parse(sharedEnd)));
  const baselinePromise = !hasBaselineEligible
    ? null
    : canReusePreloaded
      ? Promise.resolve({ ok: true as const, value: preloadedBaseline.result })
      : loadInsightsBaselineRollup(request, sharedBody, entryMetaEpoch, deps).then(
          (value) => ({ ok: true as const, value }),
          (err: unknown) => ({ ok: false as const, error: err }),
        );
  const enabledFields = Array.isArray(sharedBody.enabled_log_fields)
    ? new Set((sharedBody.enabled_log_fields as unknown[]).map(String))
    : undefined;
  type FollowUpQueueEntry = {
    ids: string[];
    windowOnly: boolean;
    windowScoped: boolean;
    fallbackChunks?: FollowUpQueueEntry[];
  };
  const colInfoFor = (ids: readonly string[]) => {
    const cols = insightScanColumns([], ids);
    const set = new Set(cols);
    return {
      key: cols.join(","),
      count: cols.length,
      set,
      hasIpOrUrl: set.has("ip") || set.has("url"),
    };
  };
  const sortWindowScopedEntries = (entries: readonly FollowUpQueueEntry[]): FollowUpQueueEntry[] =>
    [...entries].sort((a, b) => {
      const ca = colInfoFor(a.ids);
      const cb = colInfoFor(b.ids);
      if (ca.hasIpOrUrl !== cb.hasIpOrUrl) return ca.hasIpOrUrl ? 1 : -1;
      return ca.count - cb.count;
    });
  const sortRawEntries = (entries: readonly FollowUpQueueEntry[]): FollowUpQueueEntry[] =>
    [...entries].sort((a, b) => {
      const ca = colInfoFor(a.ids);
      const cb = colInfoFor(b.ids);
      if (ca.count !== cb.count) return ca.count - cb.count;
      if (ca.hasIpOrUrl !== cb.hasIpOrUrl) return ca.hasIpOrUrl ? 1 : -1;
      return 0;
    });
  const splitByColumns = (
    chunk: { ids: string[] },
    windowOnly: boolean,
    windowScoped: boolean,
  ): FollowUpQueueEntry[] => {
    if (chunk.ids.length <= 1) return [{ ids: chunk.ids, windowOnly, windowScoped }];
    const byCols = new Map<string, { ids: string[]; count: number; hasIpOrUrl: boolean }>();
    for (const id of chunk.ids) {
      const { key, count, hasIpOrUrl } = colInfoFor([id]);
      const group = byCols.get(key);
      if (group) group.ids.push(id);
      else byCols.set(key, { ids: [id], count, hasIpOrUrl });
    }
    const entries = [...byCols.values()].map(({ ids }) => ({ ids, windowOnly, windowScoped }));
    return windowScoped ? sortWindowScopedEntries(entries) : sortRawEntries(entries);
  };
  const evaluated: FollowUpEnvelope[] = [];
  const skipped: ReturnType<typeof insightsOverBudget>[] = [];
  const failedColSets: Array<{ windowScoped: boolean; cols: Set<string>; detail: CloudBudgetDetail }> = [];
  let failedFullRangeFilesDetail: CloudBudgetDetail | null = null;
  const budget: FollowUpBudget | undefined = isBoundedInsightsRequest(request, detectorIds)
    ? { remaining: (followUpBudget?.remaining ?? FOLLOWUP_PROJECTION_BYTES) - (followUpBudget?.measured ?? 0), measured: 0 }
    : undefined;
  const initialDetail = error.detail;
  const LIGHT_WINDOW_FIRST_MAX_COLS = 4 + 4; // 4 base metadata cols (timestamp, ts_ms, sample_prob, _fla_source_fields_v1) + 4 detector cols
  const runQueue = async (
    queue: FollowUpQueueEntry[],
    activeBaseline: RollupResult | null,
    activeDeferred: ReadonlySet<string> | null,
    activeSchemaUnevaluated: ReadonlySet<string> | null,
  ) => {
    while (queue.length > 0) {
      const chunk = queue.shift()!;
      let detail = initialDetail;
      let overBudgetOptions: { budgetExhausted?: boolean; remaining?: boolean; totalBudgetBytes?: number } | undefined;
      let read: DuckDBReadContext | undefined;
      if (budget && budget.remaining <= 0) {
        skipped.push(
          insightsOverBudget(
            { ...sharedBody, detectors: chunk.ids } as OverBudgetBody,
            { unit: "bytes", needed: 0, limit: 0 },
            { budgetExhausted: true, totalBudgetBytes: FOLLOWUP_PROJECTION_BYTES },
          ),
        );
        continue;
      }
      let chunkBaseline: RollupResult | null = null;
      if (!chunk.windowOnly && activeBaseline) {
        const deferred = activeDeferred ?? insightsDeferredDetectors(activeBaseline.rollup);
        const schemaUnevaluated = activeSchemaUnevaluated ?? insightsSchemaUnevaluatedDetectors(activeBaseline.rollup);
        const eligibleIds: string[] = [];
        const ineligibleIds: string[] = [];
        for (const id of chunk.ids) {
          if (isBaselineIneligibleDetector(id, activeBaseline, deferred, schemaUnevaluated, enabledFields)) {
            ineligibleIds.push(id);
          } else {
            eligibleIds.push(id);
          }
        }
        if (eligibleIds.length > 0 && ineligibleIds.length > 0) {
          queue.unshift(
            { ids: eligibleIds, windowOnly: isWindowOnlyInsightsDetectors(eligibleIds), windowScoped: true },
            { ids: ineligibleIds, windowOnly: false, windowScoped: false },
          );
          continue;
        }
        chunkBaseline = ineligibleIds.length === 0 ? activeBaseline : null;
      }
      if (!chunk.windowOnly && chunkBaseline === null && failedFullRangeFilesDetail) {
        skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, failedFullRangeFilesDetail));
        continue;
      }
      const chunkCols = colInfoFor(chunk.ids).set;
      const chunkWindowScoped = chunk.windowOnly || chunkBaseline !== null;
      const supersetFailure = failedColSets.find(
        (f) => (!chunkWindowScoped || f.windowScoped) && [...f.cols].every((col) => chunkCols.has(col)),
      );
      if (supersetFailure) {
        if (chunk.fallbackChunks && chunk.fallbackChunks.length > 1 && supersetFailure.detail.unit !== "files") {
          const merged = [...chunk.fallbackChunks, ...queue];
          queue.splice(
            0,
            queue.length,
            ...sortWindowScopedEntries(merged.filter((e) => e.windowScoped)),
            ...sortRawEntries(merged.filter((e) => !e.windowScoped)),
          );
          continue;
        }
        const supersetDetail = budget && supersetFailure.detail.unit === "bytes"
          ? {
              unit: "bytes" as const,
              needed: supersetFailure.detail.needed,
              limit: Math.max(0, Math.min(supersetFailure.detail.limit, budget.remaining)),
            }
          : supersetFailure.detail;
        skipped.push(
          insightsOverBudget(
            { ...sharedBody, detectors: chunk.ids } as OverBudgetBody,
            supersetDetail,
            budget && supersetDetail.unit === "bytes" && supersetDetail.limit < FOLLOWUP_PROJECTION_BYTES
              ? { remaining: true, totalBudgetBytes: FOLLOWUP_PROJECTION_BYTES }
              : undefined,
          ),
        );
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
        }), entryMetaEpoch, deps, budget, chunkBaseline);
        deps.assertAdapterEpoch(prepared, entryMetaEpoch);
        read = cloudReadContext(prepared);
        const initialRead = read;
        read = undefined;
        const response = await dispatchInsightsWithFallback(prepared, origin, initialRead, entryMetaEpoch, deps, budget);
        deps.assertAdapterEpoch(prepared, entryMetaEpoch);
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
            failedColSets.push({ windowScoped: chunkWindowScoped, cols: chunkCols, detail: chunkError.detail });
          }
          const merged = [...chunk.fallbackChunks, ...queue];
          queue.splice(
            0,
            queue.length,
            ...sortWindowScopedEntries(merged.filter((e) => e.windowScoped)),
            ...sortRawEntries(merged.filter((e) => !e.windowScoped)),
          );
          continue;
        }
        detail = budgetError.detail ?? detail;
        if (budget && detail.unit === "bytes" && detail.limit < FOLLOWUP_PROJECTION_BYTES) {
          overBudgetOptions = { remaining: true, totalBudgetBytes: FOLLOWUP_PROJECTION_BYTES };
        }
        if (chunkError instanceof CloudBudgetError && detail) {
          failedColSets.push({ windowScoped: chunkWindowScoped, cols: chunkCols, detail });
        }
      } finally {
        read?.release?.();
        if (budget && chargeBudget) budget.remaining -= budget.measured;
      }
      skipped.push(insightsOverBudget({ ...sharedBody, detectors: chunk.ids } as OverBudgetBody, detail, overBudgetOptions));
    }
  };
  const expandChunk = (chunk: { ids: string[] }, windowOnly: boolean, windowScoped: boolean): FollowUpQueueEntry => {
    const sub = splitByColumns(chunk, windowOnly, windowScoped);
    return sub.length > 1
      ? { ids: chunk.ids, windowOnly, windowScoped, fallbackChunks: sub }
      : { ids: chunk.ids, windowOnly, windowScoped };
  };
  const prelimWindowChunks = preliminaryChunks.filter((c) => c.windowOnly);
  const runWindowFirst = Boolean(baselinePromise && !canReusePreloaded && prelimWindowChunks.length > 0);
  const ranWindowIds = new Set<string>();
  if (runWindowFirst) {
    const lightPrelim = sortWindowScopedEntries(
      prelimWindowChunks
        .filter((c) => colInfoFor(c.ids).count <= LIGHT_WINDOW_FIRST_MAX_COLS)
        .map((c) => expandChunk(c, true, true)),
    );
    if (lightPrelim.length > 0) {
      const canCoalesceLight = lightPrelim.length > 1 && lightPrelim.every((c) => !colInfoFor(c.ids).hasIpOrUrl);
      const windowQueue: FollowUpQueueEntry[] = canCoalesceLight
        ? [{
            ids: lightPrelim.flatMap((c) => c.ids),
            windowOnly: true,
            windowScoped: true,
            fallbackChunks: lightPrelim,
          }]
        : lightPrelim;
      for (const entry of lightPrelim) {
        for (const id of entry.ids) ranWindowIds.add(id);
      }
      await runQueue(windowQueue, null, null, null);
    }
  }
  const baselineOutcome = baselinePromise ? await baselinePromise : { ok: true as const, value: null };
  if (!baselineOutcome.ok) throw baselineOutcome.error;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const baselineResult = baselineOutcome.value;
  const baselineClassification = baselineResult
    ? classifyBaselineDetectors(detectorIds, baselineResult, enabledFields)
    : null;
  const baselineDeferred = baselineClassification?.deferred ?? null;
  const baselineSchemaUnevaluated = baselineClassification?.schemaUnevaluated ?? null;
  const rawFingerprintBaseline = baselineClassification?.rawFingerprintBaseline ?? null;
  const chunks = baselineResult
    ? insightFollowUpChunks(detectorIds, {
        deferred: baselineDeferred ?? undefined,
        schemaUnevaluated: baselineSchemaUnevaluated ?? undefined,
        rawFingerprintBaseline: rawFingerprintBaseline ?? undefined,
        hasBaseline: true,
      })
    : insightFollowUpChunks(detectorIds, { hasBaseline: false });
  const unrunWindowChunks = chunks
    .filter((c) => c.windowOnly)
    .map((c) => ({ ...c, ids: c.ids.filter((id) => !ranWindowIds.has(id)) }))
    .filter((c) => c.ids.length > 0);
  const summaryChunks = chunks.filter((c) => !c.windowOnly && c.summaryCovered);
  const rawChunks = chunks.filter((c) => !c.windowOnly && !c.summaryCovered);
  const queue: FollowUpQueueEntry[] = [];
  if (chunks.length > 1) {
    const windowScopedEntries: FollowUpQueueEntry[] = [];
    if (unrunWindowChunks.length > 1 && (summaryChunks.length > 0 || rawChunks.length > 0)) {
      windowScopedEntries.push({
        ids: unrunWindowChunks.flatMap((c) => c.ids),
        windowOnly: true,
        windowScoped: true,
        fallbackChunks: sortWindowScopedEntries(unrunWindowChunks.map((c) => expandChunk(c, true, true))),
      });
    } else {
      windowScopedEntries.push(...unrunWindowChunks.map((c) => expandChunk(c, true, true)));
    }
    if (summaryChunks.length > 1) {
      windowScopedEntries.push({
        ids: summaryChunks.flatMap((c) => c.ids),
        windowOnly: false,
        windowScoped: true,
        fallbackChunks: sortWindowScopedEntries(summaryChunks.map((c) => expandChunk(c, false, true))),
      });
    } else {
      windowScopedEntries.push(...summaryChunks.map((c) => expandChunk(c, false, true)));
    }
    queue.push(
      ...sortWindowScopedEntries(windowScopedEntries),
      ...sortRawEntries(rawChunks.map((raw) => expandChunk(raw, false, false))),
    );
  } else if (chunks.length === 1) {
    const only = chunks[0];
    const sub = splitByColumns(only, only.windowOnly, only.windowOnly || only.summaryCovered);
    if (sub.length > 1) queue.push(...sub);
  }
  const initialUsedBaseline = baselineClassification !== null && baselineClassification.ineligible.length === 0;
  failedFullRangeFilesDetail =
    !initialUsedBaseline && error.detail.unit === "files" ? error.detail : null;
  await runQueue(queue, baselineResult, baselineDeferred, baselineSchemaUnevaluated);
  if (evaluated.length === 0 && skipped.length === 0) {
    console.warn(`fla: /insights ${detectorIds.join(", ")} not evaluated: ${error.message}`);
    return deps.jsonResponse(insightsOverBudget(sharedBody as OverBudgetBody, error.detail), request);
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
  return deps.jsonResponse({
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

export async function dispatchInsightsRequest(
  ctx: {
    request: Request;
    pathname: string;
    searchParams: URLSearchParams;
    method: string;
    read: DuckDBReadContext | undefined;
    executeSql: (sql: string, params?: readonly unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>;
    getPresentColumns: (keys?: readonly string[], signal?: AbortSignal) => Promise<Set<string>>;
  },
  deps: InsightsAdapterDeps,
): Promise<Response | null> {
  const { request, pathname, searchParams, method, read, executeSql, getPresentColumns } = ctx;
  const resolveMaskIpsAndRole = (params: Record<string, unknown>) =>
    deps.resolveRequestMaskIpsAndRole(request, params);

  if (pathname === "/api/insights" && (method === "POST" || method === "GET")) {
    const params = await deps.parseRequestParams(request, searchParams, method);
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
        : deps.loadServiceRollupFlags(insightServiceId, request.signal),
    ]);
    if (hasEarliest) {
      const parsed = typeof params.earliest_log_at === "string" ? Date.parse(params.earliest_log_at) : Number.NaN;
      if (Number.isFinite(parsed)) earliestLogAtMs = parsed;
    } else if (extentsRes?.ok) {
      const extents = (await extentsRes.json().catch(() => null)) as { earliest_log_at?: string | null } | null;
      const parsed = extents?.earliest_log_at ? Date.parse(extents.earliest_log_at) : Number.NaN;
      if (Number.isFinite(parsed)) earliestLogAtMs = parsed;
    }
    const baseline = insightBaselines.get(request);
    const data = applySampledBaselineGuard(await queryCloudInsights(params as unknown as InsightsRequest, {
      signal: request.signal,
      maskIps,
      edgeOnly: insightFlags.edge_only,
      filters: filtersPayloadToPredicates(params.filters as Parameters<typeof filtersPayloadToPredicates>[0], undefined),
      engine: read,
      baseline,
      earliestLogAtMs,
      windowOnly: request.headers.get("x-fla-insights-window-only") === "1",
    }), baseline);
    return deps.jsonResponse(data, request);
  }

  if (pathname === "/api/insights/cache-collapse-detail" && method === "POST") {
    const params = await deps.parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const data = await queryCloudCacheCollapse(
      params as unknown as CacheCollapseDetailRequest,
      { maskIps, signal: request.signal, engine: read },
    );
    return deps.jsonResponse(data, request);
  }

  if (pathname === "/api/insights/patterns" && method === "POST") {
    const params = await deps.parseRequestParams(request, searchParams, method);
    const { maskIps } = resolveMaskIpsAndRole(params);
    const serviceId =
      typeof params.service_id === "string" && params.service_id
        ? params.service_id
        : searchParams.get("service_id");
    const windowHrs = Number(params.window_size_hrs ?? params.windowSizeHrs ?? 1) || 1;
    const baselineHrs = Number(params.baseline_hours ?? params.baselineHours ?? 24) || 24;
    const endIso = String(params.end_time ?? params.clamp_end ?? params.clampEnd ?? new Date().toISOString());
    const windowEndMs = Number.isFinite(Date.parse(endIso)) ? Date.parse(endIso) : Date.now();
    const windowStartMs = windowEndMs - windowHrs * 3_600_000;
    const baselineStartMs = windowStartMs - baselineHrs * 3_600_000;
    const chunkPlan = deps.chunkedScans.get(request);

    let normalizedRows: Array<{
      url: string;
      w_count: number;
      b_count: number;
      sample_timestamps: number[];
      sample_req_ids: string[];
    }>;
    if (chunkPlan) {
      const byUrl = new Map<string, { w: number; b: number; ts: number[]; rids: string[] }>();
      await deps.runChunkedPlan(chunkPlan, request.signal, async (chunkRead) => {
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
    return deps.jsonResponse(data, request);
  }

  return null;
}
