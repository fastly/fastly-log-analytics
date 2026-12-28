import { cloudActiveLogFieldIds } from "./active-log-fields";
import { streamCloudRange, type RangeChunkInfo } from "./chunk-runner";
import { dashboardIdentityInvalidationGeneration, prewarmRollupWorker } from "./dashboard/client";
import { duckSqlString, type DuckDBReadContext } from "./dashboard/duckdb";
import { currentStoreMetaEpoch } from "./dashboard/file-store";
import { Histogram } from "./dashboard/histogram";
import { mergeTimeIntervals, type PrefetchedRollupManifest, type RollupAgg, type TimeInterval } from "./dashboard/rollup-query";
import type { CustomField } from "./dashboard/summaries";
import { TDigest } from "./dashboard/tdigest";
import { isCatalogHeadBehindError } from "./manifest-error";
import { currentCloudMetadataEpoch, fetchCloudMetadata } from "./metadata-cache";
import {
  buildNetworkWhereClause,
  handleNetworkRequest,
  handleNetworkRequestChunked,
  networkBundle,
  networkScanColumns,
  networkScans,
  type NetworkQueryParams,
} from "./network";
import {
  isNetworkPartial,
  isShieldingPartial,
  mergeNetworkPartial,
  networkRollupEligible,
  type ShieldingPartial,
} from "./network-rollup";
import { enrichShieldingRouteWithPopDistance } from "./origin";
import { shapeShieldingRoutes } from "./origin-rollup";
import {
  alignCompletedHourWindow,
  bodyOrHeaderServiceId,
  extractFilterFieldNames,
  isEmptyRollupAnswer,
  isEmptyRollupManifest,
  queryRange,
  readRequestParams,
  resolveRangeTokenWindow,
} from "./query-params";
import { CloudBudgetError, formatBudgetAmount } from "./range-loader";
import type { CloudQueryContext } from "./readiness";
import { getOrCreateAgg } from "./residual-primitives";
import { hasFilterValues } from "./rollup-sections";
import { currentOpsCacheEpoch } from "./telemetry/sources";
import type { LoadingStage } from "./loading-progress";
import type { RowGroupFilterPredicate } from "./dashboard/parquet-projection";

export { networkScanColumns, networkScans };

const SHIELDING_CACHE_MAX = 16;
const shieldingCache = new Map<string, Record<string, unknown>>();

export function resetShieldingCache(): void {
  shieldingCache.clear();
}

export interface NetworkServiceFlags {
  active_log_field_ids?: string[];
  edge_only?: boolean;
  cmcd_available?: boolean;
}

export interface NetworkAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  decodeUriStrict: (raw: string) => string;
  isAdapterAbortError: (error: unknown) => boolean;
  isInvalidUriEncodingError: (error: unknown) => boolean;
  jsonResponse: (body: unknown, request: Request) => Response;
  loadServiceRollupFlags: (serviceId: string | undefined, signal: AbortSignal) => Promise<NetworkServiceFlags>;
  loadCloudCatalog: (request: Request, entryMetaEpoch: number) => Promise<{ fields?: Array<{ id: string; is_custom?: boolean | null; sql_type?: unknown }> | null } | Response>;
  customFieldType: (sqlType: unknown) => CustomField["type"];
  withLoading: <T>(stage: LoadingStage, work: () => Promise<T>) => Promise<T>;
  withAnalyticalQueue: <T>(work: () => Promise<T>) => Promise<T>;
  prefetchRollupManifest: (
    serviceId: string | undefined,
    start: string,
    end: string,
    request: Request,
    entryMetaEpoch: number,
  ) => Promise<PrefetchedRollupManifest | undefined>;
  rollupAnswer: (
    path: string,
    params: Record<string, unknown>,
    serviceId: string | undefined,
    signal: AbortSignal,
    options?: { rollupManifest?: PrefetchedRollupManifest },
  ) => Promise<unknown>;
  extractRowGroupFilters: (params: Record<string, unknown>) => RowGroupFilterPredicate[];
  parseRequestParams: (
    request: Request,
    searchParams: URLSearchParams,
    method: string,
  ) => Promise<Record<string, unknown>>;
  reenterRequest: (
    request: Request,
    origin: CloudQueryContext | undefined,
    entryMetaEpoch: number,
  ) => Promise<Response | null>;
}

export function networkBudgetError(
  error: CloudBudgetError,
  scans: readonly string[] | null,
  columns: readonly string[] | null,
) {
  const { detail } = error;
  if (!detail) return error;
  const reads = detail.unit === "files" ? `${formatBudgetAmount(detail.unit, detail.needed)} of log data`
    : `${formatBudgetAmount(detail.unit, detail.needed)} of log data (${columns ? `columns: ${columns.join(", ")}` : "every column"})`;
  return new CloudBudgetError(`Cloud /network ${scans?.join(", ").replaceAll("_", " ") ?? "scan"} over this time range needs ${
    reads} but the browser scan budget is ${formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter time range`, detail);
}

export async function cloudNetworkShieldingPreflight(
  request: Request,
  deps: Pick<NetworkAdapterDeps, "decodeUriStrict" | "jsonResponse" | "loadServiceRollupFlags">,
): Promise<Response | null> {
  const params = await readRequestParams(request);
  const sections = params.sections;
  if (!Array.isArray(sections) || sections.length !== 1 || sections[0] !== "shielding_analysis") {
    return null;
  }
  const serviceId = bodyOrHeaderServiceId(request, params, deps.decodeUriStrict);
  const edgeOnly = typeof params.edge_only === "boolean"
    ? params.edge_only
    : (await deps.loadServiceRollupFlags(serviceId, request.signal)).edge_only;
  if (edgeOnly === true) {
    return deps.jsonResponse(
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
    return deps.jsonResponse(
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

/**
 * Serves an unfiltered /network read from v3 summaries over the range and
 * service the raw scan would use, so it neither waits for queued scans nor
 * loads DuckDB. Null (or a summary failure) leaves the read to the raw scan. A
 * partial answer has only its missing parts read raw, over the summaries' range.
 */
export async function cloudNetworkRollup(
  request: Request,
  path: string,
  origin: CloudQueryContext | undefined,
  entryMetaEpoch: number,
  deps: NetworkAdapterDeps,
): Promise<Response | null> {
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const params = await readRequestParams(request) as NetworkQueryParams & Record<string, unknown>;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (!networkRollupEligible(path, params)) return null;
  prewarmRollupWorker();
  const tokenWindow = params.network_residual ? null : resolveRangeTokenWindow(params.range_token, params.anchor);
  let end = tokenWindow?.end ?? String(params.end_time ?? params.end ?? "");
  if (!end) {
    const response = await deps.withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (!response.ok) return null;
    end = (await response.json() as { latest_log_at?: string | null }).latest_log_at ?? new Date().toISOString();
    deps.assertAdapterEpoch(request, entryMetaEpoch);
  }
  const { start: unalignedStart } = tokenWindow ?? queryRange({ ...params, end }, 24);
  const unalignedEnd = end;
  const aligned = params.network_residual ? null : alignCompletedHourWindow(params, unalignedStart, unalignedEnd);
  let effectiveStart = aligned?.start ?? unalignedStart;
  let effectiveEnd = aligned?.end ?? unalignedEnd;
  const serviceId = bodyOrHeaderServiceId(request, params, deps.decodeUriStrict);
  const serviceFlags = await deps.loadServiceRollupFlags(serviceId, request.signal);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const runNetworkWindow = async (
    winStart: string,
    winEnd: string,
    prefetched: PrefetchedRollupManifest | undefined,
  ) =>
    deps.rollupAnswer(path, {
      ...params,
      start_time: winStart,
      end_time: winEnd,
      ...serviceId ? { service_id: serviceId } : {},
      ...(serviceFlags.active_log_field_ids ? { active_log_field_ids: serviceFlags.active_log_field_ids } : {}),
      ...(typeof serviceFlags.edge_only === "boolean" ? { edge_only: serviceFlags.edge_only } : {}),
    }, serviceId, request.signal, prefetched ? { rollupManifest: prefetched } : undefined);
  let rollupManifest = await deps.prefetchRollupManifest(serviceId, effectiveStart, effectiveEnd, request, entryMetaEpoch);
  let answer: unknown;
  try {
    let fallbackToUnaligned = false;
    if (aligned && isEmptyRollupManifest(rollupManifest)) {
      fallbackToUnaligned = true;
    } else {
      answer = await runNetworkWindow(effectiveStart, effectiveEnd, rollupManifest);
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      if (aligned && answer !== null && !isShieldingPartial(answer) && !isNetworkPartial(answer) && isEmptyRollupAnswer(answer)) {
        fallbackToUnaligned = true;
      }
    }
    if (fallbackToUnaligned) {
      effectiveStart = unalignedStart;
      effectiveEnd = unalignedEnd;
      rollupManifest = await deps.prefetchRollupManifest(serviceId, effectiveStart, effectiveEnd, request, entryMetaEpoch);
      answer = await runNetworkWindow(effectiveStart, effectiveEnd, rollupManifest);
      deps.assertAdapterEpoch(request, entryMetaEpoch);
    }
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
    console.warn("fla: /network summaries failed; reading raw Parquet", error);
    return null;
  }
  if (isShieldingPartial(answer)) {
    return cloudNetworkShielding(request, path, entryMetaEpoch, deps, { ...answer, start: effectiveStart, end: effectiveEnd });
  }
  if (!isNetworkPartial(answer)) return answer ? deps.jsonResponse(answer, request) : null;
  const residual = await deps.reenterRequest(new Request(request.url, {
    method: "POST", headers: request.headers, signal: request.signal,
    body: JSON.stringify({ ...params, range_token: undefined, anchor: undefined, ...answer.residual, network_residual: true }),
  }), origin, entryMetaEpoch);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (!residual?.ok) return residual;
  return deps.jsonResponse(mergeNetworkPartial(answer, await residual.json()), request);
}

const SHIELDING_PHASE1_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "edge", "prid", "pop", "fastly_pop", "ottfb", "ttfb",
] as const;
const SHIELDING_PHASE2_BASE_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "edge", "rid", "pop", "fastly_pop", "ottfb", "ttfb",
] as const;
// Unfiltered shielding scans share 8/9 columns across both phases; including `rid` in Phase 1
// (still gated by `requireAnyColumns: ["prid"]`) lets Phase 2 reuse the persisted projection
// instead of re-fetching those 8 columns across the whole window after memoryRanges eviction.
const SHIELDING_UNIFIED_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "edge", "prid", "rid", "pop", "fastly_pop", "ottfb", "ttfb",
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
 * Two-phase raw `shielding_analysis` join: Phase 1 reads only row groups with
 * non-null `prid` (`requireAnyColumns: ["prid"]`), and Phase 2 reads `rid`
 * across the narrowed `[minShieldTs - 600s, maxShieldTs + 600s]` window.
 * Unfiltered scans use `SHIELDING_UNIFIED_COLUMNS` in both phases so Phase 2
 * hits the persisted Phase 1 projections instead of re-downloading the 8 shared columns.
 */
export async function cloudNetworkShielding(
  request: Request,
  path: string,
  entryMetaEpoch: number,
  deps: Pick<
    NetworkAdapterDeps,
    | "assertAdapterEpoch"
    | "customFieldType"
    | "decodeUriStrict"
    | "extractRowGroupFilters"
    | "jsonResponse"
    | "loadCloudCatalog"
    | "withAnalyticalQueue"
    | "withLoading"
  >,
  partial?: ShieldingPartial & { start: string; end: string },
): Promise<Response | null> {
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const params = await readRequestParams(request) as NetworkQueryParams & Record<string, unknown>;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const sections = params.sections;
  if (!Array.isArray(sections) || sections.length !== 1 || sections[0] !== "shielding_analysis") {
    return null;
  }
  const tokenWindow = params.network_residual ? null : resolveRangeTokenWindow(params.range_token, params.anchor);
  let end = partial?.end ?? tokenWindow?.end ?? String(params.end_time ?? params.end ?? "");
  if (!end) {
    const response = await deps.withLoading("range", () => fetchCloudMetadata("/api/log-extents", request.signal));
    deps.assertAdapterEpoch(request, entryMetaEpoch);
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
  const serviceId = bodyOrHeaderServiceId(request, params, deps.decodeUriStrict);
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
      return deps.jsonResponse(body, request);
    }
  }

  let customFields: CustomField[] = [];
  if (serviceId) {
    const catalogUrl = new URL("/api/log-fields/catalog", request.url);
    catalogUrl.searchParams.set("service_id", serviceId);
    const catalog = await deps.loadCloudCatalog(new Request(catalogUrl, request), entryMetaEpoch);
    deps.assertAdapterEpoch(request, entryMetaEpoch);
    if (catalog instanceof Response) throw new Error(`Cloud field discovery failed (${catalog.status})`);
    customFields = (catalog.fields ?? []).filter((field) => field.is_custom).map((field) => ({
      id: field.id,
      type: deps.customFieldType(field.sql_type),
    }));
  }

  const phase1Cols: readonly string[] = isUnfiltered ? SHIELDING_UNIFIED_COLUMNS : SHIELDING_PHASE1_COLUMNS;
  let activeCols: readonly string[] | null = [...phase1Cols];
  return deps.withAnalyticalQueue(async () => {
    try {
      deps.assertAdapterEpoch(request, entryMetaEpoch);
      const shieldByPrid = new Map<string, Array<{ pop: string; ottfbUs: number | null }>>();
      const edgeIntervals: TimeInterval[] = [];
      for (const iv of partial?.intervals ?? [{ startMs, endMs }]) {
        let minShieldTs = Infinity;
        let maxShieldTs = -Infinity;
        const collectShields = async (loaded: DuckDBReadContext, chunk: RangeChunkInfo) => {
          loaded.assertCurrent();
          deps.assertAdapterEpoch(request, entryMetaEpoch);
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
            projection: { columns: [...phase1Cols], requireAnyColumns: ["prid"] },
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
          const phase2Cols = isUnfiltered
            ? [...SHIELDING_UNIFIED_COLUMNS]
            : filterCols === null
              ? null
              : [...new Set([...SHIELDING_PHASE2_BASE_COLUMNS, ...whereCols, ...filterCols])];
          activeCols = phase2Cols;
          const rowGroupFilters = deps.extractRowGroupFilters(params);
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
              deps.assertAdapterEpoch(request, entryMetaEpoch);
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
      const responseBody = path === "/api/network/bundle"
        ? networkBundle(healthPayload, null, null, null)
        : healthPayload;
      return deps.jsonResponse(responseBody, request);
    } catch (error) {
      if (error instanceof CloudBudgetError) {
        throw networkBudgetError(error, ["shielding"], activeCols);
      }
      throw error;
    }
  });
}

export async function dispatchNetwork(
  ctx: {
    request: Request;
    pathname: string;
    searchParams: URLSearchParams;
    method: string;
    read: DuckDBReadContext | undefined;
    runChunked?: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>;
    chunkColumns?: readonly string[] | null;
  },
  deps: Pick<NetworkAdapterDeps, "jsonResponse" | "loadServiceRollupFlags" | "parseRequestParams">,
): Promise<Response> {
  const { request, pathname, searchParams, method, read, runChunked, chunkColumns } = ctx;
  const params = await deps.parseRequestParams(request, searchParams, method);
  const netServiceId =
    typeof params.service_id === "string" && params.service_id ? params.service_id : undefined;
  const netFlags =
    typeof params.edge_only === "boolean"
      ? {}
      : await deps.loadServiceRollupFlags(netServiceId, request.signal);
  const enrichedParams = {
    ...params,
    ...(typeof netFlags.edge_only === "boolean" && typeof params.edge_only !== "boolean"
      ? { edge_only: netFlags.edge_only }
      : {}),
    signal: request.signal,
  } as NetworkQueryParams;
  try {
    const data = runChunked
      ? await handleNetworkRequestChunked(pathname, enrichedParams, runChunked)
      : await handleNetworkRequest(pathname, {
          ...enrichedParams,
          engine: read,
        });
    return deps.jsonResponse(data, request);
  } catch (error) {
    if (error instanceof CloudBudgetError && runChunked) {
      throw networkBudgetError(
        error,
        networkScans(pathname, params.sections),
        chunkColumns ?? null,
      );
    }
    throw error;
  }
}
