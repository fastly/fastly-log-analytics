import { streamCloudRange, type EnsureCloudRangeOptions, type RangeChunkInfo } from "./chunk-runner";
import type { DuckDBReadContext } from "./dashboard/duckdb";
import { wholeReadLimits, type RowGroupFilterPredicate } from "./dashboard/parquet-projection";
import { browserSource } from "./dashboard/sources";
import type { CustomField } from "./dashboard/summaries";
import { explicitBodyOrHeaderServiceId, readRequestParams } from "./query-params";
import { CloudBudgetError, ensureCloudRange, scopedFetchJson } from "./range-loader";
import {
  handleSessionsDetail,
  handleSessionsList,
  handleSessionsListChunked,
  openSessionToken,
  sessionsDetailColumns,
  sessionsListColumns,
  type SessionDetailRequest,
  type SessionsListRequest,
} from "./sessions";
import {
  handleSessionsListFromSegments,
  isSessionSegmentsEligible,
  type SessionSegmentsDeps,
} from "./sessions-segments";
import {
  sessionsLoadFrom,
  type SessionsRangeLoader,
  type SessionsRangeStreamer,
} from "./sessions-window";
import type { ProductRole } from "@/types/product-role";

export { openSessionToken };

export type SessionsChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};

export interface SessionsAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  extractRowGroupFilters: (params: Record<string, unknown>) => RowGroupFilterPredicate[];
  jsonResponse: (body: unknown, request: Request, debugQuery?: undefined, status?: number) => Response;
  parseRequestParams: (
    request: Request,
    searchParams: URLSearchParams,
    method: string,
  ) => Promise<Record<string, unknown>>;
  resolveRequestMaskIpsAndRole: (
    request: Request,
    params: Record<string, unknown>,
  ) => { maskIps: boolean; role: ProductRole };
  chunkedScans: WeakMap<Request, SessionsChunkedScanPlan>;
  runChunkedPlan: (
    plan: SessionsChunkedScanPlan,
    signal: AbortSignal,
    onChunk: (read: DuckDBReadContext, chunk?: RangeChunkInfo) => Promise<void>,
    extra?: { newestFirst?: boolean; shouldStop?: () => boolean },
  ) => Promise<void>;
}

type SessionRangeLimits = {
  maxBytes?: number;
};

type SessionScan = {
  loadedFromMs: number;
  loadRange: SessionsRangeLoader;
  streamRange: SessionsRangeStreamer;
  createLoadRange: (limits?: SessionRangeLimits) => SessionsRangeLoader;
  createStreamRange: (limits?: SessionRangeLimits) => SessionsRangeStreamer;
  fullStart: string;
  fullEnd: string;
  segmentDeps?: SessionSegmentsDeps;
  deferredInitialLoad?: () => Promise<DuckDBReadContext>;
};

const sessionScans = new WeakMap<Request, SessionScan>();

export function shouldUseSessionSegments(
  pathname: string,
  params: Record<string, unknown>,
): boolean {
  return pathname === "/api/sessions" && isSessionSegmentsEligible(params);
}

export function copySessionScan(from: Request, to: Request): void {
  const scan = sessionScans.get(from);
  if (scan) sessionScans.set(to, scan);
}

export function isSessionsListPath(pathname: string): boolean {
  return pathname === "/api/sessions";
}

export function sessionsScanColumns(
  pathname: string,
  params: Record<string, unknown>,
): string[] | null {
  if (pathname === "/api/sessions") {
    return sessionsListColumns(params.filters, params.sort_by, params.custom_filters);
  }
  if (pathname === "/api/sessions/detail") {
    return sessionsDetailColumns();
  }
  return null;
}

export function sessionsInitialFrom(
  pathname: string,
  params: Record<string, unknown>,
  scanStartMs: number,
  endMs: number,
): number {
  return pathname === "/api/sessions"
    ? sessionsLoadFrom(params, scanStartMs, endMs)
    : scanStartMs;
}

export function sessionsProjectionExtras(
  pathname: string,
): { preferWholeUpToBytes?: number } {
  return pathname === "/api/sessions" && wholeReadLimits.closedHourUpToBytes > 0
    ? { preferWholeUpToBytes: wholeReadLimits.closedHourUpToBytes }
    : {};
}

export interface AttachSessionScanContext {
  request: Request;
  pathname: string;
  sessionsFrom: number;
  scanStart: string;
  scanEnd: string;
  decodedServiceId: string | undefined;
  customFields: CustomField[];
  rowGroupFilters: readonly RowGroupFilterPredicate[];
  entryMetaEpoch: number;
  deferRawInitial?: boolean;
  initialColumns?: string[] | null;
}

export function attachSessionScan(
  prepared: Request,
  ctx: AttachSessionScanContext,
  deps: Pick<SessionsAdapterDeps, "assertAdapterEpoch">,
): void {
  if (ctx.pathname !== "/api/sessions") return;
  const buildEnsureOptions = (
    columns: readonly string[] | null,
    maxBytes?: number,
  ): EnsureCloudRangeOptions => ({
    serviceId: ctx.decodedServiceId,
    customFields: ctx.customFields,
    ...(maxBytes !== undefined ? { maxBytes } : {}),
    ...(columns
      ? {
          projection: {
            columns: [...columns],
            ...sessionsProjectionExtras(ctx.pathname),
            ...(maxBytes !== undefined ? { maxBytes } : {}),
            ...(ctx.rowGroupFilters.length ? { filters: [...ctx.rowGroupFilters] } : {}),
          },
        }
      : {}),
  });
  const loadSessionsIso = async (
    fromIso: string,
    toIso: string,
    columns: readonly string[] | null,
    maxBytes?: number,
  ) => {
    deps.assertAdapterEpoch(ctx.request, ctx.entryMetaEpoch);
    return ensureCloudRange(
      fromIso,
      toIso,
      ctx.request.signal,
      ["request"],
      buildEnsureOptions(columns, maxBytes),
    );
  };
  const createLoadRange = (limits?: SessionRangeLimits): SessionsRangeLoader =>
    async (fromMs, toMs, columns) => {
      const loaded = await loadSessionsIso(
        new Date(fromMs).toISOString(),
        new Date(toMs).toISOString(),
        columns,
        limits?.maxBytes,
      );
      return {
        runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], ctx.request.signal),
        release: () => loaded.release?.(),
        presentColumns: () => loaded.getPresentColumns(),
      };
    };
  const createStreamRange = (limits?: SessionRangeLimits): SessionsRangeStreamer =>
    async (fromMs, toMs, columns, onChunk, options) => {
      deps.assertAdapterEpoch(ctx.request, ctx.entryMetaEpoch);
      await streamCloudRange(
        new Date(fromMs).toISOString(),
        new Date(toMs).toISOString(),
        ctx.request.signal,
        ["request"],
        buildEnsureOptions(columns, limits?.maxBytes),
        async (loaded) => {
          await onChunk({
            runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], ctx.request.signal),
            presentColumns: () => loaded.getPresentColumns(),
            release: () => loaded.release?.(),
          });
        },
        options?.initialSplit ? { initialSplit: true } : undefined,
      );
    };
  const defaultLoadRange = createLoadRange();
  const defaultStreamRange = createStreamRange();
  const fileSource = browserSource("").withOptions({ serviceId: ctx.decodedServiceId });
  const segmentDeps: SessionSegmentsDeps = {
    fetchJson: scopedFetchJson(ctx.decodedServiceId),
    fetchFile: (key, signal) => fileSource.fetchFile(key, signal),
    loadRawRange: defaultLoadRange,
    streamRawRange: defaultStreamRange,
  };
  sessionScans.set(prepared, {
    loadedFromMs: ctx.sessionsFrom,
    fullStart: ctx.scanStart,
    fullEnd: ctx.scanEnd,
    segmentDeps: ctx.deferRawInitial ? segmentDeps : undefined,
    deferredInitialLoad: ctx.deferRawInitial
      ? () => loadSessionsIso(
          ctx.sessionsFrom > Date.parse(ctx.scanStart)
            ? new Date(ctx.sessionsFrom).toISOString()
            : ctx.scanStart,
          ctx.scanEnd,
          ctx.initialColumns ?? null,
        )
      : undefined,
    loadRange: defaultLoadRange,
    streamRange: defaultStreamRange,
    createLoadRange,
    createStreamRange,
  });
}

export async function validateSessionsDetailToken(
  request: Request,
  entryMetaEpoch: number,
  deps: Pick<SessionsAdapterDeps, "assertAdapterEpoch" | "jsonResponse">,
): Promise<Response | null> {
  const params = await readRequestParams(request);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const explicitSid = explicitBodyOrHeaderServiceId(request, params);
  if (
    typeof params.session_token === "string" &&
    params.session_token.length > 0 &&
    !openSessionToken(params.session_token, explicitSid)
  ) {
    return deps.jsonResponse(
      { detail: { error: "session_token_invalid", message: "Invalid or malformed session token." } },
      request,
      undefined,
      400,
    );
  }
  return null;
}

export interface SessionsDispatchContext {
  request: Request;
  pathname: string;
  searchParams: URLSearchParams;
  method: string;
  read?: DuckDBReadContext;
  executeSql: (
    sql: string,
    params?: readonly unknown[],
    signal?: AbortSignal,
  ) => Promise<Record<string, unknown>[]>;
  getPresentColumns: (
    keys?: readonly string[],
    signal?: AbortSignal,
  ) => Promise<Set<string>>;
}

export async function dispatchSessionsRequest(
  ctx: SessionsDispatchContext,
  deps: SessionsAdapterDeps,
): Promise<Response | null> {
  const { request, pathname, searchParams, method, read, executeSql, getPresentColumns } = ctx;

  if (pathname === "/api/sessions" && method === "POST") {
    const params = await deps.parseRequestParams(request, searchParams, method);
    const { maskIps, role } = deps.resolveRequestMaskIpsAndRole(request, params);
    const serviceId = String(params.service_id ?? "default");
    const sessScan = sessionScans.get(request);
    const chunkPlan = deps.chunkedScans.get(request);
    const planMaxBytes = chunkPlan
      ? Math.min(
          chunkPlan.options?.maxBytes ?? Number.POSITIVE_INFINITY,
          chunkPlan.options?.projection?.maxBytes ?? Number.POSITIVE_INFINITY,
        )
      : Number.POSITIVE_INFINITY;
    const activeRangeLimits: SessionRangeLimits | undefined = Number.isFinite(planMaxBytes)
      ? { maxBytes: planMaxBytes }
      : undefined;
    const sessCtx = {
      serviceId,
      signal: request.signal,
      maskIps,
      role,
      customColumnTypes: read?.getCustomColumnTypes(),
      ...sessScan,
      ...(sessScan && activeRangeLimits
        ? {
            loadRange: sessScan.createLoadRange(activeRangeLimits),
            streamRange: sessScan.createStreamRange(activeRangeLimits),
          }
        : {}),
    };
    if (sessScan?.segmentDeps && !chunkPlan) {
      const segRes = await handleSessionsListFromSegments(
        params as unknown as SessionsListRequest,
        sessCtx,
        sessScan.segmentDeps,
      );
      if (segRes) return deps.jsonResponse(segRes.body, request, undefined, segRes.status);
    }
    if (chunkPlan) {
      const res = await handleSessionsListChunked(
        params as unknown as SessionsListRequest,
        sessCtx,
        (onChunk, extra) => deps.runChunkedPlan(chunkPlan, request.signal, onChunk, extra),
      );
      return deps.jsonResponse(res.body, request, undefined, res.status);
    }
    let activeRead: DuckDBReadContext | undefined;
    try {
      let activeExec = executeSql;
      let activeCols = getPresentColumns;
      if (sessScan?.deferredInitialLoad) {
        activeRead = await sessScan.deferredInitialLoad();
        activeExec = (sql, p, s) => activeRead!.executeSql(sql, p, s);
        activeCols = () => activeRead!.getPresentColumns();
      }
      const cols = await activeCols(undefined, request.signal);
      const res = await handleSessionsList(
        params as unknown as SessionsListRequest,
        {
          ...sessCtx,
          availableColumns: cols && cols.size > 0 ? cols : undefined,
          runSql: (sql) => activeExec(sql, [], request.signal),
        },
      );
      return deps.jsonResponse(res.body, request, undefined, res.status);
    } catch (error) {
      if (!(error instanceof CloudBudgetError) || !sessScan) throw error;
      const listCols = sessionsListColumns(params.filters, params.sort_by, params.custom_filters);
      const rgFilters = listCols ? deps.extractRowGroupFilters(params) : [];
      const res = await handleSessionsListChunked(
        params as unknown as SessionsListRequest,
        sessCtx,
        async (onChunk, extra) => {
          await streamCloudRange(
            sessScan.fullStart,
            sessScan.fullEnd,
            request.signal,
            ["request"],
            {
              serviceId: serviceId === "default" ? undefined : serviceId,
              ...(listCols
                ? {
                    projection: {
                      columns: listCols,
                      ...sessionsProjectionExtras(pathname),
                      ...(rgFilters.length ? { filters: rgFilters } : {}),
                    },
                  }
                : {}),
            },
            async (chunkRead, chunk) => onChunk(chunkRead, chunk),
            extra,
          );
        },
      );
      return deps.jsonResponse(res.body, request, undefined, res.status);
    } finally {
      activeRead?.release?.();
    }
  }

  if (pathname === "/api/sessions/detail" && method === "POST") {
    const params = await deps.parseRequestParams(request, searchParams, method);
    const { maskIps, role } = deps.resolveRequestMaskIpsAndRole(request, params);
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
    return deps.jsonResponse(res.body, request, undefined, res.status);
  }

  return null;
}
