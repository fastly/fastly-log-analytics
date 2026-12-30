import type { EnsureCloudRangeOptions } from "./chunk-runner";
import type { DuckDBReadContext } from "./dashboard/duckdb";
import type { RowGroupFilterPredicate } from "./dashboard/parquet-projection";
import type { CustomField } from "./dashboard/summaries";
import { isNativeCloudRoute } from "./native-routes";
import { type CloudBudgetError, ensureCloudRange } from "./range-loader";
import { cloudScoringControlBridge } from "./scoring-bridge";
import {
  CLOUD_SCORING_SCAN_ROUTES,
  cloudScoringPreflight,
  cloudScoringRead,
  invalidateScoringLabelsCache,
  queryCloudScoringChunked,
  scoringRequiredAnyColumns,
  scoringScanColumns,
  type ScoringRangeLoader,
} from "./scoring-reads";

export { invalidateScoringLabelsCache, scoringRequiredAnyColumns, scoringScanColumns };

export type ScoringChunkedScanPlan = {
  from: string;
  to: string;
  datasets: readonly string[];
  options: EnsureCloudRangeOptions;
  initialError: CloudBudgetError;
  initialSplit?: boolean;
};

export interface ScoringAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  controlRoomPrivacy: (request: Request) => { maskIps: boolean; isNoPiiRole: boolean };
  decodeUriStrict: (raw: string) => string;
  jsonResponse: (body: unknown, request: Request, debugQuery?: undefined, status?: number) => Response;
  unsupportedCloudEndpoint: (request: Request) => Response;
  chunkedScans: WeakMap<Request, ScoringChunkedScanPlan>;
  runChunkedPlan: (
    plan: ScoringChunkedScanPlan,
    signal: AbortSignal,
    onChunk: (read: DuckDBReadContext) => Promise<void>,
  ) => Promise<void>;
}

const scoringScans = new WeakMap<Request, ScoringRangeLoader>();

export function copyScoringScan(from: Request, to: Request): void {
  const scan = scoringScans.get(from);
  if (scan) scoringScans.set(to, scan);
}

export function isScoringPath(pathname: string): boolean {
  return /\/scoring\//.test(pathname);
}

export function isScoringControlPath(pathname: string): boolean {
  return /^\/api\/services\/[^/]+\/scoring\//.test(pathname);
}

export function scoringRouteFromPath(pathname: string): string | undefined {
  return pathname.match(/^\/api\/services\/[^/]+\/scoring\/(.+)$/)?.[1];
}

export function isScoringScanRoute(subPath: string): boolean {
  return CLOUD_SCORING_SCAN_ROUTES.has(subPath) || /^sessions\/[^/]+\/events$/.test(subPath);
}

// Match defaultFooterProbeBytes (256 KiB at >=300 KiB) so <=512 KiB compacts avoid >50% footer probes.
const SCORING_WHOLE_FIRST_MAX_BYTES = 512 * 1024;

export function scoringProjectionExtras(
  requireAnyColumns: readonly string[],
): { requireAnyColumns?: string[]; preferWholeUpToBytes?: number } {
  return requireAnyColumns.length > 0
    ? {
        requireAnyColumns: [...requireAnyColumns],
        preferWholeUpToBytes: SCORING_WHOLE_FIRST_MAX_BYTES,
      }
    : {};
}

export interface AttachScoringScanContext {
  request: Request;
  pathname: string;
  decodedServiceId: string | undefined;
  customFields: CustomField[];
  scoringRequireAny: readonly string[];
  rowGroupFilters: readonly RowGroupFilterPredicate[];
  entryMetaEpoch: number;
}

export function attachScoringScan(
  prepared: Request,
  ctx: AttachScoringScanContext,
  deps: Pick<ScoringAdapterDeps, "assertAdapterEpoch">,
): void {
  if (!/^\/api\/services\/[^/]+\/scoring\/(?:analytics|top-flagged)$/.test(ctx.pathname)) return;
  scoringScans.set(prepared, async (fromMs, toMs, columns, rowGroupFilters) => {
    deps.assertAdapterEpoch(ctx.request, ctx.entryMetaEpoch);
    const combinedFilters = rowGroupFilters?.length
      ? [...ctx.rowGroupFilters, ...rowGroupFilters]
      : ctx.rowGroupFilters;
    const loaded = await ensureCloudRange(
      new Date(fromMs).toISOString(),
      new Date(toMs).toISOString(),
      ctx.request.signal,
      ["request"],
      {
        serviceId: ctx.decodedServiceId,
        customFields: ctx.customFields,
        ...(columns
          ? {
              projection: {
                columns: [...columns],
                ...scoringProjectionExtras(ctx.scoringRequireAny),
                ...(combinedFilters.length ? { filters: [...combinedFilters] } : {}),
              },
            }
          : {}),
      },
    );
    return {
      runSql: (sql) => loaded.executeSql<Record<string, unknown>>(sql, [], ctx.request.signal),
      release: () => loaded.release?.(),
      presentColumns: () => loaded.getPresentColumns(),
    };
  });
}

export async function dispatchScoringControlRequest(
  request: Request,
  path: string,
  entryMetaEpoch: number,
  deps: Pick<
    ScoringAdapterDeps,
    "assertAdapterEpoch" | "controlRoomPrivacy" | "decodeUriStrict" | "jsonResponse" | "unsupportedCloudEndpoint"
  >,
): Promise<Response | null> {
  const matrixVersionsMatch = path.match(/^\/api\/services\/([^/]+)\/scoring\/matrix-versions$/);
  if (matrixVersionsMatch && request.method === "GET") {
    const sid = deps.decodeUriStrict(matrixVersionsMatch[1]);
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
    return deps.jsonResponse(
      {
        versions,
        current_version: data.current_version ?? data.active_version ?? null,
      },
      request,
    );
  }

  const matrixRestoreMatch = path.match(/^\/api\/services\/([^/]+)\/scoring\/matrix-versions\/([^/]+)\/restore$/);
  if (matrixRestoreMatch && request.method === "POST") {
    const sid = deps.decodeUriStrict(matrixRestoreMatch[1]);
    const version = deps.decodeUriStrict(matrixRestoreMatch[2]);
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
    return deps.jsonResponse(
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

  const control = await cloudScoringControlBridge(request);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  if (control) return control;
  if (isNativeCloudRoute(request.method, path)) return null;
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  const response = await cloudScoringRead(request, { maskIps: deps.controlRoomPrivacy(request).maskIps });
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  return response ?? deps.unsupportedCloudEndpoint(request);
}

export async function preflightScoringScan(
  request: Request,
  entryMetaEpoch: number,
  deps: Pick<ScoringAdapterDeps, "assertAdapterEpoch">,
): Promise<Response | null> {
  const shortCircuit = await cloudScoringPreflight(request);
  deps.assertAdapterEpoch(request, entryMetaEpoch);
  return shortCircuit;
}

export async function dispatchScoringRead(
  targetReq: Request,
  path: string,
  deps: Pick<ScoringAdapterDeps, "chunkedScans" | "controlRoomPrivacy" | "jsonResponse" | "runChunkedPlan">,
): Promise<Response | null> {
  const activeChunkPlan = deps.chunkedScans.get(targetReq);
  const scoringRouteName = scoringRouteFromPath(path);
  if (activeChunkPlan && scoringRouteName) {
    return deps.jsonResponse(
      await queryCloudScoringChunked(
        targetReq,
        scoringRouteName,
        (onChunk) => deps.runChunkedPlan(activeChunkPlan, targetReq.signal, onChunk),
        { loadRange: scoringScans.get(targetReq), maskIps: deps.controlRoomPrivacy(targetReq).maskIps },
      ),
      targetReq,
    );
  }
  return cloudScoringRead(targetReq, {
    loadRange: scoringScans.get(targetReq),
    maskIps: deps.controlRoomPrivacy(targetReq).maskIps,
  });
}
