import { abortError } from "./abort";
import { streamCloudRange } from "./chunk-runner";
import { duckSqlString, type DuckDBReadContext } from "./dashboard/duckdb";
import { currentStoreMetaEpoch } from "./dashboard/file-store";
import type { Manifest } from "./dashboard/manifest";
import { redactQueryRowsForPii } from "./query";
import { serviceScopeSql } from "./query-params";
import { CloudBudgetError } from "./range-loader";
import { UnsupportedRumFilterError, type RumQueryParams } from "./rum";
import {
  cloudRumAnalytics,
  cloudRumAnalyticsChunked,
  cloudRumLiveEvents,
  cloudRumLiveEventsChunked,
  cloudRumRequestLog,
  cloudRumRequestLogChunked,
  cloudRumWaterfall,
  EdgeSidRestrictedError,
  queryRumResourceTimingsChunked,
} from "./rum-wire";

const RUM_REQUEST_EDGE_COLUMNS = ["timestamp", "ts_ms", "service_id", "rid", "elapsed", "asn"] as const;

type RumLiveEventsScan = {
  windowFrom: number | null;
  fullStart: string;
  fullEnd: string;
  widen: () => Promise<{ read: DuckDBReadContext; windowFrom: number | null }>;
};

const rumRequestEdgesScans = new WeakMap<Request, NonNullable<RumQueryParams["loadRequestEdges"]>>();
const rumLiveEventsScans = new WeakMap<Request, RumLiveEventsScan>();

export function copyRumRequestEdgesScan(from: Request, to: Request): void {
  const scan = rumRequestEdgesScans.get(from);
  if (scan) rumRequestEdgesScans.set(to, scan);
}

export interface RumAdapterDeps {
  decodeUriStrict: (raw: string) => string;
  jsonResponse: (body: unknown, request: Request, debugQuery?: undefined, status?: number) => Response;
  parseRequestParams: (
    request: Request,
    searchParams: URLSearchParams,
    method: string,
  ) => Promise<Record<string, unknown>>;
  resolveRequestMaskIpsAndRole: (
    request: Request,
    params: Record<string, unknown>,
  ) => { maskIps: boolean };
  withAnalyticalQueue: <T>(work: () => Promise<T>) => Promise<T>;
}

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
    // Always: without it every request in the range comes back, which the browser's result budget refuses.
    `rid IN (${uniqueRids.map(duckSqlString).join(", ")})`,
  ];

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

export async function enrichRumRollupResourceTimings(
  start: string,
  end: string,
  params: Record<string, unknown>,
  serviceId: string | undefined,
  signal: AbortSignal,
  entryMetaEpoch: number,
  deps: Pick<RumAdapterDeps, "withAnalyticalQueue">,
  prefetchedManifest?: { dataset: string; from: string; to: string; manifest: Manifest },
) {
  return deps.withAnalyticalQueue(async () => {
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
    return timings;
  });
}

export function attachRumScans(
  prepared: Request,
  opts: {
    pathname: string;
    decodedServiceId: string | undefined;
    signal: AbortSignal;
    entryMetaEpoch: number;
    firstRumLiveWindow: string | null;
    hasChunkPlan: boolean;
    scanStart: string;
    scanEnd: string;
    queryWindow: (step: number) => string | null;
    loadRange: (wider: boolean, from?: string) => Promise<DuckDBReadContext>;
  },
): void {
  const {
    pathname,
    decodedServiceId,
    signal,
    entryMetaEpoch,
    firstRumLiveWindow,
    hasChunkPlan,
    scanStart,
    scanEnd,
    queryWindow,
    loadRange,
  } = opts;
  if (pathname.endsWith("/rum/analytics")) {
    rumRequestEdgesScans.set(prepared, (fromMs, toMs, rids) =>
      loadRumRequestEdges(fromMs, toMs, rids, decodedServiceId, signal, entryMetaEpoch));
  }
  if (pathname.endsWith("/rum/live-events") && firstRumLiveWindow !== null && !hasChunkPlan) {
    let rumStep = 0;
    rumLiveEventsScans.set(prepared, {
      windowFrom: Date.parse(firstRumLiveWindow),
      fullStart: scanStart,
      fullEnd: scanEnd,
      widen: async () => {
        const nextFrom = queryWindow(++rumStep);
        assertEpochSignal(signal, entryMetaEpoch);
        return {
          read: await loadRange(false, nextFrom ?? scanStart),
          windowFrom: nextFrom === null ? null : Date.parse(nextFrom),
        };
      },
    });
  }
}

export async function dispatchRumRequest(
  ctx: {
    request: Request;
    pathname: string;
    searchParams: URLSearchParams;
    method: string;
    serviceIdRaw: string;
    read: DuckDBReadContext | undefined;
    runChunked?: (
      onChunk: (read: DuckDBReadContext) => Promise<void>,
      extra?: { newestFirst?: boolean; shouldStop?: () => boolean },
    ) => Promise<void>;
  },
  deps: Pick<
    RumAdapterDeps,
    "decodeUriStrict" | "jsonResponse" | "parseRequestParams" | "resolveRequestMaskIpsAndRole"
  >,
): Promise<Response> {
  const { request, pathname, searchParams, method, serviceIdRaw, read, runChunked } = ctx;
  const params = await deps.parseRequestParams(request, searchParams, method);
  const { maskIps } = deps.resolveRequestMaskIpsAndRole(request, params);
  const serviceId = deps.decodeUriStrict(serviceIdRaw);
  const rumParams = {
    ...params,
    service_id: serviceId,
    maskIps,
    signal: request.signal,
    engine: read,
  } as RumQueryParams & { req_id?: string; timestamp?: string };
  try {
    if (pathname.endsWith("/request-log")) {
      const res = runChunked
        ? await cloudRumRequestLogChunked(
            rumParams,
            (onChunk, shouldStop) => runChunked(onChunk, { shouldStop }),
          )
        : await cloudRumRequestLog(rumParams);
      if (res.found && res.request && maskIps) {
        res.request = redactQueryRowsForPii([res.request], true)[0];
      }
      return deps.jsonResponse(res, request);
    }
    if (pathname.endsWith("/waterfall")) {
      try {
        const res = await cloudRumWaterfall({ ...rumParams, maskIps });
        return deps.jsonResponse(res, request);
      } catch (err) {
        if (err instanceof EdgeSidRestrictedError) {
          return deps.jsonResponse(
            { detail: { error: "edge_sid_restricted", message: err.message } },
            request,
            undefined,
            403,
          );
        }
        throw err;
      }
    }
    let data: unknown;
    if (pathname.endsWith("/analytics")) {
      data = runChunked
        ? await cloudRumAnalyticsChunked(
            { ...rumParams, maskIps, loadRequestEdges: rumRequestEdgesScans.get(request) },
            (onChunk) => runChunked(onChunk),
          )
        : await cloudRumAnalytics({ ...rumParams, maskIps, loadRequestEdges: rumRequestEdgesScans.get(request) });
    } else if (runChunked) {
      data = await cloudRumLiveEventsChunked(
        { ...rumParams, maskIps },
        (onChunk, shouldStop) => runChunked(onChunk, { newestFirst: true, shouldStop }),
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
    return deps.jsonResponse(data, request);
  } catch (error) {
    if (!(error instanceof UnsupportedRumFilterError)) throw error;
    return deps.jsonResponse({
      detail: { error: "rum_filters_unsupported", message: error.message },
    }, request, undefined, 400);
  }
}
