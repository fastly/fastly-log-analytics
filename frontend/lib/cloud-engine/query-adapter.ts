import { compilePipeToDuckDBSql } from "../pipe-compiler";
import { getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import { CUSTOM_DUCKDB_TYPES, type CustomField } from "./dashboard/summaries";
import {
  executeCloudQuery,
  getQueryPresets,
  planCloudQueryScan,
  type CloudQueryScanPlan,
  type QueryRequest,
} from "./query";
import { queryOrHeaderServiceId } from "./query-params";
import {
  CloudBudgetError,
  ensureCloudRange,
  formatBudgetAmount,
} from "./range-loader";
import type { ProductRole } from "@/types/product-role";

const QUERY_TABLES = ["logs", "requests", "client_vitals", "client_errors"];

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

export interface QueryServiceFlags {
  active_log_field_ids?: string[];
  edge_only?: boolean;
  cmcd_available?: boolean;
}

export interface QueryAdapterDeps {
  assertAdapterEpoch: (request: Request, entryMetaEpoch: number) => void;
  jsonResponse: (
    body: unknown,
    request: Request,
    debugQuery?: undefined,
    status?: number,
  ) => Response;
  loadServiceRollupFlags: (
    serviceId: string | undefined,
    signal: AbortSignal,
  ) => Promise<QueryServiceFlags>;
  parseRequestParams: (
    request: Request,
    searchParams: URLSearchParams,
    method: string,
  ) => Promise<Record<string, unknown>>;
  resolveRequestMaskIpsAndRole: (
    request: Request,
    params: Record<string, unknown>,
  ) => { maskIps: boolean; role: ProductRole };
}

export interface QueryDispatchContext {
  request: Request;
  pathname: string;
  searchParams: URLSearchParams;
  method: string;
  executeSql: (
    sql: string,
    params?: readonly unknown[],
    signal?: AbortSignal,
  ) => Promise<Record<string, unknown>[]>;
}

export interface PreparedCloudQueryScan {
  plan: CloudQueryScanPlan;
  firstQueryWindow: string | null;
  loadQuery: (from: string) => Promise<DuckDBReadContext>;
  attachScan: (prepared: Request) => void;
}

export interface PrepareCloudQueryScanContext {
  request: Request;
  pathname: string;
  params: Record<string, unknown>;
  rum: boolean;
  dataset: unknown;
  decodedServiceId: string | undefined;
  customFields: readonly CustomField[];
  scanStart: string;
  scanEnd: string;
  entryMetaEpoch: number;
  runSql: (sql: string) => Promise<Record<string, unknown>[]>;
  queryWindow: (step: number) => string | null;
}

function queryBudgetError(error: CloudBudgetError, columns: readonly string[] | null): CloudBudgetError {
  const { detail } = error;
  if (!detail) return error;
  const reads = detail.unit === "files" ? `${formatBudgetAmount(detail.unit, detail.needed)} of log data`
    : `${formatBudgetAmount(detail.unit, detail.needed)} of log data (${columns ? `columns: ${columns.join(", ")}` : "every column"})`;
  return new CloudBudgetError(`Cloud query over this time range needs ${reads} but the browser scan budget is ${
    formatBudgetAmount(detail.unit, detail.limit)}; choose a shorter time range${detail.unit === "bytes" ? " or select fewer columns" : ""}`, detail);
}

export function compileQueryPipeSql(
  pipe: string,
  dataset: unknown,
  customFields: readonly CustomField[] = [],
): string {
  const customNumericCols = new Set<string>([
    ...customFields.filter((field) => field.type === "number" || field.type === "bigint").map((field) => field.id),
    ...[...getDuckDBEngine().getCustomColumnTypes().entries()]
      .filter(([, colType]) => colType === "BIGINT" || colType === "DOUBLE")
      .map(([colName]) => colName),
  ]);
  return compilePipeToDuckDBSql(
    pipe,
    dataset === "client_vitals" || dataset === "client_errors" ? String(dataset) : "requests",
    customNumericCols,
  );
}

export async function prepareCloudQueryScan(
  ctx: PrepareCloudQueryScanContext,
  deps: Pick<QueryAdapterDeps, "assertAdapterEpoch">,
): Promise<PreparedCloudQueryScan | null> {
  if (ctx.pathname !== "/api/query" && ctx.pathname !== "/api/query/pipe") {
    return null;
  }
  const queryPlan = await planCloudQueryScan(ctx.params as unknown as QueryRequest, {
    tableName: ctx.rum ? String(ctx.dataset) : "requests",
    allowedTables: QUERY_TABLES,
    customColumns: Object.fromEntries(
      ctx.customFields.map((field) => [field.id, CUSTOM_DUCKDB_TYPES[field.type]]),
    ),
    runSql: ctx.runSql,
    signal: ctx.request.signal,
  });
  const loadQuery = async (from: string) => {
    deps.assertAdapterEpoch(ctx.request, ctx.entryMetaEpoch);
    return ensureCloudRange(from, ctx.scanEnd, ctx.request.signal, ctx.rum ? ["rum"] : ["request"], {
      serviceId: ctx.decodedServiceId,
      customFields: [...ctx.customFields],
      ...(queryPlan.columns && !ctx.rum ? { projection: { columns: queryPlan.columns } } : {}),
    }).catch((error: unknown) => {
      throw error instanceof CloudBudgetError
        ? queryBudgetError(error, ctx.rum ? null : queryPlan.columns ?? null)
        : error;
    });
  };
  const firstQueryWindow = queryPlan.newestFirst ? ctx.queryWindow(0) : null;
  const attachScan = (prepared: Request) => {
    let step = 0;
    queryScans.set(prepared, {
      plan: queryPlan,
      windowFrom: firstQueryWindow === null ? null : Date.parse(firstQueryWindow),
      widen: async () => {
        const from = ctx.queryWindow(++step);
        return {
          read: await loadQuery(from ?? ctx.scanStart),
          windowFrom: from === null ? null : Date.parse(from),
        };
      },
    });
  };
  return {
    plan: queryPlan,
    firstQueryWindow,
    loadQuery,
    attachScan,
  };
}

export async function dispatchQueryRequest(
  ctx: QueryDispatchContext,
  deps: QueryAdapterDeps,
): Promise<Response | null> {
  const { request, pathname, searchParams, method, executeSql } = ctx;

  if (pathname === "/api/presets" && method === "GET") {
    const serviceId = queryOrHeaderServiceId(request, searchParams) ?? undefined;
    const fields = await deps.loadServiceRollupFlags(serviceId, request.signal);
    return deps.jsonResponse(getQueryPresets(serviceId, "logs", fields.active_log_field_ids), request);
  }

  if ((pathname === "/api/query" || pathname === "/api/query/pipe") && method === "POST") {
    const params = await deps.parseRequestParams(request, searchParams, method);
    if (pathname === "/api/query/pipe" && typeof params.pipe === "string" && !params.sql) {
      params.sql = compileQueryPipeSql(params.pipe, params.dataset);
    }
    const { maskIps, role } = deps.resolveRequestMaskIpsAndRole(request, params);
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
          return deps.jsonResponse(res.body, request, undefined, res.status);
        }
        const next = await scan.widen();
        wider.push(next.read);
        windowFrom = next.windowFrom;
      }
    } finally {
      for (const read of wider) read.release?.();
    }
  }

  return null;
}
