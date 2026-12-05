import { analyticsFiltersToSql } from "./query-params";
import { parseEpochMs } from "./engine-utils";
import { IP_PII_COLUMNS, SESSION_PII_COLUMNS, scrubIpText } from "./query";
import { ExpiredDuckDBReadError, isFatalDuckDBError } from "./dashboard/duckdb-bindings";
import { FIELD_DUCKDB_TYPES, type DuckDBColumnType, type DuckDBReadContext } from "./dashboard/duckdb";
import { GENERATED_VIRTUAL_CSV_COLUMNS, GENERATED_VIRTUAL_FIELD_IDS } from "../generated/catalogMeta.generated";

export type BubbleUpRequest = {
  dimensions?: string[];
  maskIps?: boolean;
  start_time?: string | number;
  end_time?: string | number;
  baseline_start_time?: string | number;
  baseline_end_time?: string | number;
  filters?: Parameters<typeof analyticsFiltersToSql>[0];
  custom_filters?: Parameters<typeof analyticsFiltersToSql>[2];
};

function isPiiFilterKey(rawKey: string): boolean {
  const lower = rawKey.trim().toLowerCase();
  const stripped = lower.replace(/^(?:xfilter_|filter_|_cf_)/, "").replace(/_\d+$/, "");
  return (
    IP_PII_COLUMNS.has(lower) ||
    IP_PII_COLUMNS.has(stripped) ||
    SESSION_PII_COLUMNS.has(lower) ||
    SESSION_PII_COLUMNS.has(stripped)
  );
}

function stripPiiFilters(
  filters: BubbleUpRequest["filters"],
): BubbleUpRequest["filters"] {
  let source: unknown = filters;
  if (typeof source === "string") {
    const trimmed = source.trim();
    if (!trimmed) return {};
    try {
      source = JSON.parse(trimmed);
    } catch {
      return {};
    }
  }
  if (!source || typeof source !== "object" || Array.isArray(source)) {
    return {};
  }
  const out: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(source)) {
    if (!isPiiFilterKey(key)) {
      out[key] = entry;
    }
  }
  return out as BubbleUpRequest["filters"];
}

export async function bubbleupCloud(
  req: BubbleUpRequest,
  executeSql: (sql: string, params?: unknown[], signal?: AbortSignal) => Promise<Record<string, unknown>[]>,
  getPresentColumns: (keys?: readonly string[]) => Promise<Set<string>>,
  signal?: AbortSignal,
  customTypes?: ReadonlyMap<string, DuckDBColumnType>,
) {
  return bubbleupCloudChunked(
    req,
    async (onChunk) => {
      await onChunk({
        executeSql: (sql: string, params?: readonly unknown[], s?: AbortSignal) =>
          executeSql(sql, params as unknown[], s),
        getPresentColumns: (keys?: readonly string[]) => getPresentColumns(keys),
        getCustomColumnTypes: () => customTypes ?? new Map<string, DuckDBColumnType>(),
      } as unknown as DuckDBReadContext);
    },
    signal,
    true,
    customTypes,
  );
}

const VIRTUAL_CSV_BACKING = GENERATED_VIRTUAL_CSV_COLUMNS as Readonly<Record<string, string>>;
const VIRTUAL_FIELD_SET = new Set<string>(
  GENERATED_VIRTUAL_FIELD_IDS.filter((id) => !(id in VIRTUAL_CSV_BACKING)),
);
export const DEFAULT_BUBBLEUP_DIMS = [
  "status", "cache", "pop", "country", "asn", "method", "proto",
  "host", "resp_header_content_encoding", "url",
] as const;

export async function bubbleupCloudChunked(
  req: BubbleUpRequest,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  signal?: AbortSignal,
  singleChunk = false,
  customTypes?: ReadonlyMap<string, DuckDBColumnType>,
) {
  const allowedDims = new Set<string>([
    ...Object.keys(FIELD_DUCKDB_TYPES).filter((f) => !VIRTUAL_FIELD_SET.has(f)),
    ...Object.keys(VIRTUAL_CSV_BACKING),
    "client_ip",
    "edge_sid",
    ...(customTypes ? customTypes.keys() : []),
  ]);

  let dims = (req.dimensions as string[]) || [...DEFAULT_BUBBLEUP_DIMS];

  if (req.maskIps !== true && !req.dimensions) {
    dims = [...dims, "client_ip", "edge_sid"];
  }

  dims = dims.filter((d) => allowedDims.has(d) && !(req.maskIps === true && isPiiFilterKey(d)));

  const dbCols = new Map<string, string>();
  for (const d of dims) {
    if (d === "url") {
      dbCols.set(d, "split_part(url, '?', 1)");
    } else if (d === "client_ip") {
      dbCols.set(d, "ip");
    } else if (d in VIRTUAL_CSV_BACKING) {
      dbCols.set(d, VIRTUAL_CSV_BACKING[d]);
    } else {
      dbCols.set(d, d);
    }
  }

  const effectiveFilters = req.maskIps === true ? stripPiiFilters(req.filters) : req.filters;
  const effectiveCustomFilters = req.maskIps === true
    ? stripPiiFilters(req.custom_filters) as BubbleUpRequest["custom_filters"]
    : req.custom_filters;
  const filterSql = analyticsFiltersToSql(effectiveFilters || {}, customTypes, effectiveCustomFilters);
  const effWhere = filterSql ? ` AND ${filterSql}` : "";

  const selStart = parseEpochMs(req.start_time) ?? 0;
  const selEnd = parseEpochMs(req.end_time) ?? 0;
  const baseStart = parseEpochMs(req.baseline_start_time) ?? 0;
  const baseEnd = parseEpochMs(req.baseline_end_time) ?? 0;

  const totalSql = `
    SELECT
      SUM(CASE WHEN ts_ms >= ? AND ts_ms < ? THEN 1 ELSE 0 END) AS sel_total,
      SUM(CASE WHEN ts_ms >= ? AND ts_ms < ? THEN 1 ELSE 0 END) AS base_total
    FROM requests
    WHERE ((ts_ms >= ? AND ts_ms < ?) OR (ts_ms >= ? AND ts_ms < ?))
    ${effWhere}
  `;
  const totalParams = [
    selStart, selEnd,
    baseStart, baseEnd,
    selStart, selEnd,
    baseStart, baseEnd,
  ];

  let selTotal = 0;
  let baseTotal = 0;
  const mergedByDim = new Map<string, Map<string, { cSel: number; cBase: number }>>();

  await streamChunks(async (read) => {
    const totRows = await read.executeSql<Record<string, unknown>>(totalSql, totalParams, signal);
    const chunkSelTotal = Number(totRows[0]?.sel_total || 0);
    const chunkBaseTotal = Number(totRows[0]?.base_total || 0);
    selTotal += chunkSelTotal;
    baseTotal += chunkBaseTotal;
    if (chunkSelTotal === 0 && chunkBaseTotal === 0) return;

    const presentCols = await read.getPresentColumns(undefined);
    for (const d of dims) {
      const colName = VIRTUAL_CSV_BACKING[d] ?? (d === "url" ? "url" : d === "client_ip" ? "ip" : d);
      if (!presentCols.has(colName)) continue;

      const colExpr = dbCols.get(d);
      const isCsvSplit = d in VIRTUAL_CSV_BACKING;
      const havingClause = singleChunk && !isCsvSplit ? "\n      HAVING c_sel >= 5 OR c_base >= 5" : "";
      const sql = `
      SELECT
        CAST(${colExpr} AS VARCHAR) AS val,
        SUM(CASE WHEN ts_ms >= ? AND ts_ms < ? THEN 1 ELSE 0 END) AS c_sel,
        SUM(CASE WHEN ts_ms >= ? AND ts_ms < ? THEN 1 ELSE 0 END) AS c_base
      FROM requests
      WHERE ((ts_ms >= ? AND ts_ms < ?) OR (ts_ms >= ? AND ts_ms < ?))
      AND ${colExpr} IS NOT NULL AND CAST(${colExpr} AS VARCHAR) != ''
      ${effWhere}
      GROUP BY 1${havingClause}
    `;

      try {
        const rows = await read.executeSql<Record<string, unknown>>(sql, totalParams, signal);
        let merged = mergedByDim.get(d);
        if (!merged) {
          merged = new Map();
          mergedByDim.set(d, merged);
        }
        for (const r of rows) {
          if (r.val == null) continue;
          const rawVal = String(r.val);
          if (!rawVal) continue;
          const cSel = Number(r.c_sel || 0);
          const cBase = Number(r.c_base || 0);
          const tokens = isCsvSplit
            ? rawVal.split(",").map((part) => part.trim()).filter(Boolean)
            : [req.maskIps === true ? scrubIpText(rawVal) : rawVal];
          for (const val of tokens) {
            const prev = merged.get(val);
            if (prev) {
              prev.cSel += cSel;
              prev.cBase += cBase;
            } else {
              merged.set(val, { cSel, cBase });
            }
          }
        }
      } catch (e) {
        if (
          signal?.aborted ||
          e instanceof ExpiredDuckDBReadError ||
          isFatalDuckDBError(e)
        ) {
          throw e;
        }
      }
    }
  });

  if (selTotal === 0 && baseTotal === 0) {
    return { dimensions: [] };
  }

  const resDims = [];
  for (const d of dims) {
    const merged = mergedByDim.get(d);
    if (!merged) continue;

    let selValsCount = 0;
    for (const entry of merged.values()) {
      if (entry.cSel > 0) selValsCount += 1;
    }
    const uniqueRatio = selTotal > 0 ? selValsCount / selTotal : 0;

    const parsedVals = [];
    let divergence = 0;

    for (const [val, { cSel, cBase }] of merged.entries()) {
      if (cSel < 5 && cBase < 5) continue;
      const selShare = selTotal > 0 ? cSel / selTotal : 0;
      const baseShare = baseTotal > 0 ? cBase / baseTotal : 0;
      const delta = Math.abs(selShare - baseShare);
      const lift = selShare / Math.max(baseShare, 0.001);

      divergence += 0.5 * delta;

      parsedVals.push({
        value: val,
        sel_share: selShare,
        base_share: baseShare,
        delta,
        lift,
      });
    }

    if (parsedVals.length > 0) {
      parsedVals.sort((a, b) => b.delta - a.delta);
      resDims.push({
        dimension: d,
        divergence,
        unique_ratio: uniqueRatio,
        values: parsedVals.slice(0, 50),
      });
    }
  }

  resDims.sort((a, b) => {
    const aValid = a.unique_ratio <= 0.90 ? 1 : 0;
    const bValid = b.unique_ratio <= 0.90 ? 1 : 0;
    if (aValid !== bValid) return bValid - aValid;
    return b.divergence - a.divergence;
  });

  return { dimensions: resDims };
}
