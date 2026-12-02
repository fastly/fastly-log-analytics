import { loadAsnNames } from "./asn-names";
import { DEFAULT_POP_GEO } from "@/lib/popGeo";
import { getDuckDBEngine, duckSqlString, type DuckDBReadContext } from "./dashboard/duckdb";
import { Hll } from "./dashboard/hll";
import { TDigest } from "./dashboard/tdigest";
import { decodePct, parseEpochMs, roundTo } from "./engine-utils";
import { formatAsnLabel } from "./performance";
import { redactQueryRowsForPii, scrubIpText } from "./query";
import {
  buildRumWhere,
  classifyCwvRating,
  CWV_THRESHOLDS,
  queryRumLiveEvents,
  rumRowWeightExpr,
  type RumQueryParams,
} from "./rum";
import { queryRumWireFromRollup, type RumRollupSource } from "./rum-rollup";

const BEACON_IDENTITY = `coalesce(nullif(request_event_id, ''),
  CASE WHEN coalesce(client_id, '') <> ''
    THEN client_id || '_' || round(ts_ms / 1000.0)::BIGINT::VARCHAR
    ELSE event_id END)`;
const PAGE_VITALS = `coalesce(metric_name, '') <> 'ttlb'`;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;
const MAX_PADDED_TREND_BUCKETS = 2000;

export async function cloudRumUsage(params: RumQueryParams, classARate: number) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const where = buildRumWhere(params);
  const errorWhere = buildRumWhere(params, "client_errors");
  const rows = await engine.executeSql<Record<string, unknown>>(`WITH events AS (
    SELECT ts_ms, ${BEACON_IDENTITY} AS beacon_id FROM client_vitals WHERE ${where} AND ${PAGE_VITALS}
    UNION ALL SELECT ts_ms, ${BEACON_IDENTITY} AS beacon_id FROM client_errors WHERE ${errorWhere}
  ) SELECT strftime(epoch_ms(ts_ms), '%Y-%m-%d') AS date, COUNT(DISTINCT beacon_id)::BIGINT AS beacons FROM events GROUP BY 1 ORDER BY 1`, [], params.signal);
  const data = rows.map((row) => {
    const beacons = Number(row.beacons);
    return {
      date: String(row.date),
      beacon_count: beacons,
      estimated_class_a_ops: beacons,
      estimated_cost_usd: roundTo(beacons / 1000 * classARate, 6),
    };
  });
  const total = data.reduce((sum, row) => sum + row.beacon_count, 0);
  const days = (Date.parse(String(params.end_time)) - Date.parse(String(params.start_time))) / 86400000;
  return {
    data,
    total_beacons: total,
    total_estimated_class_a: total,
    total_estimated_cost_usd: roundTo(total / 1000 * classARate, 6),
    class_a_rate_per_1k: classARate,
    average_beacons_per_day: days > 0 ? roundTo(total / days, 2) : 0,
    note: "Estimated from processed RUM beacon identities, not raw delivery receipts. One FOS Class A operation is estimated per beacon; these operations are included in total FOS usage.",
  };
}

export async function cloudRumUsageChunked(
  params: RumQueryParams,
  classARate: number,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
) {
  const byDate = new Map<string, Hll>();
  await streamChunks(async (engine) => {
    const where = buildRumWhere(params);
    const errorWhere = buildRumWhere(params, "client_errors");
    const rows = await engine.executeSql<Record<string, unknown>>(`WITH events AS (
      SELECT ts_ms, ${BEACON_IDENTITY} AS beacon_id FROM client_vitals WHERE ${where} AND ${PAGE_VITALS}
      UNION ALL SELECT ts_ms, ${BEACON_IDENTITY} AS beacon_id FROM client_errors WHERE ${errorWhere}
    ) SELECT DISTINCT strftime(epoch_ms(ts_ms), '%Y-%m-%d') AS date, beacon_id FROM events`, [], params.signal);
    for (const r of rows) {
      const date = String(r.date ?? "");
      const id = r.beacon_id == null ? "" : String(r.beacon_id);
      if (!date || !id) continue;
      let hll = byDate.get(date);
      if (!hll) { hll = new Hll(); byDate.set(date, hll); }
      hll.add(id);
    }
  });
  const data = [...byDate.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([date, hll]) => {
    const beacons = Math.round(hll.count());
    return {
      date,
      beacon_count: beacons,
      estimated_class_a_ops: beacons,
      estimated_cost_usd: roundTo(beacons / 1000 * classARate, 6),
    };
  });
  const total = data.reduce((sum, row) => sum + row.beacon_count, 0);
  const days = (Date.parse(String(params.end_time)) - Date.parse(String(params.start_time))) / 86400000;
  return {
    data,
    total_beacons: total,
    total_estimated_class_a: total,
    total_estimated_cost_usd: roundTo(total / 1000 * classARate, 6),
    class_a_rate_per_1k: classARate,
    average_beacons_per_day: days > 0 ? roundTo(total / days, 2) : 0,
    note: "Estimated from processed RUM beacon identities, not raw delivery receipts. One FOS Class A operation is estimated per beacon; these operations are included in total FOS usage.",
  };
}

export interface RumResourceLatencyItem {
  requests: number;
  avg: number;
  p50: number;
  p95: number;
  p99: number;
  matched_requests: number;
  edge_avg: number | null;
  edge_p50: number | null;
  edge_p95: number | null;
  edge_p99: number | null;
}

export interface RumSlowestUrlRow extends RumResourceLatencyItem {
  url: string;
}

export interface RumSlowestNetworkRow extends RumResourceLatencyItem {
  asn: string;
  label: string;
}

function shapeResourceLatency(row: Record<string, unknown>): RumResourceLatencyItem {
  const opt = (key: string) => {
    const raw = row[key];
    if (raw == null) return null;
    const n = Number(raw);
    return Number.isFinite(n) ? roundTo(n, 2) : null;
  };
  return {
    requests: Number(row.requests ?? 0),
    avg: opt("avg_ms") ?? 0,
    p50: opt("p50_ms") ?? 0,
    p95: opt("p95_ms") ?? 0,
    p99: opt("p99_ms") ?? 0,
    matched_requests: Number(row.matched_requests ?? 0),
    edge_avg: opt("edge_avg_ms"),
    edge_p50: opt("edge_p50_ms"),
    edge_p95: opt("edge_p95_ms"),
    edge_p99: opt("edge_p99_ms"),
  };
}

export async function queryRumResourceTimings(params: RumQueryParams): Promise<{
  slowest_urls: RumSlowestUrlRow[];
  slowest_networks: RumSlowestNetworkRow[];
  capped?: boolean;
}> {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const vitalsWeight = await rumRowWeightExpr(engine, "client_vitals", params.signal);
  const ttlbWhere = `${buildRumWhere(params, "client_vitals", { includeTtlb: true })} AND metric_name = 'ttlb'`;
  const reqServiceClause = params.service_id
    ? `service_id = ${duckSqlString(String(params.service_id))}`
    : "1=1";
  const reqWindowClauses = [reqServiceClause, "rid IS NOT NULL", "rid != ''"];
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  if (startMs != null) reqWindowClauses.push(`ts_ms >= ${Math.floor(startMs) - 600_000}`);
  if (endMs != null) reqWindowClauses.push(`ts_ms < ${Math.ceil(endMs) + 600_000}`);

  const runTtlbQueries = async (
    withReqJoin: boolean,
    matchedEdges?: Map<string, { edgeMs: number | null; asn: number | null }>,
  ) => {
    let reqCte = `req_edge AS (SELECT NULL::VARCHAR AS rid, NULL::DOUBLE AS edge_ms, NULL::BIGINT AS req_asn WHERE FALSE)`;
    if (matchedEdges) {
      if (matchedEdges.size > 0) {
        const valueRows = [...matchedEdges.entries()].map(([rid, edge]) => {
          const edgeMsSql =
            edge.edgeMs != null && Number.isFinite(edge.edgeMs)
              ? `${Number(edge.edgeMs)}::DOUBLE`
              : "NULL::DOUBLE";
          const asnSql =
            edge.asn != null && Number.isFinite(edge.asn)
              ? `${Math.trunc(Number(edge.asn))}::BIGINT`
              : "NULL::BIGINT";
          return `(${duckSqlString(rid)}, ${edgeMsSql}, ${asnSql})`;
        });
        reqCte = `req_edge AS (
          SELECT * FROM (VALUES ${valueRows.join(", ")}) AS t(rid, edge_ms, req_asn)
        )`;
      }
    } else if (withReqJoin) {
      reqCte = `req_edge AS (
          SELECT rid, AVG(TRY_CAST(elapsed AS DOUBLE) / 1000.0) AS edge_ms, ANY_VALUE(asn) AS req_asn
          FROM requests
          WHERE ${reqWindowClauses.join(" AND ")}
          GROUP BY rid
        )`;
    }
    const aggCols = `
      coalesce(round(sum(v.w)), 0)::BIGINT AS requests,
      avg(v.metric_value)::DOUBLE AS avg_ms,
      quantile_cont(v.metric_value, 0.5)::DOUBLE AS p50_ms,
      quantile_cont(v.metric_value, 0.95)::DOUBLE AS p95_ms,
      quantile_cont(v.metric_value, 0.99)::DOUBLE AS p99_ms,
      coalesce(round(sum(v.w) FILTER (WHERE r.edge_ms IS NOT NULL)), 0)::BIGINT AS matched_requests,
      (avg(r.edge_ms) FILTER (WHERE r.edge_ms IS NOT NULL))::DOUBLE AS edge_avg_ms,
      (quantile_cont(r.edge_ms, 0.5) FILTER (WHERE r.edge_ms IS NOT NULL))::DOUBLE AS edge_p50_ms,
      (quantile_cont(r.edge_ms, 0.95) FILTER (WHERE r.edge_ms IS NOT NULL))::DOUBLE AS edge_p95_ms,
      (quantile_cont(r.edge_ms, 0.99) FILTER (WHERE r.edge_ms IS NOT NULL))::DOUBLE AS edge_p99_ms
    `;
    const urlSql = `WITH ttlb_rows AS (
      SELECT coalesce(nullif(req_id, ''), request_event_id) AS rid, resource_url, metric_value, ${vitalsWeight.weight} AS w
      FROM client_vitals
      WHERE ${ttlbWhere} AND resource_url IS NOT NULL AND resource_url != ''
    ), ${reqCte}
    SELECT v.resource_url AS url, ${aggCols}
    FROM ttlb_rows v LEFT JOIN req_edge r ON v.rid IS NOT NULL AND v.rid != '' AND r.rid = v.rid
    GROUP BY 1
    ORDER BY p99_ms DESC NULLS LAST, p95_ms DESC NULLS LAST, requests DESC
    LIMIT 20`;
    const netSql = `WITH ttlb_rows AS (
      SELECT coalesce(nullif(req_id, ''), request_event_id) AS rid, asn, metric_value, ${vitalsWeight.weight} AS w
      FROM client_vitals
      WHERE ${ttlbWhere}
    ), ${reqCte}, joined AS (
      SELECT coalesce(nullif(v.asn, 0), r.req_asn) AS asn_val, v.metric_value, v.w, r.edge_ms
      FROM ttlb_rows v LEFT JOIN req_edge r ON v.rid IS NOT NULL AND v.rid != '' AND r.rid = v.rid
    )
    SELECT asn_val AS asn_key,
      coalesce(round(sum(w)), 0)::BIGINT AS requests,
      avg(metric_value)::DOUBLE AS avg_ms,
      quantile_cont(metric_value, 0.5)::DOUBLE AS p50_ms,
      quantile_cont(metric_value, 0.95)::DOUBLE AS p95_ms,
      quantile_cont(metric_value, 0.99)::DOUBLE AS p99_ms,
      coalesce(round(sum(w) FILTER (WHERE edge_ms IS NOT NULL)), 0)::BIGINT AS matched_requests,
      (avg(edge_ms) FILTER (WHERE edge_ms IS NOT NULL))::DOUBLE AS edge_avg_ms,
      (quantile_cont(edge_ms, 0.5) FILTER (WHERE edge_ms IS NOT NULL))::DOUBLE AS edge_p50_ms,
      (quantile_cont(edge_ms, 0.95) FILTER (WHERE edge_ms IS NOT NULL))::DOUBLE AS edge_p95_ms,
      (quantile_cont(edge_ms, 0.99) FILTER (WHERE edge_ms IS NOT NULL))::DOUBLE AS edge_p99_ms
    FROM joined
    WHERE asn_val IS NOT NULL AND asn_val > 0
    GROUP BY 1
    ORDER BY p99_ms DESC NULLS LAST, p95_ms DESC NULLS LAST, requests DESC
    LIMIT 20`;
    return Promise.all([
      engine.executeSql<Record<string, unknown>>(urlSql, [], params.signal),
      engine.executeSql<Record<string, unknown>>(netSql, [], params.signal),
    ]);
  };

  let urlRows: Record<string, unknown>[] = [];
  let netRows: Record<string, unknown>[] = [];
  let capped = false;
  if (params.loadRequestEdges) {
    const boundsRows = await engine.executeSql<{ min_ts: number | null; max_ts: number | null }>(
      `SELECT MIN(ts_ms) AS min_ts, MAX(ts_ms) AS max_ts FROM client_vitals WHERE ${ttlbWhere}`,
      [],
      params.signal,
    );
    const minTs = boundsRows[0]?.min_ts != null ? Number(boundsRows[0].min_ts) : NaN;
    const maxTs = boundsRows[0]?.max_ts != null ? Number(boundsRows[0].max_ts) : NaN;
    if (!Number.isFinite(minTs) || !Number.isFinite(maxTs)) {
      return { slowest_urls: [], slowest_networks: [] };
    }
    const ridRows = await engine.executeSql<{ rid: string }>(
      `SELECT DISTINCT coalesce(nullif(req_id, ''), nullif(request_event_id, '')) AS rid
       FROM client_vitals
       WHERE ${ttlbWhere}
         AND coalesce(nullif(req_id, ''), nullif(request_event_id, '')) IS NOT NULL
         AND coalesce(nullif(req_id, ''), nullif(request_event_id, '')) != ''
       LIMIT 10000`,
      [],
      params.signal,
    );
    if (ridRows.length >= 10000) capped = true;
    const rids = ridRows.map((r) => String(r.rid)).filter(Boolean);
    let matchedEdges = new Map<string, { edgeMs: number | null; asn: number | null }>();
    if (rids.length > 0) {
      matchedEdges = await params.loadRequestEdges(
        Math.floor(minTs) - 600_000,
        Math.ceil(maxTs) + 600_000,
        rids,
      );
    }
    [urlRows, netRows] = await runTtlbQueries(true, matchedEdges);
  } else {
    [urlRows, netRows] = await runTtlbQueries(true);
  }

  await loadAsnNames().catch(() => {});
  const slowest_urls: RumSlowestUrlRow[] = urlRows
    .filter((r) => typeof r.url === "string" && r.url.length > 0)
    .map((row) => ({
      url: decodePct(String(row.url)),
      ...shapeResourceLatency(row),
    }));
  const slowest_networks: RumSlowestNetworkRow[] = netRows
    .map((row) => {
      const asnNum = row.asn_key != null ? String(Math.trunc(Number(row.asn_key))) : "";
      if (!asnNum || asnNum === "0") return null;
      return {
        asn: `AS${asnNum}`,
        label: formatAsnLabel(asnNum),
        ...shapeResourceLatency(row),
      };
    })
    .filter((row): row is RumSlowestNetworkRow => row !== null);

  return { slowest_urls, slowest_networks, ...(capped ? { capped: true } : {}) };
}

export async function queryRumResourceTimingsChunked(
  params: RumQueryParams,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
): Promise<{
  slowest_urls: RumSlowestUrlRow[];
  slowest_networks: RumSlowestNetworkRow[];
  capped?: boolean;
}> {
  type ResourceAcc = {
    reqs: number; sumMs: number; digest: TDigest;
    matchedReqs: number; edgeSumMs: number; edgeDigest: TDigest;
  };
  const emptyAcc = (): ResourceAcc => ({
    reqs: 0, sumMs: 0, digest: new TDigest(), matchedReqs: 0, edgeSumMs: 0, edgeDigest: new TDigest(),
  });
  const byUrl = new Map<string, ResourceAcc>();
  const byAsn = new Map<string, ResourceAcc>();
  let capped = false;

  await streamChunks(async (engine) => {
    const vitalsWeight = await rumRowWeightExpr(engine, "client_vitals", params.signal);
    const ttlbWhere = `${buildRumWhere(params, "client_vitals", { includeTtlb: true })} AND metric_name = 'ttlb'`;
    let matchedEdges = new Map<string, { edgeMs: number | null; asn: number | null }>();
    if (params.loadRequestEdges) {
      const boundsRows = await engine.executeSql<{ min_ts: number | null; max_ts: number | null }>(
        `SELECT MIN(ts_ms) AS min_ts, MAX(ts_ms) AS max_ts FROM client_vitals WHERE ${ttlbWhere}`,
        [], params.signal,
      );
      const minTs = boundsRows[0]?.min_ts != null ? Number(boundsRows[0].min_ts) : NaN;
      const maxTs = boundsRows[0]?.max_ts != null ? Number(boundsRows[0].max_ts) : NaN;
      if (!Number.isFinite(minTs) || !Number.isFinite(maxTs)) return;
      const ridRows = await engine.executeSql<{ rid: string }>(
        `SELECT DISTINCT coalesce(nullif(req_id, ''), nullif(request_event_id, '')) AS rid
         FROM client_vitals WHERE ${ttlbWhere}
           AND coalesce(nullif(req_id, ''), nullif(request_event_id, '')) IS NOT NULL
           AND coalesce(nullif(req_id, ''), nullif(request_event_id, '')) != ''
         LIMIT 10000`,
        [], params.signal,
      );
      if (ridRows.length >= 10000) capped = true;
      const rids = ridRows.map((r) => String(r.rid)).filter(Boolean);
      if (rids.length > 0) {
        matchedEdges = await params.loadRequestEdges(Math.floor(minTs) - 600_000, Math.ceil(maxTs) + 600_000, rids);
      }
    }
    const reqCte = matchedEdges.size > 0
      ? `req_edge AS (SELECT * FROM (VALUES ${[...matchedEdges.entries()].map(([rid, edge]) =>
          `(${duckSqlString(rid)}, ${edge.edgeMs != null && Number.isFinite(edge.edgeMs) ? `${Number(edge.edgeMs)}::DOUBLE` : "NULL::DOUBLE"}, ${edge.asn != null && Number.isFinite(edge.asn) ? `${Math.trunc(Number(edge.asn))}::BIGINT` : "NULL::BIGINT"})`).join(", ")}) AS t(rid, edge_ms, req_asn))`
      : params.loadRequestEdges
        ? `req_edge AS (SELECT NULL::VARCHAR AS rid, NULL::DOUBLE AS edge_ms, NULL::BIGINT AS req_asn WHERE FALSE)`
        : `req_edge AS (SELECT rid, AVG(TRY_CAST(elapsed AS DOUBLE) / 1000.0) AS edge_ms, ANY_VALUE(asn) AS req_asn FROM requests WHERE ${params.service_id ? `service_id = ${duckSqlString(String(params.service_id))}` : "1=1"} AND rid IS NOT NULL AND rid != '' GROUP BY rid)`;

    const urlRows = await engine.executeSql<Record<string, unknown>>(
      `WITH ttlb_rows AS (
        SELECT coalesce(nullif(req_id, ''), request_event_id) AS rid, resource_url, metric_value, ${vitalsWeight.weight} AS w
        FROM client_vitals WHERE ${ttlbWhere} AND resource_url IS NOT NULL AND resource_url != ''
      ), ${reqCte}
      SELECT v.resource_url AS url,
        coalesce(round(sum(v.w)), 0)::BIGINT AS requests,
        sum(v.metric_value * v.w)::DOUBLE AS sum_ms,
        MIN(v.metric_value)::DOUBLE AS min_v,
        QUANTILE_CONT(v.metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS qs,
        MAX(v.metric_value)::DOUBLE AS max_v,
        coalesce(round(sum(v.w) FILTER (WHERE r.edge_ms IS NOT NULL)), 0)::BIGINT AS matched_requests,
        sum(r.edge_ms * v.w) FILTER (WHERE r.edge_ms IS NOT NULL)::DOUBLE AS edge_sum_ms,
        MIN(r.edge_ms) FILTER (WHERE r.edge_ms IS NOT NULL)::DOUBLE AS edge_min,
        QUANTILE_CONT(r.edge_ms, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE r.edge_ms IS NOT NULL) AS edge_qs,
        MAX(r.edge_ms) FILTER (WHERE r.edge_ms IS NOT NULL)::DOUBLE AS edge_max
      FROM ttlb_rows v LEFT JOIN req_edge r ON v.rid IS NOT NULL AND v.rid != '' AND r.rid = v.rid
      GROUP BY 1`, [], params.signal,
    );
    const netRows = await engine.executeSql<Record<string, unknown>>(
      `WITH ttlb_rows AS (
        SELECT coalesce(nullif(req_id, ''), request_event_id) AS rid, asn, metric_value, ${vitalsWeight.weight} AS w
        FROM client_vitals WHERE ${ttlbWhere}
      ), ${reqCte}, joined AS (
        SELECT coalesce(nullif(v.asn, 0), r.req_asn) AS asn_key, v.metric_value, v.w, r.edge_ms
        FROM ttlb_rows v LEFT JOIN req_edge r ON v.rid IS NOT NULL AND v.rid != '' AND r.rid = v.rid
      )
      SELECT asn_key,
        coalesce(round(sum(w)), 0)::BIGINT AS requests,
        sum(metric_value * w)::DOUBLE AS sum_ms,
        MIN(metric_value)::DOUBLE AS min_v,
        QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS qs,
        MAX(metric_value)::DOUBLE AS max_v,
        coalesce(round(sum(w) FILTER (WHERE edge_ms IS NOT NULL)), 0)::BIGINT AS matched_requests,
        sum(edge_ms * w) FILTER (WHERE edge_ms IS NOT NULL)::DOUBLE AS edge_sum_ms,
        MIN(edge_ms) FILTER (WHERE edge_ms IS NOT NULL)::DOUBLE AS edge_min,
        QUANTILE_CONT(edge_ms, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE edge_ms IS NOT NULL) AS edge_qs,
        MAX(edge_ms) FILTER (WHERE edge_ms IS NOT NULL)::DOUBLE AS edge_max
      FROM joined WHERE asn_key IS NOT NULL AND asn_key > 0 GROUP BY 1`, [], params.signal,
    );
    const addRows = (rows: Record<string, unknown>[], map: Map<string, ResourceAcc>) => {
      for (const r of rows) {
        const k = String(r.url ?? r.asn_key ?? r.k ?? "");
        const n = Number(r.requests ?? 0);
        if (!k || n <= 0) continue;
        const cur = map.get(k) ?? emptyAcc();
        cur.reqs += n;
        cur.sumMs += r.sum_ms != null ? Number(r.sum_ms) : Number(r.avg_ms ?? 0) * n;
        const qs = r.qs as unknown[] | undefined;
        cur.digest.addQuantileSummary({
          count: n, min: r.min_v != null ? Number(r.min_v) : null,
          p10: qs?.[0] != null ? Number(qs[0]) : null, p25: qs?.[1] != null ? Number(qs[1]) : null,
          p50: qs?.[2] != null ? Number(qs[2]) : (r.p50_ms != null ? Number(r.p50_ms) : null),
          p75: qs?.[3] != null ? Number(qs[3]) : null,
          p90: qs?.[4] != null ? Number(qs[4]) : null,
          p95: qs?.[5] != null ? Number(qs[5]) : (r.p95_ms != null ? Number(r.p95_ms) : null),
          p99: qs?.[6] != null ? Number(qs[6]) : (r.p99_ms != null ? Number(r.p99_ms) : null),
          max: r.max_v != null ? Number(r.max_v) : null,
        });
        const mn = Number(r.matched_requests ?? 0);
        if (mn > 0) {
          cur.matchedReqs += mn;
          cur.edgeSumMs += r.edge_sum_ms != null ? Number(r.edge_sum_ms) : Number(r.edge_avg_ms ?? 0) * mn;
          const eqs = r.edge_qs as unknown[] | undefined;
          cur.edgeDigest.addQuantileSummary({
            count: mn, min: r.edge_min != null ? Number(r.edge_min) : null,
            p10: eqs?.[0] != null ? Number(eqs[0]) : null, p25: eqs?.[1] != null ? Number(eqs[1]) : null,
            p50: eqs?.[2] != null ? Number(eqs[2]) : (r.edge_p50_ms != null ? Number(r.edge_p50_ms) : null),
            p75: eqs?.[3] != null ? Number(eqs[3]) : null,
            p90: eqs?.[4] != null ? Number(eqs[4]) : null,
            p95: eqs?.[5] != null ? Number(eqs[5]) : (r.edge_p95_ms != null ? Number(r.edge_p95_ms) : null),
            p99: eqs?.[6] != null ? Number(eqs[6]) : (r.edge_p99_ms != null ? Number(r.edge_p99_ms) : null),
            max: r.edge_max != null ? Number(r.edge_max) : null,
          });
        }
        map.set(k, cur);
      }
    };
    addRows(urlRows, byUrl);
    addRows(netRows, byAsn);
  });

  await loadAsnNames().catch(() => {});
  const shapeAcc = (e: ResourceAcc): RumResourceLatencyItem => ({
    requests: e.reqs,
    avg: e.reqs > 0 ? roundTo(e.sumMs / e.reqs, 2) : 0,
    p50: roundTo(e.digest.quantile(0.5) ?? 0, 2),
    p95: roundTo(e.digest.quantile(0.95) ?? 0, 2),
    p99: roundTo(e.digest.quantile(0.99) ?? 0, 2),
    matched_requests: e.matchedReqs,
    edge_avg: e.matchedReqs > 0 ? roundTo(e.edgeSumMs / e.matchedReqs, 2) : null,
    edge_p50: e.matchedReqs > 0 ? roundTo(e.edgeDigest.quantile(0.5) ?? 0, 2) : null,
    edge_p95: e.matchedReqs > 0 ? roundTo(e.edgeDigest.quantile(0.95) ?? 0, 2) : null,
    edge_p99: e.matchedReqs > 0 ? roundTo(e.edgeDigest.quantile(0.99) ?? 0, 2) : null,
  });

  const slowest_urls: RumSlowestUrlRow[] = [...byUrl.entries()]
    .map(([url, e]) => ({ url: decodePct(url), ...shapeAcc(e) }))
    .sort((a, b) => b.p99 - a.p99 || b.p95 - a.p95 || b.requests - a.requests)
    .slice(0, 20);
  const slowest_networks: RumSlowestNetworkRow[] = [...byAsn.entries()]
    .map(([asnNum, e]) => ({ asn: `AS${asnNum}`, label: formatAsnLabel(asnNum), ...shapeAcc(e) }))
    .sort((a, b) => b.p99 - a.p99 || b.p95 - a.p95 || b.requests - a.requests)
    .slice(0, 20);

  return { slowest_urls, slowest_networks, ...(capped ? { capped: true } : {}) };
}

function redactRumAnalytics<
  T extends {
    worst_pages: Array<{ path: string }>;
    slowest_urls: Array<{ url?: unknown }>;
    errors: Array<{ message: string; file: string }>;
  },
>(analytics: T): T {
  return {
    ...analytics,
    worst_pages: analytics.worst_pages.map((p) => ({ ...p, path: scrubIpText(p.path) })),
    slowest_urls: analytics.slowest_urls.map((u) =>
      typeof u.url === "string" ? { ...u, url: scrubIpText(u.url) } : u,
    ),
    errors: analytics.errors.map((e) => ({
      ...e,
      message: scrubIpText(e.message),
      file: scrubIpText(e.file),
    })),
  };
}

export async function cloudRumAnalytics(
  params: RumQueryParams & { rollupSource?: RumRollupSource },
) {
  if (params.rollupSource) {
    const rolled = await queryRumWireFromRollup(params.rollupSource, params);
    if (rolled) return params.maskIps ? redactRumAnalytics(rolled) : rolled;
  }
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const [vitalsWeight, errorsWeight] = await Promise.all([
    rumRowWeightExpr(engine, "client_vitals", params.signal),
    rumRowWeightExpr(engine, "client_errors", params.signal),
  ]);
  const where = buildRumWhere(params);
  const errorWhere = buildRumWhere(params, "client_errors");
  const identity = BEACON_IDENTITY;
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  const hourly = startMs == null || endMs == null || (endMs - startMs) <= 48 * HOUR_MS;
  const stepMs = hourly ? HOUR_MS : DAY_MS;

  // MATERIALIZED: the vitals/errors views are one UNION ALL branch per parquet
  // file, and DuckDB keeps a hash table per branch for every GROUP BY / DISTINCT
  // below; a day of per-period files blew the memory limit without it.
  const events = `WITH events AS MATERIALIZED (
    SELECT ts_ms, ${identity} AS beacon_id, page_url, browser_name, os_name, device_type,
      metric_name, metric_value, FALSE AS is_error, ${vitalsWeight.weight} AS w
    FROM client_vitals WHERE ${where} AND ${PAGE_VITALS}
    UNION ALL SELECT ts_ms, ${identity}, page_url, browser_name, os_name, device_type,
      NULL, NULL, TRUE, ${errorsWeight.weight} AS w
    FROM client_errors WHERE ${errorWhere}
  )`;
  const counts = (await engine.executeSql<Record<string, unknown>>(`${events}, per_beacon AS (
    SELECT beacon_id,
      max(w) AS w_all,
      max(w) FILTER (WHERE NOT is_error AND NOT starts_with(coalesce(metric_name, ''), 'event_')) AS w_pv,
      max(w) FILTER (WHERE starts_with(coalesce(metric_name, ''), 'event_')) AS w_int,
      max(w) FILTER (WHERE is_error) AS w_err,
      bool_or(w > 1.0) AS sampled
    FROM events GROUP BY 1
  ) SELECT
    coalesce(round(sum(w_all)), 0)::BIGINT AS beacons,
    coalesce(round(sum(w_pv)), 0)::BIGINT AS pageviews,
    coalesce(round(sum(w_int)), 0)::BIGINT AS interactions,
    coalesce(round(sum(w_err)), 0)::BIGINT AS errors,
    coalesce(bool_or(sampled), FALSE) AS sampled
  FROM per_beacon`, [], params.signal))[0];

  const vitalRows = await engine.executeSql<Record<string, unknown>>(
    `SELECT upper(coalesce(metric_name, '')) AS metric_name,
      quantile_cont(metric_value, 0.75)::DOUBLE AS p75,
      sum(${vitalsWeight.weight})::DOUBLE AS total_w,
      sum(${vitalsWeight.weight}) FILTER (WHERE coalesce(nullif(lower(rating), ''), '') = 'good' OR (coalesce(nullif(rating, ''), '') = '' AND CASE upper(coalesce(metric_name, ''))
        WHEN 'LCP' THEN metric_value <= 2500
        WHEN 'CLS' THEN metric_value <= 0.1
        WHEN 'INP' THEN metric_value <= 200
        WHEN 'FCP' THEN metric_value <= 1800
        WHEN 'TTFB' THEN metric_value <= 800
        ELSE metric_value <= 2500 END))::DOUBLE AS good_w,
      sum(${vitalsWeight.weight}) FILTER (WHERE coalesce(nullif(lower(rating), ''), '') = 'poor' OR (coalesce(nullif(rating, ''), '') = '' AND CASE upper(coalesce(metric_name, ''))
        WHEN 'LCP' THEN metric_value > 4000
        WHEN 'CLS' THEN metric_value > 0.25
        WHEN 'INP' THEN metric_value > 500
        WHEN 'FCP' THEN metric_value > 3000
        WHEN 'TTFB' THEN metric_value > 1800
        ELSE metric_value > 4000 END))::DOUBLE AS poor_w
    FROM client_vitals
    WHERE ${where} AND ${PAGE_VITALS}
    GROUP BY 1`,
    [],
    params.signal,
  );

  const pages = await engine.executeSql<Record<string, unknown>>(`${events}, page_beacons AS (
    SELECT page_url, beacon_id,
      max(w) FILTER (WHERE NOT is_error) AS w_view,
      max(w) FILTER (WHERE is_error) AS w_err
    FROM events GROUP BY 1, 2
  ), page_w AS (
    SELECT page_url,
      coalesce(round(sum(w_view)), 0)::BIGINT AS views,
      coalesce(round(sum(w_err)), 0)::BIGINT AS errors
    FROM page_beacons GROUP BY 1 HAVING views > 0
  ), page_stats AS (
    SELECT page_url,
      avg(metric_value) FILTER (WHERE metric_name = 'page_load') AS avg_load_time,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp_p75,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'CLS') AS cls_p75
    FROM events WHERE NOT is_error GROUP BY 1
  )
  SELECT pw.page_url, pw.views, pw.errors, ps.avg_load_time, ps.lcp_p75, ps.cls_p75,
    pw.errors * 100.0 / nullif(pw.views + pw.errors, 0) AS error_rate
  FROM page_w pw LEFT JOIN page_stats ps USING (page_url)
  ORDER BY error_rate DESC NULLS LAST, ps.avg_load_time DESC NULLS LAST, pw.page_url LIMIT 5`, [], params.signal);

  const truthy = (v: unknown) => v === "1" || v === "true" || v === true;
  const { slowest_urls, slowest_networks, capped: resourceCapped } = truthy(
    (params as Record<string, unknown>).defer_resources,
  )
    ? { slowest_urls: [], slowest_networks: [], capped: false }
    : await queryRumResourceTimings({ ...params, engine });

  const environments = await engine.executeSql<Record<string, unknown>>(`${events}, env_beacons AS (
    SELECT kind, coalesce(nullif(name, ''), 'Unknown') AS name, beacon_id, max(w) AS w
    FROM events,
      LATERAL (VALUES ('browsers', browser_name), ('os', os_name), ('devices', device_type)) AS env(kind, name)
    WHERE NOT is_error
    GROUP BY 1, 2, 3
  ) SELECT kind, name, coalesce(round(sum(w)), 0)::BIGINT AS count FROM env_beacons GROUP BY 1, 2`, [], params.signal);

  const errorRows = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      coalesce(nullif(error_message, ''), nullif(message, ''), '') AS message,
      coalesce(nullif(filename, ''), nullif(source, ''), 'unknown.js') AS file,
      coalesce(lineno, 0)::BIGINT AS line,
      coalesce(colno, 0)::BIGINT AS col,
      coalesce(round(sum(${errorsWeight.weight})), 0)::BIGINT AS count
    FROM client_errors WHERE ${errorWhere}
    GROUP BY 1, 2, 3, 4
    ORDER BY count DESC, message, file, line, col
    LIMIT 3`,
    [],
    params.signal,
  );

  const trendRows = await engine.executeSql<Record<string, unknown>>(`${events}, bucket_beacons AS (
    SELECT (ts_ms // ${stepMs}) * ${stepMs} AS bucket, beacon_id,
      max(w) FILTER (WHERE NOT is_error) AS w_view,
      max(w) FILTER (WHERE NOT is_error AND NOT starts_with(coalesce(metric_name, ''), 'event_')) AS w_pv,
      max(w) FILTER (WHERE starts_with(coalesce(metric_name, ''), 'event_')) AS w_int,
      max(w) FILTER (WHERE is_error) AS w_err
    FROM events GROUP BY 1, 2
  ), bucket_counts AS (
    SELECT bucket,
      coalesce(round(sum(w_view)), 0)::BIGINT AS views,
      coalesce(round(sum(w_pv)), 0)::BIGINT AS pageviews,
      coalesce(round(sum(w_int)), 0)::BIGINT AS interactions,
      coalesce(round(sum(w_err)), 0)::BIGINT AS errors
    FROM bucket_beacons GROUP BY 1
  ), bucket_metrics AS (
    SELECT (ts_ms // ${stepMs}) * ${stepMs} AS bucket,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'CLS') AS cls,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'FCP') AS fcp,
      quantile_cont(metric_value, 0.75) FILTER (WHERE upper(metric_name) = 'TTFB') AS ttfb
    FROM events WHERE NOT is_error GROUP BY 1
  )
  SELECT bc.bucket, bm.lcp, bm.cls, bm.fcp, bm.ttfb, bc.views, bc.pageviews, bc.interactions, bc.errors
  FROM bucket_counts bc LEFT JOIN bucket_metrics bm USING (bucket)
  ORDER BY bc.bucket`, [], params.signal);

  const seconds = (value: unknown): number | null => {
    if (value == null) return null;
    const n = Number(value);
    if (!Number.isFinite(n)) return null;
    return roundTo(n > 20 ? n / 1000 : n, 2);
  };

  const vitalsMap = new Map<string, Record<string, unknown>>();
  for (const row of vitalRows) {
    vitalsMap.set(String(row.metric_name ?? "").toUpperCase(), row);
  }
  const beaconCount = Number(counts?.beacons ?? 0);
  const errorCount = Number(counts?.errors ?? 0);
  let noData = beaconCount === 0 && errorCount === 0;
  if (noData && (params.device_type || params.country || params.page_url || params.filters || params.start_time != null || params.end_time != null)) {
    const svcClause = params.service_id
      ? `service_id = ${duckSqlString(String(params.service_id))}`
      : "1=1";
    const [anyV, anyE] = await Promise.all([
      engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_vitals WHERE ${svcClause} LIMIT 1`, [], params.signal),
      engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_errors WHERE ${svcClause} LIMIT 1`, [], params.signal),
    ]);
    noData = anyV.length === 0 && anyE.length === 0;
  }

  const shapeCwv = (name: "LCP" | "CLS" | "INP" | "FCP" | "TTFB") => {
    const row = vitalsMap.get(name);
    if (!row || !Number(row.total_w ?? 0)) {
      return { p75: null, distribution: noData ? null : { good: 0, needs_improvement: 0, poor: 0 } };
    }
    const rawP75 = row.p75 == null ? null : Number(row.p75);
    const p75 = rawP75 == null ? null
      : name === "CLS" ? roundTo(rawP75, 3)
      : name === "INP" ? Math.round(rawP75)
      : seconds(rawP75);
    const total = Number(row.total_w);
    const good = roundTo((Number(row.good_w ?? 0) * 100) / total, 2);
    const poor = roundTo((Number(row.poor_w ?? 0) * 100) / total, 2);
    return {
      p75,
      distribution: {
        good,
        needs_improvement: roundTo(Math.max(0, 100 - good - poor), 2),
        poor,
      },
    };
  };
  const fidRow = vitalsMap.get("FID");
  const fcpVital = shapeCwv("FCP");
  const ttfbVital = shapeCwv("TTFB");

  const trendByBucket = new Map<number, Record<string, unknown>>();
  for (const row of trendRows) {
    trendByBucket.set(Number(row.bucket), row);
  }
  const paddedBuckets: number[] = [];
  if (!noData && startMs != null && endMs != null && endMs > startMs) {
    const firstBucket = Math.floor(startMs / stepMs) * stepMs;
    const lastBucket = Math.floor((endMs - 1) / stepMs) * stepMs;
    const totalBuckets = Math.floor((lastBucket - firstBucket) / stepMs) + 1;
    if (totalBuckets > 0 && totalBuckets <= MAX_PADDED_TREND_BUCKETS) {
      for (let b = firstBucket; b <= lastBucket; b += stepMs) paddedBuckets.push(b);
    }
  }
  const bucketKeys = paddedBuckets.length > 0 ? paddedBuckets : trendRows.map((row) => Number(row.bucket));

  const timestamps: string[] = [];
  const lcpSeries: Array<number | null> = [];
  const clsSeries: Array<number | null> = [];
  const fcpSeries: Array<number | null> = [];
  const ttfbSeries: Array<number | null> = [];
  const errorRateSeries: Array<number | null> = [];
  const pageviewSeries: number[] = [];
  const interactionSeries: number[] = [];
  const errorSeries: number[] = [];
  for (const bucket of bucketKeys) {
    const row = trendByBucket.get(bucket);
    timestamps.push(new Date(bucket).toISOString());
    lcpSeries.push(row ? seconds(row.lcp) : null);
    clsSeries.push(row && row.cls != null ? roundTo(Number(row.cls), 3) : null);
    fcpSeries.push(row ? seconds(row.fcp) : null);
    ttfbSeries.push(row ? seconds(row.ttfb) : null);
    const views = row ? Number(row.views ?? 0) : 0;
    const errs = row ? Number(row.errors ?? 0) : 0;
    const denom = views + errs;
    errorRateSeries.push(row && denom > 0 ? roundTo((errs * 100) / denom, 2) : null);
    pageviewSeries.push(row ? Number(row.pageviews ?? 0) : 0);
    interactionSeries.push(row ? Number(row.interactions ?? 0) : 0);
    errorSeries.push(errs);
  }

  const estimated = Boolean(counts?.sampled);
  const analytics = {
    no_data: noData,
    ...(noData ? { message: "Waiting for real-time RUM user events..." } : {}),
    is_mock: false,
    estimated,
    ...(estimated ? {
      _approx: true,
      _approx_note: "Counts are inverse-probability estimates from sampled RUM sessions.",
    } : {}),
    beacon_count: beaconCount,
    pageview_count: Number(counts?.pageviews ?? 0),
    interaction_count: Number(counts?.interactions ?? 0),
    error_count: errorCount,
    vitals: {
      lcp: shapeCwv("LCP"),
      cls: shapeCwv("CLS"),
      inp: shapeCwv("INP"),
      fcp: fcpVital,
      ttfb: ttfbVital,
      fid: {
        p75: fidRow?.p75 == null ? null : roundTo(Number(fidRow.p75), 1),
        fcp: fcpVital.p75,
        ttfb: ttfbVital.p75,
      },
    },
    worst_pages: pages.map((row) => ({
      path: decodePct(String(row.page_url ?? "/")),
      views: Number(row.views ?? 0),
      avg_load_time: seconds(row.avg_load_time),
      lcp_p75: seconds(row.lcp_p75),
      cls_p75: row.cls_p75 == null ? null : roundTo(Number(row.cls_p75), 3),
      error_rate: row.error_rate == null ? 0 : roundTo(Number(row.error_rate), 2),
    })),
    slowest_urls,
    slowest_networks,
    ...(resourceCapped ? { capped: true } : {}),
    errors: errorRows.map((row) => ({
      message: String(row.message ?? ""),
      file: String(row.file ?? "") || "unknown.js",
      line: Number(row.line ?? 0),
      col: Number(row.col ?? 0),
      count: Number(row.count ?? 0),
    })),
    trends: {
      timestamps,
      lcp: lcpSeries,
      cls: clsSeries,
      fcp: fcpSeries,
      ttfb: ttfbSeries,
      error_rate: errorRateSeries,
      pageviews: pageviewSeries,
      interactions: interactionSeries,
      errors: errorSeries,
    },
    environments: Object.fromEntries(["browsers", "os", "devices"].map((kind) =>
      [kind, Object.fromEntries(environments.filter((row) => row.kind === kind).map((row) => [String(row.name ?? "Unknown"), Number(row.count)]))],
    )),
  };
  return params.maskIps ? redactRumAnalytics(analytics) : analytics;
}

export async function cloudRumLiveEvents(params: RumQueryParams) {
  const data = await queryRumLiveEvents(params);
  const edgeTtfbToMs = (val: unknown): number | null => {
    const n = val != null ? Number(val) : NaN;
    return Number.isFinite(n) && n > 0 ? Math.trunc(n < 15 ? n * 1000 : n) : null;
  };
  const vitalTtfbToMs = (val: unknown): number | null => {
    const n = val != null ? Number(val) : NaN;
    return Number.isFinite(n) && n > 0 ? Math.round(n) : null;
  };
  const cidTtfb = new Map<string, number>();
  for (const row of data.events) {
    const sid = String(row.session_id || row.client_id || "");
    const fallbackKey = `${row.ts_ms}:${row.page_url ?? "/"}`;
    const mName = typeof row.metric_name === "string" ? row.metric_name.toUpperCase() : "";
    const ms =
      edgeTtfbToMs(row.ttfb) ??
      vitalTtfbToMs(row.vital_ttfb_ms) ??
      (mName === "TTFB" ? vitalTtfbToMs(row.metric_value) : null);
    if (ms === null) continue;
    if (sid && !cidTtfb.has(sid)) cidTtfb.set(sid, ms);
    if (!cidTtfb.has(fallbackKey)) cidTtfb.set(fallbackKey, ms);
  }
  const cleanEdgeMetaStr = (val: unknown): string => {
    if (val == null) return "";
    const s = String(val).trim();
    const lower = s.toLowerCase();
    return ["", "unknown", "?", "null", "none", "-", "—"].includes(lower) ? "" : s;
  };
  const resolvePopGeoFallback = (
    pop: unknown,
    city: unknown,
    region: unknown,
    country: unknown,
  ): { city: string; region: string; country: string } => {
    const cCity = cleanEdgeMetaStr(city);
    const cRegion = cleanEdgeMetaStr(region);
    const cCountry = cleanEdgeMetaStr(country);
    if (cCity || cRegion || cCountry) {
      return { city: cCity, region: cRegion, country: cCountry };
    }
    const cPop = cleanEdgeMetaStr(pop).toUpperCase();
    const popCode = cPop.split("-")[0];
    const geo = (popCode && DEFAULT_POP_GEO[popCode]) || DEFAULT_POP_GEO[cPop];
    if (geo) {
      return {
        city: geo.city || "",
        region: geo.region || "",
        country: (geo.country || "").toUpperCase(),
      };
    }
    return { city: "", region: "", country: "" };
  };
  const events = data.events.map((row) => {
    const rawType = String(row.event_type ?? "pageview");
    const etype = rawType === "vital" ? "pageview" : rawType;
    const reqId = typeof row.req_id === "string" && row.req_id ? row.req_id : null;
    const resourceUrl = typeof row.resource_url === "string" && row.resource_url ? decodePct(row.resource_url) : null;
    const metricName = typeof row.metric_name === "string" && row.metric_name ? row.metric_name : null;
    const metricValue = row.metric_value != null && Number.isFinite(Number(row.metric_value)) ? Number(row.metric_value) : null;
    const rawRating = cleanEdgeMetaStr(row.metric_rating ?? row.rating);
    const metricRating = rawRating || (
      metricName && metricValue != null && metricName.toUpperCase() in CWV_THRESHOLDS
        ? classifyCwvRating(metricName, metricValue)
        : ""
    );
    const path = decodePct(String(row.page_url ?? "/")) || "/";
    const browser = cleanEdgeMetaStr(row.browser_name) || "Unknown";
    const osName = cleanEdgeMetaStr(row.os_name) || "Unknown";
    const deviceName = cleanEdgeMetaStr(row.device_type) || "Unknown";
    const geo = resolvePopGeoFallback(row.pop, row.city, row.region, row.country);
    const popCode = cleanEdgeMetaStr(row.pop);
    const tlsVersion = cleanEdgeMetaStr(row.tls);
    const sid = String(row.session_id || row.client_id || "");
    const ttfbMs =
      edgeTtfbToMs(row.ttfb) ??
      vitalTtfbToMs(row.vital_ttfb_ms) ??
      (metricName?.toUpperCase() === "TTFB" ? vitalTtfbToMs(metricValue) : null) ??
      (sid ? cidTtfb.get(sid) ?? null : null) ??
      cidTtfb.get(`${row.ts_ms}:${row.page_url ?? "/"}`) ??
      null;
    const meta = {
      browser: { name: browser },
      os: { name: osName },
      device: { type: deviceName },
      page: { url: path },
    };
    const context = {
      cid: row.session_id ?? row.client_id ?? null,
      req_id: reqId ?? "",
      resource_url: resourceUrl ?? "",
      city: geo.city || "Unknown",
      region: geo.region || "Unknown",
      country: geo.country || "Unknown",
      pop: popCode || "Unknown",
      tls: tlsVersion || "Unknown",
      ttfb: ttfbMs,
    };
    let desc: string;
    let rawLog: Record<string, unknown> & { ttfb: number | null };
    if (etype === "error") {
      desc = decodePct(String(row.message ?? "JS Error")) || "JS Error";
      rawLog = {
        meta,
        measurements: [],
        exceptions: [{ type: "Error", value: desc }],
        ...context,
      };
    } else if (etype === "resource") {
      desc = `Resource TTLB: ${metricValue != null ? `${Math.round(metricValue)}ms` : "—"}`;
      rawLog = {
        meta,
        measurements: [{ type: "resource-timing", values: { ttlb: metricValue }, url: resourceUrl || path }],
        exceptions: [],
        ...context,
      };
    } else {
      if (metricName) {
        desc = metricValue != null
          ? `Metric ${metricName.toUpperCase()}: ${metricValue}`
          : `Metric ${metricName.toUpperCase()}`;
        if (metricRating) {
          desc += ` (${metricRating.toUpperCase()})`;
        }
      } else {
        desc = "Page loaded successfully";
      }
      rawLog = {
        meta,
        measurements: metricName
          ? [{ type: "web-vitals", values: { [metricName]: metricValue }, context: { rating: metricRating } }]
          : [],
        exceptions: [],
        ...context,
      };
    }
    return {
      time: new Date(Number(row.ts_ms)).toISOString(),
      type: etype,
      path,
      desc,
      browser,
      os: osName,
      req_id: reqId,
      resource_url: resourceUrl,
      metric_name: metricName,
      metric_value: metricValue,
      raw_log: rawLog,
    };
  });
  return params.maskIps
    ? (redactQueryRowsForPii(events, true) as typeof events)
    : events;
}

export async function cloudRumRequestLog(
  params: RumQueryParams & { req_id?: string; timestamp?: string },
) {
  const reqId = String(params.req_id ?? "").trim();
  if (!reqId || reqId.length > 128 || /\s/.test(reqId)) {
    return { found: false, req_id: reqId, request: null };
  }
  const engine = params.engine ?? getDuckDBEngine().readContext();
  const clauses = [`rid = ${duckSqlString(reqId)}`];
  if (params.service_id && params.service_id !== "default") {
    clauses.push(`service_id = ${duckSqlString(String(params.service_id))}`);
  }
  const anchorMs = parseEpochMs(params.timestamp);
  if (anchorMs != null) {
    clauses.push(`ts_ms >= ${Math.floor(anchorMs) - 7_200_000} AND ts_ms < ${Math.ceil(anchorMs) + 7_200_000}`);
  }
  const rows = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      ts_ms,
      rid,
      method,
      url,
      host,
      status,
      cache,
      pop,
      country,
      city,
      region,
      asn,
      round(TRY_CAST(elapsed AS DOUBLE) / 1000.0, 2) AS elapsed_ms,
      round(TRY_CAST(ttfb AS DOUBLE) * 1000.0, 2) AS ttfb_ms,
      resp_bytes,
      ip AS client_ip,
      ua,
      proto,
      tls
    FROM requests
    WHERE ${clauses.join(" AND ")}
    ORDER BY ts_ms DESC
    LIMIT 1`,
    [],
    params.signal,
  );
  if (!rows.length) return { found: false, req_id: reqId, request: null };
  const row = { ...rows[0] };
  row.timestamp = row.ts_ms != null ? new Date(Number(row.ts_ms)).toISOString() : null;
  delete row.ts_ms;
  const request = params.maskIps ? redactQueryRowsForPii([row], true)[0] : row;
  return { found: true, req_id: reqId, request };
}

export const RUM_WATERFALL_REQUEST_COLUMNS = [
  "timestamp",
  "ts_ms",
  "service_id",
  "rid",
  "trace_id",
  "edge_sid",
  "method",
  "url",
  "host",
  "status",
  "cache",
  "pop",
  "ip",
  "elapsed",
  "ttfb",
  "ottfb",
  "ottlb",
  "cmcd_bl",
  "cmcd_br",
  "cmcd_ot",
  "cmcd_sf",
] as const;

export function rumWaterfallColumns(maskIps = false): string[] {
  return maskIps
    ? RUM_WATERFALL_REQUEST_COLUMNS.filter((col) => col !== "ip")
    : [...RUM_WATERFALL_REQUEST_COLUMNS];
}

export async function cloudRumWaterfall(
  params: RumQueryParams & { rid?: string; trace_id?: string; edge_sid?: string; url?: string; timestamp?: string },
) {
  const rid = typeof params.rid === "string" ? params.rid.trim() : "";
  const traceId = typeof params.trace_id === "string" ? params.trace_id.trim() : "";
  const edgeSid = typeof params.edge_sid === "string" ? params.edge_sid.trim() : "";
  const urlVal = typeof params.url === "string" ? params.url.trim() : "";
  if (!rid && !traceId && !edgeSid && !(urlVal && params.timestamp)) {
    return { found: false, waterfall: null };
  }

  const engine = params.engine ?? getDuckDBEngine().readContext();
  const reqClauses: string[] = [];
  const vitalClauses: string[] = [];
  const errClauses: string[] = [];

  if (params.service_id && params.service_id !== "default") {
    const svcSql = duckSqlString(String(params.service_id));
    reqClauses.push(`service_id = ${svcSql}`);
    vitalClauses.push(`service_id = ${svcSql}`);
    errClauses.push(`service_id = ${svcSql}`);
  }

  const anchorMs = parseEpochMs(params.timestamp);
  if (anchorMs != null) {
    const lo = Math.floor(anchorMs) - 300_000;
    const hi = Math.ceil(anchorMs) + 300_000;
    reqClauses.push(`ts_ms >= ${lo} AND ts_ms < ${hi}`);
    vitalClauses.push(`ts_ms >= ${lo} AND ts_ms < ${hi}`);
    errClauses.push(`ts_ms >= ${lo} AND ts_ms < ${hi}`);
  }

  if (rid) {
    const s = duckSqlString(rid);
    reqClauses.push(`rid = ${s}`);
    vitalClauses.push(`req_id = ${s}`);
    errClauses.push(`req_id = ${s}`);
  }
  if (traceId) {
    const s = duckSqlString(traceId);
    reqClauses.push(`trace_id = ${s}`);
    vitalClauses.push(`trace_id = ${s}`);
    errClauses.push(`trace_id = ${s}`);
  }
  if (edgeSid) {
    const s = duckSqlString(edgeSid);
    reqClauses.push(`edge_sid = ${s}`);
    vitalClauses.push(`edge_sid = ${s}`);
    errClauses.push(`edge_sid = ${s}`);
  }
  if (urlVal && !rid && !traceId && !edgeSid) {
    const s = duckSqlString(urlVal);
    reqClauses.push(`url = ${s}`);
    vitalClauses.push(`page_url = ${s}`);
    errClauses.push(`page_url = ${s}`);
  }

  const reqWhere = reqClauses.length ? reqClauses.join(" AND ") : "TRUE";
  const vitalWhere = vitalClauses.length ? vitalClauses.join(" AND ") : "TRUE";
  const errWhere = errClauses.length ? errClauses.join(" AND ") : "TRUE";

  const reqRows = await engine
    .executeSql<Record<string, unknown>>(
      `SELECT ts_ms, rid, trace_id, edge_sid, method, url, host, status, cache, pop, ip,
        round(TRY_CAST(elapsed AS DOUBLE) / 1000.0, 2) AS elapsed_ms,
        round(TRY_CAST(ttfb AS DOUBLE) * 1000.0, 2) AS ttfb_ms,
        round(TRY_CAST(ottfb AS DOUBLE) / 1000.0, 2) AS origin_ttfb_ms,
        round(TRY_CAST(ottlb AS DOUBLE) / 1000.0, 2) AS origin_ttlb_ms,
        cmcd_bl, cmcd_br, cmcd_ot, cmcd_sf
      FROM requests WHERE ${reqWhere} ORDER BY ts_ms ASC LIMIT 10`,
      [],
      params.signal,
    )
    .catch(() => [] as Record<string, unknown>[]);

  const vitalRows = await engine
    .executeSql<Record<string, unknown>>(
      `SELECT ts_ms, req_id, trace_id, edge_sid, page_url, metric_name, metric_value, rating AS metric_rating
      FROM client_vitals WHERE ${vitalWhere} ORDER BY ts_ms ASC LIMIT 100`,
      [],
      params.signal,
    )
    .catch(() => [] as Record<string, unknown>[]);

  const errorRows = await engine
    .executeSql<Record<string, unknown>>(
      `SELECT ts_ms, req_id, trace_id, edge_sid, page_url,
        coalesce(nullif(error_message, ''), nullif(message, ''), '') AS error_message,
        coalesce(nullif(filename, ''), nullif(source, ''), '') AS error_file,
        lineno AS error_line, colno AS error_col
      FROM client_errors WHERE ${errWhere} ORDER BY ts_ms ASC LIMIT 50`,
      [],
      params.signal,
    )
    .catch(() => [] as Record<string, unknown>[]);

  if (!reqRows.length && !vitalRows.length && !errorRows.length) {
    return { found: false, waterfall: null };
  }

  const redactedReqs = params.maskIps ? redactQueryRowsForPii(reqRows, true) : reqRows;
  const redactedVitals = params.maskIps ? redactQueryRowsForPii(vitalRows, true) : vitalRows;
  const firstReq = redactedReqs[0] ?? {};
  const spans: Record<string, unknown>[] = [];
  for (const row of redactedReqs) {
    const elapsedMs = Number(row.elapsed_ms ?? 0);
    const ttfbMs = row.ttfb_ms != null ? Number(row.ttfb_ms) : null;
    const originTtlbMs = row.origin_ttlb_ms != null ? Number(row.origin_ttlb_ms) : null;
    spans.push({
      name: `Edge ${String(row.method ?? "GET")} (${String(row.pop ?? "edge")}) [${String(row.cache ?? "UNKNOWN")}]`,
      category: "edge",
      start_ms: 0,
      duration_ms: Number.isFinite(elapsedMs) ? roundTo(elapsedMs, 2) : 0,
      status: row.status ?? null,
      url: row.url ?? null,
      ...(row.ip ? { client_ip: row.ip } : {}),
    });
    if (ttfbMs != null && Number.isFinite(ttfbMs) && ttfbMs > 0) {
      spans.push({
        name: "Edge TTFB",
        category: "ttfb",
        start_ms: 0,
        duration_ms: roundTo(ttfbMs, 2),
      });
    }
    if (originTtlbMs != null && Number.isFinite(originTtlbMs) && originTtlbMs > 0) {
      spans.push({
        name: "Origin Fetch",
        category: "origin",
        start_ms: ttfbMs != null && Number.isFinite(ttfbMs) ? roundTo(ttfbMs, 2) : 0,
        duration_ms: roundTo(originTtlbMs, 2),
      });
    }
  }

  const vitals: Record<string, unknown> = {};
  for (const v of redactedVitals) {
    const mname = String(v.metric_name ?? "").trim();
    const mval = Number(v.metric_value);
    if (!mname || !Number.isFinite(mval)) continue;
    const key = mname.toLowerCase();
    vitals[key] = {
      value: roundTo(mval, 2),
      rating: v.metric_rating ?? null,
      timestamp: v.ts_ms != null ? new Date(Number(v.ts_ms)).toISOString() : null,
    };
    if (["page_load", "ttfb", "fcp", "lcp", "inp"].includes(key)) {
      spans.push({
        name: `RUM ${mname.toUpperCase()}`,
        category: "rum",
        start_ms: 0,
        duration_ms: roundTo(mval, 2),
      });
    }
  }

  const errors = (params.maskIps ? redactQueryRowsForPii(errorRows, true) : errorRows).map((e) => ({
    timestamp: e.ts_ms != null ? new Date(Number(e.ts_ms)).toISOString() : null,
    message: String(e.error_message ?? ""),
    file: String(e.error_file ?? ""),
    line: e.error_line ?? null,
    col: e.error_col ?? null,
  }));

  const cmcd: Record<string, unknown> = {};
  for (const [k, raw] of [
    ["bl", firstReq.cmcd_bl],
    ["br", firstReq.cmcd_br],
    ["ot", firstReq.cmcd_ot],
    ["sf", firstReq.cmcd_sf],
  ] as const) {
    if (raw != null && raw !== "") cmcd[k] = raw;
  }

  const resolvedRid = rid || String(firstReq.rid ?? redactedVitals[0]?.req_id ?? "") || null;
  const resolvedTrace = traceId || String(firstReq.trace_id ?? redactedVitals[0]?.trace_id ?? "") || null;
  const resolvedSid = edgeSid || String(firstReq.edge_sid ?? redactedVitals[0]?.edge_sid ?? "") || null;

  return {
    found: true,
    waterfall: {
      rid: resolvedRid,
      trace_id: resolvedTrace,
      edge_sid: resolvedSid,
      spans,
      errors,
      vitals,
      cmcd,
    },
  };
}

export async function cloudRumAnalyticsChunked(
  params: RumQueryParams,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
) {
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  const hourly = startMs == null || endMs == null || (endMs - startMs) <= 48 * HOUR_MS;
  const stepMs = hourly ? HOUR_MS : DAY_MS;

  let beaconCount = 0; let pageviewCount = 0; let interactionCount = 0; let errorCount = 0;
  let sampled = false;
  let anyDataInService = false;
  const vitalStats = new Map<string, { totalW: number; goodW: number; poorW: number; digest: TDigest }>();
  const pageMap = new Map<string, {
    views: number; errors: number; loadSum: number; loadCnt: number; lcp: TDigest; cls: TDigest;
  }>();
  const errMap = new Map<string, { message: string; file: string; line: number; col: number; count: number }>();
  const trendMap = new Map<number, {
    views: number; pageviews: number; interactions: number; errors: number;
    lcp: TDigest; cls: TDigest; fcp: TDigest; ttfb: TDigest;
  }>();
  const envMap: Record<string, Map<string, number>> = {
    browsers: new Map(), os: new Map(), devices: new Map(),
  };

  const truthy = (v: unknown) => v === "1" || v === "true" || v === true;
  const deferResources = truthy((params as Record<string, unknown>).defer_resources);

  const resAcc: Array<{ read: RumSlowestUrlRow[]; net: RumSlowestNetworkRow[] }> = [];
  const resUrls = new Map<string, { reqs: number; sumMs: number; digest: TDigest; matched: number; edgeSumMs: number; edgeDigest: TDigest }>();
  const resNets = new Map<string, { asn: string; label: string; reqs: number; sumMs: number; digest: TDigest; matched: number; edgeSumMs: number; edgeDigest: TDigest }>();
  let resCapped = false;

  const addQuantileRow = (d: TDigest, n: number, r: Record<string, unknown>, p = "") => {
    if (n <= 0) return;
    const qs = r[`${p}qs`] as unknown[] | undefined;
    d.addQuantileSummary({
      count: n,
      min: r[`${p}min_v`] != null ? Number(r[`${p}min_v`]) : null,
      p10: qs?.[0] != null ? Number(qs[0]) : null,
      p25: qs?.[1] != null ? Number(qs[1]) : null,
      p50: qs?.[2] != null ? Number(qs[2]) : null,
      p75: qs?.[3] != null ? Number(qs[3]) : null,
      p90: qs?.[4] != null ? Number(qs[4]) : null,
      p95: qs?.[5] != null ? Number(qs[5]) : null,
      p99: qs?.[6] != null ? Number(qs[6]) : null,
      max: r[`${p}max_v`] != null ? Number(r[`${p}max_v`]) : null,
    });
  };

  await streamChunks(async (engine) => {
    const [vitalsWeight, errorsWeight] = await Promise.all([
      rumRowWeightExpr(engine, "client_vitals", params.signal),
      rumRowWeightExpr(engine, "client_errors", params.signal),
    ]);
    const where = buildRumWhere(params);
    const errorWhere = buildRumWhere(params, "client_errors");
    const events = `WITH events AS MATERIALIZED (
      SELECT ts_ms, ${BEACON_IDENTITY} AS beacon_id, page_url, browser_name, os_name, device_type,
        metric_name, metric_value, FALSE AS is_error, ${vitalsWeight.weight} AS w
      FROM client_vitals WHERE ${where} AND ${PAGE_VITALS}
      UNION ALL SELECT ts_ms, ${BEACON_IDENTITY}, page_url, browser_name, os_name, device_type,
        NULL, NULL, TRUE, ${errorsWeight.weight} AS w
      FROM client_errors WHERE ${errorWhere}
    )`;

    const cRows = await engine.executeSql<Record<string, unknown>>(`${events}, per_beacon AS (
      SELECT beacon_id, max(w) AS w_all,
        max(w) FILTER (WHERE NOT is_error AND NOT starts_with(coalesce(metric_name, ''), 'event_')) AS w_pv,
        max(w) FILTER (WHERE starts_with(coalesce(metric_name, ''), 'event_')) AS w_int,
        max(w) FILTER (WHERE is_error) AS w_err,
        bool_or(w > 1.0) AS sampled
      FROM events GROUP BY 1
    ) SELECT coalesce(round(sum(w_all)), 0)::BIGINT AS beacons,
      coalesce(round(sum(w_pv)), 0)::BIGINT AS pageviews,
      coalesce(round(sum(w_int)), 0)::BIGINT AS interactions,
      coalesce(round(sum(w_err)), 0)::BIGINT AS errors,
      coalesce(bool_or(sampled), FALSE) AS sampled FROM per_beacon`, [], params.signal);
    const c0 = cRows[0];
    beaconCount += Number(c0?.beacons ?? 0);
    pageviewCount += Number(c0?.pageviews ?? 0);
    interactionCount += Number(c0?.interactions ?? 0);
    errorCount += Number(c0?.errors ?? 0);
    if (c0?.sampled) sampled = true;

    if (!anyDataInService && Number(c0?.beacons ?? 0) === 0 && Number(c0?.errors ?? 0) === 0) {
      const svcClause = params.service_id ? `service_id = ${duckSqlString(String(params.service_id))}` : "1=1";
      const [anyV, anyE] = await Promise.all([
        engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_vitals WHERE ${svcClause} LIMIT 1`, [], params.signal),
        engine.executeSql<{ n: number }>(`SELECT 1 AS n FROM client_errors WHERE ${svcClause} LIMIT 1`, [], params.signal),
      ]);
      if (anyV.length > 0 || anyE.length > 0) anyDataInService = true;
    }

    const vRows = await engine.executeSql<Record<string, unknown>>(
      `SELECT upper(coalesce(metric_name, '')) AS metric_name,
        COUNT(metric_value)::BIGINT AS n, MIN(metric_value)::DOUBLE AS min_v,
        QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS qs,
        MAX(metric_value)::DOUBLE AS max_v,
        sum(${vitalsWeight.weight})::DOUBLE AS total_w,
        sum(${vitalsWeight.weight}) FILTER (WHERE coalesce(nullif(lower(rating), ''), '') = 'good' OR (coalesce(nullif(rating, ''), '') = '' AND CASE upper(coalesce(metric_name, ''))
          WHEN 'LCP' THEN metric_value <= 2500 WHEN 'CLS' THEN metric_value <= 0.1
          WHEN 'INP' THEN metric_value <= 200 WHEN 'FCP' THEN metric_value <= 1800
          WHEN 'TTFB' THEN metric_value <= 800 ELSE metric_value <= 2500 END))::DOUBLE AS good_w,
        sum(${vitalsWeight.weight}) FILTER (WHERE coalesce(nullif(lower(rating), ''), '') = 'poor' OR (coalesce(nullif(rating, ''), '') = '' AND CASE upper(coalesce(metric_name, ''))
          WHEN 'LCP' THEN metric_value > 4000 WHEN 'CLS' THEN metric_value > 0.25
          WHEN 'INP' THEN metric_value > 500 WHEN 'FCP' THEN metric_value > 3000
          WHEN 'TTFB' THEN metric_value > 1800 ELSE metric_value > 4000 END))::DOUBLE AS poor_w
      FROM client_vitals WHERE ${where} AND ${PAGE_VITALS} GROUP BY 1`, [], params.signal);
    for (const r of vRows) {
      const m = String(r.metric_name ?? "").toUpperCase();
      if (!m) continue;
      const cur = vitalStats.get(m) ?? { totalW: 0, goodW: 0, poorW: 0, digest: new TDigest() };
      cur.totalW += Number(r.total_w ?? 0);
      cur.goodW += Number(r.good_w ?? 0);
      cur.poorW += Number(r.poor_w ?? 0);
      addQuantileRow(cur.digest, Number(r.n ?? 0), r);
      vitalStats.set(m, cur);
    }

    const pRows = await engine.executeSql<Record<string, unknown>>(`${events}, page_beacons AS (
      SELECT page_url, beacon_id, max(w) FILTER (WHERE NOT is_error) AS w_view, max(w) FILTER (WHERE is_error) AS w_err FROM events GROUP BY 1, 2
    ), page_w AS (
      SELECT page_url, coalesce(round(sum(w_view)), 0)::BIGINT AS views, coalesce(round(sum(w_err)), 0)::BIGINT AS errors FROM page_beacons GROUP BY 1 HAVING views > 0
    ), page_stats AS (
      SELECT page_url,
        SUM(metric_value) FILTER (WHERE metric_name = 'page_load') AS load_sum,
        COUNT(metric_value) FILTER (WHERE metric_name = 'page_load') AS load_cnt,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp_n,
        MIN(metric_value) FILTER (WHERE upper(metric_name) = 'LCP')::DOUBLE AS lcp_min_v,
        QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp_qs,
        MAX(metric_value) FILTER (WHERE upper(metric_name) = 'LCP')::DOUBLE AS lcp_max_v,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'CLS') AS cls_n,
        MIN(metric_value) FILTER (WHERE upper(metric_name) = 'CLS')::DOUBLE AS cls_min_v,
        QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'CLS') AS cls_qs,
        MAX(metric_value) FILTER (WHERE upper(metric_name) = 'CLS')::DOUBLE AS cls_max_v
      FROM events WHERE NOT is_error GROUP BY 1
    )
    SELECT pw.page_url, pw.views, pw.errors, ps.load_sum, ps.load_cnt,
      ps.lcp_n, ps.lcp_min_v, ps.lcp_qs, ps.lcp_max_v,
      ps.cls_n, ps.cls_min_v, ps.cls_qs, ps.cls_max_v
    FROM page_w pw LEFT JOIN page_stats ps USING (page_url)`, [], params.signal);
    for (const r of pRows) {
      const p = String(r.page_url ?? "/");
      const cur = pageMap.get(p) ?? { views: 0, errors: 0, loadSum: 0, loadCnt: 0, lcp: new TDigest(), cls: new TDigest() };
      cur.views += Number(r.views ?? 0); cur.errors += Number(r.errors ?? 0);
      cur.loadSum += Number(r.load_sum ?? 0); cur.loadCnt += Number(r.load_cnt ?? 0);
      addQuantileRow(cur.lcp, Number(r.lcp_n ?? 0), r, "lcp_");
      addQuantileRow(cur.cls, Number(r.cls_n ?? 0), r, "cls_");
      pageMap.set(p, cur);
    }

    const envRows = await engine.executeSql<Record<string, unknown>>(`${events}, env_beacons AS (
      SELECT kind, coalesce(nullif(name, ''), 'Unknown') AS name, beacon_id, max(w) AS w
      FROM events, LATERAL (VALUES ('browsers', browser_name), ('os', os_name), ('devices', device_type)) AS env(kind, name)
      WHERE NOT is_error GROUP BY 1, 2, 3
    ) SELECT kind, name, coalesce(round(sum(w)), 0)::BIGINT AS count FROM env_beacons GROUP BY 1, 2`, [], params.signal);
    for (const r of envRows) {
      const m = envMap[String(r.kind ?? "")];
      if (!m) continue;
      const n = String(r.name ?? "Unknown");
      m.set(n, (m.get(n) ?? 0) + Number(r.count ?? 0));
    }

    const eRows = await engine.executeSql<Record<string, unknown>>(
      `SELECT coalesce(nullif(error_message, ''), nullif(message, ''), '') AS message,
        coalesce(nullif(filename, ''), nullif(source, ''), 'unknown.js') AS file,
        coalesce(lineno, 0)::BIGINT AS line, coalesce(colno, 0)::BIGINT AS col,
        coalesce(round(sum(${errorsWeight.weight})), 0)::BIGINT AS count
       FROM client_errors WHERE ${errorWhere} GROUP BY 1, 2, 3, 4`, [], params.signal);
    for (const r of eRows) {
      const message = String(r.message ?? ""); const file = String(r.file ?? "") || "unknown.js";
      const line = Number(r.line ?? 0); const col = Number(r.col ?? 0);
      const k = `${message}\0${file}\0${line}\0${col}`;
      const cur = errMap.get(k) ?? { message, file, line, col, count: 0 };
      cur.count += Number(r.count ?? 0);
      errMap.set(k, cur);
    }

    const tRows = await engine.executeSql<Record<string, unknown>>(`${events}, bucket_beacons AS (
      SELECT (ts_ms // ${stepMs}) * ${stepMs} AS bucket, beacon_id,
        max(w) FILTER (WHERE NOT is_error) AS w_view,
        max(w) FILTER (WHERE NOT is_error AND NOT starts_with(coalesce(metric_name, ''), 'event_')) AS w_pv,
        max(w) FILTER (WHERE starts_with(coalesce(metric_name, ''), 'event_')) AS w_int,
        max(w) FILTER (WHERE is_error) AS w_err
      FROM events GROUP BY 1, 2
    ), bucket_counts AS (
      SELECT bucket, coalesce(round(sum(w_view)), 0)::BIGINT AS views,
        coalesce(round(sum(w_pv)), 0)::BIGINT AS pageviews,
        coalesce(round(sum(w_int)), 0)::BIGINT AS interactions,
        coalesce(round(sum(w_err)), 0)::BIGINT AS errors
      FROM bucket_beacons GROUP BY 1
    ), bucket_metrics AS (
      SELECT (ts_ms // ${stepMs}) * ${stepMs} AS bucket,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp_n, MIN(metric_value) FILTER (WHERE upper(metric_name) = 'LCP')::DOUBLE AS lcp_min_v, QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'LCP') AS lcp_qs, MAX(metric_value) FILTER (WHERE upper(metric_name) = 'LCP')::DOUBLE AS lcp_max_v,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'CLS') AS cls_n, MIN(metric_value) FILTER (WHERE upper(metric_name) = 'CLS')::DOUBLE AS cls_min_v, QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'CLS') AS cls_qs, MAX(metric_value) FILTER (WHERE upper(metric_name) = 'CLS')::DOUBLE AS cls_max_v,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'FCP') AS fcp_n, MIN(metric_value) FILTER (WHERE upper(metric_name) = 'FCP')::DOUBLE AS fcp_min_v, QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'FCP') AS fcp_qs, MAX(metric_value) FILTER (WHERE upper(metric_name) = 'FCP')::DOUBLE AS fcp_max_v,
        COUNT(metric_value) FILTER (WHERE upper(metric_name) = 'TTFB') AS ttfb_n, MIN(metric_value) FILTER (WHERE upper(metric_name) = 'TTFB')::DOUBLE AS ttfb_min_v, QUANTILE_CONT(metric_value, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE upper(metric_name) = 'TTFB') AS ttfb_qs, MAX(metric_value) FILTER (WHERE upper(metric_name) = 'TTFB')::DOUBLE AS ttfb_max_v
      FROM events WHERE NOT is_error GROUP BY 1
    )
    SELECT bc.bucket, bc.views, bc.pageviews, bc.interactions, bc.errors,
      bm.lcp_n, bm.lcp_min_v, bm.lcp_qs, bm.lcp_max_v,
      bm.cls_n, bm.cls_min_v, bm.cls_qs, bm.cls_max_v,
      bm.fcp_n, bm.fcp_min_v, bm.fcp_qs, bm.fcp_max_v,
      bm.ttfb_n, bm.ttfb_min_v, bm.ttfb_qs, bm.ttfb_max_v
    FROM bucket_counts bc LEFT JOIN bucket_metrics bm USING (bucket)`, [], params.signal);
    for (const r of tRows) {
      const b = Number(r.bucket);
      const cur = trendMap.get(b) ?? {
        views: 0, pageviews: 0, interactions: 0, errors: 0,
        lcp: new TDigest(), cls: new TDigest(), fcp: new TDigest(), ttfb: new TDigest(),
      };
      cur.views += Number(r.views ?? 0); cur.pageviews += Number(r.pageviews ?? 0);
      cur.interactions += Number(r.interactions ?? 0); cur.errors += Number(r.errors ?? 0);
      addQuantileRow(cur.lcp, Number(r.lcp_n ?? 0), r, "lcp_");
      addQuantileRow(cur.cls, Number(r.cls_n ?? 0), r, "cls_");
      addQuantileRow(cur.fcp, Number(r.fcp_n ?? 0), r, "fcp_");
      addQuantileRow(cur.ttfb, Number(r.ttfb_n ?? 0), r, "ttfb_");
      trendMap.set(b, cur);
    }

    if (!deferResources) {
      const chunkRes = await queryRumResourceTimings({ ...params, engine });
      if (chunkRes.capped) resCapped = true;
      resAcc.push({ read: chunkRes.slowest_urls, net: chunkRes.slowest_networks });
    }
  });

  if (!deferResources) {
    for (const item of resAcc) {
      for (const u of item.read) {
        const cur = resUrls.get(u.url) ?? { reqs: 0, sumMs: 0, digest: new TDigest(), matched: 0, edgeSumMs: 0, edgeDigest: new TDigest() };
        cur.reqs += u.requests; cur.sumMs += u.avg * u.requests;
        cur.digest.addQuantileSummary({ count: u.requests, p50: u.p50, p95: u.p95, p99: u.p99 });
        if (u.matched_requests > 0 && u.edge_avg != null) {
          cur.matched += u.matched_requests; cur.edgeSumMs += u.edge_avg * u.matched_requests;
          cur.edgeDigest.addQuantileSummary({ count: u.matched_requests, p50: u.edge_p50, p95: u.edge_p95, p99: u.edge_p99 });
        }
        resUrls.set(u.url, cur);
      }
      for (const n of item.net) {
        const cur = resNets.get(n.asn) ?? { asn: n.asn, label: n.label, reqs: 0, sumMs: 0, digest: new TDigest(), matched: 0, edgeSumMs: 0, edgeDigest: new TDigest() };
        cur.reqs += n.requests; cur.sumMs += n.avg * n.requests;
        cur.digest.addQuantileSummary({ count: n.requests, p50: n.p50, p95: n.p95, p99: n.p99 });
        if (n.matched_requests > 0 && n.edge_avg != null) {
          cur.matched += n.matched_requests; cur.edgeSumMs += n.edge_avg * n.matched_requests;
          cur.edgeDigest.addQuantileSummary({ count: n.matched_requests, p50: n.edge_p50, p95: n.edge_p95, p99: n.edge_p99 });
        }
        resNets.set(n.asn, cur);
      }
    }
  }

  const seconds = (value: number | null): number | null => {
    if (value == null || !Number.isFinite(value)) return null;
    return roundTo(value > 20 ? value / 1000 : value, 2);
  };
  let noData = beaconCount === 0 && errorCount === 0;
  if (noData && (params.device_type || params.country || params.page_url || params.filters || params.start_time != null || params.end_time != null)) {
    noData = !anyDataInService;
  }
  const shapeCwv = (name: "LCP" | "CLS" | "INP" | "FCP" | "TTFB") => {
    const stat = vitalStats.get(name);
    if (!stat || stat.totalW <= 0) {
      return { p75: null, distribution: noData ? null : { good: 0, needs_improvement: 0, poor: 0 } };
    }
    const rawP75 = stat.digest.quantile(0.75);
    const p75 = rawP75 == null ? null : name === "CLS" ? roundTo(rawP75, 3) : name === "INP" ? Math.round(rawP75) : seconds(rawP75);
    const good = roundTo((stat.goodW * 100) / stat.totalW, 2);
    const poor = roundTo((stat.poorW * 100) / stat.totalW, 2);
    return { p75, distribution: { good, needs_improvement: roundTo(Math.max(0, 100 - good - poor), 2), poor } };
  };
  const fidStat = vitalStats.get("FID");
  const fcpVital = shapeCwv("FCP");
  const ttfbVital = shapeCwv("TTFB");

  const paddedBuckets: number[] = [];
  if (!noData && startMs != null && endMs != null && endMs > startMs) {
    const firstBucket = Math.floor(startMs / stepMs) * stepMs;
    const lastBucket = Math.floor((endMs - 1) / stepMs) * stepMs;
    const totalBuckets = Math.floor((lastBucket - firstBucket) / stepMs) + 1;
    if (totalBuckets > 0 && totalBuckets <= MAX_PADDED_TREND_BUCKETS) {
      for (let b = firstBucket; b <= lastBucket; b += stepMs) paddedBuckets.push(b);
    }
  }
  const bucketKeys = paddedBuckets.length > 0 ? paddedBuckets : [...trendMap.keys()].sort((a, b) => a - b);
  const timestamps: string[] = []; const lcpSeries: Array<number | null> = []; const clsSeries: Array<number | null> = [];
  const fcpSeries: Array<number | null> = []; const ttfbSeries: Array<number | null> = []; const errorRateSeries: Array<number | null> = [];
  const pageviewSeries: number[] = []; const interactionSeries: number[] = []; const errorSeries: number[] = [];
  for (const b of bucketKeys) {
    const row = trendMap.get(b);
    timestamps.push(new Date(b).toISOString());
    lcpSeries.push(row ? seconds(row.lcp.quantile(0.75)) : null);
    const clsVal = row?.cls.quantile(0.75);
    clsSeries.push(clsVal != null ? roundTo(clsVal, 3) : null);
    fcpSeries.push(row ? seconds(row.fcp.quantile(0.75)) : null);
    ttfbSeries.push(row ? seconds(row.ttfb.quantile(0.75)) : null);
    const denom = (row?.views ?? 0) + (row?.errors ?? 0);
    errorRateSeries.push(row && denom > 0 ? roundTo((row.errors * 100) / denom, 2) : null);
    pageviewSeries.push(row?.pageviews ?? 0);
    interactionSeries.push(row?.interactions ?? 0);
    errorSeries.push(row?.errors ?? 0);
  }

  const worst_pages = [...pageMap.entries()]
    .filter(([, p]) => p.views > 0)
    .map(([pageUrl, p]) => ({
      path: decodePct(pageUrl),
      views: p.views,
      avg_load_time: p.loadCnt > 0 ? seconds(p.loadSum / p.loadCnt) : null,
      lcp_p75: seconds(p.lcp.quantile(0.75)),
      cls_p75: p.cls.quantile(0.75) == null ? null : roundTo(p.cls.quantile(0.75)!, 3),
      error_rate: p.views + p.errors > 0 ? roundTo((p.errors * 100) / (p.views + p.errors), 2) : 0,
    }))
    .sort((a, b) => b.error_rate - a.error_rate || (b.avg_load_time ?? -1) - (a.avg_load_time ?? -1) || a.path.localeCompare(b.path))
    .slice(0, 5);

  const slowest_urls: RumSlowestUrlRow[] = [...resUrls.entries()]
    .map(([url, e]) => ({
      url,
      requests: e.reqs,
      avg: e.reqs > 0 ? roundTo(e.sumMs / e.reqs, 2) : 0,
      p50: roundTo(e.digest.quantile(0.5) ?? 0, 2),
      p95: roundTo(e.digest.quantile(0.95) ?? 0, 2),
      p99: roundTo(e.digest.quantile(0.99) ?? 0, 2),
      matched_requests: e.matched,
      edge_avg: e.matched > 0 ? roundTo(e.edgeSumMs / e.matched, 2) : null,
      edge_p50: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.5) ?? 0, 2) : null,
      edge_p95: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.95) ?? 0, 2) : null,
      edge_p99: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.99) ?? 0, 2) : null,
    }))
    .sort((a, b) => b.p99 - a.p99 || b.p95 - a.p95 || b.requests - a.requests)
    .slice(0, 20);
  const slowest_networks: RumSlowestNetworkRow[] = [...resNets.values()]
    .map((e) => ({
      asn: e.asn, label: e.label, requests: e.reqs,
      avg: e.reqs > 0 ? roundTo(e.sumMs / e.reqs, 2) : 0,
      p50: roundTo(e.digest.quantile(0.5) ?? 0, 2),
      p95: roundTo(e.digest.quantile(0.95) ?? 0, 2),
      p99: roundTo(e.digest.quantile(0.99) ?? 0, 2),
      matched_requests: e.matched,
      edge_avg: e.matched > 0 ? roundTo(e.edgeSumMs / e.matched, 2) : null,
      edge_p50: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.5) ?? 0, 2) : null,
      edge_p95: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.95) ?? 0, 2) : null,
      edge_p99: e.matched > 0 ? roundTo(e.edgeDigest.quantile(0.99) ?? 0, 2) : null,
    }))
    .sort((a, b) => b.p99 - a.p99 || b.p95 - a.p95 || b.requests - a.requests)
    .slice(0, 20);

  const errors = [...errMap.values()]
    .sort((a, b) => b.count - a.count || a.message.localeCompare(b.message) || a.file.localeCompare(b.file))
    .slice(0, 3);

  const analytics = {
    no_data: noData,
    ...(noData ? { message: "Waiting for real-time RUM user events..." } : {}),
    is_mock: false,
    estimated: sampled,
    ...(sampled ? { _approx: true, _approx_note: "Counts are inverse-probability estimates from sampled RUM sessions." } : {}),
    ...(resCapped ? { capped: true } : {}),
    beacon_count: beaconCount,
    pageview_count: pageviewCount,
    interaction_count: interactionCount,
    error_count: errorCount,
    vitals: {
      lcp: shapeCwv("LCP"), cls: shapeCwv("CLS"), inp: shapeCwv("INP"), fcp: fcpVital, ttfb: ttfbVital,
      fid: { p75: fidStat?.digest.quantile(0.75) == null ? null : roundTo(fidStat.digest.quantile(0.75)!, 1), fcp: fcpVital.p75, ttfb: ttfbVital.p75 },
    },
    worst_pages,
    slowest_urls,
    slowest_networks,
    errors,
    trends: {
      timestamps, lcp: lcpSeries, cls: clsSeries, fcp: fcpSeries, ttfb: ttfbSeries,
      error_rate: errorRateSeries, pageviews: pageviewSeries, interactions: interactionSeries, errors: errorSeries,
    },
    environments: Object.fromEntries(["browsers", "os", "devices"].map((k) => [k, Object.fromEntries(envMap[k])])),
  };
  return params.maskIps ? redactRumAnalytics(analytics) : analytics;
}

export async function cloudRumLiveEventsChunked(
  params: RumQueryParams,
  streamChunks: (
    onChunk: (read: DuckDBReadContext) => Promise<void>,
    shouldStop: () => boolean,
  ) => Promise<void>,
) {
  const limit = Math.min(200, Math.max(1, Number(params.limit ?? 50)));
  const collected: Awaited<ReturnType<typeof cloudRumLiveEvents>> = [];
  await streamChunks(
    async (engine) => {
      const chunkEvents = await cloudRumLiveEvents({ ...params, engine });
      collected.push(...chunkEvents);
    },
    () => collected.length >= limit,
  );
  collected.sort((a, b) => b.time.localeCompare(a.time));
  return collected.slice(0, limit);
}

export async function cloudRumRequestLogChunked(
  params: RumQueryParams & { req_id?: string; timestamp?: string },
  streamChunks: (
    onChunk: (read: DuckDBReadContext) => Promise<void>,
    shouldStop: () => boolean,
  ) => Promise<void>,
) {
  let foundResult: Awaited<ReturnType<typeof cloudRumRequestLog>> = {
    found: false,
    req_id: String(params.req_id ?? "").trim(),
    request: null,
  };
  await streamChunks(
    async (engine) => {
      const res = await cloudRumRequestLog({ ...params, engine });
      if (res.found) foundResult = res;
    },
    () => foundResult.found,
  );
  return foundResult;
}
