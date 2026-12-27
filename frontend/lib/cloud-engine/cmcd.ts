import {
  getDuckDBEngine,
  type DuckDBAnalyticalEngine,
  type DuckDBReadContext,
} from "./dashboard/duckdb";
import { Hll } from "./dashboard/hll";
import { TDigest } from "./dashboard/tdigest";
import type { FiltersPayload } from "@/types/api";
import { parseEpochMs, roundTo } from "./engine-utils";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { fetchCloudMetadata } from "./metadata-cache";
import { cmcdFromRollup, cmcdRollupEligible, type CmcdRollupSource } from "./cmcd-rollup";
import { analyticsFiltersToSql, extractFilterFieldNames, rangeServiceSql } from "./query-params";
import { formatAsnDisplayLabel, loadAsnNames } from "./asn-names";

export const CMCD_COLUMNS = [
  "cmcd_sid",
  "cmcd_cid",
  "cmcd_br",
  "cmcd_bl",
  "cmcd_bs",
  "cmcd_mtp",
  "cmcd_ot",
  "cmcd_sf",
  "cmcd_st",
  "cmcd_tb",
  "cmcd_d",
  "cmcd_pr",
  "cmcd_rtp",
  "cmcd_su",
  "cmcd_dl",
] as const;

export const CMCD_SESSION_DURATION_BUCKETS = ["<30s", "30s–2m", "2–5m", "5–10m", "10–30m", "30m–1h", ">1h"] as const;

export const CMCD_TS_DEFAULTS = {
  sessions_ts: {
    active_sessions: 0,
    rebuffer_events: 0,
    rebuffer_rate: 0.0,
  },
  buffer_health_ts: {
    avg_buffer_ms: 0.0,
    p10_buffer_ms: 0.0,
    p50_buffer_ms: 0.0,
    rebuffer_events: 0,
  },
  bitrate_ts: {
    avg_encoded_bitrate: 0.0,
    avg_top_bitrate: 0.0,
    utilization_ratio: 0.0,
  },
  throughput_ts: {
    avg_throughput_kbps: 0.0,
    avg_bitrate_kbps: 0.0,
    headroom_ratio: 0.0,
  },
  startup_ts: {
    startup_requests: 0,
    avg_startup_buffer_ms: 0.0,
    avg_startup_ttfb_ms: 0.0,
  },
} as const;

export interface CmcdQueryParams {
  start_time?: string | number;
  end_time?: string | number;
  service_id?: string;
  filters?: FiltersPayload;
  custom_filters?: FiltersPayload;
  bucket_seconds?: number;
  top_n?: number;
  sections?: readonly string[] | null;
  engine?: Pick<DuckDBAnalyticalEngine, "executeSql" | "getPresentColumns"> & Partial<Pick<DuckDBReadContext, "getCustomColumnTypes">>;
  rollupSource?: CmcdRollupSource;
  customColumnTypes?: ReturnType<DuckDBReadContext["getCustomColumnTypes"]>;
  available?: boolean;
  signal?: AbortSignal;
}

export function classifySessionDurationBucket(durationSeconds: number): string {
  if (durationSeconds < 30) return "<30s";
  if (durationSeconds < 120) return "30s–2m";
  if (durationSeconds < 300) return "2–5m";
  if (durationSeconds < 600) return "5–10m";
  if (durationSeconds < 1800) return "10–30m";
  if (durationSeconds < 3600) return "30m–1h";
  return ">1h";
}

const MAX_PADDED_BUCKETS = 2000;

function padSeries(
  rows: Record<string, unknown>[],
  fromMs: number | null,
  toMs: number | null,
  bucketMs: number,
  emptyRow: (tsIso: string) => Record<string, unknown>,
): Record<string, unknown>[] {
  if (rows.length === 0 || bucketMs <= 0 || fromMs == null || toMs == null || toMs <= fromMs) {
    return rows;
  }
  const stAligned = Math.floor(fromMs / bucketMs) * bucketMs;
  const etAligned = Math.floor((toMs - 1) / bucketMs) * bucketMs;
  if (etAligned < stAligned || Math.floor((etAligned - stAligned) / bucketMs) + 1 > MAX_PADDED_BUCKETS) {
    return rows;
  }
  const byBucket = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    if (typeof row.bucket === "string") byBucket.set(row.bucket, row);
  }
  const out: Record<string, unknown>[] = [];
  for (let ts = stAligned; ts <= etAligned; ts += bucketMs) {
    const tsIso = new Date(ts).toISOString();
    out.push(byBucket.get(tsIso) ?? emptyRow(tsIso));
  }
  return out;
}

export function padCmcdTimeseries(
  series: {
    sessions_ts: Record<string, unknown>[];
    buffer_health_ts: Record<string, unknown>[];
    bitrate_ts: Record<string, unknown>[];
    throughput_ts: Record<string, unknown>[];
    startup_ts: Record<string, unknown>[];
  },
  startTime: string | number | undefined,
  endTime: string | number | undefined,
  bucketMs: number,
) {
  const fromMs = parseEpochMs(startTime);
  const toMs = parseEpochMs(endTime);
  return {
    sessions_ts: padSeries(series.sessions_ts, fromMs, toMs, bucketMs, (tsIso) => ({
      bucket: tsIso,
      concurrent_sessions: 0,
      new_sessions: 0,
      rebuffer_session_pct: null,
      timestamp: tsIso,
      active_sessions: 0,
      rebuffer_events: 0,
      rebuffer_rate: 0,
    })),
    buffer_health_ts: padSeries(series.buffer_health_ts, fromMs, toMs, bucketMs, (tsIso) => ({
      bucket: tsIso,
      p50_buffer: null,
      p95_buffer: null,
      starvation_rate: null,
      timestamp: tsIso,
      avg_buffer_ms: 0,
      p10_buffer_ms: 0,
      p50_buffer_ms: 0,
      rebuffer_events: 0,
    })),
    bitrate_ts: padSeries(series.bitrate_ts, fromMs, toMs, bucketMs, (tsIso) => ({
      bucket: tsIso,
      avg_bitrate: null,
      timestamp: tsIso,
      avg_encoded_bitrate: 0,
      avg_top_bitrate: 0,
      utilization_ratio: null,
    })),
    throughput_ts: padSeries(series.throughput_ts, fromMs, toMs, bucketMs, (tsIso) => ({
      bucket: tsIso,
      p50: null,
      p95: null,
      p99: null,
      timestamp: tsIso,
      avg_throughput_kbps: 0,
      avg_bitrate_kbps: 0,
      headroom_ratio: 0,
    })),
    startup_ts: padSeries(series.startup_ts, fromMs, toMs, bucketMs, (tsIso) => ({
      bucket: tsIso,
      startup_ratio: null,
      timestamp: tsIso,
      startup_requests: 0,
      avg_startup_buffer_ms: 0,
      avg_startup_ttfb_ms: 0,
    })),
  };
}

export function emptyCmcdAggregates(available = true) {
  return {
    available,
    has_data: false,
    _approx: true,
    _approx_note: "Throughput percentiles use approximate quantiles.",
    overview: {
      active_sessions: 0 as number | null, peak_viewers: 0 as number | null, avg_session_duration: null as number | null,
      rebuffer_rate: null as number | null, avg_bitrate: null as number | null,
      avg_buffer_length: null as number | null, median_throughput: null as number | null,
    },
    summary: {
      active_sessions: 0 as number | null,
      total_requests: 0,
      rebuffer_events: 0,
      rebuffer_rate: 0,
      avg_bitrate_kbps: 0,
      avg_buffer_ms: 0,
      avg_throughput_kbps: 0,
      peak_viewers: 0 as number | null,
      avg_session_duration: 0 as number | null,
      utilization_ratio: 0,
    },
    sessions_ts: [] as Record<string, unknown>[],
    buffer_health_ts: [] as Record<string, unknown>[],
    bitrate_ts: [] as Record<string, unknown>[],
    throughput_ts: [] as Record<string, unknown>[],
    startup_ts: [] as Record<string, unknown>[],
    top_content: [] as Record<string, unknown>[],
    rebuffer_by_country: [] as Record<string, unknown>[],
    rebuffer_by_asn: [] as Record<string, unknown>[],
    object_type_dist: [] as Record<string, unknown>[],
    streaming_format_dist: [] as Record<string, unknown>[],
    session_duration_dist: [] as Record<string, unknown>[],
    bitrate_ladder: [] as Record<string, unknown>[],
    stream_type_dist: [] as Record<string, unknown>[],
  };
}

const BITRATE_LADDER_TIERS: Record<number, string> = {
  1: "< 1 Mbps (SD)",
  2: "1–2.5 Mbps (720p)",
  3: "2.5–5 Mbps (1080p)",
  4: "5–10 Mbps (1440p)",
  5: "10+ Mbps (4K)",
};


function buildCmcdWhere(params: CmcdQueryParams): string {
  const clauses: string[] = [
    rangeServiceSql(params, [
      "(NULLIF(cmcd_sid, '') IS NOT NULL OR cmcd_br IS NOT NULL OR cmcd_bl IS NOT NULL OR NULLIF(cmcd_ot, '') IS NOT NULL)",
    ]),
  ];
  clauses.push(analyticsFiltersToSql(params.filters, params.customColumnTypes, params.custom_filters));
  return clauses.join(" AND ");
}

/** Every request column the /api/cmcd/aggregates scans read. */
export const CMCD_SCAN_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "cmcd_sid", "cmcd_cid", "cmcd_br", "cmcd_bl", "cmcd_bs", "cmcd_mtp", "cmcd_ot",
  "cmcd_sf", "cmcd_st", "cmcd_tb", "cmcd_su", "geo_country", "country", "client_asn", "asn",
  "as_name", "ttfb_ms", "ttfb", "time_elapsed_usec", "elapsed", "_fla_source_fields_v1",
] as const;

// Match cmcd_summary's source_marker_has_cmcd_sid: an empty SID is only a
// measured zero when every contributing source captured the untruncated key.
const SID_CAPTURE_SQL = `BOOL_AND(CASE WHEN NULLIF(cmcd_sid, '') IS NOT NULL THEN TRUE ELSE
  _fla_source_fields_v1 IS NOT NULL
  AND length(split_part(_fla_source_fields_v1, ':', 2)) <= 3200
  AND regexp_full_match(_fla_source_fields_v1, '([0-9a-fA-F]{2}){0,32}:(!?[a-z0-9_]+,)*cmcd_sid(,!?[a-z0-9_]+)*')
  END)`;

/** A Parquet file must contain at least one of these columns to satisfy `buildCmcdWhere`. */
export const CMCD_REQUIRED_ANY_COLUMNS = ["cmcd_sid", "cmcd_br", "cmcd_bl", "cmcd_ot"] as const;

const CMCD_WHERE_BASE_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "cmcd_sid", "cmcd_br", "cmcd_bl", "cmcd_ot", "_fla_source_fields_v1",
] as const;

const CMCD_BREAKDOWN_SECTION_COLUMNS: Readonly<Record<string, readonly string[]>> = {
  bitrate_ladder: ["cmcd_bs"],
  stream_type_dist: ["cmcd_st", "cmcd_bs"],
  top_content: ["cmcd_cid", "cmcd_bs"],
  rebuffer_by_country: ["geo_country", "country", "cmcd_bs", "cmcd_mtp"],
  rebuffer_by_asn: ["client_asn", "asn", "as_name", "cmcd_bs", "cmcd_mtp"],
};

function isBreakdownOnlySections(sections: readonly string[] | null | undefined): boolean {
  return Boolean(
    sections && sections.length > 0 && sections.every((s) => Object.prototype.hasOwnProperty.call(CMCD_BREAKDOWN_SECTION_COLUMNS, s)),
  );
}

/** The columns a projected /api/cmcd/aggregates load needs, or null when the filters can't name theirs. */
export function cmcdScanColumns(
  filters: unknown,
  sections?: unknown,
  customFilters?: unknown,
): string[] | null {
  const sectionList = Array.isArray(sections)
    ? sections.filter((s): s is string => typeof s === "string")
    : undefined;
  let base: string[];
  if (isBreakdownOnlySections(sectionList)) {
    const cols = new Set<string>(CMCD_WHERE_BASE_COLUMNS);
    for (const s of sectionList!) {
      for (const col of CMCD_BREAKDOWN_SECTION_COLUMNS[s]) cols.add(col);
    }
    base = [...cols];
  } else {
    base = [...CMCD_SCAN_COLUMNS];
  }
  const filterCols = extractFilterFieldNames(filters, customFilters);
  if (filterCols === null) return null;
  return [...new Set([...base, ...filterCols])];
}

async function resolveCmcdServiceEnabled(
  serviceId: string | undefined,
  signal: AbortSignal,
): Promise<{ serviceId: string; enabled: boolean }> {
  const activeIds = await cloudActiveLogFieldIds(serviceId, signal);
  if (activeIds.has("cmcd_sid")) {
    return { serviceId: serviceId ?? "default", enabled: true };
  }
  if (serviceId && serviceId !== "default") {
    const response = await fetchCloudMetadata("/api/services", signal).catch(() => null);
    if (response?.ok) {
      const { services = [] } = (await response.json().catch(() => ({}))) as {
        services?: Array<{
          service_id?: string;
          cmcd?: { enabled?: boolean };
        }>;
      };
      const service = services.find((item) => item.service_id === serviceId);
      if (service) {
        return {
          serviceId: service.service_id ?? serviceId,
          enabled: Boolean(service.cmcd?.enabled),
        };
      }
    }
  }
  return { serviceId: serviceId ?? "default", enabled: false };
}

export async function queryCmcdAggregates(params: CmcdQueryParams = {}) {
  const available =
    typeof params.available === "boolean"
      ? params.available
      : (await resolveCmcdServiceEnabled(params.service_id, params.signal ?? new AbortController().signal)).enabled;
  if (params.rollupSource && cmcdRollupEligible(params)) {
    const rollup = await cmcdFromRollup({ ...params, available }, params.rollupSource, params.signal);
    if (rollup) return rollup;
  }
  const sectionSet = params.sections?.length ? new Set(params.sections) : null;
  const breakdownOnly = isBreakdownOnlySections(params.sections);
  const asnNamesReady = !sectionSet || sectionSet.has("rebuffer_by_asn") ? loadAsnNames() : Promise.resolve();
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const where = buildCmcdWhere(params);
  const bucketMs = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const nullable = (value: unknown) => {
    if (value == null) return null;
    const n = Number(value);
    return Number.isFinite(n) ? roundTo(n, 2) : null;
  };

  const coreRows = breakdownOnly
    ? await engine.executeSql<Record<string, unknown>>(
      `SELECT
        7::INTEGER AS grp,
        COUNT(*)::BIGINT AS total_requests,
        ${SID_CAPTURE_SQL} AS sid_captured,
        COUNT(cmcd_bs) AS has_bs,
        COUNT(NULLIF(cmcd_ot, '')) AS has_ot,
        COUNT(cmcd_bl) AS has_bl,
        COUNT(cmcd_br) AS has_br,
        COUNT(NULLIF(cmcd_st, '')) AS has_st,
        COUNT(NULLIF(cmcd_cid, '')) AS has_cid
      FROM requests
      WHERE ${where}`,
      [],
      params.signal,
    )
    : await engine.executeSql<Record<string, unknown>>(
    `SELECT
      GROUPING(bucket_ms, ot_key, sf_key)::INTEGER AS grp,
      bucket_ms,
      ot_key,
      sf_key,
      COUNT(*)::BIGINT AS total_requests,
      COUNT(DISTINCT NULLIF(cmcd_sid, ''))::BIGINT AS active_sessions,
      ${SID_CAPTURE_SQL} AS sid_captured,
      (COUNT(*) FILTER (WHERE cmcd_bs IS TRUE))::BIGINT AS rebuffer_events,
      COUNT(cmcd_bs) AS has_bs,
      COUNT(DISTINCT NULLIF(cmcd_sid, '')) FILTER (WHERE cmcd_bs IS TRUE) AS rebuffer_sessions,
      AVG(cmcd_br)::DOUBLE AS avg_bitrate_kbps,
      AVG(cmcd_tb)::DOUBLE AS avg_top_bitrate_kbps,
      AVG(cmcd_bl)::DOUBLE AS avg_buffer_ms,
      AVG(cmcd_mtp)::DOUBLE AS avg_throughput_kbps,
      COUNT(NULLIF(cmcd_ot, '')) AS has_ot,
      COUNT(cmcd_bl) AS has_bl,
      COUNT(cmcd_br) AS has_br,
      COUNT(cmcd_mtp) AS has_mtp,
      COUNT(NULLIF(cmcd_st, '')) AS has_st,
      COUNT(cmcd_su) AS has_su,
      COUNT(NULLIF(cmcd_cid, '')) AS has_cid,
      AVG(cmcd_br) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_avg_bitrate,
      AVG(cmcd_tb) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_avg_top_bitrate,
      AVG(cmcd_bl) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_avg_buffer,
      AVG(cmcd_br / cmcd_tb) FILTER (WHERE cmcd_tb > 0)::DOUBLE AS all_utilization_ratio,
      AVG(cmcd_br / cmcd_tb) FILTER (WHERE cmcd_ot = 'v' AND cmcd_tb > 0)::DOUBLE AS video_utilization_ratio,
      QUANTILE_CONT(cmcd_bl, 0.1)::DOUBLE AS all_p10_buffer_ms,
      QUANTILE_CONT(cmcd_bl, 0.5)::DOUBLE AS all_p50_buffer_ms,
      QUANTILE_CONT(cmcd_bl, 0.95)::DOUBLE AS all_p95_buffer_ms,
      QUANTILE_CONT(cmcd_bl, 0.1) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p10_buffer_ms,
      QUANTILE_CONT(cmcd_bl, 0.5) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p50_buffer_ms,
      QUANTILE_CONT(cmcd_bl, 0.95) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p95_buffer_ms,
      QUANTILE_CONT(cmcd_mtp, 0.5)::DOUBLE AS all_p50_throughput,
      QUANTILE_CONT(cmcd_mtp, 0.95)::DOUBLE AS all_p95_throughput,
      QUANTILE_CONT(cmcd_mtp, 0.99)::DOUBLE AS all_p99_throughput,
      QUANTILE_CONT(cmcd_mtp, 0.5) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p50_throughput,
      QUANTILE_CONT(cmcd_mtp, 0.95) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p95_throughput,
      QUANTILE_CONT(cmcd_mtp, 0.99) FILTER (WHERE cmcd_ot = 'v')::DOUBLE AS video_p99_throughput,
      (COUNT(*) FILTER (WHERE cmcd_su IS TRUE))::BIGINT AS startup_requests,
      AVG(cmcd_bl) FILTER (WHERE cmcd_su IS TRUE)::DOUBLE AS avg_startup_buffer_ms,
      AVG(COALESCE(ttfb_ms, ttfb * 1000.0, time_elapsed_usec / 1000.0, elapsed / 1000.0)) FILTER (WHERE cmcd_su IS TRUE)::DOUBLE AS avg_startup_ttfb_ms
    FROM (
      SELECT
        (floor(ts_ms / ${bucketMs}) * ${bucketMs})::BIGINT AS bucket_ms,
        NULLIF(cmcd_ot, '') AS ot_key,
        NULLIF(cmcd_sf, '') AS sf_key,
        cmcd_sid, _fla_source_fields_v1, cmcd_cid, cmcd_br, cmcd_bl, cmcd_bs, cmcd_mtp, cmcd_ot, cmcd_st, cmcd_tb, cmcd_su,
        ttfb_ms, ttfb, time_elapsed_usec, elapsed
      FROM requests
      WHERE ${where}
    ) base
    GROUP BY GROUPING SETS ((), (bucket_ms), (ot_key), (sf_key))`,
    [],
    params.signal,
  );

  const s = coreRows.find((r) => Number(r.grp) === 7);
  const totalRequests = Number(s?.total_requests ?? 0);
  if (!s || totalRequests === 0) {
    return emptyCmcdAggregates(available);
  }

  const activeSessions = Number(s.active_sessions ?? 0);
  const sessionsKnown = s.sid_captured === true;
  // Like High-Scale, quality measurements cover video segments once the window reports object types.
  const hasOt = Number(s.has_ot) > 0;
  const video = hasOt ? "cmcd_ot = 'v'" : "TRUE";
  // High-Scale omits a section when the window never reported the CMCD keys it needs.
  const has = (key: string) => Number(s[`has_${key}`]) > 0;
  // cmcd_bs is a sparse flag (1 only on starvation, NULL otherwise), so buffer-length telemetry
  // proves starvation tracking is active even in healthy windows with 0 starvations.
  const hasBsEffective = has("bs") || has("bl");
  const hasSu = has("su");
  const rebufferEvents = Number(s.rebuffer_events ?? 0);
  const rebufferRate =
    totalRequests > 0 ? roundTo((rebufferEvents * 100) / totalRequests, 2) : 0;
  const avgBitrate = Number(s.avg_bitrate_kbps ?? 0);
  const avgTopBitrate = Number(s.avg_top_bitrate_kbps ?? 0);
  const utilizationRatio =
    avgTopBitrate > 0 ? roundTo((avgBitrate * 100) / avgTopBitrate, 2) : 0;

  const bucketRows = coreRows
    .filter((r) => Number(r.grp) === 3)
    .sort((a, b) => Number(a.bucket_ms ?? 0) - Number(b.bucket_ms ?? 0));
  const otRows = coreRows
    .filter((r) => Number(r.grp) === 5 && r.ot_key != null)
    .sort((a, b) => {
      const diff = Number(b.total_requests ?? 0) - Number(a.total_requests ?? 0);
      if (diff !== 0) return diff;
      const ak = String(a.ot_key);
      const bk = String(b.ot_key);
      return ak < bk ? -1 : ak > bk ? 1 : 0;
    });
  const sfRows = coreRows
    .filter((r) => Number(r.grp) === 6 && r.sf_key != null)
    .sort((a, b) => {
      const rank = sessionsKnown ? "active_sessions" : "total_requests";
      const diff = Number(b[rank] ?? 0) - Number(a[rank] ?? 0);
      if (diff !== 0) return diff;
      const ak = String(a.sf_key);
      const bk = String(b.sf_key);
      return ak < bk ? -1 : ak > bk ? 1 : 0;
    });

  let peakViewers = 0;
  const sessions_ts: Record<string, unknown>[] = [];
  const buffer_health_ts: Record<string, unknown>[] = [];
  const bitrate_ts: Record<string, unknown>[] = [];
  const throughput_ts: Record<string, unknown>[] = [];
  const startup_ts: Record<string, unknown>[] = [];

  for (const b of bucketRows) {
    const tsIso = new Date(Number(b.bucket_ms ?? 0)).toISOString();
    const sess = Number(b.active_sessions ?? 0);
    if (sess > peakViewers) peakViewers = sess;
    const reqs = Number(b.total_requests ?? 0);
    const rebuf = Number(b.rebuffer_events ?? 0);
    const rawEncBr = hasOt ? b.video_avg_bitrate : b.avg_bitrate_kbps;
    const rawTopBr = hasOt ? b.video_avg_top_bitrate : b.avg_top_bitrate_kbps;
    const rawUtil = hasOt ? b.video_utilization_ratio : b.all_utilization_ratio;
    const p10Buf = hasOt ? b.video_p10_buffer_ms : b.all_p10_buffer_ms;
    const p50Buf = hasOt ? b.video_p50_buffer_ms : b.all_p50_buffer_ms;
    const p95Buf = hasOt ? b.video_p95_buffer_ms : b.all_p95_buffer_ms;
    const p50Mtp = hasOt ? b.video_p50_throughput : b.all_p50_throughput;
    const p95Mtp = hasOt ? b.video_p95_throughput : b.all_p95_throughput;
    const p99Mtp = hasOt ? b.video_p99_throughput : b.all_p99_throughput;
    const encBr = Number(rawEncBr ?? 0);
    const topBr = Number(rawTopBr ?? 0);
    const mtp = Number(b.avg_throughput_kbps ?? 0);

    sessions_ts.push({
      bucket: tsIso,
      concurrent_sessions: sess,
      new_sessions: 0,
      rebuffer_session_pct: hasBsEffective && sess > 0 ? roundTo(Number(b.rebuffer_sessions) * 100 / sess, 2) : null,
      timestamp: tsIso,
      active_sessions: sess,
      rebuffer_events: rebuf,
      rebuffer_rate: reqs > 0 ? roundTo((rebuf * 100) / reqs, 2) : 0,
    });
    buffer_health_ts.push({
      bucket: tsIso,
      p50_buffer: nullable(p50Buf),
      p95_buffer: nullable(p95Buf),
      starvation_rate: hasBsEffective && reqs > 0 ? roundTo(rebuf * 100 / reqs, 2) : null,
      timestamp: tsIso,
      avg_buffer_ms: roundTo(Number(b.avg_buffer_ms ?? 0), 1),
      p10_buffer_ms: roundTo(Number(p10Buf ?? 0), 1),
      p50_buffer_ms: roundTo(Number(p50Buf ?? 0), 1),
      rebuffer_events: rebuf,
    });
    bitrate_ts.push({
      bucket: tsIso,
      avg_bitrate: nullable(rawEncBr),
      timestamp: tsIso,
      avg_encoded_bitrate: roundTo(encBr, 1),
      avg_top_bitrate: roundTo(topBr, 1),
      utilization_ratio: rawUtil == null ? null : roundTo(Number(rawUtil), 2),
    });
    throughput_ts.push({
      bucket: tsIso,
      p50: nullable(p50Mtp),
      p95: nullable(p95Mtp),
      p99: nullable(p99Mtp),
      timestamp: tsIso,
      avg_throughput_kbps: roundTo(mtp, 1),
      avg_bitrate_kbps: roundTo(encBr, 1),
      headroom_ratio: encBr > 0 ? roundTo(mtp / encBr, 2) : 0,
    });
    startup_ts.push({
      bucket: tsIso,
      startup_ratio: hasSu && reqs > 0 ? roundTo(Number(b.startup_requests) * 100 / reqs, 2) : null,
      timestamp: tsIso,
      startup_requests: Number(b.startup_requests ?? 0),
      avg_startup_buffer_ms: roundTo(Number(b.avg_startup_buffer_ms ?? 0), 1),
      avg_startup_ttfb_ms: roundTo(Number(b.avg_startup_ttfb_ms ?? 0), 2),
    });
  }

  const rebufferRateSql = sessionsKnown && hasBsEffective
    ? "COUNT(DISTINCT NULLIF(cmcd_sid, '')) FILTER (WHERE cmcd_bs IS TRUE) * 100.0 / NULLIF(COUNT(DISTINCT NULLIF(cmcd_sid, '')), 0)"
    : "NULL";

  const wantSection = (name: string) => !sectionSet || sectionSet.has(name);
  const wantCid = wantSection("top_content") && has("cid");
  const wantGeo = sessionsKnown && hasBsEffective && (wantSection("rebuffer_by_country") || wantSection("rebuffer_by_asn"));
  const wantLadder = wantSection("bitrate_ladder") && has("br");
  const wantSt = wantSection("stream_type_dist") && has("st");
  const wantSessionMetrics =
    wantSection("overview") || wantSection("sessions_ts") || wantSection("session_duration_dist");

  const axes: Array<{ id: "cid" | "country" | "asn" | "ladder" | "st"; expr: string; groupCols: string; having: string }> = [];
  if (wantCid) {
    axes.push({ id: "cid", expr: "content_id", groupCols: "(content_id)", having: "content_id IS NOT NULL" });
  }
  if (wantGeo) {
    axes.push({ id: "country", expr: "country_key", groupCols: "(country_key)", having: "country_key IS NOT NULL AND sessions > 0" });
    axes.push({ id: "asn", expr: "asn_key", groupCols: "(asn_key, asn_name_key)", having: "asn_key IS NOT NULL AND sessions > 0" });
  }
  if (wantLadder) {
    axes.push({ id: "ladder", expr: "br_tier", groupCols: "(br_tier)", having: "br_tier IS NOT NULL" });
  }
  if (wantSt) {
    axes.push({ id: "st", expr: "st_key", groupCols: "(st_key)", having: "st_key IS NOT NULL" });
  }

  const grpById: Partial<Record<"cid" | "country" | "asn" | "ladder" | "st", number>> = {};
  const breakdownSql = (() => {
    if (axes.length === 0) return null;
    const n = axes.length;
    const allMask = (1 << n) - 1;
    const groupingCols = axes.map((a) => a.expr).join(", ");
    const grpExpr = n === 1 ? "0::INTEGER" : `GROUPING(${groupingCols})::INTEGER`;
    const havingParts: string[] = [];
    axes.forEach((a, idx) => {
      const grpVal = n === 1 ? 0 : allMask ^ (1 << (n - 1 - idx));
      grpById[a.id] = grpVal;
      havingParts.push(n === 1 ? a.having : `(GROUPING(${groupingCols}) = ${grpVal} AND ${a.having})`);
    });
    const segRebufferRateSql = hasBsEffective
      ? "COUNT(*) FILTER (WHERE cmcd_bs IS TRUE) * 100.0 / NULLIF(COUNT(*), 0)"
      : "NULL::DOUBLE";
    const tieBreakCols = [
      ...(wantLadder ? ["br_tier ASC NULLS LAST"] : []),
      ...(wantGeo ? ["asn_key ASC NULLS LAST"] : []),
      ...(wantCid ? ["content_id ASC NULLS LAST"] : []),
      ...(wantGeo ? ["country_key ASC NULLS LAST"] : []),
      ...(wantSt ? ["st_key ASC NULLS LAST"] : []),
    ];
    const ladderGrp = grpById.ladder;
    const stGrp = grpById.st;
    const unlimitedGrps = [ladderGrp, stGrp].filter((v): v is number => v !== undefined);
    const rank = sessionsKnown ? "sessions" : "requests";
    const qualifyLimit = `row_number() OVER (PARTITION BY ${grpExpr} ORDER BY ${rank} DESC, ${tieBreakCols.join(", ")}) <= ${topN}`
      + (unlimitedGrps.length ? ` OR grp IN (${unlimitedGrps.join(", ")})` : "");
    return `SELECT
      ${grpExpr} AS grp,
      ${wantCid ? "content_id" : "NULL::VARCHAR AS content_id"},
      ${wantGeo ? "country_key, asn_key, asn_name_key" : "NULL::VARCHAR AS country_key, NULL::BIGINT AS asn_key, NULL::VARCHAR AS asn_name_key"},
      ${wantLadder ? "br_tier" : "NULL::INTEGER AS br_tier"},
      ${wantSt ? "st_key" : "NULL::VARCHAR AS st_key"},
      ${sessionsKnown ? "COUNT(DISTINCT NULLIF(cmcd_sid, ''))" : "NULL"}::BIGINT AS sessions,
      COUNT(*)::BIGINT AS requests,
      (COUNT(*) FILTER (WHERE cmcd_bs IS TRUE))::BIGINT AS rebuffer_events,
      AVG(cmcd_br) FILTER (WHERE ${video})::DOUBLE AS avg_bitrate,
      AVG(cmcd_bl) FILTER (WHERE ${video})::DOUBLE AS avg_buffer_length,
      ${wantGeo ? `QUANTILE_CONT(cmcd_mtp, 0.5) FILTER (WHERE ${video})::DOUBLE` : "NULL::DOUBLE"} AS median_throughput,
      ${rebufferRateSql} AS rebuffer_rate,
      ${segRebufferRateSql} AS seg_rebuffer_rate,
      ${wantGeo ? "AVG(cmcd_mtp)::DOUBLE" : "NULL::DOUBLE"} AS avg_throughput_kbps
    FROM (
      SELECT
        ${wantCid ? "NULLIF(cmcd_cid, '')" : "NULL::VARCHAR"} AS content_id,
        ${wantGeo ? "COALESCE(NULLIF(geo_country, ''), NULLIF(country, ''))" : "NULL::VARCHAR"} AS country_key,
        ${wantGeo ? "COALESCE(client_asn, asn)::BIGINT" : "NULL::BIGINT"} AS asn_key,
        ${wantGeo ? "COALESCE(NULLIF(as_name, ''), 'AS' || CAST(COALESCE(client_asn, asn) AS VARCHAR))" : "NULL::VARCHAR"} AS asn_name_key,
        CASE
          WHEN (${video}) AND cmcd_br IS NOT NULL AND cmcd_br > 0 THEN
            CASE
              WHEN cmcd_br < 1000 THEN 1
              WHEN cmcd_br < 2500 THEN 2
              WHEN cmcd_br < 5000 THEN 3
              WHEN cmcd_br < 10000 THEN 4
              ELSE 5
            END
          ELSE NULL
        END AS br_tier,
        ${wantSt ? "NULLIF(cmcd_st, '')" : "NULL::VARCHAR"} AS st_key,
        cmcd_sid, cmcd_bs, cmcd_br, cmcd_bl, ${wantGeo ? "cmcd_mtp" : "NULL::DOUBLE AS cmcd_mtp"}, cmcd_ot
      FROM requests
      WHERE ${where}
    ) base
    GROUP BY GROUPING SETS (${axes.map((a) => a.groupCols).join(", ")})
    HAVING ${havingParts.join(" OR ")}
    QUALIFY ${qualifyLimit}
    ORDER BY grp, ${rank} DESC, ${tieBreakCols.join(", ")}`;
  })();

  const [sessionAggRows, breakdownRows] = await Promise.all([
    !wantSessionMetrics || !sessionsKnown || activeSessions === 0
      ? Promise.resolve([] as Record<string, unknown>[])
      : engine.executeSql<Record<string, unknown>>(
      `WITH sessions AS (
        SELECT
          cmcd_sid AS sid,
          (floor(MIN(ts_ms) / ${bucketMs}) * ${bucketMs})::BIGINT AS first_bucket_ms,
          (MAX(ts_ms) - MIN(ts_ms)) / 1000.0 AS duration
        FROM requests
        WHERE ${where} AND cmcd_sid IS NOT NULL AND cmcd_sid != ''
        GROUP BY 1
      ),
      classified AS (
        SELECT
          first_bucket_ms,
          duration,
          CASE
            WHEN duration < 30 THEN '<30s'
            WHEN duration < 120 THEN '30s–2m'
            WHEN duration < 300 THEN '2–5m'
            WHEN duration < 600 THEN '5–10m'
            WHEN duration < 1800 THEN '10–30m'
            WHEN duration < 3600 THEN '30m–1h'
            ELSE '>1h'
          END AS duration_bucket
        FROM sessions
      )
      SELECT
        GROUPING(first_bucket_ms, duration_bucket)::INTEGER AS grp,
        first_bucket_ms,
        duration_bucket,
        COUNT(*)::BIGINT AS session_count,
        SUM(duration)::DOUBLE AS total_duration_sec,
        (COUNT(*) FILTER (WHERE duration > 0))::BIGINT AS positive_count,
        SUM(duration) FILTER (WHERE duration > 0)::DOUBLE AS positive_duration_sec
      FROM classified
      GROUP BY GROUPING SETS ((), (first_bucket_ms), (duration_bucket))`,
      [],
      params.signal,
    ),
    breakdownSql == null
      ? Promise.resolve([] as Record<string, unknown>[])
      : engine.executeSql<Record<string, unknown>>(breakdownSql, [], params.signal),
  ]);
  await asnNamesReady;

  const sessionSummary = sessionAggRows.find((r) => Number(r.grp) === 3);
  const totalSessions = Number(sessionSummary?.session_count ?? 0);
  const totalDurationSec = Number(sessionSummary?.total_duration_sec ?? 0);
  const avgSessionDuration =
    totalSessions > 0 ? roundTo(totalDurationSec / totalSessions, 1) : 0;

  const newSessionsByBucket = new Map<string, number>();
  const durationBucketCounts = new Map<string, number>();
  for (const row of sessionAggRows) {
    const grp = Number(row.grp);
    if (grp === 1 && row.first_bucket_ms != null) {
      newSessionsByBucket.set(
        new Date(Number(row.first_bucket_ms)).toISOString(),
        Number(row.session_count ?? 0),
      );
    } else if (grp === 2 && row.duration_bucket != null) {
      durationBucketCounts.set(String(row.duration_bucket), Number(row.session_count ?? 0));
    }
  }
  for (const point of sessions_ts) {
    point.new_sessions = newSessionsByBucket.get(String(point.bucket)) ?? 0;
  }
  const session_duration_dist = CMCD_SESSION_DURATION_BUCKETS.filter((bucket) => durationBucketCounts.get(bucket)).map((bucket) => {
    const count = durationBucketCounts.get(bucket) ?? 0;
    return {
      bucket,
      duration_bucket: bucket,
      session_count: count,
      sessions: count,
      pct:
        totalSessions > 0
          ? roundTo((count * 100) / totalSessions, 2)
          : 0,
    };
  });

  const topContentRows = grpById.cid === undefined ? [] : breakdownRows.filter((r) => Number(r.grp) === grpById.cid);
  const countryRows = grpById.country === undefined ? [] : breakdownRows.filter((r) => Number(r.grp) === grpById.country);
  const asnRows = grpById.asn === undefined ? [] : breakdownRows.filter((r) => Number(r.grp) === grpById.asn);
  const ladderRows = grpById.ladder === undefined
    ? []
    : breakdownRows
        .filter((r) => Number(r.grp) === grpById.ladder && r.br_tier != null)
        .sort((a, b) => Number(a.br_tier) - Number(b.br_tier));
  const stRows = grpById.st === undefined
    ? []
    : breakdownRows
        .filter((r) => Number(r.grp) === grpById.st && r.st_key != null)
        .sort((a, b) => {
          const rank = sessionsKnown ? "sessions" : "requests";
          const diff = Number(b[rank] ?? 0) - Number(a[rank] ?? 0);
          if (diff !== 0) return diff;
          const ak = String(a.st_key);
          const bk = String(b.st_key);
          return ak < bk ? -1 : ak > bk ? 1 : 0;
        });

  return {
    available,
    has_data: true,
    _approx: true,
    _approx_note: "Throughput percentiles use approximate quantiles.",
    overview: {
      active_sessions: sessionsKnown ? activeSessions : null,
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: totalSessions > 0 ? Math.round(totalDurationSec / totalSessions) : null,
      rebuffer_rate: sessionsKnown && hasBsEffective && activeSessions ? roundTo(Number(s.rebuffer_sessions) * 100 / activeSessions, 2) : null,
      avg_bitrate: nullable(hasOt ? s.video_avg_bitrate : s.avg_bitrate_kbps),
      avg_buffer_length: nullable(hasOt ? s.video_avg_buffer : s.avg_buffer_ms),
      median_throughput: nullable(hasOt ? s.video_p50_throughput : s.all_p50_throughput),
    },
    summary: {
      active_sessions: sessionsKnown ? activeSessions : null,
      total_requests: totalRequests,
      rebuffer_events: rebufferEvents,
      rebuffer_rate: rebufferRate,
      avg_bitrate_kbps: roundTo(avgBitrate, 1),
      avg_buffer_ms: roundTo(Number(s.avg_buffer_ms ?? 0), 1),
      avg_throughput_kbps: roundTo(Number(s.avg_throughput_kbps ?? 0), 1),
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: sessionsKnown ? avgSessionDuration : null,
      utilization_ratio: utilizationRatio,
    },
    ...padCmcdTimeseries(
      {
        sessions_ts: sessionsKnown ? sessions_ts : [],
        buffer_health_ts: has("bl") ? buffer_health_ts : [],
        bitrate_ts: has("br") ? bitrate_ts : [],
        throughput_ts: has("mtp") ? throughput_ts : [],
        startup_ts: hasSu ? startup_ts : [],
      },
      params.start_time,
      params.end_time,
      bucketMs,
    ),
    top_content: !wantCid ? [] : topContentRows.map((r) => ({
      content_id: String(r.content_id ?? "Unknown"),
      sessions: sessionsKnown ? Number(r.sessions ?? 0) : null,
      session_count: sessionsKnown ? Number(r.sessions ?? 0) : null,
      requests: Number(r.requests ?? 0),
      avg_bitrate_kbps: roundTo(Number(r.avg_bitrate ?? 0), 1),
      avg_bitrate: nullable(r.avg_bitrate),
      avg_buffer_length: nullable(r.avg_buffer_length),
      rebuffer_rate: nullable(r.rebuffer_rate),
    })),
    rebuffer_by_country: !wantGeo ? [] : countryRows.map((r) => ({
      country: String(r.country_key ?? "Unknown"),
      session_count: Number(r.sessions ?? 0),
      median_throughput: nullable(r.median_throughput),
      sessions: Number(r.sessions ?? 0),
      requests: Number(r.requests ?? 0),
      rebuffer_events: Number(r.rebuffer_events ?? 0),
      rebuffer_rate: nullable(r.rebuffer_rate),
    })),
    rebuffer_by_asn: !wantGeo ? [] : asnRows.map((r) => {
      const asn = Number(r.asn_key ?? 0);
      const rawName = String(r.asn_name_key ?? "").trim();
      const label = formatAsnDisplayLabel(asn, rawName);
      return {
        asn,
        as_name: rawName && !/^AS\d+$/i.test(rawName) ? rawName : label,
        label,
        session_count: Number(r.sessions ?? 0),
        avg_bitrate: nullable(r.avg_bitrate),
        avg_buffer_length: nullable(r.avg_buffer_length),
        sessions: Number(r.sessions ?? 0),
        requests: Number(r.requests ?? 0),
        rebuffer_events: Number(r.rebuffer_events ?? 0),
        rebuffer_rate: nullable(r.rebuffer_rate),
        avg_throughput_kbps: roundTo(Number(r.avg_throughput_kbps ?? 0), 1),
      };
    }),
    object_type_dist: otRows.map((r) => ({
      object_type: String(r.ot_key ?? "unknown"),
      request_count: Number(r.total_requests ?? 0),
      requests: Number(r.total_requests ?? 0),
      pct:
        totalRequests > 0
          ? roundTo((Number(r.total_requests ?? 0) * 100) / totalRequests, 2)
          : 0,
    })),
    streaming_format_dist: sfRows.map((r) => ({
      format: String(r.sf_key ?? "unknown"),
      streaming_format: String(r.sf_key ?? "unknown"),
      session_count: sessionsKnown ? Number(r.active_sessions ?? 0) : null,
      requests: Number(r.total_requests ?? 0),
      pct:
        totalRequests > 0
          ? roundTo((Number(r.total_requests ?? 0) * 100) / totalRequests, 2)
          : 0,
    })),
    session_duration_dist,
    bitrate_ladder: !wantLadder
      ? []
      : ladderRows
          .filter((r) => Number(r.br_tier) in BITRATE_LADDER_TIERS)
          .map((r) => ({
            tier: BITRATE_LADDER_TIERS[Number(r.br_tier)],
            request_count: Number(r.requests ?? 0),
            session_count: sessionsKnown ? Number(r.sessions ?? 0) : null,
            avg_bitrate: r.avg_bitrate == null ? null : roundTo(Number(r.avg_bitrate), 2),
            rebuffer_rate: hasBsEffective && r.seg_rebuffer_rate != null ? roundTo(Number(r.seg_rebuffer_rate), 2) : null,
          })),
    stream_type_dist: !wantSt
      ? []
      : stRows.map((r) => ({
          stream_type: String(r.st_key ?? "unknown"),
          session_count: sessionsKnown ? Number(r.sessions ?? 0) : null,
          request_count: Number(r.requests ?? 0),
        })),
  };
}

export async function queryCmcdAggregatesChunked(
  params: CmcdQueryParams,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
): Promise<ReturnType<typeof emptyCmcdAggregates>> {
  const available =
    typeof params.available === "boolean"
      ? params.available
      : (await resolveCmcdServiceEnabled(params.service_id, params.signal ?? new AbortController().signal)).enabled;
  const sectionSet = params.sections?.length ? new Set(params.sections) : null;
  const breakdownOnly = isBreakdownOnlySections(params.sections);
  const asnNamesReady = !sectionSet || sectionSet.has("rebuffer_by_asn") ? loadAsnNames() : Promise.resolve();
  const bucketMs = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const wantSection = (name: string) => !sectionSet || sectionSet.has(name);
  const nullable = (value: unknown) => {
    if (value == null) return null;
    const n = Number(value);
    return Number.isFinite(n) ? roundTo(n, 2) : null;
  };
  const addQ = (d: TDigest, r: Record<string, unknown>, prefix: string) => {
    const n = Number(r[`${prefix}_n`] ?? 0);
    if (!Number.isFinite(n) || n <= 0) return;
    const qs = r[`${prefix}_qs`] as unknown[] | undefined;
    d.addQuantileSummary({
      count: n,
      min: r[`${prefix}_min`] != null ? Number(r[`${prefix}_min`]) : null,
      p10: qs?.[0] != null ? Number(qs[0]) : null,
      p25: qs?.[1] != null ? Number(qs[1]) : null,
      p50: qs?.[2] != null ? Number(qs[2]) : null,
      p75: qs?.[3] != null ? Number(qs[3]) : null,
      p90: qs?.[4] != null ? Number(qs[4]) : null,
      p95: qs?.[5] != null ? Number(qs[5]) : null,
      p99: qs?.[6] != null ? Number(qs[6]) : null,
      max: r[`${prefix}_max`] != null ? Number(r[`${prefix}_max`]) : null,
    });
  };

  let totalRequests = 0; let rebufferEvents = 0;
  let sessionsKnown = true;
  let hasBs = 0; let hasOt = 0; let hasBl = 0; let hasBr = 0; let hasMtp = 0; let hasSu = 0;
  let brSum = 0; let brCnt = 0; let tbSum = 0; let tbCnt = 0; let blSum = 0; let blCnt = 0; let mtpSum = 0; let mtpCnt = 0;
  let vBrSum = 0; let vBrCnt = 0; let vBlSum = 0; let vBlCnt = 0;
  const allSid = new Hll();
  const rebufSid = new Hll();
  const allMtpDigest = new TDigest();
  const vMtpDigest = new TDigest();

  type BucketAcc = {
    bucketMs: number; total: number; sids: Hll; rebufSids: Hll; rebufEvents: number;
    brSum: number; brCnt: number; tbSum: number; tbCnt: number; blSum: number; blCnt: number;
    mtpSum: number; mtpCnt: number; vBrSum: number; vBrCnt: number; vTbSum: number; vTbCnt: number;
    allUtilSum: number; allUtilCnt: number; vUtilSum: number; vUtilCnt: number;
    allBl: TDigest; vBl: TDigest; allMtp: TDigest; vMtp: TDigest;
    suReqs: number; suBlSum: number; suBlCnt: number; suTtfbSum: number; suTtfbCnt: number;
  };
  const bucketsMap = new Map<number, BucketAcc>();
  const otMap = new Map<string, number>();
  const sfMap = new Map<string, { reqs: number; sids: Hll }>();
  const sidSpans = new Map<string, { minTs: number; maxTs: number }>();

  type AxisAcc = {
    reqs: number; sids: Hll; rebufSids: Hll; rebufEvents: number;
    brSum: number; brCnt: number; blSum: number; blCnt: number; mtpSum: number; mtpCnt: number; mtp: TDigest;
    label?: string;
  };
  const emptyAxis = (): AxisAcc => ({
    reqs: 0, sids: new Hll(), rebufSids: new Hll(), rebufEvents: 0,
    brSum: 0, brCnt: 0, blSum: 0, blCnt: 0, mtpSum: 0, mtpCnt: 0, mtp: new TDigest(),
  });
  const cidAxes = new Map<string, AxisAcc>();
  const countryAxes = new Map<string, AxisAcc>();
  const asnAxes = new Map<number, AxisAcc>();
  const ladderAxes = new Map<number, AxisAcc>();
  const stAxes = new Map<string, AxisAcc>();

  await streamChunks(async (engine) => {
    const chunkParams: CmcdQueryParams = { ...params, engine, customColumnTypes: engine.getCustomColumnTypes?.() };
    const where = buildCmcdWhere(chunkParams);
    const rawPresent = await engine.getPresentColumns?.();
    const presentCols =
      rawPresent && rawPresent.size > 0
        ? rawPresent
        : new Set(
            (await engine.executeSql<{ column_name?: string }>("DESCRIBE requests", [], params.signal).catch(() => []))
              .map((r) => String(r.column_name ?? ""))
              .filter(Boolean),
          );
    const hasCol = (col: string) => presentCols.size === 0 || presentCols.has(col);
    const hasSidCol = hasCol("cmcd_sid");
    const hasBsCol = hasCol("cmcd_bs");
    const hasOtCol = hasCol("cmcd_ot");
    const hasBlCol = hasCol("cmcd_bl");
    const hasBrCol = hasCol("cmcd_br");
    const hasMtpCol = hasCol("cmcd_mtp");
    const hasSfCol = hasCol("cmcd_sf");
    const hasStCol = hasCol("cmcd_st");
    const hasSuCol = hasCol("cmcd_su");
    const hasCidCol = hasCol("cmcd_cid");
    const hasTbCol = hasCol("cmcd_tb");
    const otCond = hasOtCol ? "cmcd_ot = 'v'" : "FALSE";
    const includeOtInCore = !breakdownOnly && hasOtCol;
    const coreSelectCols = `
        COUNT(*)::BIGINT AS total_requests,
        ${hasCol("_fla_source_fields_v1") ? SID_CAPTURE_SQL : "BOOL_AND(NULLIF(cmcd_sid, '') IS NOT NULL)"} AS sid_captured,
        ${hasBsCol ? "(COUNT(*) FILTER (WHERE cmcd_bs IS TRUE))::BIGINT" : "0::BIGINT"} AS rebuffer_events,
        ${hasBsCol ? "COUNT(cmcd_bs)" : "0::BIGINT"} AS has_bs,
        ${hasOtCol ? "COUNT(NULLIF(cmcd_ot, ''))" : "0::BIGINT"} AS has_ot,
        ${hasBlCol ? "COUNT(cmcd_bl)" : "0::BIGINT"} AS has_bl,
        ${hasBrCol ? "COUNT(cmcd_br)" : "0::BIGINT"} AS has_br,
        ${hasMtpCol ? "COUNT(cmcd_mtp)" : "0::BIGINT"} AS has_mtp,
        ${hasStCol ? "COUNT(NULLIF(cmcd_st, ''))" : "0::BIGINT"} AS has_st,
        ${hasSuCol ? "COUNT(cmcd_su)" : "0::BIGINT"} AS has_su,
        ${hasCidCol ? "COUNT(NULLIF(cmcd_cid, ''))" : "0::BIGINT"} AS has_cid,
        ${hasBrCol && !breakdownOnly ? "SUM(cmcd_br)::DOUBLE AS br_sum, COUNT(cmcd_br)::BIGINT AS br_cnt" : "0::DOUBLE AS br_sum, 0::BIGINT AS br_cnt"},
        ${hasTbCol && !breakdownOnly ? "SUM(cmcd_tb)::DOUBLE AS tb_sum, COUNT(cmcd_tb)::BIGINT AS tb_cnt" : "0::DOUBLE AS tb_sum, 0::BIGINT AS tb_cnt"},
        ${hasBlCol && !breakdownOnly ? "SUM(cmcd_bl)::DOUBLE AS bl_sum, COUNT(cmcd_bl)::BIGINT AS bl_cnt" : "0::DOUBLE AS bl_sum, 0::BIGINT AS bl_cnt"},
        ${hasMtpCol && !breakdownOnly ? "SUM(cmcd_mtp)::DOUBLE AS mtp_sum, COUNT(cmcd_mtp)::BIGINT AS mtp_cnt" : "0::DOUBLE AS mtp_sum, 0::BIGINT AS mtp_cnt"},
        ${hasBrCol && !breakdownOnly ? `SUM(cmcd_br) FILTER (WHERE ${otCond})::DOUBLE AS v_br_sum, COUNT(cmcd_br) FILTER (WHERE ${otCond})::BIGINT AS v_br_cnt` : "0::DOUBLE AS v_br_sum, 0::BIGINT AS v_br_cnt"},
        ${hasBlCol && !breakdownOnly ? `SUM(cmcd_bl) FILTER (WHERE ${otCond})::DOUBLE AS v_bl_sum, COUNT(cmcd_bl) FILTER (WHERE ${otCond})::BIGINT AS v_bl_cnt` : "0::DOUBLE AS v_bl_sum, 0::BIGINT AS v_bl_cnt"},
        ${hasMtpCol && !breakdownOnly ? `COUNT(cmcd_mtp) AS mtp_n, MIN(cmcd_mtp)::DOUBLE AS mtp_min,
        QUANTILE_CONT(cmcd_mtp, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS mtp_qs,
        MAX(cmcd_mtp)::DOUBLE AS mtp_max,
        COUNT(cmcd_mtp) FILTER (WHERE ${otCond}) AS v_mtp_n,
        MIN(cmcd_mtp) FILTER (WHERE ${otCond})::DOUBLE AS v_mtp_min,
        QUANTILE_CONT(cmcd_mtp, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE ${otCond}) AS v_mtp_qs,
        MAX(cmcd_mtp) FILTER (WHERE ${otCond})::DOUBLE AS v_mtp_max` : "0::BIGINT AS mtp_n, NULL::DOUBLE AS mtp_min, NULL AS mtp_qs, NULL::DOUBLE AS mtp_max, 0::BIGINT AS v_mtp_n, NULL::DOUBLE AS v_mtp_min, NULL AS v_mtp_qs, NULL::DOUBLE AS v_mtp_max"}`;
    const coreBaseCols = [
      ...(hasSidCol ? ["cmcd_sid"] : []),
      ...(hasCol("_fla_source_fields_v1") ? ["_fla_source_fields_v1"] : []),
      ...(hasBsCol ? ["cmcd_bs"] : []),
      ...(hasOtCol ? ["cmcd_ot", "NULLIF(cmcd_ot, '') AS ot_key"] : []),
      ...(hasBlCol ? ["cmcd_bl"] : []),
      ...(hasBrCol ? ["cmcd_br"] : []),
      ...(hasMtpCol ? ["cmcd_mtp"] : []),
      ...(hasStCol ? ["cmcd_st"] : []),
      ...(hasSuCol ? ["cmcd_su"] : []),
      ...(hasCidCol ? ["cmcd_cid"] : []),
      ...(hasTbCol ? ["cmcd_tb"] : []),
    ];
    const core = includeOtInCore
      ? await engine.executeSql<Record<string, unknown>>(
          `SELECT GROUPING(ot_key)::INTEGER AS grp, ot_key, ${coreSelectCols}
           FROM (SELECT ${coreBaseCols.join(", ")} FROM requests WHERE ${where}) base
           GROUP BY GROUPING SETS ((), (ot_key))`,
          [],
          params.signal,
        )
      : await engine.executeSql<Record<string, unknown>>(
          `SELECT 1::INTEGER AS grp, NULL::VARCHAR AS ot_key, ${coreSelectCols}
           FROM requests WHERE ${where}`,
          [],
          params.signal,
        );
    const c0 = core.find((r) => Number(r.grp) === 1);
    if (!c0 || Number(c0.total_requests ?? 0) === 0) return;

    totalRequests += Number(c0.total_requests ?? 0);
    sessionsKnown &&= c0.sid_captured === true;
    rebufferEvents += Number(c0.rebuffer_events ?? 0);
    hasBs += Number(c0.has_bs ?? 0); hasOt += Number(c0.has_ot ?? 0);
    hasBl += Number(c0.has_bl ?? 0); hasBr += Number(c0.has_br ?? 0);
    hasMtp += Number(c0.has_mtp ?? 0);
    hasSu += Number(c0.has_su ?? 0);
    brSum += Number(c0.br_sum ?? 0); brCnt += Number(c0.br_cnt ?? 0);
    tbSum += Number(c0.tb_sum ?? 0); tbCnt += Number(c0.tb_cnt ?? 0);
    blSum += Number(c0.bl_sum ?? 0); blCnt += Number(c0.bl_cnt ?? 0);
    mtpSum += Number(c0.mtp_sum ?? 0); mtpCnt += Number(c0.mtp_cnt ?? 0);
    vBrSum += Number(c0.v_br_sum ?? 0); vBrCnt += Number(c0.v_br_cnt ?? 0);
    vBlSum += Number(c0.v_bl_sum ?? 0); vBlCnt += Number(c0.v_bl_cnt ?? 0);
    addQ(allMtpDigest, c0, "mtp");
    addQ(vMtpDigest, c0, "v_mtp");
    if (includeOtInCore) {
      for (const r of core) {
        if (Number(r.grp) !== 0 || r.ot_key == null) continue;
        const k = String(r.ot_key);
        otMap.set(k, (otMap.get(k) ?? 0) + Number(r.total_requests ?? 0));
      }
    }

    const isChunkVideo = Number(c0.has_ot ?? 0) > 0;
    const chunkVideo = isChunkVideo ? "cmcd_ot = 'v'" : "TRUE";
    const wantBucket = !breakdownOnly;
    const wantSf = !breakdownOnly && hasSfCol;
    const wantCid = wantSection("top_content") && Number(c0.has_cid ?? 0) > 0;
    const wantCountry = sessionsKnown && wantSection("rebuffer_by_country") && (hasCol("geo_country") || hasCol("country"));
    const wantAsn = sessionsKnown && wantSection("rebuffer_by_asn") && (hasCol("client_asn") || hasCol("asn"));
    const wantLadder = wantSection("bitrate_ladder") && Number(c0.has_br ?? 0) > 0;
    const wantSt = wantSection("stream_type_dist") && Number(c0.has_st ?? 0) > 0;

    type ChunkAxis = {
      id: "bucket" | "sf" | "cid" | "country" | "asn" | "ladder" | "st";
      flagCol: string;
      groupCols: string;
      having: string;
    };
    const axes: ChunkAxis[] = [];
    if (wantBucket) axes.push({ id: "bucket", flagCol: "bucket_ms", groupCols: "(bucket_ms)", having: "TRUE" });
    if (wantSf) axes.push({ id: "sf", flagCol: "sf_key", groupCols: "(sf_key)", having: "sf_key IS NOT NULL" });
    if (wantCid) axes.push({ id: "cid", flagCol: "cid_key", groupCols: "(cid_key)", having: "cid_key IS NOT NULL" });
    if (wantCountry) axes.push({ id: "country", flagCol: "country_key", groupCols: "(country_key)", having: "country_key IS NOT NULL" });
    if (wantAsn) axes.push({ id: "asn", flagCol: "asn_key", groupCols: "(asn_key, asn_label)", having: "asn_key IS NOT NULL" });
    if (wantLadder) axes.push({ id: "ladder", flagCol: "br_tier", groupCols: "(br_tier)", having: "br_tier IS NOT NULL" });
    if (wantSt) axes.push({ id: "st", flagCol: "st_key", groupCols: "(st_key)", having: "st_key IS NOT NULL" });

    const mergeAxisRows = <K extends string | number>(rows: Record<string, unknown>[], map: Map<K, AxisAcc>, keyFn: (r: Record<string, unknown>) => K | null | undefined, labelFn?: (r: Record<string, unknown>) => string | undefined) => {
      for (const r of rows) {
        const k = keyFn(r);
        if (k == null || k === "") continue;
        let cur = map.get(k);
        if (!cur) { cur = emptyAxis(); if (labelFn) cur.label = labelFn(r); map.set(k, cur); }
        cur.reqs += Number(r.reqs ?? 0);
        cur.rebufEvents += Number(r.rebuf_events ?? 0);
        if (Array.isArray(r.sids)) for (const s of r.sids) if (s != null) cur.sids.add(String(s));
        if (Array.isArray(r.rebuf_sids)) for (const s of r.rebuf_sids) if (s != null) cur.rebufSids.add(String(s));
        cur.brSum += Number(r.br_sum ?? 0); cur.brCnt += Number(r.br_cnt ?? 0);
        cur.blSum += Number(r.bl_sum ?? 0); cur.blCnt += Number(r.bl_cnt ?? 0);
        cur.mtpSum += Number(r.mtp_sum ?? 0); cur.mtpCnt += Number(r.mtp_cnt ?? 0);
        addQ(cur.mtp, r, "mtp");
      }
    };

    const sidPromise = !breakdownOnly && hasSidCol
      ? engine.executeSql<Record<string, unknown>>(
          `SELECT cmcd_sid AS sid, MIN(ts_ms) AS min_ts, MAX(ts_ms) AS max_ts,
            ${hasBsCol ? "BOOL_OR(cmcd_bs IS TRUE)" : "FALSE"} AS has_rebuf
           FROM requests WHERE ${where} AND cmcd_sid IS NOT NULL AND cmcd_sid != '' GROUP BY 1`,
          [],
          params.signal,
        )
      : Promise.resolve([] as Record<string, unknown>[]);

    const grpById: Partial<Record<ChunkAxis["id"], number>> = {};
    const groupPromise = (() => {
      if (axes.length === 0) return Promise.resolve([] as Record<string, unknown>[]);
      const n = axes.length;
      const allMask = (1 << n) - 1;
      const groupingCols = axes.map((a) => a.flagCol).join(", ");
      const grpExpr = n === 1 ? "0::INTEGER" : `GROUPING(${groupingCols})::INTEGER`;
      const havingParts: string[] = [];
      axes.forEach((a, idx) => {
        const grpVal = n === 1 ? 0 : allMask ^ (1 << (n - 1 - idx));
        grpById[a.id] = grpVal;
        havingParts.push(n === 1 ? a.having : `(GROUPING(${groupingCols}) = ${grpVal} AND ${a.having})`);
      });

      const countryArms = [
        ...(hasCol("geo_country") ? ["NULLIF(geo_country, '')"] : []),
        ...(hasCol("country") ? ["NULLIF(country, '')"] : []),
      ];
      const countryExpr = countryArms.length > 1
        ? `COALESCE(${countryArms.join(", ")})`
        : countryArms[0] ?? "NULL::VARCHAR";
      const asnArms = [
        ...(hasCol("client_asn") ? ["client_asn"] : []),
        ...(hasCol("asn") ? ["asn"] : []),
      ];
      const asnRaw = asnArms.length > 1
        ? `COALESCE(${asnArms.join(", ")})`
        : asnArms[0] ?? "NULL::BIGINT";
      const asnLabelExpr = hasCol("as_name")
        ? `COALESCE(NULLIF(as_name, ''), 'AS' || CAST(${asnRaw} AS VARCHAR))`
        : `'AS' || CAST(${asnRaw} AS VARCHAR)`;
      const ttfbArms = [
        ...(hasCol("ttfb_ms") ? ["ttfb_ms"] : []),
        ...(hasCol("ttfb") ? ["ttfb * 1000.0"] : []),
        ...(hasCol("time_elapsed_usec") ? ["time_elapsed_usec / 1000.0"] : []),
        ...(hasCol("elapsed") ? ["elapsed / 1000.0"] : []),
      ];
      const ttfbExpr = ttfbArms.length > 0 ? `COALESCE(${ttfbArms.join(", ")})` : "NULL::DOUBLE";

      const wantAnyRebuf = wantBucket || wantCid || wantCountry || wantAsn || wantLadder;
      const wantAnyRebufSids = wantBucket || wantCid || wantCountry || wantAsn;
      const wantAllBr = wantBucket || (!isChunkVideo && (wantCid || wantAsn || wantLadder));
      const wantVBr = wantBucket || (isChunkVideo && (wantCid || wantAsn || wantLadder));
      const wantAllBl = wantBucket || (!isChunkVideo && (wantCid || wantAsn));
      const wantVBl = wantBucket || (isChunkVideo && (wantCid || wantAsn));
      const wantAllMtpSum = wantBucket || wantAsn;
      const wantAllMtpQ = wantBucket || (!isChunkVideo && wantCountry);
      const wantVMtpQ = wantBucket || (isChunkVideo && wantCountry);

      const baseCols = [
        ...(wantBucket ? [`(floor(ts_ms / ${bucketMs}) * ${bucketMs})::BIGINT AS bucket_ms`] : []),
        ...(wantSf ? ["NULLIF(cmcd_sf, '') AS sf_key"] : []),
        ...(wantCid ? ["NULLIF(cmcd_cid, '') AS cid_key"] : []),
        ...(wantCountry ? [`${countryExpr} AS country_key`] : []),
        ...(wantAsn ? [`(${asnRaw})::BIGINT AS asn_key`, `${asnLabelExpr} AS asn_label`] : []),
        ...(wantLadder
          ? [
              `CASE WHEN (${chunkVideo}) AND cmcd_br IS NOT NULL AND cmcd_br > 0 THEN CASE WHEN cmcd_br < 1000 THEN 1 WHEN cmcd_br < 2500 THEN 2 WHEN cmcd_br < 5000 THEN 3 WHEN cmcd_br < 10000 THEN 4 ELSE 5 END ELSE NULL END AS br_tier`,
            ]
          : []),
        ...(wantSt ? ["NULLIF(cmcd_st, '') AS st_key"] : []),
        ...(hasSidCol ? ["NULLIF(cmcd_sid, '') AS sid_val"] : []),
        ...(hasBsCol ? ["cmcd_bs"] : []),
        ...(hasOtCol ? ["cmcd_ot"] : []),
        ...(hasBrCol ? ["cmcd_br"] : []),
        ...(hasTbCol ? ["cmcd_tb"] : []),
        ...(hasBlCol ? ["cmcd_bl"] : []),
        ...(hasMtpCol ? ["cmcd_mtp"] : []),
        ...(wantBucket && hasSuCol ? ["cmcd_su", `${ttfbExpr} AS ttfb_val`] : []),
      ];

      const selectMetrics = [
        `${grpExpr} AS grp`,
        ...(wantBucket ? ["bucket_ms"] : []),
        ...(wantSf ? ["sf_key"] : []),
        ...(wantCid ? ["cid_key"] : []),
        ...(wantCountry ? ["country_key"] : []),
        ...(wantAsn ? ["asn_key", "asn_label"] : []),
        ...(wantLadder ? ["br_tier"] : []),
        ...(wantSt ? ["st_key"] : []),
        "COUNT(*)::BIGINT AS reqs",
        hasSidCol ? "LIST(DISTINCT sid_val) AS sids" : "NULL AS sids",
        wantAnyRebuf && hasBsCol
          ? "(COUNT(*) FILTER (WHERE cmcd_bs IS TRUE))::BIGINT AS rebuf_events"
          : "0::BIGINT AS rebuf_events",
        wantAnyRebufSids && hasSidCol && hasBsCol
          ? "LIST(DISTINCT sid_val) FILTER (WHERE cmcd_bs IS TRUE) AS rebuf_sids"
          : "NULL AS rebuf_sids",
        ...(wantAllBr && hasBrCol
          ? ["SUM(cmcd_br)::DOUBLE AS br_sum", "COUNT(cmcd_br)::BIGINT AS br_cnt"]
          : []),
        ...(wantVBr && hasBrCol
          ? [`SUM(cmcd_br) FILTER (WHERE ${otCond})::DOUBLE AS v_br_sum`, `COUNT(cmcd_br) FILTER (WHERE ${otCond})::BIGINT AS v_br_cnt`]
          : []),
        ...(wantBucket && hasTbCol
          ? [
              "SUM(cmcd_tb)::DOUBLE AS tb_sum",
              "COUNT(cmcd_tb)::BIGINT AS tb_cnt",
              `SUM(cmcd_tb) FILTER (WHERE ${otCond})::DOUBLE AS v_tb_sum`,
              `COUNT(cmcd_tb) FILTER (WHERE ${otCond})::BIGINT AS v_tb_cnt`,
            ]
          : []),
        ...(wantBucket && hasBrCol && hasTbCol
          ? [
              "SUM(cmcd_br / cmcd_tb) FILTER (WHERE cmcd_tb > 0)::DOUBLE AS all_util_sum",
              "COUNT(cmcd_br / cmcd_tb) FILTER (WHERE cmcd_tb > 0)::BIGINT AS all_util_cnt",
              `SUM(cmcd_br / cmcd_tb) FILTER (WHERE ${otCond} AND cmcd_tb > 0)::DOUBLE AS v_util_sum`,
              `COUNT(cmcd_br / cmcd_tb) FILTER (WHERE ${otCond} AND cmcd_tb > 0)::BIGINT AS v_util_cnt`,
            ]
          : []),
        ...(wantAllBl && hasBlCol
          ? ["SUM(cmcd_bl)::DOUBLE AS bl_sum", "COUNT(cmcd_bl)::BIGINT AS bl_cnt"]
          : []),
        ...(wantVBl && hasBlCol
          ? [`SUM(cmcd_bl) FILTER (WHERE ${otCond})::DOUBLE AS v_bl_sum`, `COUNT(cmcd_bl) FILTER (WHERE ${otCond})::BIGINT AS v_bl_cnt`]
          : []),
        ...(wantAllMtpSum && hasMtpCol
          ? ["SUM(cmcd_mtp)::DOUBLE AS mtp_sum", "COUNT(cmcd_mtp)::BIGINT AS mtp_cnt"]
          : []),
        ...(wantBucket && hasBlCol
          ? [
              "COUNT(cmcd_bl) AS bl_n",
              "MIN(cmcd_bl)::DOUBLE AS bl_min",
              "QUANTILE_CONT(cmcd_bl, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS bl_qs",
              "MAX(cmcd_bl)::DOUBLE AS bl_max",
              `COUNT(cmcd_bl) FILTER (WHERE ${otCond}) AS v_bl_n`,
              `MIN(cmcd_bl) FILTER (WHERE ${otCond})::DOUBLE AS v_bl_min`,
              `QUANTILE_CONT(cmcd_bl, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE ${otCond}) AS v_bl_qs`,
              `MAX(cmcd_bl) FILTER (WHERE ${otCond})::DOUBLE AS v_bl_max`,
            ]
          : []),
        ...(wantAllMtpQ && hasMtpCol
          ? [
              "COUNT(cmcd_mtp) AS mtp_n",
              "MIN(cmcd_mtp)::DOUBLE AS mtp_min",
              "QUANTILE_CONT(cmcd_mtp, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS mtp_qs",
              "MAX(cmcd_mtp)::DOUBLE AS mtp_max",
            ]
          : []),
        ...(wantVMtpQ && hasMtpCol
          ? [
              `COUNT(cmcd_mtp) FILTER (WHERE ${otCond}) AS v_mtp_n`,
              `MIN(cmcd_mtp) FILTER (WHERE ${otCond})::DOUBLE AS v_mtp_min`,
              `QUANTILE_CONT(cmcd_mtp, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) FILTER (WHERE ${otCond}) AS v_mtp_qs`,
              `MAX(cmcd_mtp) FILTER (WHERE ${otCond})::DOUBLE AS v_mtp_max`,
            ]
          : []),
        ...(wantBucket && hasSuCol
          ? [
              "(COUNT(*) FILTER (WHERE cmcd_su IS TRUE))::BIGINT AS su_reqs",
              ...(hasBlCol
                ? [
                    "SUM(cmcd_bl) FILTER (WHERE cmcd_su IS TRUE)::DOUBLE AS su_bl_sum",
                    "COUNT(cmcd_bl) FILTER (WHERE cmcd_su IS TRUE)::BIGINT AS su_bl_cnt",
                  ]
                : []),
              "SUM(ttfb_val) FILTER (WHERE cmcd_su IS TRUE)::DOUBLE AS su_ttfb_sum",
              "COUNT(ttfb_val) FILTER (WHERE cmcd_su IS TRUE)::BIGINT AS su_ttfb_cnt",
            ]
          : []),
      ];

      const sql = `
        SELECT ${selectMetrics.join(", ")}
        FROM (
          SELECT ${baseCols.join(", ")}
          FROM requests WHERE ${where}
        ) base
        GROUP BY GROUPING SETS (${axes.map((a) => a.groupCols).join(", ")})
        HAVING ${havingParts.join(" OR ")}
      `.trim();
      return engine.executeSql<Record<string, unknown>>(sql, [], params.signal);
    })();

    const [sidRows, groupRows] = await Promise.all([sidPromise, groupPromise]);

    for (const r of sidRows) {
      const sid = String(r.sid);
      allSid.add(sid);
      if (r.has_rebuf) rebufSid.add(sid);
      const minTs = Number(r.min_ts); const maxTs = Number(r.max_ts);
      const cur = sidSpans.get(sid);
      if (!cur) sidSpans.set(sid, { minTs, maxTs });
      else { cur.minTs = Math.min(cur.minTs, minTs); cur.maxTs = Math.max(cur.maxTs, maxTs); }
    }

    const pickBrPrefix = isChunkVideo ? "v_br" : "br";
    const pickBlPrefix = isChunkVideo ? "v_bl" : "bl";
    const pickMtpPrefix = isChunkVideo ? "v_mtp" : "mtp";
    const cidRows: Record<string, unknown>[] = [];
    const countryRows: Record<string, unknown>[] = [];
    const asnRows: Record<string, unknown>[] = [];
    const ladderRows: Record<string, unknown>[] = [];
    const stRows: Record<string, unknown>[] = [];

    for (const r of groupRows) {
      const grp = Number(r.grp);
      if (grpById.bucket !== undefined && grp === grpById.bucket) {
        const bMs = Number(r.bucket_ms ?? 0);
        let acc = bucketsMap.get(bMs);
        if (!acc) {
          acc = {
            bucketMs: bMs, total: 0, sids: new Hll(), rebufSids: new Hll(), rebufEvents: 0,
            brSum: 0, brCnt: 0, tbSum: 0, tbCnt: 0, blSum: 0, blCnt: 0, mtpSum: 0, mtpCnt: 0,
            vBrSum: 0, vBrCnt: 0, vTbSum: 0, vTbCnt: 0, allUtilSum: 0, allUtilCnt: 0, vUtilSum: 0, vUtilCnt: 0,
            allBl: new TDigest(), vBl: new TDigest(), allMtp: new TDigest(), vMtp: new TDigest(),
            suReqs: 0, suBlSum: 0, suBlCnt: 0, suTtfbSum: 0, suTtfbCnt: 0,
          };
          bucketsMap.set(bMs, acc);
        }
        acc.total += Number(r.reqs ?? 0);
        acc.rebufEvents += Number(r.rebuf_events ?? 0);
        if (Array.isArray(r.sids)) for (const s of r.sids) if (s != null) acc.sids.add(String(s));
        if (Array.isArray(r.rebuf_sids)) for (const s of r.rebuf_sids) if (s != null) acc.rebufSids.add(String(s));
        acc.brSum += Number(r.br_sum ?? 0); acc.brCnt += Number(r.br_cnt ?? 0);
        acc.tbSum += Number(r.tb_sum ?? 0); acc.tbCnt += Number(r.tb_cnt ?? 0);
        acc.blSum += Number(r.bl_sum ?? 0); acc.blCnt += Number(r.bl_cnt ?? 0);
        acc.mtpSum += Number(r.mtp_sum ?? 0); acc.mtpCnt += Number(r.mtp_cnt ?? 0);
        acc.vBrSum += Number(r.v_br_sum ?? 0); acc.vBrCnt += Number(r.v_br_cnt ?? 0);
        acc.vTbSum += Number(r.v_tb_sum ?? 0); acc.vTbCnt += Number(r.v_tb_cnt ?? 0);
        acc.allUtilSum += Number(r.all_util_sum ?? 0); acc.allUtilCnt += Number(r.all_util_cnt ?? 0);
        acc.vUtilSum += Number(r.v_util_sum ?? 0); acc.vUtilCnt += Number(r.v_util_cnt ?? 0);
        addQ(acc.allBl, r, "bl"); addQ(acc.vBl, r, "v_bl");
        addQ(acc.allMtp, r, "mtp"); addQ(acc.vMtp, r, "v_mtp");
        acc.suReqs += Number(r.su_reqs ?? 0);
        acc.suBlSum += Number(r.su_bl_sum ?? 0); acc.suBlCnt += Number(r.su_bl_cnt ?? 0);
        acc.suTtfbSum += Number(r.su_ttfb_sum ?? 0); acc.suTtfbCnt += Number(r.su_ttfb_cnt ?? 0);
      } else if (grpById.sf !== undefined && grp === grpById.sf) {
        if (r.sf_key == null) continue;
        const k = String(r.sf_key);
        const cur = sfMap.get(k) ?? { reqs: 0, sids: new Hll() };
        cur.reqs += Number(r.reqs ?? 0);
        if (Array.isArray(r.sids)) for (const s of r.sids) if (s != null) cur.sids.add(String(s));
        sfMap.set(k, cur);
      } else if (grpById.cid !== undefined && grp === grpById.cid) {
        cidRows.push({
          k: r.cid_key,
          reqs: r.reqs,
          sids: r.sids,
          rebuf_sids: r.rebuf_sids,
          rebuf_events: r.rebuf_events,
          br_sum: r[`${pickBrPrefix}_sum`],
          br_cnt: r[`${pickBrPrefix}_cnt`],
          bl_sum: r[`${pickBlPrefix}_sum`],
          bl_cnt: r[`${pickBlPrefix}_cnt`],
        });
      } else if (grpById.country !== undefined && grp === grpById.country) {
        countryRows.push({
          k: r.country_key,
          reqs: r.reqs,
          sids: r.sids,
          rebuf_sids: r.rebuf_sids,
          rebuf_events: r.rebuf_events,
          mtp_n: r[`${pickMtpPrefix}_n`],
          mtp_min: r[`${pickMtpPrefix}_min`],
          mtp_qs: r[`${pickMtpPrefix}_qs`],
          mtp_max: r[`${pickMtpPrefix}_max`],
        });
      } else if (grpById.asn !== undefined && grp === grpById.asn) {
        asnRows.push({
          k: r.asn_key,
          label: r.asn_label,
          reqs: r.reqs,
          sids: r.sids,
          rebuf_sids: r.rebuf_sids,
          rebuf_events: r.rebuf_events,
          br_sum: r[`${pickBrPrefix}_sum`],
          br_cnt: r[`${pickBrPrefix}_cnt`],
          bl_sum: r[`${pickBlPrefix}_sum`],
          bl_cnt: r[`${pickBlPrefix}_cnt`],
          mtp_sum: r.mtp_sum,
          mtp_cnt: r.mtp_cnt,
        });
      } else if (grpById.ladder !== undefined && grp === grpById.ladder) {
        ladderRows.push({
          k: r.br_tier,
          reqs: r.reqs,
          sids: r.sids,
          rebuf_events: r.rebuf_events,
          br_sum: r[`${pickBrPrefix}_sum`],
          br_cnt: r[`${pickBrPrefix}_cnt`],
        });
      } else if (grpById.st !== undefined && grp === grpById.st) {
        stRows.push({ k: r.st_key, reqs: r.reqs, sids: r.sids });
      }
    }

    if (cidRows.length > 0) mergeAxisRows(cidRows, cidAxes, (r) => (r.k == null ? null : String(r.k)));
    if (countryRows.length > 0) mergeAxisRows(countryRows, countryAxes, (r) => (r.k == null ? null : String(r.k)));
    if (asnRows.length > 0) mergeAxisRows(asnRows, asnAxes, (r) => (r.k == null ? null : Number(r.k)), (r) => String(r.label));
    if (ladderRows.length > 0) mergeAxisRows(ladderRows, ladderAxes, (r) => (r.k == null ? null : Number(r.k)));
    if (stRows.length > 0) mergeAxisRows(stRows, stAxes, (r) => (r.k == null ? null : String(r.k)));
  });

  await asnNamesReady;
  if (totalRequests === 0) return emptyCmcdAggregates(available);

  const activeSessions = Math.round(allSid.count());
  const hasOt_ = hasOt > 0;
  const hasBsEffective = hasBs > 0 || hasBl > 0;
  const hasSu_ = hasSu > 0;
  const rebufferRate = totalRequests > 0 ? roundTo((rebufferEvents * 100) / totalRequests, 2) : 0;
  const avgBitrate = brCnt > 0 ? brSum / brCnt : 0;
  const avgTopBitrate = tbCnt > 0 ? tbSum / tbCnt : 0;
  const utilizationRatio = avgTopBitrate > 0 ? roundTo((avgBitrate * 100) / avgTopBitrate, 2) : 0;

  let peakViewers = 0;
  const sessions_ts: Record<string, unknown>[] = [];
  const buffer_health_ts: Record<string, unknown>[] = [];
  const bitrate_ts: Record<string, unknown>[] = [];
  const throughput_ts: Record<string, unknown>[] = [];
  const startup_ts: Record<string, unknown>[] = [];

  const newSessionsByBucket = new Map<string, number>();
  const durationBucketCounts = new Map<string, number>();
  let totalDurationSec = 0;
  for (const span of sidSpans.values()) {
    const dur = Math.max(0, (span.maxTs - span.minTs) / 1000);
    totalDurationSec += dur;
    const firstB = new Date(Math.floor(span.minTs / bucketMs) * bucketMs).toISOString();
    newSessionsByBucket.set(firstB, (newSessionsByBucket.get(firstB) ?? 0) + 1);
    const db = classifySessionDurationBucket(dur);
    durationBucketCounts.set(db, (durationBucketCounts.get(db) ?? 0) + 1);
  }
  const totalSessions = sidSpans.size;

  for (const b of [...bucketsMap.values()].sort((a, c) => a.bucketMs - c.bucketMs)) {
    const tsIso = new Date(b.bucketMs).toISOString();
    const sess = Math.round(b.sids.count());
    const rebufSess = Math.round(b.rebufSids.count());
    if (sess > peakViewers) peakViewers = sess;
    const encBr = hasOt_ ? (b.vBrCnt > 0 ? b.vBrSum / b.vBrCnt : null) : (b.brCnt > 0 ? b.brSum / b.brCnt : null);
    const topBr = hasOt_ ? (b.vTbCnt > 0 ? b.vTbSum / b.vTbCnt : 0) : (b.tbCnt > 0 ? b.tbSum / b.tbCnt : 0);
    const rawUtil = hasOt_ ? (b.vUtilCnt > 0 ? b.vUtilSum / b.vUtilCnt : null) : (b.allUtilCnt > 0 ? b.allUtilSum / b.allUtilCnt : null);
    const blDigest = hasOt_ ? b.vBl : b.allBl;
    const mtpDigest = hasOt_ ? b.vMtp : b.allMtp;
    const mtp = b.mtpCnt > 0 ? b.mtpSum / b.mtpCnt : 0;
    const encBrNum = encBr ?? 0;

    sessions_ts.push({
      bucket: tsIso, concurrent_sessions: sess, new_sessions: newSessionsByBucket.get(tsIso) ?? 0,
      rebuffer_session_pct: hasBsEffective && sess > 0 ? roundTo((rebufSess * 100) / sess, 2) : null,
      timestamp: tsIso, active_sessions: sess, rebuffer_events: b.rebufEvents,
      rebuffer_rate: b.total > 0 ? roundTo((b.rebufEvents * 100) / b.total, 2) : 0,
    });
    buffer_health_ts.push({
      bucket: tsIso, p50_buffer: nullable(blDigest.quantile(0.5)), p95_buffer: nullable(blDigest.quantile(0.95)),
      starvation_rate: hasBsEffective && b.total > 0 ? roundTo((b.rebufEvents * 100) / b.total, 2) : null,
      timestamp: tsIso, avg_buffer_ms: roundTo(b.blCnt > 0 ? b.blSum / b.blCnt : 0, 1),
      p10_buffer_ms: roundTo(blDigest.quantile(0.1) ?? 0, 1), p50_buffer_ms: roundTo(blDigest.quantile(0.5) ?? 0, 1),
      rebuffer_events: b.rebufEvents,
    });
    bitrate_ts.push({
      bucket: tsIso, avg_bitrate: nullable(encBr), timestamp: tsIso,
      avg_encoded_bitrate: roundTo(encBrNum, 1), avg_top_bitrate: roundTo(topBr, 1),
      utilization_ratio: rawUtil == null ? null : roundTo(rawUtil, 2),
    });
    throughput_ts.push({
      bucket: tsIso, p50: nullable(mtpDigest.quantile(0.5)), p95: nullable(mtpDigest.quantile(0.95)), p99: nullable(mtpDigest.quantile(0.99)),
      timestamp: tsIso, avg_throughput_kbps: roundTo(mtp, 1), avg_bitrate_kbps: roundTo(encBrNum, 1),
      headroom_ratio: encBrNum > 0 ? roundTo(mtp / encBrNum, 2) : 0,
    });
    startup_ts.push({
      bucket: tsIso, startup_ratio: hasSu_ && b.total > 0 ? roundTo((b.suReqs * 100) / b.total, 2) : null,
      timestamp: tsIso, startup_requests: b.suReqs,
      avg_startup_buffer_ms: roundTo(b.suBlCnt > 0 ? b.suBlSum / b.suBlCnt : 0, 1),
      avg_startup_ttfb_ms: roundTo(b.suTtfbCnt > 0 ? b.suTtfbSum / b.suTtfbCnt : 0, 2),
    });
  }

  const session_duration_dist = CMCD_SESSION_DURATION_BUCKETS.filter((b) => durationBucketCounts.get(b)).map((bucket) => {
    const count = durationBucketCounts.get(bucket) ?? 0;
    return { bucket, duration_bucket: bucket, session_count: count, sessions: count, pct: totalSessions > 0 ? roundTo((count * 100) / totalSessions, 2) : 0 };
  });

  const rebufSessCount = Math.round(rebufSid.count());
  const allMtpP50 = (hasOt_ ? vMtpDigest : allMtpDigest).quantile(0.5);
  const rank = (axis: { sids: Hll; reqs: number }) => sessionsKnown ? axis.sids.count() : axis.reqs;

  return {
    available,
    has_data: true,
    _approx: true,
    _approx_note: "Throughput percentiles use approximate quantiles.",
    overview: {
      active_sessions: sessionsKnown ? activeSessions : null,
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: sessionsKnown && totalSessions > 0 ? Math.round(totalDurationSec / totalSessions) : null,
      rebuffer_rate: sessionsKnown && hasBsEffective && activeSessions ? roundTo((rebufSessCount * 100) / activeSessions, 2) : null,
      avg_bitrate: nullable(hasOt_ ? (vBrCnt > 0 ? vBrSum / vBrCnt : null) : (brCnt > 0 ? brSum / brCnt : null)),
      avg_buffer_length: nullable(hasOt_ ? (vBlCnt > 0 ? vBlSum / vBlCnt : null) : (blCnt > 0 ? blSum / blCnt : null)),
      median_throughput: nullable(allMtpP50),
    },
    summary: {
      active_sessions: sessionsKnown ? activeSessions : null, total_requests: totalRequests, rebuffer_events: rebufferEvents,
      rebuffer_rate: rebufferRate, avg_bitrate_kbps: roundTo(avgBitrate, 1),
      avg_buffer_ms: roundTo(blCnt > 0 ? blSum / blCnt : 0, 1),
      avg_throughput_kbps: roundTo(mtpCnt > 0 ? mtpSum / mtpCnt : 0, 1),
      peak_viewers: sessionsKnown ? peakViewers : null,
      avg_session_duration: !sessionsKnown ? null : totalSessions > 0 ? roundTo(totalDurationSec / totalSessions, 1) : 0,
      utilization_ratio: utilizationRatio,
    },
    ...padCmcdTimeseries({
      sessions_ts: sessionsKnown ? sessions_ts : [],
      buffer_health_ts: hasBl > 0 ? buffer_health_ts : [],
      bitrate_ts: hasBr > 0 ? bitrate_ts : [],
      throughput_ts: hasMtp > 0 ? throughput_ts : [],
      startup_ts: hasSu_ ? startup_ts : [],
    }, params.start_time, params.end_time, bucketMs),
    top_content: [...cidAxes.entries()]
      .sort((a, b) => rank(b[1]) - rank(a[1]) || a[0].localeCompare(b[0]))
      .slice(0, topN)
      .map(([content_id, e]) => {
        const sCnt = Math.round(e.sids.count());
        const rCnt = Math.round(e.rebufSids.count());
        return {
          content_id, sessions: sessionsKnown ? sCnt : null, session_count: sessionsKnown ? sCnt : null, requests: e.reqs,
          avg_bitrate_kbps: roundTo(e.brCnt > 0 ? e.brSum / e.brCnt : 0, 1),
          avg_bitrate: e.brCnt > 0 ? nullable(e.brSum / e.brCnt) : null,
          avg_buffer_length: e.blCnt > 0 ? nullable(e.blSum / e.blCnt) : null,
          rebuffer_rate: sessionsKnown && hasBsEffective && sCnt > 0 ? nullable((rCnt * 100) / sCnt) : null,
        };
      }),
    rebuffer_by_country: !sessionsKnown || !hasBsEffective ? [] : [...countryAxes.entries()]
      .filter(([, e]) => e.sids.count() > 0)
      .sort((a, b) => b[1].sids.count() - a[1].sids.count() || a[0].localeCompare(b[0]))
      .slice(0, topN)
      .map(([country, e]) => {
        const sCnt = Math.round(e.sids.count());
        const rCnt = Math.round(e.rebufSids.count());
        return {
          country, session_count: sCnt, median_throughput: nullable(e.mtp.quantile(0.5)),
          sessions: sCnt, requests: e.reqs, rebuffer_events: e.rebufEvents,
          rebuffer_rate: hasBsEffective && sCnt > 0 ? nullable((rCnt * 100) / sCnt) : null,
        };
      }),
    rebuffer_by_asn: !sessionsKnown || !hasBsEffective ? [] : [...asnAxes.entries()]
      .filter(([, e]) => e.sids.count() > 0)
      .sort((a, b) => b[1].sids.count() - a[1].sids.count() || a[0] - b[0])
      .slice(0, topN)
      .map(([asn, e]) => {
        const sCnt = Math.round(e.sids.count());
        const rCnt = Math.round(e.rebufSids.count());
        const rawName = (e.label ?? "").trim();
        const label = formatAsnDisplayLabel(asn, rawName);
        return {
          asn, as_name: rawName && !/^AS\d+$/i.test(rawName) ? rawName : label, label,
          session_count: sCnt,
          avg_bitrate: e.brCnt > 0 ? nullable(e.brSum / e.brCnt) : null,
          avg_buffer_length: e.blCnt > 0 ? nullable(e.blSum / e.blCnt) : null,
          sessions: sCnt, requests: e.reqs, rebuffer_events: e.rebufEvents,
          rebuffer_rate: hasBsEffective && sCnt > 0 ? nullable((rCnt * 100) / sCnt) : null,
          avg_throughput_kbps: roundTo(e.mtpCnt > 0 ? e.mtpSum / e.mtpCnt : 0, 1),
        };
      }),
    object_type_dist: [...otMap.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).map(([object_type, reqs]) => ({
      object_type, request_count: reqs, requests: reqs, pct: totalRequests > 0 ? roundTo((reqs * 100) / totalRequests, 2) : 0,
    })),
    streaming_format_dist: [...sfMap.entries()].sort((a, b) => rank(b[1]) - rank(a[1]) || a[0].localeCompare(b[0])).map(([format, e]) => ({
      format, streaming_format: format, session_count: sessionsKnown ? Math.round(e.sids.count()) : null, requests: e.reqs,
      pct: totalRequests > 0 ? roundTo((e.reqs * 100) / totalRequests, 2) : 0,
    })),
    session_duration_dist: sessionsKnown ? session_duration_dist : [],
    bitrate_ladder: [...ladderAxes.entries()].filter(([tier]) => tier in BITRATE_LADDER_TIERS).sort((a, b) => a[0] - b[0]).map(([tier, e]) => ({
      tier: BITRATE_LADDER_TIERS[tier], request_count: e.reqs, session_count: sessionsKnown ? Math.round(e.sids.count()) : null,
      avg_bitrate: e.brCnt > 0 ? roundTo(e.brSum / e.brCnt, 2) : null,
      rebuffer_rate: hasBsEffective && e.reqs > 0 ? roundTo((e.rebufEvents * 100) / e.reqs, 2) : null,
    })),
    stream_type_dist: [...stAxes.entries()].sort((a, b) => rank(b[1]) - rank(a[1]) || a[0].localeCompare(b[0])).map(([stream_type, e]) => ({
      stream_type, session_count: sessionsKnown ? Math.round(e.sids.count()) : null, request_count: e.reqs,
    })),
  };
}

export async function handleCmcdRequest(
  path: string,
  params: CmcdQueryParams = {},
) {
  if (path.includes("/api/cmcd/aggregates")) {
    return queryCmcdAggregates(params);
  }
  return queryCmcdAggregates(params);
}
