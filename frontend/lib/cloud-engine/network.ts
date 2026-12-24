import { cacheOutcomeInSql, cacheRatio, cacheRatioCounts, cacheRatioPartsSql, cacheRatioSql } from "./cache-state";
import {
  duckSqlString,
  getDuckDBEngine,
  type DuckDBAnalyticalEngine,
  type DuckDBReadContext,
} from "./dashboard/duckdb";
import { QueryConsolidator } from "./dashboard/consolidator";
import { buildM4TimeSeriesSql } from "./dashboard/m4";
import { TDigest } from "./dashboard/tdigest";
import type { FiltersPayload } from "@/types/api";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { buildOriginShieldingAnalysisSql, enrichShieldingRouteWithPopDistance } from "./origin";
import { parseEpochMs, roundTo } from "./engine-utils";
import { analyticsFiltersToSql, extractFilterFieldNames, rangeServiceSql } from "./query-params";
import { formatAsnDisplayLabel, formatCityCountryLabel, loadAsnNames } from "./asn-names";
import { resolveCountryName } from "@/lib/format";
import { sourceFieldCoverageSql, unsampledCoverageSql } from "./source-coverage";
import { RETRANS_COUNTER_COLUMN } from "./dashboard/duckdb-bindings";
export { parseEpochMs, roundTo };

export const TCP_FIELDS = [
  "client_rtt_us",
  "client_ploss",
  "client_cwnd",
  "client_tcpi_rtt",
  "client_tcpi_rttvar",
  "client_tcpi_rcv_space",
  "client_tcpi_snd_mss",
  "client_tcpi_delta_retrans",
] as const;

export const TCP_FIELD_CATALOG_IDS: Record<string, readonly string[]> = {
  client_rtt_us: ["client_rtt_us", "tcp_rtt", "tcpi_rtt"],
  client_tcpi_rtt: ["client_tcpi_rtt", "tcp_rtt", "tcpi_rtt"],
  client_ploss: ["client_ploss", "ploss"],
  client_cwnd: ["client_cwnd", "cwnd", "q_cwnd", "tcpi_snd_cwnd"],
  client_tcpi_rttvar: ["client_tcpi_rttvar", "rtt_var", "q_rtt_var", "tcpi_rtt_var"],
  client_tcpi_delta_retrans: ["client_tcpi_delta_retrans", "retrans", "tcpi_total_retrans"],
  client_tcpi_rcv_space: ["client_tcpi_rcv_space", "tcpi_rcv_space"],
  client_tcpi_snd_mss: ["client_tcpi_snd_mss", "tcpi_snd_mss"],
};

export function missingTcpFieldsFromActiveIds(enabled: ReadonlySet<string>): string[] {
  return TCP_FIELDS.filter((f) => !(TCP_FIELD_CATALOG_IDS[f] ?? [f]).some((id) => enabled.has(id)));
}

export function hasTcpRttField(enabled: ReadonlySet<string>): boolean {
  return (TCP_FIELD_CATALOG_IDS.client_rtt_us ?? ["client_rtt_us"]).some((id) => enabled.has(id));
}

export const PROTOCOL_BUCKETS = [
  "HTTP/3",
  "HTTP/2",
  "HTTP/1.1",
  "HTTP/1.0",
  "Other",
] as const;

export interface MetroRow {
  city?: string | null;
  metro?: string | null;
  country?: string | null;
  reqs?: number;
  total_reqs?: number;
  health_score?: number | null;
  rtt_med_us?: number | null;
  rtt_med_ms?: number | null;
  avg_ploss?: number;
  avg_ploss_pct?: number;
  error_pct?: number;
  [key: string]: unknown;
}

export interface NetworkQueryParams {
  start_time?: string | number;
  end_time?: string | number;
  service_id?: string;
  filter_country?: string;
  filter_asn?: string | number;
  filter_pop?: string;
  filters?: FiltersPayload;
  custom_filters?: FiltersPayload;
  bucket_seconds?: number;
  top_n?: number;
  map_asn?: string;
  region_country?: string;
  sections?: readonly string[];
  /** Only these /network-quality parts, as `{ quality_parts }`: what summaries lacked (see `networkFromRollup`). */
  quality_parts?: readonly QualityPart[];
  /** The ASNs whose client-only loss and RTT variance the `asn_client` part reads. */
  quality_asns?: readonly number[];
  /** Set on the raw read for a summary answer's missing sections, which summaries must not answer again. */
  network_residual?: boolean;
  engine?: Pick<DuckDBAnalyticalEngine, "executeSql" | "getPresentColumns"> & Partial<Pick<DuckDBReadContext, "getCustomColumnTypes">>;
  customColumnTypes?: ReturnType<DuckDBReadContext["getCustomColumnTypes"]>;
  active_log_field_ids?: readonly string[];
  edge_only?: boolean;
  width_px?: number;
  signal?: AbortSignal;
}

function clamp(val: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, val));
}

export function rttMs(us: unknown): number | null {
  return us == null ? null : roundTo(Number(us) / 1000, 2);
}

export function medianRtt(us: number | null) {
  return { rtt_med_us: us == null ? null : roundTo(us, 1), rtt_med_ms: rttMs(us) };
}

export function popRtt(p50: number | null, p95: number | null, p10: number | null) {
  const baseline = p10 == null ? null : Math.max(0.1, p10 / 1000);
  return {
    p50_rtt_us: p50,
    p50_ms: rttMs(p50),
    p95_ms: rttMs(p95),
    baseline_p50_ms: baseline == null ? null : roundTo(baseline, 2),
    is_elevated: p50 != null && baseline != null && p50 / 1000 > baseline * 1.5,
  };
}

/**
 * Computes composite 0-100 network health score.
 * Supports both:
 *  - 4-arg: (rtt_med_us, rtt_baseline_us, avg_ploss, error_pct)
 *  - 5-arg: (throughput_bps, rtt_congestion_us, avg_ploss, rtt_jitter_us, error_pct)
 */
export function computeNetworkHealthScore(
  arg1: number | null | undefined,
  arg2: number | null | undefined,
  avg_ploss: number | null | undefined,
  arg4: number | null | undefined,
  arg5?: number | null | undefined,
): number {
  if (arg5 === undefined) {
    const rtt_med_us = Math.max(0, Number(arg1 ?? 0));
    const rtt_baseline_us = Math.max(1, Number(arg2 ?? 1));
    const ploss = Math.max(0, Number(avg_ploss ?? 0));
    const error_pct = Math.max(0, Number(arg4 ?? 0));

    const rtt_ratio = rtt_med_us / rtt_baseline_us;
    const rtt_score = clamp(100 - Math.max(0, rtt_ratio - 1) * 50, 0, 100);
    const ploss_pct = ploss <= 1 ? ploss * 100 : ploss;
    const ploss_score = clamp(100 - ploss_pct * 20, 0, 100);
    const error_score = clamp(100 - error_pct * 10, 0, 100);
    const composite = 0.4 * rtt_score + 0.35 * ploss_score + 0.25 * error_score;
    return roundTo(clamp(composite, 0, 100), 1);
  }

  const throughput_bps = Math.max(0, Number(arg1 ?? 0));
  const rtt_congestion_us = Math.max(0, Number(arg2 ?? 0));
  const ploss = Math.max(0, Number(avg_ploss ?? 0));
  const rtt_jitter_us = Math.max(0, Number(arg4 ?? 0));
  const error_pct = Math.max(0, Number(arg5 ?? 0));

  const throughput_mbps = throughput_bps / 1_000_000;
  const throughput_score = clamp((throughput_mbps / 50) * 100, 0, 100);
  const congestion_ms = rtt_congestion_us / 1000;
  const congestion_score = clamp(100 - (congestion_ms / 100) * 100, 0, 100);
  const ploss_pct = ploss <= 1 ? ploss * 100 : ploss;
  const ploss_score = clamp(100 - (ploss_pct / 5) * 100, 0, 100);
  const jitter_ms = rtt_jitter_us / 1000;
  const jitter_score = clamp(100 - (jitter_ms / 50) * 100, 0, 100);
  const error_score = clamp(100 - (error_pct / 10) * 100, 0, 100);
  const composite =
    0.25 * throughput_score +
    0.25 * congestion_score +
    0.25 * ploss_score +
    0.15 * jitter_score +
    0.1 * error_score;
  return roundTo(clamp(composite, 0, 100), 1);
}

const UNKNOWN_CITY_VALUES = new Set(["", "?", "-", "(none)", "unknown", "n/a", "null"]);

export function isUnknownCity(city: string | null | undefined): boolean {
  return UNKNOWN_CITY_VALUES.has(String(city ?? "").trim().toLowerCase());
}

/**
 * Collapses duplicate (city, country) rows in the metro leaderboard by
 * summing request counts and computing request-weighted averages.
 */
export function deduplicateMetroLeaderboard(
  rows: readonly MetroRow[],
): MetroRow[] {
  const byKey = new Map<string, MetroRow & { city: string; country: string; reqs: number; total_reqs: number }>();
  const weightedFields = [
    "health_score",
    "rtt_med_us",
    "rtt_med_ms",
    "avg_ploss",
    "avg_ploss_pct",
    "error_pct",
  ] as const;
  const weights = new Map<string, Partial<Record<typeof weightedFields[number], number>>>();

  for (const row of rows) {
    const city = String(row.city ?? row.metro ?? "").trim();
    const country = String(row.country ?? "").trim();
    if (isUnknownCity(city)) continue;
    const key = `${city.toLowerCase()}::${country.toLowerCase()}`;
    const reqs = Math.max(0, Number(row.reqs ?? row.total_reqs ?? 0));
    const existing = byKey.get(key);
    if (!existing) {
      const copy: MetroRow & {
        city: string;
        country: string;
        reqs: number;
        total_reqs: number;
      } = {
        ...row,
        city,
        country,
        reqs,
        total_reqs: reqs,
      };
      if ("metro" in row) {
        copy.metro = city;
      }
      byKey.set(key, copy);
    } else {
      const prevReqs = existing.reqs;
      const totalReqs = prevReqs + reqs;
      const observed = weights.get(key) ?? {};
      for (const field of weightedFields) {
        const prevWeight = observed[field] ?? (existing[field] == null ? 0 : prevReqs);
        const value = row[field];
        const weight = prevWeight + (value == null ? 0 : reqs);
        observed[field] = weight;
        if (value != null && weight > 0) {
          existing[field] = roundTo(((existing[field] ?? 0) * prevWeight + value * reqs) / weight, 2);
        }
      }
      weights.set(key, observed);
      existing.reqs = totalReqs;
      existing.total_reqs = totalReqs;
    }
  }

  return [...byKey.values()]
    .sort((a, b) => b.reqs - a.reqs)
    .slice(0, 200);
}

export function normalizeProtocolBucket(raw: unknown): string {
  const val = String(raw ?? "").trim().toUpperCase();
  if (val === "HTTP/3" || val === "H3" || val === "3" || val === "3.0" || val.startsWith("HTTP/3")) {
    return "HTTP/3";
  }
  if (val === "HTTP/2" || val === "H2" || val === "2" || val === "2.0" || val === "HTTP/2.0") {
    return "HTTP/2";
  }
  if (val === "HTTP/1.1" || val === "1.1") {
    return "HTTP/1.1";
  }
  if (val === "HTTP/1.0" || val === "1.0") {
    return "HTTP/1.0";
  }
  return "Other";
}

export function qualityProtocols(
  rows: readonly { proto: unknown; requests: number; rttSum: number; rttCount: number }[],
  total: number,
) {
  const totals = new Map<string, { requests: number; rttSum: number; rttCount: number }>(
    PROTOCOL_BUCKETS.map(protocol => [protocol, { requests: 0, rttSum: 0, rttCount: 0 }]),
  );
  for (const row of rows) {
    const into = totals.get(normalizeProtocolBucket(row.proto))!;
    into.requests += row.requests;
    into.rttSum += row.rttSum;
    into.rttCount += row.rttCount;
  }
  return [...totals].map(([protocol, { requests, rttSum, rttCount }]) => ({
    protocol,
    requests,
    pct: total > 0 ? roundTo((requests * 100) / total, 2) : 0,
    avg_rtt_ms: rttMs(rttCount ? rttSum / rttCount : null),
  }));
}

export function normalizeProtocolDistribution(
  entries: readonly { protocol: unknown; requests: unknown }[],
  total: number,
): { protocol: string; requests: number; share_pct: number }[] {
  const counts = new Map<string, number>();
  for (const entry of entries) {
    const reqs = Number(entry.requests ?? 0);
    if (reqs <= 0) continue;
    const norm = normalizeProtocolBucket(entry.protocol);
    counts.set(norm, (counts.get(norm) ?? 0) + reqs);
  }
  return [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0))
    .map(([protocol, requests]) => ({
      protocol,
      requests,
      share_pct: total > 0 ? (requests * 100) / total : 0,
    }));
}

export function normalizedCodePointKey(value: string | number): number[] {
  return Array.from(String(value).normalize("NFKD"), (char) => char.codePointAt(0)!);
}

export function compareNormalizedCodePoints(
  left: string | number,
  right: string | number,
): number {
  const leftKey = normalizedCodePointKey(left);
  const rightKey = normalizedCodePointKey(right);
  const length = Math.min(leftKey.length, rightKey.length);
  for (let index = 0; index < length; index += 1) {
    if (leftKey[index] !== rightKey[index]) return leftKey[index] - rightKey[index];
  }
  return leftKey.length - rightKey.length;
}

export function pickWorstSignificant<T extends { health_score: number | null; reqs: number }>(
  rows: readonly T[],
  totalReqs: number,
  displayLabel: (row: T) => string,
  stableId: (row: T) => string | number,
): T | undefined {
  const scored = rows.filter((row) => row.health_score != null);
  const sig = scored.filter((row) => row.reqs > totalReqs * 0.01);
  const pool = sig.length > 0 ? sig : scored;
  return [...pool].sort(
    (a, b) =>
      a.health_score! - b.health_score! ||
      b.reqs - a.reqs ||
      compareNormalizedCodePoints(displayLabel(a), displayLabel(b)) ||
      compareNormalizedCodePoints(stableId(a), stableId(b)),
  )[0];
}

export function asnTrendFromBuckets(
  asnBuckets: readonly Record<string, unknown>[] | undefined,
  totalBucketCount: number,
  bucketSeconds: number,
  fallbackScore: number | null,
): { health_score_1h_ago: number | null; health_score_1w_ago: number | null; trend: "improving" | "degrading" | "stable" } {
  const sorted = [...(asnBuckets ?? [])].sort((a, b) =>
    String(a.bucket ?? "").localeCompare(String(b.bucket ?? "")),
  );
  const avg = (items: typeof sorted): number | null => {
    const scores = items
      .map((b) => b.health_score)
      .filter((s): s is number => typeof s === "number" && Number.isFinite(s));
    return scores.length ? roundTo(scores.reduce((sum, s) => sum + s, 0) / scores.length, 1) : null;
  };
  const lastScore = sorted.length ? sorted[sorted.length - 1].health_score : null;
  const latest = typeof lastScore === "number" && Number.isFinite(lastScore) ? lastScore : fallbackScore;
  const current = typeof fallbackScore === "number" && Number.isFinite(fallbackScore) ? fallbackScore : latest;
  let hs1h = latest;
  let hs1w = latest;
  if (totalBucketCount > 1 && sorted.length > 0) {
    const n1h = Math.max(1, Math.floor(3600 / Math.max(1, bucketSeconds)));
    hs1w = avg(sorted.slice(0, Math.max(1, Math.floor(sorted.length / 4))));
    hs1h = avg(sorted.slice(Math.max(0, sorted.length - n1h)));
  }
  let trend: "improving" | "degrading" | "stable" = "stable";
  if (current != null && hs1h != null) {
    const delta = current - hs1h;
    if (delta < -5) trend = "degrading";
    else if (delta > 5) trend = "improving";
  }
  return { health_score_1h_ago: hs1h, health_score_1w_ago: hs1w, trend };
}

export function computeGlobalHealthScoreFromLeaderboard(
  leaderboard: ReadonlyArray<{
    total_reqs?: number;
    reqs?: number;
    health_score_now?: number | null;
    health_score?: number | null;
  }>,
): number | null {
  let weightedSum = 0;
  let totalWeight = 0;
  const scores: number[] = [];
  for (const row of leaderboard) {
    const score = row.health_score_now ?? row.health_score;
    if (typeof score !== "number" || !Number.isFinite(score)) continue;
    scores.push(score);
    const weight = Math.max(0, Number(row.total_reqs ?? row.reqs ?? 0));
    if (weight > 0) {
      weightedSum += score * weight;
      totalWeight += weight;
    }
  }
  if (totalWeight > 0) return roundTo(weightedSum / totalWeight, 1);
  if (scores.length > 0) return roundTo(scores.reduce((sum, s) => sum + s, 0) / scores.length, 1);
  return null;
}

export function emptyNetworkHealth(missingTcpFields: string[] = []) {
  return {
    available: true,
    has_data: false,
    leaderboard: [] as Record<string, unknown>[],
    buckets: [] as string[],
    heatmap: [] as Record<string, unknown>[],
    cities: [] as { name: string; lat: number | null; lon: number | null }[],
    map_buckets: [] as Record<string, unknown>[],
    has_metro: false,
    summary: {
      total_requests: 0,
      total_reqs: 0,
      avg_rtt_ms: null,
      median_rtt_ms: null,
      p95_rtt_ms: null,
      avg_ploss_pct: 0,
      health_score: null as number | null,
      global_health_score: null,
      worst_asn: null,
      worst_country: null,
    },
    timeseries: [] as Record<string, unknown>[],
    by_country: [] as Record<string, unknown>[],
    by_asn: [] as Record<string, unknown>[],
    by_pop: [] as Record<string, unknown>[],
    metro_leaderboard: [] as MetroRow[],
    missing_tcp_fields: missingTcpFields,
  };
}

export function emptyNetworkQuality(missingTcpFields: string[] = [], regionCountry = "US") {
  return {
    available: false,
    by_country: [] as Record<string, unknown>[],
    by_pop: [] as Record<string, unknown>[],
    countries: [] as string[],
    region_country: regionCountry,
    summary: {
      total_requests: 0,
      avg_throughput_mbps: 0,
      avg_cwnd: 0,
      avg_rtt_ms: null,
      avg_rttvar_ms: 0,
      retrans_rate_pct: 0,
    },
    scatter: [] as Record<string, unknown>[],
    by_region: [] as Record<string, unknown>[],
    by_asn: [] as Record<string, unknown>[],
    protocol_distribution: qualityProtocols([], 0),
    missing_tcp_fields: missingTcpFields,
  };
}

export function emptyPopHealth() {
  return {
    data: [] as Record<string, unknown>[],
    pops: [] as Record<string, unknown>[],
    by_pop: [] as Record<string, unknown>[],
    elevated_count: 0,
    total_pops: 0,
  };
}

export function emptyNetworkTransport(missingFields: string[] = []) {
  return {
    has_transport_data: false,
    tcp_rtt_p50_ms: null as number | null,
    tcp_rtt_p90_ms: null as number | null,
    tcp_rtt_p95_ms: null as number | null,
    tcp_rtt_p99_ms: null as number | null,
    retrans_rate_pct: null as number | null,
    packet_loss_pct: null as number | null,
    delivery_rate_mbps: null as number | null,
    bandwidth_bytes: 0,
    total_requests: 0,
    protocol_distribution: normalizeProtocolDistribution([], 0),
    missing_fields: missingFields,
  };
}

export function emptyNetworkBundle(missingTcpFields: string[] = []) {
  const health = emptyNetworkHealth(missingTcpFields);
  const quality = emptyNetworkQuality(missingTcpFields);
  const transport = emptyNetworkTransport(missingTcpFields);
  return {
    available: false,
    health,
    quality,
    transport,
    network_health: health,
    network_quality: quality,
    pop_health: [] as Record<string, unknown>[],
    missing_tcp_fields: missingTcpFields,
  };
}

// DuckDB rounds fractional values when casting to integers. They aren't CBSA codes.
const METRO_CODE_SQL = `CASE WHEN TRY_CAST(metro AS BIGINT) > 0
  AND TRY_CAST(metro AS DOUBLE) = TRY_CAST(metro AS BIGINT) THEN TRY_CAST(metro AS BIGINT) END`;

export function parseMetroCode(raw: unknown): number | null {
  if (raw == null) return null;
  const n = typeof raw === "bigint" ? Number(raw) : typeof raw === "number" ? raw : Number(String(raw).trim());
  if (!Number.isFinite(n)) return null;
  const code = Math.trunc(n);
  return code > 0 && code === n ? code : null;
}

/** Every request column the /network scans read, physical Cloud names and their aliases alike. */
export const NETWORK_SCAN_COLUMNS = [
  "timestamp", "ts_ms", "service_id", "status", "cache", "cache_status", "resp_bytes", "resp_body_size",
  "elapsed", "time_elapsed_usec", "proto", "protocol", "pop", "fastly_pop", "edge", "rid", "prid",
  "ttfb", "ttfb_ms", "ottfb", "country", "geo_country", "city", "geo_city", "region", "geo_region",
  "lat", "lon", "metro", "asn", "client_asn", "as_name", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt",
  "ploss", "client_ploss", "client_cwnd", "rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar",
  "transport", "retrans", "client_tcpi_delta_retrans", "delivery_rate", "tcpi_delivery_rate",
  "_fla_source_fields_v1", "sample_prob",
] as const;

export type NetworkScan = "health" | "map" | "shielding" | "quality" | "pop_health" | "transport";

const NETWORK_BASE_COLUMNS = ["timestamp", "ts_ms", "service_id"] as const;

const NETWORK_SCAN_COLUMNS_BY_SCAN: Record<NetworkScan, readonly string[]> = {
  shielding: ["edge", "rid", "prid", "pop", "fastly_pop", "ottfb", "ttfb"],
  map: [
    "status", "country", "geo_country", "city", "geo_city", "lat", "lon", "metro",
    "asn", "client_asn", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt", "ploss", "client_ploss",
  ],
  health: [
    "status", "country", "geo_country", "city", "geo_city", "lat", "lon", "metro",
    "asn", "client_asn", "as_name", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt", "ploss", "client_ploss",
  ],
  quality: [
    "cache", "cache_status", "resp_bytes", "resp_body_size", "elapsed", "time_elapsed_usec",
    "proto", "protocol", "pop", "fastly_pop", "ttfb", "ttfb_ms", "country", "geo_country",
    "region", "geo_region", "asn", "client_asn", "as_name", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt",
    "ploss", "client_ploss", "client_cwnd", "rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar",
    "retrans", "client_tcpi_delta_retrans",
  ],
  pop_health: [
    "status", "cache", "cache_status", "resp_bytes", "resp_body_size", "pop", "fastly_pop",
    "ttfb", "ttfb_ms", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt", "client_ploss",
  ],
  transport: [
    "resp_bytes", "resp_body_size", "proto", "protocol", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt",
    "ploss", "client_ploss", "transport", "retrans", "client_tcpi_delta_retrans", "delivery_rate", "tcpi_delivery_rate",
    "_fla_source_fields_v1", "sample_prob",
  ],
};

/**
 * The /network-quality figures v3 summaries written before the `quality` rows
 * lack: the average throughput, the region table and the client-only ASN loss
 * and RTT variance. A raw read of only these returns `{ quality_parts }`.
 */
export const QUALITY_PARTS = ["throughput", "region", "asn_client"] as const;
export type QualityPart = typeof QUALITY_PARTS[number];

const QUALITY_PART_COLUMNS: Record<QualityPart, readonly string[]> = {
  throughput: ["elapsed", "time_elapsed_usec", "resp_bytes", "resp_body_size"],
  region: ["country", "geo_country", "region", "geo_region", "tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt"],
  asn_client: ["asn", "client_asn", "client_tcpi_rttvar", "ploss", "client_ploss"],
};

function qualityParts(value: unknown): QualityPart[] | null {
  return Array.isArray(value) && value.length > 0 &&
    value.every((part) => (QUALITY_PARTS as readonly unknown[]).includes(part)) ? value as QualityPart[] : null;
}

export type NetworkQualityParts = {
  throughput?: { avg_throughput_mbps: number | null };
  region?: { value: string; rtt_ms: number; reqs: number; label: string }[];
  asn_client?: { asn: number; avg_rttvar_us: number | null; avg_ploss: number | null }[];
};

const MAP_SECTIONS = new Set(["buckets", "cities", "map_buckets"]);

/** Sections that need only the map's buckets and cities (and maybe shielding): no core grouping sets. */
function mapOnly(sections?: readonly string[]): boolean {
  return Boolean(sections?.length) &&
    sections!.every((section) => MAP_SECTIONS.has(section) || section === "shielding_analysis") &&
    sections!.some((section) => section === "cities" || section === "map_buckets");
}

/**
 * The raw scans a /network read runs (see `handleNetworkRequest`), or null when
 * its section list isn't one: then it may run any of them.
 */
export function networkScans(path: string, sections: unknown): NetworkScan[] | null {
  if (sections != null && !(Array.isArray(sections) && sections.every((section) => typeof section === "string"))) return null;
  const list = sections as readonly string[] | undefined;
  const health = (bundle: boolean): NetworkScan[] => !list?.length ? ["health", "shielding", "pop_health"]
    : wantCore(list) ? [mapOnly(list) ? "map" : "health", ...wantShielding(list) ? ["shielding" as const] : []]
    : !bundle || wantShielding(list) ? ["shielding"] : [];
  if (path === "/api/network-health") return health(false);
  if (path === "/api/network-quality") return ["quality"];
  if (path !== "/api/network/bundle" || !list?.length) return ["health", "shielding", "quality", "pop_health", "transport"];
  return [...health(true), ...(["quality", "pop_health", "transport"] as const).filter((scan) => list.includes(scan))];
}

/**
 * The columns a projected /network load needs: the union of columns required by
 * `networkScans(path, params.sections)` (or `NETWORK_SCAN_COLUMNS` when scans
 * can't be narrowed) plus active WHERE/filter columns. Null when filters can't name theirs.
 */
export function networkScanColumns(path: string, params: Record<string, unknown>): string[] | null {
  const filterCols = extractFilterFieldNames(params.filters, params.custom_filters);
  if (filterCols === null) return null;
  const whereCols: string[] = [];
  if (params.filter_country) whereCols.push("country", "geo_country");
  if (params.filter_asn !== undefined && params.filter_asn !== "" && Number.isFinite(Number(params.filter_asn))) {
    whereCols.push("asn", "client_asn");
  }
  if (params.filter_pop) whereCols.push("pop", "fastly_pop");
  const scans = networkScans(path, params.sections);
  if (scans === null) return [...new Set([...NETWORK_SCAN_COLUMNS, ...whereCols, ...filterCols])];
  const parts = path === "/api/network-quality" ? qualityParts(params.quality_parts) : null;
  const scanCols = scans.flatMap((scan) =>
    scan === "quality" && parts
      ? parts.flatMap((part) => QUALITY_PART_COLUMNS[part])
      : NETWORK_SCAN_COLUMNS_BY_SCAN[scan],
  );
  return [...new Set([...NETWORK_BASE_COLUMNS, ...scanCols, ...whereCols, ...filterCols])];
}

export function buildNetworkWhereClause(params: NetworkQueryParams): string {
  const clauses: string[] = [rangeServiceSql(params)];
  if (params.filter_country) {
    clauses.push(`COALESCE(geo_country, country) = ${duckSqlString(String(params.filter_country))}`);
  }
  if (params.filter_asn !== undefined && params.filter_asn !== "") {
    const asnNum = Number(params.filter_asn);
    if (Number.isFinite(asnNum)) {
      clauses.push(`COALESCE(client_asn, asn) = ${Math.floor(asnNum)}`);
    }
  }
  if (params.filter_pop) {
    clauses.push(`COALESCE(fastly_pop, pop) = ${duckSqlString(String(params.filter_pop))}`);
  }
  clauses.push(analyticsFiltersToSql(params.filters, params.customColumnTypes, params.custom_filters));
  return clauses.join(" AND ");
}
const buildWhereClause = buildNetworkWhereClause;

async function queryNetworkBuckets(
  params: NetworkQueryParams,
  where: string,
  engine: Pick<DuckDBAnalyticalEngine, "executeSql">,
  /** False groups buckets without ASNs, for the map alone (and its `map` projection). */
  heatmap = true,
) {
  const bucketMs = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const bucket = `(floor(ts_ms / ${bucketMs}) * ${bucketMs})::BIGINT`;
  const mapAsn = params.map_asn && params.map_asn !== "all" ? Number(params.map_asn) : null;
  const mapAsnFilter = mapAsn !== null && Number.isFinite(mapAsn) ? Math.floor(mapAsn) : null;
  // The ASN heatmap and city map share one pass; with a map ASN chosen, only its rows make city groups.
  const rows = await engine.executeSql<Record<string, unknown>>(`WITH scoped AS (
      SELECT ${bucket} AS bucket_ms,
        ${heatmap ? "COALESCE(client_asn, asn, 0)" : "0"} AS asn_key,
        COALESCE(geo_city, city) AS city_key,
        COALESCE(geo_country, country) AS country_key,
        ${mapAsnFilter === null ? "1" : `CASE WHEN COALESCE(client_asn, asn, 0) = ${mapAsnFilter} THEN 1 END`} AS map_key,
        lat, lon,
        ${METRO_CODE_SQL} AS metro_code,
        COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us,
        COALESCE(client_ploss, ploss) AS ploss_value,
        status
      FROM requests WHERE ${where}
    ), grouped AS (
      SELECT GROUPING(asn_key) = 0 AS is_asn,
        bucket_ms, asn_key AS asn, city_key AS city, country_key AS country, map_key,
        AVG(lat) AS lat, AVG(lon) AS lon,
        MIN(metro_code) AS metro_code,
        COUNT(*)::BIGINT AS reqs,
        QUANTILE_CONT(rtt_us, [0.5, 0.1]) AS rtt_quantiles,
        AVG(ploss_value) AS avg_ploss,
        COUNT(*) FILTER (WHERE status >= 500) * 100.0 / COUNT(*) AS error_pct
      FROM scoped
      GROUP BY GROUPING SETS ((bucket_ms, asn_key), (bucket_ms, city_key, country_key, map_key))
    )
    SELECT is_asn, bucket_ms, asn, city, country, map_key, lat, lon, metro_code, reqs,
      rtt_quantiles[1] AS rtt_med_us, rtt_quantiles[2] AS baseline, avg_ploss, error_pct
    FROM grouped ORDER BY bucket_ms, reqs DESC`, [], params.signal);
  const asnRows = rows.filter((row) => row.is_asn && Number(row.asn ?? 0) > 0);
  const cityRows = rows.filter(
    (row) => !row.is_asn && row.city != null && row.map_key != null && !isUnknownCity(String(row.city)),
  );
  const buckets = [...new Set([...asnRows, ...cityRows].map((row) => new Date(Number(row.bucket_ms)).toISOString()))].sort();
  const bucketIndexes = new Map(buckets.map((value, index) => [value, index]));
  const cell = (row: Record<string, unknown>) => ({
    reqs: Number(row.reqs),
    rtt_med_us: row.rtt_med_us == null ? null : Number(row.rtt_med_us),
    avg_ploss: row.avg_ploss == null ? null : Number(row.avg_ploss),
    error_pct: Number(row.error_pct),
    health_score: row.rtt_med_us == null ? null : computeNetworkHealthScore(
      Number(row.rtt_med_us), Math.max(1, Number(row.baseline)), Number(row.avg_ploss ?? 0), Number(row.error_pct),
    ),
  });
  const byAsn = new Map<number, { asn: number; label: string; total_reqs: number; buckets: Record<string, unknown>[] }>();
  for (const row of asnRows) {
    const asn = Number(row.asn);
    const entry = byAsn.get(asn) ?? { asn, label: formatAsnDisplayLabel(asn), total_reqs: 0, buckets: [] };
    const bucket = new Date(Number(row.bucket_ms)).toISOString();
    entry.total_reqs += Number(row.reqs);
    entry.buckets.push({ ...cell(row), bucket, bucket_idx: bucketIndexes.get(bucket) });
    byAsn.set(asn, entry);
  }

  const cities: { name: string; lat: number | null; lon: number | null }[] = [];
  const cityIndexes = new Map<string, number>();
  const mapBuckets = new Map<string, { bucket: string; bucket_idx: number; cities: Record<string, unknown>[] }>();
  for (const row of cityRows) {
    const key = JSON.stringify([row.country, row.city]);
    if (!cityIndexes.has(key)) {
      cityIndexes.set(key, cities.length);
      cities.push({ name: String(row.city), lat: row.lat == null ? null : Number(row.lat), lon: row.lon == null ? null : Number(row.lon) });
    }
    const bucket = new Date(Number(row.bucket_ms)).toISOString();
    const entry = mapBuckets.get(bucket) ?? { bucket, bucket_idx: bucketIndexes.get(bucket)!, cities: [] };
    entry.cities.push({
      ...cell(row),
      city_idx: cityIndexes.get(key),
      country: row.country,
      metro_code: parseMetroCode(row.metro_code),
    });
    mapBuckets.set(bucket, entry);
  }
  return {
    buckets, cities, map_buckets: [...mapBuckets.values()],
    heatmap: heatmap ? [...byAsn.values()].sort((a, b) => b.total_reqs - a.total_reqs).slice(0, topN) : [],
  };
}

async function queryNetworkShielding(
  params: NetworkQueryParams,
  where: string,
  engine: Pick<DuckDBAnalyticalEngine, "executeSql" | "getPresentColumns">,
) {
  if (params.edge_only === true) {
    return { has_data: false, edge_only: true, rows: [], total_routes: 0, truncated: false };
  }
  const enabled = await cloudActiveLogFieldIds(params.service_id, params.signal ?? new AbortController().signal);
  const missing = ["edge", "rid", "prid", "pop"].filter((field) => !enabled.has(field));
  if (!enabled.has("ottfb") && !enabled.has("ttfb")) missing.push("ttfb");
  if (missing.length) {
    return { has_data: false, requires_fields: missing, rows: [], total_routes: 0, truncated: false };
  }
  const timeWhere = buildWhereClause({
    start_time: params.start_time, end_time: params.end_time, service_id: params.service_id,
  });
  const rows = await engine.executeSql<Record<string, unknown>>(
    buildOriginShieldingAnalysisSql("requests", where, timeWhere, params.top_n ?? 30),
    [], params.signal,
  );
  const shaped = rows.map((row) => enrichShieldingRouteWithPopDistance(row));
  const total = Number(rows[0]?.total_routes ?? 0);
  return {
    has_data: shaped.length > 0, rows: shaped, total_routes: total, truncated: total > shaped.length,
  };
}

async function detectMissingTcpFields(
  params: Pick<NetworkQueryParams, "service_id" | "signal">,
): Promise<{ missingTcpFields: string[]; hasRtt: boolean }> {
  const enabled = await cloudActiveLogFieldIds(
    params.service_id,
    params.signal ?? new AbortController().signal,
  );
  return {
    missingTcpFields: missingTcpFieldsFromActiveIds(enabled),
    hasRtt: hasTcpRttField(enabled),
  };
}

// Same section gates as the backend, so a page's split requests don't repeat each other's scans.
const CORE_SECTIONS = new Set(["summary", "heatmap", "buckets", "leaderboard", "metro_leaderboard", "cities", "map_buckets"]);

function wantCore(sections?: readonly string[]): boolean {
  return !sections?.length || sections.includes("health") || sections.some((section) => CORE_SECTIONS.has(section));
}

function wantShielding(sections?: readonly string[]): boolean {
  return !sections?.length || sections.includes("health") || sections.includes("shielding_analysis");
}

async function queryNetworkHealthSections(params: NetworkQueryParams) {
  if (wantCore(params.sections)) return queryNetworkHealth(params);
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  return { available: true, shielding_analysis: await queryNetworkShielding(params, buildWhereClause(params), engine) };
}

export async function queryNetworkHealth(params: NetworkQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const { missingTcpFields, hasRtt } = await detectMissingTcpFields(params);
  const where = buildWhereClause(params);
  if (mapOnly(params.sections)) {
    const bucketData = await queryNetworkBuckets(params, where, engine, false);
    return {
      ...emptyNetworkHealth(missingTcpFields),
      has_data: bucketData.buckets.length > 0,
      ...bucketData,
      shielding_analysis: wantShielding(params.sections)
        ? await queryNetworkShielding(params, where, engine) : undefined,
    };
  }

  // One pass for the summary and the country, ASN and metro tables; quantiles stay exact per grouping set.
  const asnNamesReady = loadAsnNames();
  const coreRows = await engine.executeSql<Record<string, unknown>>(
    `WITH scoped AS (
      SELECT
        COALESCE(geo_country, country, 'Unknown') AS country_key,
        COALESCE(client_asn, asn, 0)::BIGINT AS asn_key,
        COALESCE(as_name, 'AS' || CAST(COALESCE(client_asn, asn, 0) AS VARCHAR)) AS as_name_key,
        CASE WHEN (${METRO_CODE_SQL}) IS NOT NULL THEN COALESCE(geo_city, city) END AS city_key,
        COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us,
        COALESCE(client_ploss, ploss) AS ploss_value,
        status
      FROM requests
      WHERE ${where}
    ), grouped AS (
      SELECT
        CASE
          WHEN GROUPING(country_key) = 1 AND GROUPING(asn_key) = 1 AND GROUPING(city_key) = 1 THEN 'summary'
          WHEN GROUPING(asn_key) = 0 THEN 'asn'
          WHEN GROUPING(city_key) = 0 THEN 'metro'
          ELSE 'country'
        END AS grouping_set,
        country_key, asn_key, as_name_key, city_key,
        COUNT(*)::BIGINT AS reqs,
        AVG(rtt_us)::DOUBLE AS avg_rtt_us,
        QUANTILE_CONT(rtt_us, [0.5, 0.95, 0.99, 0.1]) AS rtt_quantiles,
        AVG(ploss_value)::DOUBLE AS avg_ploss,
        (COUNT(*) FILTER (WHERE status >= 500 AND status < 600) * 100.0 / NULLIF(COUNT(*), 0))::DOUBLE AS error_pct
      FROM scoped
      GROUP BY GROUPING SETS ((), (country_key), (asn_key, as_name_key), (city_key, country_key))
    )
    SELECT
      grouping_set, country_key, asn_key, as_name_key, city_key, reqs, avg_rtt_us,
      rtt_quantiles[1]::DOUBLE AS med_rtt_us,
      rtt_quantiles[2]::DOUBLE AS p95_rtt_us,
      rtt_quantiles[3]::DOUBLE AS p99_rtt_us,
      rtt_quantiles[4]::DOUBLE AS p10_rtt_us,
      avg_ploss, error_pct
    FROM grouped
    WHERE grouping_set != 'metro' OR city_key IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY grouping_set ORDER BY reqs DESC)
      <= CASE grouping_set WHEN 'metro' THEN 400 WHEN 'summary' THEN 1 ELSE 100 END
    ORDER BY grouping_set, reqs DESC`,
    [],
    params.signal,
  );
  const coreSet = (name: string) => coreRows.filter((row) => row.grouping_set === name);
  const s = coreSet("summary")[0];

  const totalRequests = Number(s?.reqs ?? 0);
  if (totalRequests === 0) {
    return emptyNetworkHealth(missingTcpFields);
  }

  const medRttUs = s.med_rtt_us == null ? null : Number(s.med_rtt_us);
  const baseRttUs = Math.max(1, Number(s.p10_rtt_us ?? medRttUs ?? 1));
  const avgPloss = Number(s.avg_ploss ?? 0);
  const errorPct = Number(s.error_pct ?? 0);
  const healthScore = medRttUs == null ? null : computeNetworkHealthScore(
    medRttUs,
    baseRttUs,
    avgPloss,
    errorPct,
  );

  const byCountryRows = coreSet("country").map((row): Record<string, unknown> => ({
    ...row, country: row.country_key, total_reqs: row.reqs, rtt_med_us: row.med_rtt_us, rtt_base_us: row.p10_rtt_us,
  }));

  const by_country = byCountryRows.map((row) => {
    const rttMedUs = row.rtt_med_us == null ? null : Number(row.rtt_med_us);
    const rttBaseUs = Math.max(1, Number(row.rtt_base_us ?? rttMedUs ?? 1));
    const ploss = Number(row.avg_ploss ?? 0);
    const errPct = Number(row.error_pct ?? 0);
    return {
      country: String(row.country ?? "Unknown"),
      reqs: Number(row.reqs ?? 0),
      total_reqs: Number(row.total_reqs ?? 0),
      ...medianRtt(rttMedUs),
      avg_ploss: roundTo(ploss, 4),
      avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
      error_pct: roundTo(errPct, 2),
      health_score: rttMedUs == null ? null : computeNetworkHealthScore(
        rttMedUs,
        rttBaseUs,
        ploss,
        errPct,
      ),
    };
  });

  const byAsnRows = coreSet("asn")
    .filter((row) => Number(row.asn_key ?? 0) > 0)
    .map((row): Record<string, unknown> => ({
      ...row, asn: row.asn_key, as_name: row.as_name_key, rtt_med_us: row.med_rtt_us, rtt_base_us: row.p10_rtt_us,
    }));

  await asnNamesReady;

  const by_asn = byAsnRows.map((row) => {
    const rttMedUs = row.rtt_med_us == null ? null : Number(row.rtt_med_us);
    const rttBaseUs = Math.max(1, Number(row.rtt_base_us ?? rttMedUs ?? 1));
    const ploss = Number(row.avg_ploss ?? 0);
    const errPct = Number(row.error_pct ?? 0);
    const asnNum = Number(row.asn ?? 0);
    return {
      asn: asnNum,
      as_name: formatAsnDisplayLabel(asnNum, row.as_name == null ? null : String(row.as_name)),
      reqs: Number(row.reqs ?? 0),
      ...medianRtt(rttMedUs),
      p95_rtt_us: row.p95_rtt_us == null ? null : roundTo(Number(row.p95_rtt_us), 1),
      p99_rtt_us: row.p99_rtt_us == null ? null : roundTo(Number(row.p99_rtt_us), 1),
      avg_ploss: roundTo(ploss, 4),
      error_pct: roundTo(errPct, 2),
      health_score: rttMedUs == null ? null : computeNetworkHealthScore(
        rttMedUs,
        rttBaseUs,
        ploss,
        errPct,
      ),
    };
  });

  const metroRawRows = coreSet("metro").map((row) => ({
    ...row, city: row.city_key, country: row.country_key, rtt_med_us: row.med_rtt_us, rtt_base_us: row.p10_rtt_us,
  })) as unknown as MetroRow[];

  const scoredMetros: MetroRow[] = metroRawRows.map((row) => {
    const rttMedUs = row.rtt_med_us == null ? null : Number(row.rtt_med_us);
    const rttBaseUs = Math.max(
      1,
      Number((row as Record<string, unknown>).rtt_base_us ?? rttMedUs ?? 1),
    );
    const ploss = Number(row.avg_ploss ?? 0);
    const errPct = Number(row.error_pct ?? 0);
    const reqs = Number(row.reqs ?? 0);
    return {
      city: String(row.city ?? "Unknown"),
      country: String(row.country ?? "Unknown"),
      raw_city: String(row.city ?? "Unknown"),
      region: "",
      reqs,
      total_reqs: reqs,
      ...medianRtt(rttMedUs),
      avg_ploss: roundTo(ploss, 4),
      avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
      error_pct: roundTo(errPct, 2),
      health_score: rttMedUs == null ? null : computeNetworkHealthScore(
        rttMedUs,
        rttBaseUs,
        ploss,
        errPct,
      ),
    };
  });

  const metro_leaderboard = deduplicateMetroLeaderboard(scoredMetros).map((row) => ({
    ...row,
    city: formatCityCountryLabel(String(row.raw_city ?? row.city ?? ""), String(row.country ?? "")),
  }));
  const popHealth = params.sections?.length ? null : await queryPopHealth(params);
  const bucketData = await queryNetworkBuckets(params, where, engine);
  const shielding = wantShielding(params.sections)
    ? await queryNetworkShielding(params, where, engine) : undefined;
  const bucketSeconds = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300)));
  const heatmapByAsn = new Map<number, readonly Record<string, unknown>[]>(
    bucketData.heatmap.map((entry) => [entry.asn, entry.buckets]),
  );
  const worstCountry = pickWorstSignificant(
    by_country,
    totalRequests,
    (row) => resolveCountryName(row.country),
    (row) => row.country,
  );

  const leaderboard = by_asn.slice(0, Math.max(1, Math.min(100, params.top_n ?? 30))).map((row) => ({
    ...row, label: row.as_name, total_reqs: row.reqs,
    health_score_now: row.health_score,
    ...asnTrendFromBuckets(heatmapByAsn.get(row.asn), bucketData.buckets.length, bucketSeconds, row.health_score),
  }));
  const globalHealthScore = computeGlobalHealthScoreFromLeaderboard(leaderboard);
  const worstAsn = pickWorstSignificant(leaderboard, totalRequests, (row) => row.as_name, (row) => row.asn);
  let timeseries: Record<string, unknown>[] = [];
  if (params.width_px && params.width_px > 0 && hasRtt) {
    const bucketVals = bucketData.buckets
      .map((b) => Date.parse(b))
      .filter(Number.isFinite);
    const parsedStart = params.start_time != null ? parseEpochMs(params.start_time) : undefined;
    const parsedEnd = params.end_time != null ? parseEpochMs(params.end_time) : undefined;
    const startMs = parsedStart ?? (bucketVals.length ? Math.min(...bucketVals) : 0);
    const endMs = parsedEnd ?? (bucketVals.length ? Math.max(...bucketVals) + bucketSeconds * 1000 : startMs + 1);
    const rttSource = `(SELECT ts_ms, COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) / 1000.0 AS rtt_ms FROM requests WHERE ${where} AND COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) IS NOT NULL)`;
    const m4Sql = buildM4TimeSeriesSql("ts_ms", "rtt_ms", startMs, endMs, params.width_px, rttSource);
    const tsRows = await engine.executeSql<Record<string, unknown>>(m4Sql, [], params.signal);
    timeseries = tsRows.map((row) => ({
      ts: Number(row.ts),
      timestamp: new Date(Number(row.ts)).toISOString(),
      val: roundTo(Number(row.val), 2),
    }));
  }

  return {
    available: true,
    has_data: true,
    ...bucketData,
    shielding_analysis: shielding,
    has_metro: metro_leaderboard.length > 0,
    leaderboard,
    summary: {
      total_requests: totalRequests,
      total_reqs: totalRequests,
      global_health_score: globalHealthScore,
      worst_asn: worstAsn ? { label: worstAsn.as_name, score: worstAsn.health_score } : null,
      worst_country: worstCountry ? { label: resolveCountryName(worstCountry.country), score: worstCountry.health_score } : null,
      avg_rtt_ms: s.avg_rtt_us == null ? null : roundTo(Number(s.avg_rtt_us) / 1000, 2),
      median_rtt_ms: rttMs(medRttUs),
      p95_rtt_ms: rttMs(s.p95_rtt_us),
      avg_ploss_pct: roundTo(avgPloss <= 1 ? avgPloss * 100 : avgPloss, 2),
      health_score: healthScore,
    },
    timeseries,
    by_country,
    by_asn,
    ...popHealth ? { by_pop: popHealth.by_pop } : {},
    metro_leaderboard,
    missing_tcp_fields: missingTcpFields,
  };
}

/**
 * Only the named /network-quality parts, computed as `queryNetworkQuality` does
 * and over only their own columns (`QUALITY_PART_COLUMNS`).
 */
async function queryNetworkQualityParts(
  params: NetworkQueryParams,
  parts: readonly QualityPart[],
): Promise<NetworkQualityParts> {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const where = buildWhereClause(params);
  const out: NetworkQualityParts = {};
  const asns = parts.includes("asn_client")
    ? (params.quality_asns ?? []).map(Number).filter(Number.isFinite).map(Math.floor)
    : [];
  const activeCount =
    Number(parts.includes("throughput")) +
    Number(parts.includes("region")) +
    Number(asns.length > 0);

  if (activeCount >= 2) {
    const regionCountrySql = duckSqlString(String(params.region_country ?? "US"));
    const consolidator = new QueryConsolidator(engine);
    const selectCols = ["1 AS dummy_one"];

    if (parts.includes("throughput")) {
      selectCols.push(
        "CASE WHEN COALESCE(time_elapsed_usec, elapsed) > 0 THEN (COALESCE(resp_body_size, resp_bytes, 0) * 8.0) / COALESCE(time_elapsed_usec, elapsed) END AS tp_val",
      );
      consolidator.add({
        key: "throughput",
        dimensions: [],
        metrics: { tp: "AVG(tp_val)::DOUBLE" },
      });
    }

    if (parts.includes("region")) {
      selectCols.push(
        `CASE WHEN COALESCE(geo_country, country) = ${regionCountrySql} THEN COALESCE(geo_region, region, 'Unknown') END AS region_key`,
        "COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) / 1000.0 AS rtt_ms_val",
      );
      consolidator.add({
        key: "region",
        dimensions: ["region_key"],
        metrics: {
          value: "ANY_VALUE(region_key)",
          rtt_ms: "AVG(rtt_ms_val) FILTER (WHERE region_key IS NOT NULL)",
          reqs: "COUNT(*) FILTER (WHERE region_key IS NOT NULL)",
        },
        having: "region_key IS NOT NULL",
        orderBy: "reqs DESC",
      });
    }

    if (asns.length > 0) {
      const asnSet = asns.join(", ");
      selectCols.push(
        `CASE WHEN COALESCE(client_asn, asn, 0) IN (${asnSet}) AND (client_tcpi_rttvar IS NOT NULL OR client_ploss IS NOT NULL OR ploss IS NOT NULL) THEN COALESCE(client_asn, asn, 0)::BIGINT END AS asn_key`,
        "client_tcpi_rttvar::DOUBLE AS rttvar_val",
        "COALESCE(client_ploss, ploss)::DOUBLE AS ploss_val",
      );
      consolidator.add({
        key: "asn_client",
        dimensions: ["asn_key"],
        metrics: {
          asn: "ANY_VALUE(asn_key)",
          avg_rttvar_us: "AVG(rttvar_val) FILTER (WHERE asn_key IS NOT NULL)",
          avg_ploss: "AVG(ploss_val) FILTER (WHERE asn_key IS NOT NULL)",
        },
        having: "asn_key IS NOT NULL",
      });
    }

    const grouped = await consolidator.execute(
      `FROM (SELECT ${selectCols.join(", ")} FROM requests WHERE ${where}) qbase`,
      [],
      params.signal,
    );

    if (parts.includes("throughput")) {
      const row = grouped.throughput?.[0];
      out.throughput = { avg_throughput_mbps: row?.tp == null ? null : Number(row.tp) };
    }
    if (parts.includes("region")) {
      out.region = (grouped.region ?? [])
        .filter((row) => row.rtt_ms != null)
        .map((row) => ({
          value: String(row.value),
          rtt_ms: roundTo(Number(row.rtt_ms), 2),
          reqs: Number(row.reqs),
          label: String(row.value),
        }));
    }
    if (parts.includes("asn_client")) {
      out.asn_client = asns.length
        ? (grouped.asn_client ?? []).map((row) => ({
            asn: Number(row.asn),
            avg_rttvar_us: row.avg_rttvar_us == null ? null : Number(row.avg_rttvar_us),
            avg_ploss: row.avg_ploss == null ? null : Number(row.avg_ploss),
          }))
        : [];
    }
    return out;
  }

  if (parts.includes("throughput")) {
    const [row] = await engine.executeSql<Record<string, unknown>>(`SELECT AVG(CASE WHEN COALESCE(time_elapsed_usec, elapsed) > 0
        THEN (COALESCE(resp_body_size, resp_bytes, 0) * 8.0) / COALESCE(time_elapsed_usec, elapsed) END)::DOUBLE AS tp
      FROM requests WHERE ${where}`, [], params.signal);
    out.throughput = { avg_throughput_mbps: row?.tp == null ? null : Number(row.tp) };
  }
  if (parts.includes("region")) {
    const regionCountrySql = duckSqlString(String(params.region_country ?? "US"));
    const rows = await engine.executeSql<Record<string, unknown>>(`SELECT
        COALESCE(geo_region, region, 'Unknown') AS value,
        AVG(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt)) / 1000.0 AS rtt_ms,
        COUNT(*)::BIGINT AS reqs
      FROM requests WHERE ${where} AND COALESCE(geo_country, country) = ${regionCountrySql}
      GROUP BY 1 ORDER BY reqs DESC`, [], params.signal);
    out.region = rows
      .filter((row) => row.rtt_ms != null)
      .map((row) => ({
        value: String(row.value),
        rtt_ms: roundTo(Number(row.rtt_ms), 2),
        reqs: Number(row.reqs),
        label: String(row.value),
      }));
  }
  if (parts.includes("asn_client")) {
    const rows = asns.length ? await engine.executeSql<Record<string, unknown>>(`SELECT
        COALESCE(client_asn, asn, 0)::BIGINT AS asn,
        AVG(client_tcpi_rttvar)::DOUBLE AS avg_rttvar_us,
        AVG(COALESCE(client_ploss, ploss))::DOUBLE AS avg_ploss
      FROM requests WHERE ${where} AND COALESCE(client_asn, asn, 0) IN (${asns.join(", ")})
        AND (client_tcpi_rttvar IS NOT NULL OR client_ploss IS NOT NULL OR ploss IS NOT NULL)
      GROUP BY 1`, [], params.signal) : [];
    out.asn_client = rows.map((row) => ({
      asn: Number(row.asn),
      avg_rttvar_us: row.avg_rttvar_us == null ? null : Number(row.avg_rttvar_us),
      avg_ploss: row.avg_ploss == null ? null : Number(row.avg_ploss),
    }));
  }
  return out;
}

export async function queryNetworkQuality(params: NetworkQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const { missingTcpFields, hasRtt } = await detectMissingTcpFields(params);
  const where = buildWhereClause(params);

  const regionCountrySql = duckSqlString(String(params.region_country ?? "US"));
  const asnNamesReady = loadAsnNames();
  const qualityRows = await engine.executeSql<Record<string, unknown>>(
    `WITH scoped AS (
      SELECT
        COALESCE(geo_country, country, 'Unknown') AS country_key,
        COALESCE(client_asn, asn, 0)::BIGINT AS asn_key,
        COALESCE(as_name, 'AS' || CAST(COALESCE(client_asn, asn, 0) AS VARCHAR)) AS as_name_key,
        COALESCE(protocol, proto, 'Other') AS proto_key,
        COALESCE(fastly_pop, pop) AS pop_key,
        CASE WHEN COALESCE(geo_country, country) = ${regionCountrySql}
          THEN COALESCE(geo_region, region, 'Unknown') END AS region_key,
        COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us,
        client_cwnd, client_tcpi_rttvar, COALESCE(client_ploss, ploss) AS ploss_value,
        COALESCE(client_tcpi_rttvar, rtt_var, tcpi_rtt_var) AS rttvar_us,
        COALESCE(client_tcpi_delta_retrans, retrans, 0) AS retrans_value,
        CASE WHEN COALESCE(time_elapsed_usec, elapsed) > 0 THEN (COALESCE(resp_body_size, resp_bytes, 0) * 8.0) / COALESCE(time_elapsed_usec, elapsed) ELSE NULL END AS throughput_mbps
      FROM requests
      WHERE ${where}
    ), grouped AS (
      SELECT
        CASE
          WHEN GROUPING(country_key) = 0 THEN 'region'
          WHEN GROUPING(asn_key) = 0 THEN 'asn'
          WHEN GROUPING(proto_key) = 0 THEN 'proto'
          WHEN GROUPING(pop_key) = 0 THEN 'pop'
          WHEN GROUPING(region_key) = 0 THEN 'region_country'
          ELSE 'summary'
        END AS grouping_set,
        country_key, asn_key, as_name_key, proto_key, pop_key, region_key,
        COUNT(*)::BIGINT AS requests,
        COUNT(*) AS reqs,
        AVG(client_cwnd)::DOUBLE AS avg_cwnd,
        AVG(rtt_us)::DOUBLE AS avg_rtt_us,
        COUNT(rtt_us)::BIGINT AS rtt_n,
        AVG(rtt_us) / 1000.0 AS rtt_ms,
        AVG(rttvar_us)::DOUBLE AS avg_any_rttvar_us,
        AVG(client_tcpi_rttvar)::DOUBLE AS avg_rttvar_us,
        AVG(ploss_value)::DOUBLE AS avg_ploss,
        (COUNT(*) FILTER (WHERE retrans_value > 0) * 100.0 / NULLIF(COUNT(*), 0))::DOUBLE AS retrans_rate_pct,
        AVG(throughput_mbps)::DOUBLE AS avg_throughput_mbps
      FROM scoped
      GROUP BY GROUPING SETS ((), (country_key), (asn_key, as_name_key), (proto_key), (pop_key), (region_key))
    )
    SELECT * FROM grouped
    WHERE (grouping_set <> 'region_country' OR region_key IS NOT NULL)
      AND (grouping_set NOT IN ('region', 'asn') OR rtt_n > 0)
    QUALIFY grouping_set NOT IN ('region', 'asn') OR ROW_NUMBER() OVER (PARTITION BY grouping_set ORDER BY requests DESC) <= 100
    ORDER BY grouping_set, requests DESC`,
    [],
    params.signal,
  );
  const qualitySet = (name: string) => qualityRows.filter((row) => row.grouping_set === name);
  const summaryRow = qualitySet("summary")[0];

  const totalRequests = Number(summaryRow?.requests ?? 0);
  if (totalRequests === 0) {
    return { ...emptyNetworkQuality(missingTcpFields, String(params.region_country ?? "US")), available: hasRtt };
  }

  await asnNamesReady;

  const byRegionRows = qualitySet("region").map((row): Record<string, unknown> => ({ ...row, region: row.country_key }));

  const by_region = byRegionRows.map((r) => ({
    region: String(r.region ?? "Unknown"),
    requests: Number(r.requests ?? 0),
    avg_rtt_ms: roundTo(Number(r.avg_rtt_us) / 1000, 2),
    avg_rttvar_ms: roundTo(Number(r.avg_rttvar_us ?? 0) / 1000, 2),
    avg_ploss_pct: roundTo(Number(r.avg_ploss ?? 0) * 100, 2),
    avg_cwnd: roundTo(Number(r.avg_cwnd ?? 0), 1),
  }));

  const byAsnRows = qualitySet("asn")
    .filter((row) => Number(row.asn_key ?? 0) > 0)
    .map((row): Record<string, unknown> => ({ ...row, asn: row.asn_key, as_name: row.as_name_key }));

  const by_asn = byAsnRows.map((r) => {
    const asnNum = Number(r.asn ?? 0);
    return {
      asn: asnNum,
      as_name: formatAsnDisplayLabel(asnNum, r.as_name == null ? null : String(r.as_name)),
      requests: Number(r.requests ?? 0),
      avg_rtt_ms: roundTo(Number(r.avg_rtt_us) / 1000, 2),
      avg_rttvar_ms: roundTo(Number(r.avg_rttvar_us ?? 0) / 1000, 2),
      avg_ploss_pct: roundTo(Number(r.avg_ploss ?? 0) * 100, 2),
      avg_cwnd: roundTo(Number(r.avg_cwnd ?? 0), 1),
    };
  });

  const scatter = await engine.executeSql<Record<string, unknown>>(`SELECT
    ROUND(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) / 1000.0, 2) AS rtt_ms,
    ROUND(COALESCE(ttfb_ms, ttfb * 1000.0), 2) AS ttfb_ms,
    COALESCE(NULLIF(TRIM(COALESCE(cache_status, cache, '')), ''), 'UNKNOWN') AS cache FROM requests
    WHERE ${where} AND COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) IS NOT NULL
      AND COALESCE(ttfb_ms, ttfb * 1000.0) IS NOT NULL LIMIT 2000`, [], params.signal);

  const protocol_distribution = qualityProtocols(qualitySet("proto").map(row => ({
    proto: row.proto_key, requests: Number(row.requests),
    rttCount: Number(row.rtt_n), rttSum: Number(row.avg_rtt_us) * Number(row.rtt_n),
  })), totalRequests);

  const s = { ...summaryRow, avg_rttvar_us: summaryRow.avg_any_rttvar_us } as Record<string, unknown>;
  const bar = (value: string, label: string, row: { avg_rtt_ms: number; requests: number }) => ({
    value, label, rtt_ms: row.avg_rtt_ms, reqs: row.requests,
  });
  const byPopRows = qualitySet("pop")
    .filter((row) => row.rtt_ms != null)
    .map((row) => ({ pop: row.pop_key, rtt_ms: roundTo(Number(row.rtt_ms), 2), reqs: row.reqs }));
  const regionRows = qualitySet("region_country")
    .filter((row) => row.rtt_ms != null)
    .map((row) => ({ value: row.region_key, rtt_ms: roundTo(Number(row.rtt_ms), 2), reqs: row.reqs }));
  return {
    available: hasRtt,
    by_country: by_region.map((row) => bar(row.region, resolveCountryName(row.region), row)),
    by_pop: byPopRows.map((row) => ({ ...row, value: String(row.pop ?? "Unknown"), label: String(row.pop ?? "Unknown") })),
    countries: by_region.map((row) => row.region),
    region_country: params.region_country ?? "US",
    summary: {
      total_requests: totalRequests,
      avg_throughput_mbps: roundTo(Number(s.avg_throughput_mbps ?? 0), 2),
      avg_cwnd: roundTo(Number(s.avg_cwnd ?? 0), 1),
      avg_rtt_ms: rttMs(s.avg_rtt_us),
      avg_rttvar_ms: roundTo(Number(s.avg_rttvar_us ?? 0) / 1000, 2),
      retrans_rate_pct: roundTo(Number(s.retrans_rate_pct ?? 0), 2),
    },
    scatter,
    by_region: regionRows.map((row) => ({ ...row, label: String(row.value) })),
    by_asn: by_asn.map((row) => ({ ...row, ...bar(String(row.asn), row.as_name, row) })),
    protocol_distribution,
    missing_tcp_fields: missingTcpFields,
  };
}

const POP_HIT_RATIO_PARTS = cacheRatioPartsSql("COALESCE(cache_status, cache)", "hit_ratio");

export async function queryPopHealth(params: NetworkQueryParams = {}) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const where = buildWhereClause(params);

  const rows = await engine.executeSql<Record<string, unknown>>(
    `SELECT
      COALESCE(fastly_pop, pop, 'Unknown') AS pop,
      COUNT(*)::BIGINT AS requests,
      COUNT(*) FILTER (WHERE status >= 500) AS errors,
      COALESCE(${cacheRatioSql("COALESCE(cache_status, cache)", "hit_ratio", 100)}, 0) AS cache_hit_rate,
      COUNT(*) FILTER (WHERE ${POP_HIT_RATIO_PARTS.numerator}) AS cache_hits,
      COUNT(*) FILTER (WHERE ${POP_HIT_RATIO_PARTS.denominator}) AS cache_cacheable,
      SUM(COALESCE(resp_body_size, resp_bytes, 0))::DOUBLE AS bandwidth_bytes,
      QUANTILE_CONT(COALESCE(ttfb_ms, ttfb * 1000.0), 0.95) AS p95_ttfb_ms,
      QUANTILE_CONT(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt), 0.5)::DOUBLE AS p50_us,
      QUANTILE_CONT(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt), 0.95)::DOUBLE AS p95_us,
      QUANTILE_CONT(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt), 0.1)::DOUBLE AS baseline_p50_us,
      AVG(client_ploss)::DOUBLE AS avg_ploss,
      (COUNT(*) FILTER (WHERE status >= 500 AND status < 600) * 100.0 / NULLIF(COUNT(*), 0))::DOUBLE AS error_pct
    FROM requests
    WHERE ${where}
    GROUP BY 1
    ORDER BY requests DESC
    LIMIT 200`,
    [],
    params.signal,
  );

  if (rows.length === 0) {
    return emptyPopHealth();
  }

  let elevatedCount = 0;
  const pops = rows.map((r) => {
    const latency = popRtt(
      r.p50_us == null ? null : Number(r.p50_us),
      r.p95_us == null ? null : Number(r.p95_us),
      r.baseline_p50_us == null ? null : Number(r.baseline_p50_us),
    );
    if (latency.is_elevated) elevatedCount++;
    return {
      pop: String(r.pop ?? "Unknown"),
      requests: Number(r.requests ?? 0),
      errors: Number(r.errors ?? 0),
      error_rate: Number(r.error_pct ?? 0),
      bandwidth_bytes: Number(r.bandwidth_bytes ?? 0),
      cache_hit_rate: Number(r.cache_hit_rate ?? 0),
      cache_hits: Number(r.cache_hits ?? 0),
      cache_cacheable: Number(r.cache_cacheable ?? 0),
      ...latency,
      p95_ttfb_ms: r.p95_ttfb_ms == null ? null : Number(r.p95_ttfb_ms),
      avg_ploss_pct: roundTo(Number(r.avg_ploss ?? 0) * 100, 2),
      error_pct: roundTo(Number(r.error_pct ?? 0), 2),
    };
  });

  return {
    data: pops,
    pops,
    by_pop: pops,
    elevated_count: elevatedCount,
    total_pops: pops.length,
  };
}

async function queryNetworkTransport(params: NetworkQueryParams) {
  const engine = params.engine ?? getDuckDBEngine().readContext();
  params = { ...params, customColumnTypes: engine.getCustomColumnTypes?.() };
  const where = buildWhereClause(params);
  const present = await engine.getPresentColumns();
  const retransCoverage = sourceFieldCoverageSql(present, "retrans");
  const rows = await engine.executeSql<Record<string, unknown>>(`WITH scoped AS (
      SELECT COALESCE(proto, protocol, 'Unknown') AS protocol_key,
        transport AS connection_type,
        COALESCE(resp_body_size, resp_bytes, 0) AS bytes,
        COALESCE(tcp_rtt, client_rtt_us, client_tcpi_rtt, tcpi_rtt) AS rtt_us,
        COALESCE(client_ploss, ploss) AS ploss_value,
        "${RETRANS_COUNTER_COLUMN}" AS retrans_value,
        ${retransCoverage} AS retrans_covered,
        ${unsampledCoverageSql(present)} AS retrans_unsampled,
        COALESCE(delivery_rate, tcpi_delivery_rate) AS delivery_rate_value
      FROM requests WHERE ${where}
    ), grouped AS (
      SELECT GROUPING(protocol_key) = 0 AS is_protocol, protocol_key,
        COUNT(*) AS total_requests,
        SUM(bytes)::DOUBLE AS bandwidth_bytes,
        QUANTILE_CONT(rtt_us, [0.5, 0.9, 0.95, 0.99]) AS rtt_quantiles,
        CASE WHEN BOOL_AND(retrans_unsampled AND COALESCE(connection_type = 'quic' OR
            (connection_type = 'tcp' AND retrans_covered AND isfinite(retrans_value)
              AND retrans_value >= 0 AND retrans_value = trunc(retrans_value)), FALSE))
          THEN COUNT(*) FILTER (WHERE connection_type = 'tcp' AND retrans_value > 0) * 100.0
            / NULLIF(COUNT(*) FILTER (WHERE connection_type = 'tcp'), 0)
          ELSE NULL END AS retrans_rate_pct,
        AVG(ploss_value) * 100.0 AS packet_loss_pct,
        AVG(delivery_rate_value) * 8.0 / 1000000.0 AS delivery_rate_mbps
      FROM scoped GROUP BY GROUPING SETS ((), (protocol_key))
    )
    SELECT is_protocol, protocol_key, total_requests, bandwidth_bytes,
      rtt_quantiles[1] / 1000.0 AS tcp_rtt_p50_ms,
      rtt_quantiles[2] / 1000.0 AS tcp_rtt_p90_ms,
      rtt_quantiles[3] / 1000.0 AS tcp_rtt_p95_ms,
      rtt_quantiles[4] / 1000.0 AS tcp_rtt_p99_ms,
      retrans_rate_pct, packet_loss_pct, delivery_rate_mbps
    FROM grouped ORDER BY is_protocol, total_requests DESC`, [], params.signal);
  const summary = rows.find((entry) => !entry.is_protocol);
  const row: Record<string, unknown> = summary ? {
    total_requests: Number(summary.total_requests ?? 0),
    bandwidth_bytes: Number(summary.bandwidth_bytes ?? 0),
    tcp_rtt_p50_ms: summary.tcp_rtt_p50_ms,
    tcp_rtt_p90_ms: summary.tcp_rtt_p90_ms,
    tcp_rtt_p95_ms: summary.tcp_rtt_p95_ms,
    tcp_rtt_p99_ms: summary.tcp_rtt_p99_ms,
    retrans_rate_pct: summary.retrans_rate_pct == null ? null : roundTo(Number(summary.retrans_rate_pct), 2),
    packet_loss_pct: summary.packet_loss_pct,
    delivery_rate_mbps: summary.delivery_rate_mbps,
  } : {
    total_requests: 0,
    bandwidth_bytes: 0,
    tcp_rtt_p50_ms: null,
    tcp_rtt_p90_ms: null,
    tcp_rtt_p95_ms: null,
    tcp_rtt_p99_ms: null,
    retrans_rate_pct: null,
    packet_loss_pct: null,
    delivery_rate_mbps: null,
  };
  const protocols = rows.filter((entry) => entry.is_protocol)
    .map((entry) => ({ protocol: entry.protocol_key, requests: entry.total_requests }));
  const total = Number(row.total_requests ?? 0);
  const transportFields = ["tcp_rtt", "retrans", "ploss", "delivery_rate"] as const;
  const missingFields = Array.isArray(params.active_log_field_ids)
    ? (() => {
        const enabled = new Set(params.active_log_field_ids);
        return [...transportFields, "transport"].filter((f) => !enabled.has(f));
      })()
    : (row.tcp_rtt_p50_ms == null ? ["tcp_rtt"] : []);
  return {
    ...row,
    has_transport_data: Array.isArray(params.active_log_field_ids)
      ? transportFields.some((field) => !missingFields.includes(field))
      : total > 0,
    missing_fields: missingFields,
    protocol_distribution: normalizeProtocolDistribution(protocols, total),
  };
}

export function networkBundle<H extends object | null, Q, P, T>(
  network_health: H, network_quality: Q, pop_health: P, transport: T,
) {
  const popRows = Array.isArray(pop_health)
    ? pop_health
    : pop_health && typeof pop_health === "object" && "data" in pop_health && Array.isArray((pop_health as { data?: unknown }).data)
      ? (pop_health as { data: unknown[] }).data
      : null;
  const popObservation =
    pop_health && typeof pop_health === "object" && !Array.isArray(pop_health)
      ? pop_health
      : null;
  return {
    available: true,
    ...(popObservation ? { _component_observations: { pop_health: popObservation } } : {}),
    health: network_health,
    quality: network_quality,
    transport,
    network_health,
    network_quality,
    pop_health: popRows,
    missing_tcp_fields: network_health && "missing_tcp_fields" in network_health
      ? network_health.missing_tcp_fields as string[] : undefined,
  };
}

export async function queryNetworkBundle(params: NetworkQueryParams = {}) {
  const [network_health, network_quality, pop_health, transport] = await Promise.all([
    queryNetworkHealth(params),
    queryNetworkQuality(params),
    queryPopHealth(params),
    queryNetworkTransport(params),
  ]);
  return networkBundle(network_health, network_quality, pop_health, transport);
}

// Same gates as the backend bundle; the page asks for one section at a time and must not pay for the rest.
async function queryNetworkBundleSections(params: NetworkQueryParams & { sections: readonly string[] }) {
  const { sections } = params;
  const [network_health, network_quality, pop_health, transport] = await Promise.all([
    wantCore(sections) || wantShielding(sections) ? queryNetworkHealthSections(params) : null,
    sections.includes("quality") ? queryNetworkQuality(params) : null,
    sections.includes("pop_health") ? queryPopHealth(params) : null,
    sections.includes("transport") ? queryNetworkTransport(params) : null,
  ]);
  return networkBundle(network_health, network_quality, pop_health, transport);
}

export async function handleNetworkRequestChunked(
  path: string,
  params: NetworkQueryParams,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
) {
  const isBundle = path.includes("/api/network/bundle") || (!path.includes("/api/network-health") && !path.includes("/api/network-quality"));
  const isHealth = path.includes("/api/network-health");
  const isQuality = path.includes("/api/network-quality");
  const sections = params.sections?.length ? params.sections : null;

  const wantHealth = isHealth || (isBundle && (!sections || wantCore(sections) || wantShielding(sections)));
  const wantHealthCore = isHealth ? wantCore(sections ?? undefined) : (isBundle && (!sections || wantCore(sections)));
  const wantHealthShield = isHealth ? wantShielding(sections ?? undefined) : (isBundle && (!sections || wantShielding(sections)));
  const wantQuality = isQuality || (isBundle && (!sections || sections.includes("quality")));
  const wantPopHealth = (isBundle && (!sections || sections.includes("pop_health"))) || (isHealth && !sections?.length);
  const wantTransport = isBundle && (!sections || sections.includes("transport"));

  const qParts = isQuality ? qualityParts(params.quality_parts) : null;
  const { missingTcpFields, hasRtt } = (wantHealth || wantQuality) ? await detectMissingTcpFields(params) : { missingTcpFields: [], hasRtt: false };
  const asnNamesReady = (wantHealthCore || wantQuality) ? loadAsnNames() : Promise.resolve();
  const bucketSeconds = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300)));
  const bucketMs = bucketSeconds * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const regionCountry = String(params.region_country ?? "US");
  const regionCountrySql = duckSqlString(regionCountry);

  type NetHealthAcc = {
    reqs: number; rttSum: number; rttCount: number; plossSum: number; plossCount: number; errors5xx: number; rtt: TDigest;
  };
  const emptyHealthAcc = (): NetHealthAcc => ({ reqs: 0, rttSum: 0, rttCount: 0, plossSum: 0, plossCount: 0, errors5xx: 0, rtt: new TDigest() });
  const hSummary = emptyHealthAcc();
  const hCountries = new Map<string, NetHealthAcc>();
  const hAsns = new Map<number, NetHealthAcc & { asName: string }>();
  const hMetros = new Map<string, NetHealthAcc & { city: string; country: string }>();
  const hAsnBuckets = new Map<string, { asn: number; bucket: string; reqs: number; plossSum: number; plossCount: number; errors5xx: number; rtt: TDigest }>();
  const hCityBuckets = new Map<string, { country: string; city: string; bucket: string; latSum: number; lonSum: number; geoCnt: number; metroCode: number | null; reqs: number; plossSum: number; plossCount: number; errors5xx: number; rtt: TDigest }>();
  const hShielding = new Map<string, { edgePop: string; shieldPop: string; requests: number; ovh: TDigest }>();
  const hM4Points: Array<{ ts: number; val: number }> = [];

  let qReqs = 0; let qCwndSum = 0; let qCwndCnt = 0; let qRttSum = 0; let qRttCnt = 0;
  let qRttvarAnySum = 0; let qRttvarAnyCnt = 0;
  let qRetransCnt = 0; let qTpSum = 0; let qTpCnt = 0;
  type QGroupAcc = { reqs: number; rttSum: number; rttCnt: number; rttvarSum: number; rttvarCnt: number; plossSum: number; plossCnt: number; cwndSum: number; cwndCnt: number };
  const qCountries = new Map<string, QGroupAcc>();
  const qAsns = new Map<number, QGroupAcc & { asName: string }>();
  const qProtos = new Map<string, { reqs: number; rttSum: number; rttCnt: number }>();
  const qPops = new Map<string, { reqs: number; rttSum: number; rttCnt: number }>();
  const qRegions = new Map<string, { reqs: number; rttSum: number; rttCnt: number }>();
  const qPartAsnClient = new Map<number, { rttvarSum: number; rttvarCnt: number; plossSum: number; plossCnt: number }>();
  const qScatter: Record<string, unknown>[] = [];

  const popMap = new Map<string, {
    requests: number; errors: number; hits: number; misses: number; bandwidthBytes: number;
    plossSum: number; plossCount: number; errors5xx: number;
    ttfb: TDigest; rtt: TDigest;
  }>();

  let tTotal = 0; let tBandwidth = 0; let tRetrans = 0; let tPlossSum = 0; let tPlossCnt = 0;
  let tDeliverySum = 0; let tDeliveryCnt = 0;
  let tRetransCovered = true; let tTcpRequests = 0;
  const tRtt = new TDigest();
  const tProtos = new Map<string, number>();

  const bucketIso = new Map<number, string>();

  const addDigest = (d: TDigest, r: Record<string, unknown>, prefix = "rtt", divisor = 1) => {
    const n = Number(r[`${prefix}_n`] ?? 0);
    if (!Number.isFinite(n) || n <= 0) return;
    const qs = r[`${prefix}_qs`] as unknown[] | undefined;
    const val = (v: unknown) => (v != null ? (divisor === 1 ? Number(v) : Number(v) / divisor) : null);
    d.addQuantileSummary({
      count: n,
      min: val(r[`${prefix}_min`]),
      p10: val(qs?.[0]),
      p25: val(qs?.[1]),
      p50: val(qs?.[2]),
      p75: val(qs?.[3]),
      p90: val(qs?.[4]),
      p95: val(qs?.[5]),
      p99: val(qs?.[6]),
      max: val(r[`${prefix}_max`]),
    });
  };

  let shieldMissing: string[] = [];

  await streamChunks(async (engine) => {
    const chunkParams: NetworkQueryParams = { ...params, engine, customColumnTypes: engine.getCustomColumnTypes?.() };
    const where = buildWhereClause(chunkParams);
    const heatmap = !mapOnly(params.sections);
    const fuseCore = wantHealthCore && heatmap;
    const fuseQuality = wantQuality && !qParts;
    const fusePop = wantPopHealth;
    const fuseTransport = wantTransport;

    // Pass 1: single client_rtt quantile pass fusing core + pop_health (plus their non-quantile scalars).
    // When pop_health runs without core, GROUP BY pop_health_key has 1 set so ttfb quantiles ride along in 1 scan.
    if (fuseCore || fusePop) {
      const p1ScopedCols: string[] = [
        "status",
        "COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us_client",
      ];
      const p1GroupOutCols: string[] = [];
      const p1AggCols: string[] = [
        "COUNT(*)::BIGINT AS reqs",
        "COUNT(rtt_us_client)::BIGINT AS rtt_n",
        "MIN(rtt_us_client)::DOUBLE AS rtt_min",
        "QUANTILE_CONT(rtt_us_client, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS rtt_qs",
        "MAX(rtt_us_client)::DOUBLE AS rtt_max",
        "(COUNT(*) FILTER (WHERE status >= 500 AND status < 600))::BIGINT AS errors_5xx",
      ];
      const p1GroupingSets: string[] = [];
      const p1GroupingCase: string[] = [];
      const includeTtfbInPass1 = fusePop && !fuseCore;

      if (fuseCore) {
        p1ScopedCols.push(
          "COALESCE(geo_country, country, 'Unknown') AS country_key",
          "COALESCE(client_asn, asn, 0)::BIGINT AS asn_key",
          "COALESCE(as_name, 'AS' || CAST(COALESCE(client_asn, asn, 0) AS VARCHAR)) AS as_name_key",
          `CASE WHEN (${METRO_CODE_SQL}) IS NOT NULL THEN COALESCE(geo_city, city) END AS city_key`,
          "COALESCE(client_ploss, ploss) AS ploss_value",
        );
        p1GroupOutCols.push("country_key", "asn_key", "as_name_key", "city_key");
        p1GroupingSets.push("()", "(city_key, country_key)", "(asn_key, as_name_key)", "(country_key)");
        // Check city_key before country_key because (city_key, country_key) also has GROUPING(country_key) = 0.
        p1GroupingCase.push(
          "WHEN GROUPING(city_key) = 0 THEN 'metro'",
          "WHEN GROUPING(asn_key) = 0 THEN 'asn'",
          "WHEN GROUPING(country_key) = 0 THEN 'country'",
        );
        p1AggCols.push(
          "SUM(rtt_us_client)::DOUBLE AS rtt_sum",
          "SUM(ploss_value)::DOUBLE AS ploss_sum",
          "COUNT(ploss_value)::BIGINT AS ploss_n",
        );
      }
      if (fusePop) {
        p1ScopedCols.push(
          "COALESCE(fastly_pop, pop, 'Unknown') AS pop_health_key",
          "COALESCE(cache_status, cache) AS cache_value",
          "COALESCE(resp_body_size, resp_bytes, 0) AS bytes",
          "client_ploss AS pop_ploss_value",
        );
        p1GroupOutCols.push("pop_health_key");
        p1GroupingSets.push("(pop_health_key)");
        p1GroupingCase.push("WHEN GROUPING(pop_health_key) = 0 THEN 'pop_health'");
        p1AggCols.push(
          "COUNT(*) FILTER (WHERE status >= 500) AS errors",
          `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache_value", ["hit"])}) AS hits`,
          `COUNT(*) FILTER (WHERE ${cacheOutcomeInSql("cache_value", ["miss"])}) AS misses`,
          "SUM(bytes)::DOUBLE AS bandwidth_bytes",
          "SUM(pop_ploss_value)::DOUBLE AS pop_ploss_sum",
          "COUNT(pop_ploss_value)::BIGINT AS pop_ploss_n",
        );
        if (includeTtfbInPass1) {
          p1ScopedCols.push("COALESCE(ttfb_ms, ttfb * 1000.0) AS ttfb_ms");
          p1AggCols.push(
            "COUNT(ttfb_ms)::BIGINT AS ttfb_n",
            "MIN(ttfb_ms)::DOUBLE AS ttfb_min",
            "QUANTILE_CONT(ttfb_ms, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ttfb_qs",
            "MAX(ttfb_ms)::DOUBLE AS ttfb_max",
          );
        }
      }

      const p1GroupingSetExpr = fuseCore
        ? `CASE ${p1GroupingCase.join(" ")} ELSE 'summary' END AS grouping_set`
        : "'pop_health' AS grouping_set";
      const p1GroupByClause = fuseCore
        ? `GROUP BY GROUPING SETS (${p1GroupingSets.join(", ")})`
        : "GROUP BY pop_health_key";

      const p1Rows = await engine.executeSql<Record<string, unknown>>(
        `WITH scoped AS (
          SELECT
            ${p1ScopedCols.join(",\n            ")}
          FROM requests WHERE ${where}
        )
        SELECT
          ${p1GroupingSetExpr},
          ${p1GroupOutCols.join(", ")},
          ${p1AggCols.join(",\n          ")}
        FROM scoped
        ${p1GroupByClause}`,
        [],
        params.signal,
      );

      const mergeAcc = (target: NetHealthAcc, r: Record<string, unknown>) => {
        target.reqs += Number(r.reqs ?? 0);
        target.rttSum += Number(r.rtt_sum ?? 0);
        target.rttCount += Number(r.rtt_n ?? 0);
        target.plossSum += Number(r.ploss_sum ?? 0);
        target.plossCount += Number(r.ploss_n ?? 0);
        target.errors5xx += Number(r.errors_5xx ?? 0);
        addDigest(target.rtt, r, "rtt");
      };

      for (const r of p1Rows) {
        const gs = r.grouping_set;
        if (fuseCore && gs === "summary") mergeAcc(hSummary, r);
        else if (fuseCore && gs === "country") {
          const k = String(r.country_key ?? "Unknown");
          let entry = hCountries.get(k);
          if (!entry) { entry = emptyHealthAcc(); hCountries.set(k, entry); }
          mergeAcc(entry, r);
        } else if (fuseCore && gs === "asn") {
          const a = Number(r.asn_key ?? 0);
          if (a > 0) {
            let entry = hAsns.get(a);
            if (!entry) { entry = { ...emptyHealthAcc(), asName: String(r.as_name_key ?? `AS${a}`) }; hAsns.set(a, entry); }
            mergeAcc(entry, r);
          }
        } else if (fuseCore && gs === "metro" && r.city_key != null) {
          const city = String(r.city_key);
          const country = String(r.country_key ?? "Unknown");
          const k = `${city}\0${country}`;
          let entry = hMetros.get(k);
          if (!entry) { entry = { ...emptyHealthAcc(), city, country }; hMetros.set(k, entry); }
          mergeAcc(entry, r);
        } else if (fusePop && gs === "pop_health") {
          const pop = String(r.pop_health_key ?? "Unknown");
          let entry = popMap.get(pop);
          if (!entry) {
            entry = { requests: 0, errors: 0, hits: 0, misses: 0, bandwidthBytes: 0, plossSum: 0, plossCount: 0, errors5xx: 0, ttfb: new TDigest(), rtt: new TDigest() };
            popMap.set(pop, entry);
          }
          entry.requests += Number(r.reqs ?? 0);
          entry.errors += Number(r.errors ?? 0);
          entry.hits += Number(r.hits ?? 0);
          entry.misses += Number(r.misses ?? 0);
          entry.bandwidthBytes += Number(r.bandwidth_bytes ?? 0);
          entry.plossSum += Number(r.pop_ploss_sum ?? 0);
          entry.plossCount += Number(r.pop_ploss_n ?? 0);
          entry.errors5xx += Number(r.errors_5xx ?? 0);
          if (includeTtfbInPass1) addDigest(entry.ttfb, r, "ttfb");
          addDigest(entry.rtt, r, "rtt");
        }
      }
    }

    // Pass 2: zero-quantile pass fusing quality + transport non-quantile metrics.
    if (fuseQuality || fuseTransport) {
      const p2ScopedCols: string[] = ["COALESCE(client_ploss, ploss) AS ploss_value"];
      const p2GroupOutCols: string[] = [];
      const p2AggCols: string[] = [
        "COUNT(*)::BIGINT AS reqs",
        "SUM(ploss_value)::DOUBLE AS ploss_sum",
        "COUNT(ploss_value)::BIGINT AS ploss_n",
      ];
      const p2GroupingSets: string[] = ["()"];
      const p2GroupingCase: string[] = [];

      if (fuseQuality) {
        p2ScopedCols.push(
          "COALESCE(geo_country, country, 'Unknown') AS country_key",
          "COALESCE(client_asn, asn, 0)::BIGINT AS asn_key",
          "COALESCE(as_name, 'AS' || CAST(COALESCE(client_asn, asn, 0) AS VARCHAR)) AS as_name_key",
          "COALESCE(protocol, proto, 'Other') AS proto_key",
          "COALESCE(fastly_pop, pop) AS pop_key",
          `CASE WHEN COALESCE(geo_country, country) = ${regionCountrySql} THEN COALESCE(geo_region, region, 'Unknown') END AS region_key`,
          "COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us_client",
          "client_cwnd",
          "client_tcpi_rttvar",
          "COALESCE(client_tcpi_rttvar, rtt_var, tcpi_rtt_var) AS rttvar_us",
          "COALESCE(client_tcpi_delta_retrans, retrans, 0) AS q_retrans_value",
          "CASE WHEN COALESCE(time_elapsed_usec, elapsed) > 0 THEN (COALESCE(resp_body_size, resp_bytes, 0) * 8.0) / COALESCE(time_elapsed_usec, elapsed) ELSE NULL END AS throughput_mbps",
        );
        p2GroupOutCols.push("country_key", "asn_key", "as_name_key", "proto_key", "pop_key", "region_key");
        p2GroupingSets.push("(country_key)", "(asn_key, as_name_key)", "(proto_key)", "(pop_key)", "(region_key)");
        p2GroupingCase.push(
          "WHEN GROUPING(country_key) = 0 THEN 'region'",
          "WHEN GROUPING(asn_key) = 0 THEN 'asn'",
          "WHEN GROUPING(proto_key) = 0 THEN 'proto'",
          "WHEN GROUPING(pop_key) = 0 THEN 'pop'",
          "WHEN GROUPING(region_key) = 0 THEN 'region_country'",
        );
        p2AggCols.push(
          "SUM(client_cwnd)::DOUBLE AS cwnd_sum",
          "COUNT(client_cwnd)::BIGINT AS cwnd_n",
          "SUM(rtt_us_client)::DOUBLE AS rtt_sum",
          "COUNT(rtt_us_client)::BIGINT AS rtt_n",
          "SUM(rttvar_us)::DOUBLE AS any_rttvar_sum",
          "COUNT(rttvar_us)::BIGINT AS any_rttvar_n",
          "SUM(client_tcpi_rttvar)::DOUBLE AS rttvar_sum",
          "COUNT(client_tcpi_rttvar)::BIGINT AS rttvar_n",
          "(COUNT(*) FILTER (WHERE q_retrans_value > 0))::BIGINT AS retrans_n",
          "SUM(throughput_mbps)::DOUBLE AS tp_sum",
          "COUNT(throughput_mbps)::BIGINT AS tp_n",
        );
      }
      if (fuseTransport) {
        const present = await engine.getPresentColumns();
        const retransCoverage = sourceFieldCoverageSql(present, "retrans");
        p2ScopedCols.push(
          "COALESCE(proto, protocol, 'Unknown') AS protocol_key",
          "transport AS connection_type",
          "COALESCE(resp_body_size, resp_bytes, 0) AS bytes",
          `"${RETRANS_COUNTER_COLUMN}" AS t_retrans_value`,
          `${retransCoverage} AS retrans_covered`,
          `${unsampledCoverageSql(present)} AS retrans_unsampled`,
          "COALESCE(delivery_rate, tcpi_delivery_rate) AS delivery_rate_value",
        );
        p2GroupOutCols.push("protocol_key");
        p2GroupingSets.push("(protocol_key)");
        p2GroupingCase.push("WHEN GROUPING(protocol_key) = 0 THEN 'transport_proto'");
        p2AggCols.push(
          "SUM(bytes)::DOUBLE AS bandwidth_bytes",
          "COUNT(*) FILTER (WHERE connection_type = 'tcp') AS tcp_requests",
          "COUNT(*) FILTER (WHERE connection_type = 'tcp' AND t_retrans_value > 0) AS t_retrans_cnt",
          `BOOL_AND(retrans_unsampled AND COALESCE(connection_type = 'quic' OR
            (connection_type = 'tcp' AND retrans_covered AND isfinite(t_retrans_value)
              AND t_retrans_value >= 0 AND t_retrans_value = trunc(t_retrans_value)), FALSE))
            AS t_retrans_covered`,
          "SUM(delivery_rate_value)::DOUBLE AS deliv_sum",
          "COUNT(delivery_rate_value)::BIGINT AS deliv_n",
        );
      }

      const p2Rows = await engine.executeSql<Record<string, unknown>>(
        `WITH scoped AS (
          SELECT
            ${p2ScopedCols.join(",\n            ")}
          FROM requests WHERE ${where}
        )
        SELECT
          CASE ${p2GroupingCase.join(" ")} ELSE 'summary' END AS grouping_set,
          ${p2GroupOutCols.join(", ")},
          ${p2AggCols.join(",\n          ")}
        FROM scoped
        GROUP BY GROUPING SETS (${p2GroupingSets.join(", ")})`,
        [],
        params.signal,
      );

      for (const r of p2Rows) {
        const gs = r.grouping_set;
        if (gs === "summary") {
          if (fuseQuality) {
            qReqs += Number(r.reqs ?? 0);
            qCwndSum += Number(r.cwnd_sum ?? 0); qCwndCnt += Number(r.cwnd_n ?? 0);
            qRttSum += Number(r.rtt_sum ?? 0); qRttCnt += Number(r.rtt_n ?? 0);
            qRttvarAnySum += Number(r.any_rttvar_sum ?? 0); qRttvarAnyCnt += Number(r.any_rttvar_n ?? 0);
            qRetransCnt += Number(r.retrans_n ?? 0);
            qTpSum += Number(r.tp_sum ?? 0); qTpCnt += Number(r.tp_n ?? 0);
          }
          if (fuseTransport) {
            const totalRequests = Number(r.reqs ?? 0);
            tTotal += totalRequests;
            tBandwidth += Number(r.bandwidth_bytes ?? 0);
            tRetrans += Number(r.t_retrans_cnt ?? 0);
            tTcpRequests += Number(r.tcp_requests ?? 0);
            if (totalRequests > 0) tRetransCovered &&= r.t_retrans_covered === true;
            tPlossSum += Number(r.ploss_sum ?? 0); tPlossCnt += Number(r.ploss_n ?? 0);
            tDeliverySum += Number(r.deliv_sum ?? 0); tDeliveryCnt += Number(r.deliv_n ?? 0);
          }
        } else if (fuseQuality && gs === "region") {
          const k = String(r.country_key ?? "Unknown");
          const cur = qCountries.get(k) ?? { reqs: 0, rttSum: 0, rttCnt: 0, rttvarSum: 0, rttvarCnt: 0, plossSum: 0, plossCnt: 0, cwndSum: 0, cwndCnt: 0 };
          cur.reqs += Number(r.reqs ?? 0);
          cur.rttSum += Number(r.rtt_sum ?? 0); cur.rttCnt += Number(r.rtt_n ?? 0);
          cur.rttvarSum += Number(r.rttvar_sum ?? 0); cur.rttvarCnt += Number(r.rttvar_n ?? 0);
          cur.plossSum += Number(r.ploss_sum ?? 0); cur.plossCnt += Number(r.ploss_n ?? 0);
          cur.cwndSum += Number(r.cwnd_sum ?? 0); cur.cwndCnt += Number(r.cwnd_n ?? 0);
          qCountries.set(k, cur);
        } else if (fuseQuality && gs === "asn") {
          const a = Number(r.asn_key ?? 0);
          if (a > 0) {
            const cur = qAsns.get(a) ?? { asName: String(r.as_name_key ?? `AS${a}`), reqs: 0, rttSum: 0, rttCnt: 0, rttvarSum: 0, rttvarCnt: 0, plossSum: 0, plossCnt: 0, cwndSum: 0, cwndCnt: 0 };
            cur.reqs += Number(r.reqs ?? 0);
            cur.rttSum += Number(r.rtt_sum ?? 0); cur.rttCnt += Number(r.rtt_n ?? 0);
            cur.rttvarSum += Number(r.rttvar_sum ?? 0); cur.rttvarCnt += Number(r.rttvar_n ?? 0);
            cur.plossSum += Number(r.ploss_sum ?? 0); cur.plossCnt += Number(r.ploss_n ?? 0);
            cur.cwndSum += Number(r.cwnd_sum ?? 0); cur.cwndCnt += Number(r.cwnd_n ?? 0);
            qAsns.set(a, cur);
          }
        } else if (fuseQuality && gs === "proto") {
          const k = String(r.proto_key ?? "Other");
          const cur = qProtos.get(k) ?? { reqs: 0, rttSum: 0, rttCnt: 0 };
          cur.reqs += Number(r.reqs ?? 0); cur.rttSum += Number(r.rtt_sum ?? 0); cur.rttCnt += Number(r.rtt_n ?? 0);
          qProtos.set(k, cur);
        } else if (fuseQuality && gs === "pop" && r.rtt_n && Number(r.rtt_n) > 0) {
          const k = String(r.pop_key ?? "Unknown");
          const cur = qPops.get(k) ?? { reqs: 0, rttSum: 0, rttCnt: 0 };
          cur.reqs += Number(r.reqs ?? 0); cur.rttSum += Number(r.rtt_sum ?? 0); cur.rttCnt += Number(r.rtt_n ?? 0);
          qPops.set(k, cur);
        } else if (fuseQuality && gs === "region_country" && r.region_key != null && r.rtt_n && Number(r.rtt_n) > 0) {
          const k = String(r.region_key);
          const cur = qRegions.get(k) ?? { reqs: 0, rttSum: 0, rttCnt: 0 };
          cur.reqs += Number(r.reqs ?? 0); cur.rttSum += Number(r.rtt_sum ?? 0); cur.rttCnt += Number(r.rtt_n ?? 0);
          qRegions.set(k, cur);
        } else if (fuseTransport && gs === "transport_proto") {
          const p = String(r.protocol_key ?? "Unknown");
          tProtos.set(p, (tProtos.get(p) ?? 0) + Number(r.reqs ?? 0));
        }
      }
    }

    // Standalone pop_health ttfb quantiles (1 set, 1 quantile column) when core is also in Pass 1.
    if (fusePop && fuseCore) {
      const ttfbRows = await engine.executeSql<Record<string, unknown>>(
        `WITH scoped AS (
          SELECT
            COALESCE(fastly_pop, pop, 'Unknown') AS pop_health_key,
            COALESCE(ttfb_ms, ttfb * 1000.0) AS ttfb_ms
          FROM requests WHERE ${where}
        )
        SELECT
          pop_health_key,
          COUNT(ttfb_ms)::BIGINT AS ttfb_n,
          MIN(ttfb_ms)::DOUBLE AS ttfb_min,
          QUANTILE_CONT(ttfb_ms, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ttfb_qs,
          MAX(ttfb_ms)::DOUBLE AS ttfb_max
        FROM scoped
        GROUP BY pop_health_key`,
        [],
        params.signal,
      );
      for (const r of ttfbRows) {
        const pop = String(r.pop_health_key ?? "Unknown");
        const entry = popMap.get(pop);
        if (entry) addDigest(entry.ttfb, r, "ttfb");
      }
    }

    // Standalone transport tcp_rtt quantiles (1 scalar row, no GROUPING SETS).
    if (fuseTransport) {
      const tRttRows = await engine.executeSql<Record<string, unknown>>(
        `WITH scoped AS (
          SELECT COALESCE(tcp_rtt, client_rtt_us, client_tcpi_rtt, tcpi_rtt) AS rtt_us_tcp
          FROM requests WHERE ${where}
        )
        SELECT
          COUNT(rtt_us_tcp)::BIGINT AS t_rtt_n,
          MIN(rtt_us_tcp)::DOUBLE AS t_rtt_min,
          QUANTILE_CONT(rtt_us_tcp, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS t_rtt_qs,
          MAX(rtt_us_tcp)::DOUBLE AS t_rtt_max
        FROM scoped`,
        [],
        params.signal,
      );
      for (const r of tRttRows) addDigest(tRtt, r, "t_rtt", 1000);
    }

    if (wantHealthCore) {
      const mapAsn = params.map_asn && params.map_asn !== "all" ? Number(params.map_asn) : null;
      const mapAsnFilter = mapAsn !== null && Number.isFinite(mapAsn) ? Math.floor(mapAsn) : null;
      const bucket = `(floor(ts_ms / ${bucketMs}) * ${bucketMs})::BIGINT`;
      const bRows = await engine.executeSql<Record<string, unknown>>(`WITH scoped AS (
          SELECT ${bucket} AS bucket_ms,
            ${heatmap ? "COALESCE(client_asn, asn, 0)" : "0"} AS asn_key,
            COALESCE(geo_city, city) AS city_key,
            COALESCE(geo_country, country) AS country_key,
            ${mapAsnFilter === null ? "1" : `CASE WHEN COALESCE(client_asn, asn, 0) = ${mapAsnFilter} THEN 1 END`} AS map_key,
            lat, lon,
            ${METRO_CODE_SQL} AS metro_code,
            COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) AS rtt_us,
            COALESCE(client_ploss, ploss) AS ploss_value,
            status
          FROM requests WHERE ${where}
        )
        SELECT GROUPING(asn_key) = 0 AS is_asn,
          bucket_ms, asn_key AS asn, city_key AS city, country_key AS country, map_key,
          SUM(lat) AS lat_sum, SUM(lon) AS lon_sum, COUNT(lat) AS geo_n,
          MIN(metro_code) AS metro_code,
          COUNT(*)::BIGINT AS reqs,
          COUNT(rtt_us)::BIGINT AS rtt_n, MIN(rtt_us)::DOUBLE AS rtt_min,
          QUANTILE_CONT(rtt_us, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS rtt_qs,
          MAX(rtt_us)::DOUBLE AS rtt_max,
          SUM(ploss_value)::DOUBLE AS ploss_sum, COUNT(ploss_value) AS ploss_n,
          (COUNT(*) FILTER (WHERE status >= 500))::BIGINT AS errors_5xx
        FROM scoped
        GROUP BY GROUPING SETS ((bucket_ms, asn_key), (bucket_ms, city_key, country_key, map_key))`, [], params.signal);

      for (const r of bRows) {
        const bMs = Number(r.bucket_ms);
        let bIso = bucketIso.get(bMs);
        if (bIso === undefined) {
          bIso = new Date(bMs).toISOString();
          bucketIso.set(bMs, bIso);
        }
        if (r.is_asn && Number(r.asn ?? 0) > 0) {
          const asn = Number(r.asn);
          const k = `${asn}\0${bIso}`;
          let entry = hAsnBuckets.get(k);
          if (!entry) {
            entry = { asn, bucket: bIso, reqs: 0, plossSum: 0, plossCount: 0, errors5xx: 0, rtt: new TDigest() };
            hAsnBuckets.set(k, entry);
          }
          entry.reqs += Number(r.reqs ?? 0);
          entry.plossSum += Number(r.ploss_sum ?? 0);
          entry.plossCount += Number(r.ploss_n ?? 0);
          entry.errors5xx += Number(r.errors_5xx ?? 0);
          addDigest(entry.rtt, r, "rtt");
        } else if (!r.is_asn && r.city != null && r.map_key != null && !isUnknownCity(String(r.city))) {
          const city = String(r.city);
          const country = String(r.country ?? "");
          const k = `${country}\0${city}\0${bIso}`;
          let entry = hCityBuckets.get(k);
          if (!entry) {
            entry = { country, city, bucket: bIso, latSum: 0, lonSum: 0, geoCnt: 0, metroCode: null, reqs: 0, plossSum: 0, plossCount: 0, errors5xx: 0, rtt: new TDigest() };
            hCityBuckets.set(k, entry);
          }
          const code = parseMetroCode(r.metro_code);
          if (code != null && (entry.metroCode == null || code < entry.metroCode)) entry.metroCode = code;
          entry.latSum += Number(r.lat_sum ?? 0);
          entry.lonSum += Number(r.lon_sum ?? 0);
          entry.geoCnt += Number(r.geo_n ?? 0);
          entry.reqs += Number(r.reqs ?? 0);
          entry.plossSum += Number(r.ploss_sum ?? 0);
          entry.plossCount += Number(r.ploss_n ?? 0);
          entry.errors5xx += Number(r.errors_5xx ?? 0);
          addDigest(entry.rtt, r, "rtt");
        }
      }

      if (params.width_px && params.width_px > 0 && hasRtt && heatmap) {
        const parsedStart = params.start_time != null ? parseEpochMs(params.start_time) : undefined;
        const parsedEnd = params.end_time != null ? parseEpochMs(params.end_time) : undefined;
        const startMs = parsedStart ?? 0;
        const endMs = parsedEnd ?? (Date.now() + 1);
        const rttSource = `(SELECT ts_ms, COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) / 1000.0 AS rtt_ms FROM requests WHERE ${where} AND COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) IS NOT NULL)`;
        const m4Rows = await engine.executeSql<Record<string, unknown>>(
          buildM4TimeSeriesSql("ts_ms", "rtt_ms", startMs, endMs, params.width_px, rttSource),
          [],
          params.signal,
        );
        for (const r of m4Rows) hM4Points.push({ ts: Number(r.ts), val: roundTo(Number(r.val), 2) });
      }
    }

    if (wantHealthShield && params.edge_only !== true) {
      const enabled = await cloudActiveLogFieldIds(params.service_id, params.signal ?? new AbortController().signal);
      const missing = ["edge", "rid", "prid", "pop"].filter((f) => !enabled.has(f));
      if (!enabled.has("ottfb") && !enabled.has("ttfb")) missing.push("ttfb");
      shieldMissing = missing;
      if (!missing.length) {
        const timeWhere = buildWhereClause({ start_time: params.start_time, end_time: params.end_time, service_id: params.service_id });
        const ovhExpr = `((COALESCE(e."ottfb", e."ttfb" * 1000000.0) - COALESCE(s."ottfb", s."ttfb" * 1000000.0)) / 1000.0)`;
        const sRows = await engine.executeSql<Record<string, unknown>>(`
          WITH edge_logs AS (SELECT "rid", "pop", "ottfb", "ttfb" FROM requests WHERE ${where} AND "edge" = true),
          shield_logs AS MATERIALIZED (SELECT "prid", "pop", "ottfb", "ttfb" FROM requests WHERE ${timeWhere} AND "edge" = false AND "prid" IS NOT NULL AND "prid" != '')
          SELECT e."pop" AS edge_pop, s."pop" AS shield_pop, COUNT(*) AS requests,
            COUNT(${ovhExpr}) AS ovh_n, MIN(${ovhExpr}) AS ovh_min,
            QUANTILE_CONT(${ovhExpr}, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS ovh_qs,
            MAX(${ovhExpr}) AS ovh_max
          FROM edge_logs e INNER JOIN shield_logs s ON s."prid" = e."rid"
          GROUP BY 1, 2`, [], params.signal);
        for (const r of sRows) {
          const ep = String(r.edge_pop ?? "").toUpperCase();
          const sp = String(r.shield_pop ?? "").toUpperCase();
          const k = `${ep}\0${sp}`;
          let entry = hShielding.get(k);
          if (!entry) { entry = { edgePop: ep, shieldPop: sp, requests: 0, ovh: new TDigest() }; hShielding.set(k, entry); }
          entry.requests += Number(r.requests ?? 0);
          addDigest(entry.ovh, r, "ovh");
        }
      }
    }

    if (wantQuality) {
      if (qParts) {
        const partial = await queryNetworkQualityParts(chunkParams, qParts);
        if (partial.throughput?.avg_throughput_mbps != null) {
          const cntRows = await engine.executeSql<{ n: number }>(`SELECT COUNT(*) AS n FROM requests WHERE ${where} AND COALESCE(time_elapsed_usec, elapsed) > 0`, [], params.signal);
          const n = Number(cntRows[0]?.n ?? 0);
          qTpSum += partial.throughput.avg_throughput_mbps * n;
          qTpCnt += n;
        }
        for (const r of partial.region ?? []) {
          const cur = qRegions.get(r.value) ?? { reqs: 0, rttSum: 0, rttCnt: 0 };
          cur.reqs += r.reqs;
          cur.rttSum += r.rtt_ms * 1000 * r.reqs;
          cur.rttCnt += r.reqs;
          qRegions.set(r.value, cur);
        }
        for (const a of partial.asn_client ?? []) {
          const cur = qPartAsnClient.get(a.asn) ?? { rttvarSum: 0, rttvarCnt: 0, plossSum: 0, plossCnt: 0 };
          if (a.avg_rttvar_us != null) { cur.rttvarSum += a.avg_rttvar_us; cur.rttvarCnt += 1; }
          if (a.avg_ploss != null) { cur.plossSum += a.avg_ploss; cur.plossCnt += 1; }
          qPartAsnClient.set(a.asn, cur);
        }
      } else if (qScatter.length < 2000) {
        const sRows = await engine.executeSql<Record<string, unknown>>(`SELECT
          ROUND(COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) / 1000.0, 2) AS rtt_ms,
          ROUND(COALESCE(ttfb_ms, ttfb * 1000.0), 2) AS ttfb_ms,
          COALESCE(NULLIF(TRIM(COALESCE(cache_status, cache, '')), ''), 'UNKNOWN') AS cache FROM requests
          WHERE ${where} AND COALESCE(client_rtt_us, client_tcpi_rtt, tcp_rtt, tcpi_rtt) IS NOT NULL
            AND COALESCE(ttfb_ms, ttfb * 1000.0) IS NOT NULL LIMIT ${2000 - qScatter.length}`, [], params.signal);
        qScatter.push(...sRows);
      }
    }
  });

  await asnNamesReady;

  const finalizePopHealth = () => {
    const popsRaw = [...popMap.entries()].sort((a, b) => b[1].requests - a[1].requests).slice(0, 200);
    if (popsRaw.length === 0) return emptyPopHealth();
    let elevatedCount = 0;
    const pops = popsRaw.map(([pop, e]) => {
      const p50Us = e.rtt.quantile(0.5);
      const p95Us = e.rtt.quantile(0.95);
      const p10Us = e.rtt.quantile(0.1);
      const latency = popRtt(p50Us, p95Us, p10Us);
      if (latency.is_elevated) elevatedCount++;
      const avgPloss = e.plossCount > 0 ? e.plossSum / e.plossCount : 0;
      const errorPct = e.requests > 0 ? (e.errors5xx * 100) / e.requests : 0;
      const cache = { hit: e.hits, miss: e.misses };
      const { numerator: cacheHits, denominator: cacheCacheable } = cacheRatioCounts(cache);
      return {
        pop,
        requests: e.requests,
        errors: e.errors,
        error_rate: errorPct,
        bandwidth_bytes: e.bandwidthBytes,
        cache_hit_rate: cacheRatio(cache, "hit_ratio", 100) ?? 0,
        cache_hits: cacheHits,
        cache_cacheable: cacheCacheable,
        ...latency,
        p95_ttfb_ms: e.ttfb.quantile(0.95),
        avg_ploss_pct: roundTo(avgPloss * 100, 2),
        error_pct: roundTo(errorPct, 2),
      };
    });
    return { data: pops, pops, by_pop: pops, elevated_count: elevatedCount, total_pops: pops.length };
  };

  const finalizeHealth = () => {
    const shielding = wantHealthShield
      ? (params.edge_only === true
          ? { has_data: false, edge_only: true, rows: [], total_routes: 0, truncated: false }
          : shieldMissing.length
          ? { has_data: false, requires_fields: shieldMissing, rows: [], total_routes: 0, truncated: false }
          : (() => {
              const all = [...hShielding.values()].map((e) =>
                enrichShieldingRouteWithPopDistance({
                  edge_pop: e.edgePop,
                  shield_pop: e.shieldPop,
                  requests: e.requests,
                  p50_ms: e.ovh.quantile(0.5),
                  p95_ms: e.ovh.quantile(0.95),
                  p99_ms: e.ovh.quantile(0.99),
                }),
              );
              const byReqs = [...all].sort((a, b) => b.requests - a.requests).slice(0, params.top_n ?? 30);
              const byOvh = [...all].sort((a, b) => (b.p50_ms ?? -Infinity) - (a.p50_ms ?? -Infinity)).slice(0, params.top_n ?? 30);
              const kept = new Map<string, (typeof all)[number]>();
              for (const r of [...byReqs, ...byOvh]) kept.set(`${r.edge_pop}\0${r.shield_pop}`, r);
              const rows = [...kept.values()].sort((a, b) => b.requests - a.requests);
              return { has_data: rows.length > 0, rows, total_routes: all.length, truncated: all.length > rows.length };
            })())
      : undefined;
    if (!wantHealthCore) return { available: true, shielding_analysis: shielding };

    const buckets = [...new Set([...[...hAsnBuckets.values()].map((b) => b.bucket), ...[...hCityBuckets.values()].map((b) => b.bucket)])].sort();
    const bucketIndexes = new Map(buckets.map((v, i) => [v, i]));
    const byAsnHeatmap = new Map<number, { asn: number; label: string; total_reqs: number; buckets: Record<string, unknown>[] }>();
    for (const b of hAsnBuckets.values()) {
      const entry = byAsnHeatmap.get(b.asn) ?? { asn: b.asn, label: formatAsnDisplayLabel(b.asn), total_reqs: 0, buckets: [] };
      const rttMed = b.rtt.quantile(0.5);
      const rttBase = b.rtt.quantile(0.1);
      const avgPloss = b.plossCount > 0 ? b.plossSum / b.plossCount : null;
      const errPct = b.reqs > 0 ? (b.errors5xx * 100) / b.reqs : 0;
      entry.total_reqs += b.reqs;
      entry.buckets.push({
        reqs: b.reqs,
        rtt_med_us: rttMed,
        avg_ploss: avgPloss,
        error_pct: errPct,
        health_score: rttMed == null ? null : computeNetworkHealthScore(rttMed, Math.max(1, rttBase ?? 1), avgPloss ?? 0, errPct),
        bucket: b.bucket,
        bucket_idx: bucketIndexes.get(b.bucket),
      });
      byAsnHeatmap.set(b.asn, entry);
    }
    const cities: { name: string; lat: number | null; lon: number | null }[] = [];
    const cityIndexes = new Map<string, number>();
    const mapBucketsMap = new Map<string, { bucket: string; bucket_idx: number; cities: Record<string, unknown>[] }>();
    for (const c of hCityBuckets.values()) {
      const key = JSON.stringify([c.country, c.city]);
      if (!cityIndexes.has(key)) {
        cityIndexes.set(key, cities.length);
        cities.push({ name: c.city, lat: c.geoCnt > 0 ? c.latSum / c.geoCnt : null, lon: c.geoCnt > 0 ? c.lonSum / c.geoCnt : null });
      }
      const rttMed = c.rtt.quantile(0.5);
      const rttBase = c.rtt.quantile(0.1);
      const avgPloss = c.plossCount > 0 ? c.plossSum / c.plossCount : null;
      const errPct = c.reqs > 0 ? (c.errors5xx * 100) / c.reqs : 0;
      const entry = mapBucketsMap.get(c.bucket) ?? { bucket: c.bucket, bucket_idx: bucketIndexes.get(c.bucket)!, cities: [] };
      entry.cities.push({
        reqs: c.reqs,
        rtt_med_us: rttMed,
        avg_ploss: avgPloss,
        error_pct: errPct,
        health_score: rttMed == null ? null : computeNetworkHealthScore(rttMed, Math.max(1, rttBase ?? 1), avgPloss ?? 0, errPct),
        city_idx: cityIndexes.get(key),
        country: c.country,
        metro_code: c.metroCode,
      });
      mapBucketsMap.set(c.bucket, entry);
    }
    const bucketData = {
      buckets,
      cities,
      map_buckets: [...mapBucketsMap.values()],
      heatmap: mapOnly(params.sections) ? [] : [...byAsnHeatmap.values()].sort((a, b) => b.total_reqs - a.total_reqs).slice(0, topN),
    };

    if (mapOnly(params.sections)) {
      return {
        ...emptyNetworkHealth(missingTcpFields),
        has_data: bucketData.buckets.length > 0,
        ...bucketData,
        shielding_analysis: shielding,
      };
    }

    const totalRequests = hSummary.reqs;
    if (totalRequests === 0) return emptyNetworkHealth(missingTcpFields);

    const medRttUs = hSummary.rtt.quantile(0.5);
    const baseRttUs = Math.max(1, hSummary.rtt.quantile(0.1) ?? medRttUs ?? 1);
    const avgPloss = hSummary.plossCount > 0 ? hSummary.plossSum / hSummary.plossCount : 0;
    const errorPct = (hSummary.errors5xx * 100) / totalRequests;
    const healthScore = medRttUs == null ? null : computeNetworkHealthScore(medRttUs, baseRttUs, avgPloss, errorPct);

    const by_country = [...hCountries.entries()]
      .sort((a, b) => b[1].reqs - a[1].reqs).slice(0, 100)
      .map(([country, e]) => {
        const med = e.rtt.quantile(0.5);
        const base = Math.max(1, e.rtt.quantile(0.1) ?? med ?? 1);
        const ploss = e.plossCount > 0 ? e.plossSum / e.plossCount : 0;
        const err = e.reqs > 0 ? (e.errors5xx * 100) / e.reqs : 0;
        return {
          country, reqs: e.reqs, total_reqs: e.reqs,
          ...medianRtt(med),
          avg_ploss: roundTo(ploss, 4), avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
          error_pct: roundTo(err, 2),
          health_score: med == null ? null : computeNetworkHealthScore(med, base, ploss, err),
        };
      });

    const by_asn = [...hAsns.entries()]
      .sort((a, b) => b[1].reqs - a[1].reqs).slice(0, 100)
      .map(([asn, e]) => {
        const med = e.rtt.quantile(0.5);
        const base = Math.max(1, e.rtt.quantile(0.1) ?? med ?? 1);
        const p95 = e.rtt.quantile(0.95);
        const p99 = e.rtt.quantile(0.99);
        const ploss = e.plossCount > 0 ? e.plossSum / e.plossCount : 0;
        const err = e.reqs > 0 ? (e.errors5xx * 100) / e.reqs : 0;
        return {
          asn, as_name: formatAsnDisplayLabel(asn, e.asName), reqs: e.reqs,
          ...medianRtt(med),
          p95_rtt_us: p95 == null ? null : roundTo(p95, 1),
          p99_rtt_us: p99 == null ? null : roundTo(p99, 1),
          avg_ploss: roundTo(ploss, 4), error_pct: roundTo(err, 2),
          health_score: med == null ? null : computeNetworkHealthScore(med, base, ploss, err),
        };
      });

    const scoredMetros: MetroRow[] = [...hMetros.values()]
      .sort((a, b) => b.reqs - a.reqs).slice(0, 400)
      .map((e) => {
        const med = e.rtt.quantile(0.5);
        const base = Math.max(1, e.rtt.quantile(0.1) ?? med ?? 1);
        const ploss = e.plossCount > 0 ? e.plossSum / e.plossCount : 0;
        const err = e.reqs > 0 ? (e.errors5xx * 100) / e.reqs : 0;
        return {
          city: e.city, country: e.country, raw_city: e.city, region: "", reqs: e.reqs, total_reqs: e.reqs,
          ...medianRtt(med),
          avg_ploss: roundTo(ploss, 4), avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
          error_pct: roundTo(err, 2),
          health_score: med == null ? null : computeNetworkHealthScore(med, base, ploss, err),
        };
      });
    const metro_leaderboard = deduplicateMetroLeaderboard(scoredMetros).map((row) => ({
      ...row, city: formatCityCountryLabel(String(row.raw_city ?? row.city ?? ""), String(row.country ?? "")),
    }));
    const heatmapByAsn = new Map<number, readonly Record<string, unknown>[]>(
      bucketData.heatmap.map((entry) => [entry.asn, entry.buckets]),
    );
    const worstCountry = pickWorstSignificant(by_country, totalRequests, (r) => resolveCountryName(r.country), (r) => r.country);
    const leaderboard = by_asn.slice(0, topN).map((row) => ({
      ...row, label: row.as_name, total_reqs: row.reqs, health_score_now: row.health_score,
      ...asnTrendFromBuckets(heatmapByAsn.get(row.asn), bucketData.buckets.length, bucketSeconds, row.health_score),
    }));
    const worstAsn = pickWorstSignificant(leaderboard, totalRequests, (r) => r.as_name, (r) => r.asn);
    const popHealth = params.sections?.length ? null : finalizePopHealth();
    const timeseries = hM4Points
      .sort((a, b) => a.ts - b.ts)
      .map((pt) => ({ ts: pt.ts, timestamp: new Date(pt.ts).toISOString(), val: pt.val }));

    return {
      available: true,
      has_data: true,
      ...bucketData,
      shielding_analysis: shielding,
      has_metro: metro_leaderboard.length > 0,
      leaderboard,
      summary: {
        total_requests: totalRequests, total_reqs: totalRequests,
        global_health_score: computeGlobalHealthScoreFromLeaderboard(leaderboard),
        worst_asn: worstAsn ? { label: worstAsn.as_name, score: worstAsn.health_score } : null,
        worst_country: worstCountry ? { label: resolveCountryName(worstCountry.country), score: worstCountry.health_score } : null,
        avg_rtt_ms: hSummary.rttCount > 0 ? roundTo(hSummary.rttSum / hSummary.rttCount / 1000, 2) : null,
        median_rtt_ms: rttMs(medRttUs),
        p95_rtt_ms: rttMs(hSummary.rtt.quantile(0.95)),
        avg_ploss_pct: roundTo(avgPloss <= 1 ? avgPloss * 100 : avgPloss, 2),
        health_score: healthScore,
      },
      timeseries,
      by_country,
      by_asn,
      ...popHealth ? { by_pop: popHealth.by_pop } : {},
      metro_leaderboard,
      missing_tcp_fields: missingTcpFields,
    };
  };

  const finalizeQuality = () => {
    if (qParts) {
      const out: NetworkQualityParts = {};
      if (qParts.includes("throughput")) out.throughput = { avg_throughput_mbps: qTpCnt > 0 ? qTpSum / qTpCnt : null };
      if (qParts.includes("region")) {
        out.region = [...qRegions.entries()].sort((a, b) => b[1].reqs - a[1].reqs).map(([value, e]) => ({
          value, rtt_ms: roundTo(e.rttSum / e.rttCnt / 1000, 2), reqs: e.reqs, label: value,
        }));
      }
      if (qParts.includes("asn_client")) {
        out.asn_client = [...qPartAsnClient.entries()].map(([asn, e]) => ({
          asn,
          avg_rttvar_us: e.rttvarCnt > 0 ? e.rttvarSum / e.rttvarCnt : null,
          avg_ploss: e.plossCnt > 0 ? e.plossSum / e.plossCnt : null,
        }));
      }
      return { quality_parts: out };
    }
    if (qReqs === 0) return { ...emptyNetworkQuality(missingTcpFields, regionCountry), available: hasRtt };
    const by_region = [...qCountries.entries()]
      .filter(([, e]) => e.rttCnt > 0)
      .sort((a, b) => b[1].reqs - a[1].reqs).slice(0, 100)
      .map(([region, e]) => ({
        region, requests: e.reqs,
        avg_rtt_ms: roundTo(e.rttSum / e.rttCnt / 1000, 2),
        avg_rttvar_ms: roundTo((e.rttvarCnt > 0 ? e.rttvarSum / e.rttvarCnt : 0) / 1000, 2),
        avg_ploss_pct: roundTo((e.plossCnt > 0 ? e.plossSum / e.plossCnt : 0) * 100, 2),
        avg_cwnd: roundTo(e.cwndCnt > 0 ? e.cwndSum / e.cwndCnt : 0, 1),
      }));
    const by_asn = [...qAsns.entries()]
      .filter(([, e]) => e.rttCnt > 0)
      .sort((a, b) => b[1].reqs - a[1].reqs).slice(0, 100)
      .map(([asn, e]) => ({
        asn, as_name: formatAsnDisplayLabel(asn, e.asName), requests: e.reqs,
        avg_rtt_ms: roundTo(e.rttSum / e.rttCnt / 1000, 2),
        avg_rttvar_ms: roundTo((e.rttvarCnt > 0 ? e.rttvarSum / e.rttvarCnt : 0) / 1000, 2),
        avg_ploss_pct: roundTo((e.plossCnt > 0 ? e.plossSum / e.plossCnt : 0) * 100, 2),
        avg_cwnd: roundTo(e.cwndCnt > 0 ? e.cwndSum / e.cwndCnt : 0, 1),
      }));
    const protocol_distribution = qualityProtocols([...qProtos].map(([proto, e]) => ({
      proto, requests: e.reqs, rttSum: e.rttSum, rttCount: e.rttCnt,
    })), qReqs);
    const bar = (value: string, label: string, row: { avg_rtt_ms: number; requests: number }) => ({
      value, label, rtt_ms: row.avg_rtt_ms, reqs: row.requests,
    });
    return {
      available: hasRtt,
      by_country: by_region.map((row) => bar(row.region, resolveCountryName(row.region), row)),
      by_pop: [...qPops.entries()].sort((a, b) => b[1].reqs - a[1].reqs).map(([pop, e]) => ({
        pop, rtt_ms: roundTo(e.rttSum / e.rttCnt / 1000, 2), reqs: e.reqs, value: pop, label: pop,
      })),
      countries: by_region.map((row) => row.region),
      region_country: regionCountry,
      summary: {
        total_requests: qReqs,
        avg_throughput_mbps: roundTo(qTpCnt > 0 ? qTpSum / qTpCnt : 0, 2),
        avg_cwnd: roundTo(qCwndCnt > 0 ? qCwndSum / qCwndCnt : 0, 1),
        avg_rtt_ms: rttMs(qRttCnt ? qRttSum / qRttCnt : null),
        avg_rttvar_ms: roundTo((qRttvarAnyCnt > 0 ? qRttvarAnySum / qRttvarAnyCnt : 0) / 1000, 2),
        retrans_rate_pct: roundTo(qReqs > 0 ? (qRetransCnt * 100) / qReqs : 0, 2),
      },
      scatter: qScatter,
      by_region: [...qRegions.entries()].sort((a, b) => b[1].reqs - a[1].reqs).map(([value, e]) => ({
        value, rtt_ms: roundTo(e.rttSum / e.rttCnt / 1000, 2), reqs: e.reqs, label: value,
      })),
      by_asn: by_asn.map((row) => ({ ...row, ...bar(String(row.asn), row.as_name, row) })),
      protocol_distribution,
      missing_tcp_fields: missingTcpFields,
    };
  };

  const finalizeTransport = () => {
    const protocols = [...tProtos.entries()].sort((a, b) => b[1] - a[1]).map(([protocol, requests]) => ({ protocol, requests }));
    const transportFields = ["tcp_rtt", "retrans", "ploss", "delivery_rate"] as const;
    const p50 = tRtt.quantile(0.5);
    const missingFields = Array.isArray(params.active_log_field_ids)
      ? [...transportFields, "transport"].filter((f) => !(new Set(params.active_log_field_ids)).has(f))
      : (p50 == null ? ["tcp_rtt"] : []);
    return {
      total_requests: tTotal,
      bandwidth_bytes: tBandwidth,
      tcp_rtt_p50_ms: p50,
      tcp_rtt_p90_ms: tRtt.quantile(0.9),
      tcp_rtt_p95_ms: tRtt.quantile(0.95),
      tcp_rtt_p99_ms: tRtt.quantile(0.99),
      retrans_rate_pct: tTcpRequests > 0 && tRetransCovered ? roundTo((tRetrans * 100) / tTcpRequests, 2) : null,
      packet_loss_pct: tPlossCnt > 0 ? (tPlossSum / tPlossCnt) * 100 : null,
      delivery_rate_mbps: tDeliveryCnt > 0 ? (tDeliverySum / tDeliveryCnt) * 8 / 1_000_000 : null,
      has_transport_data: Array.isArray(params.active_log_field_ids)
        ? transportFields.some((field) => !missingFields.includes(field)) : tTotal > 0,
      missing_fields: missingFields,
      protocol_distribution: normalizeProtocolDistribution(protocols, tTotal),
    };
  };

  if (isHealth) return finalizeHealth();
  if (isQuality) return finalizeQuality();
  return networkBundle(
    wantHealth ? finalizeHealth() : null,
    wantQuality ? finalizeQuality() : null,
    wantPopHealth ? finalizePopHealth() : null,
    wantTransport ? finalizeTransport() : null,
  );
}

export async function handleNetworkRequest(
  path: string,
  params: NetworkQueryParams = {},
) {
  if (path.includes("/api/network/bundle")) {
    const { sections } = params;
    return sections?.length ? queryNetworkBundleSections({ ...params, sections }) : queryNetworkBundle(params);
  }
  if (path.includes("/api/network-health")) {
    return queryNetworkHealthSections(params);
  }
  if (path.includes("/api/network-quality")) {
    const parts = qualityParts(params.quality_parts);
    return parts ? { quality_parts: await queryNetworkQualityParts(params, parts) } : queryNetworkQuality(params);
  }
  return queryNetworkBundle(params);
}
