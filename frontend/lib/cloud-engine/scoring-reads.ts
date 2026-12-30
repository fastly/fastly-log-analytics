import { abortError } from "./abort";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { CloudBudgetError, cloudReadContext } from "./range-loader";
import { computeRocAuc } from "./scoring-train";
import { roundTo } from "./engine-utils";
import { buildScoringSourceSql } from "./sessions";
import { duckSqlString, type DuckDBReadContext } from "./dashboard/duckdb";
import type { RowGroupFilterPredicate } from "./dashboard/parquet-projection";
import { dashboardCacheIdentity } from "./dashboard/sources";
import { TDigest } from "./dashboard/tdigest";
import { currentCloudMetadataEpoch } from "./metadata-cache";
import { currentOpsCacheEpoch } from "./telemetry/sources";
import { useSessionRoleStore } from "@/stores/filterStore";
import { productRoleMasksPii } from "@/types/product-role";
import { maskIp } from "./pii-mask";
import { scrubIpText } from "./query";

export const CLOUD_SCORING_CAPABILITIES = {
  historical_analytics: true,
  management: true,
  labels: true,
  evaluation: true,
  thresholds: true,
  matrix_versions: true,
  audit: true,
} as const;

export const CLOUD_SCORING_SCAN_ROUTES = new Set([
  "analytics", "top-flagged", "score-distribution", "compliance-breakdown",
  "latency-timeseries", "health", "evaluation", "evaluation/per-reason", "curves", "threshold-preview",
]);

/** Narrow scoring columns read in pass 1 for overview/aggregate/evaluation scoring routes.
 * Excludes wide request strings (url, ua, ip, status, country) so range-loader uses HTTP range
 * reads instead of falling back to whole-file Parquet downloads. */
export const SCORING_CORE_COLUMNS = [
  "timestamp", "ts_ms", "edge", "edge_sid", "edge_score", "edge_score_l1", "edge_score_l2",
  "edge_score_reason", "edge_cookie_compliance", "edge_score_rtt_us", "edge_score_exec_us",
] as const;

/** Wide request detail columns fetched in a bounded pass-2 range load only for top-flagged rows. */
export const SCORING_ENRICH_COLUMNS = [
  "ts_ms", "edge_sid", "edge_score", "ip", "ua", "url", "status", "country",
] as const;

/** Columns read by the single-session event drill-down (`sessions/{sid}/events`). */
export const SCORING_EVENTS_COLUMNS = [
  "timestamp", "ts_ms", "edge_sid", "edge_score", "edge_score_l1", "edge_score_l2",
  "edge_score_reason", "edge_cookie_compliance", "url", "status",
] as const;

export const SCORING_SCAN_COLUMNS = SCORING_CORE_COLUMNS;

export type ScoringRangeLoader = (
  fromMs: number,
  toMs: number,
  columns: readonly string[] | null,
  rowGroupFilters?: readonly RowGroupFilterPredicate[],
) => Promise<{
  runSql: (sql: string) => Promise<Record<string, unknown>[]>;
  release?: () => void;
  presentColumns?: () => Promise<Set<string>>;
}>;

export interface ScoringReadOptions {
  loadRange?: ScoringRangeLoader;
  maskIps?: boolean;
}

export function scoringScanColumns(route?: string): string[] {
  if (route && /^sessions\/[^/]+\/events$/.test(route)) {
    return [...SCORING_EVENTS_COLUMNS];
  }
  return [...SCORING_CORE_COLUMNS];
}

export function scoringRequiredAnyColumns(route?: string): string[] {
  if (!route) return [];
  if (/^sessions\/[^/]+\/events$/.test(route)) {
    return ["edge_score", "edge_sid"];
  }
  if (CLOUD_SCORING_SCAN_ROUTES.has(route)) {
    return ["edge_score"];
  }
  return [];
}

export const SCORING_MIN_LABELS_PER_CLASS = 3;
export const SCORING_KNOWN_REASON_ATOMS = [
  "cookie-missing",
  "cookie-tampered",
  "cookie-expired",
  "cookie-replayed",
  "impossibly-fast",
  "robotic-consistency",
  "low-transition-prob",
] as const;

export class CloudScoringHttpError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, body: unknown, message = `Scoring HTTP ${status}`) {
    super(message);
    this.name = "CloudScoringHttpError";
    this.status = status;
    this.body = body;
  }
}

export interface ScoringUnavailablePayload {
  supported: boolean;
  available: false;
  reason: string;
  rows?: unknown[];
  since_hours?: number;
  since_days?: number;
  has_latency?: boolean;
  granularity?: string;
  total_edge_rows?: number;
  scored_rows?: number;
  fire_rate_pct?: number;
  distinct_sids?: number;
  avg_score?: null;
  p50_score?: null;
  p95_score?: null;
  max_score?: null;
  scorer_errors?: number;
  fail_open_rate_pct?: number;
  top_reasons?: unknown[];
  fail_open_breakdown?: unknown[];
  latency?: { available: false };
  matrix_staleness?: null;
  l2_enforce?: null;
  threshold?: number;
  total_scored_sessions?: number;
  flagged?: { total: number; good: number; bad: number; unlabeled: number };
  passed?: boolean | { good: number; bad: number; unlabeled: number };
  precision?: null;
  recall?: null;
  n_good?: number;
  n_bad?: number;
  min_per_class?: number;
  has_min_samples?: boolean;
  auc?: number | null;
  default_min_auc?: number;
  buckets?: unknown[];
  known_reasons?: string[];
  has_min_samples_overall?: boolean;
  average_precision?: number | null;
  roc?: unknown[];
  pr?: unknown[];
  sid?: string;
  event_count?: number;
  events?: unknown[];
  capabilities?: typeof CLOUD_SCORING_CAPABILITIES;
  top_flagged?: { rows: unknown[]; since_hours: number };
  score_distribution?: { rows: unknown[]; since_hours: number };
  compliance_breakdown?: ScoringUnavailablePayload;
  latency_timeseries?: ScoringUnavailablePayload;
  health?: ScoringUnavailablePayload;
  evaluation?: ReturnType<typeof emptyEvaluation>["evaluation"];
  evaluation_per_reason?: ReturnType<typeof emptyEvaluation>["evaluation_per_reason"];
}

function unavailableBase(reason: string, supported = false) {
  return { supported, available: false as const, reason };
}

function unavailableForRoute(
  route: string,
  reason: string,
  opts: {
    supported?: boolean;
    sinceHours?: number;
    sinceDays?: number;
    threshold?: number;
    sid?: string;
  } = {},
): ScoringUnavailablePayload {
  const supported = opts.supported ?? false;
  const sinceHours = opts.sinceHours ?? 24;
  const sinceDays = opts.sinceDays ?? 30;
  const threshold = opts.threshold ?? 75;
  const base = unavailableBase(reason, supported);

  if (route === "top-flagged" || route === "score-distribution" || route === "compliance-breakdown") {
    return { ...base, rows: [] as unknown[], since_hours: sinceHours };
  }
  if (route === "latency-timeseries") {
    return {
      ...base,
      rows: [] as unknown[],
      since_hours: sinceHours,
      has_latency: false,
      granularity: sinceHours <= 1 ? "minute" : "hour",
    };
  }
  if (route === "health") {
    return {
      ...base,
      since_hours: sinceHours,
      total_edge_rows: 0,
      scored_rows: 0,
      fire_rate_pct: 0,
      distinct_sids: 0,
      avg_score: null,
      p50_score: null,
      p95_score: null,
      max_score: null,
      scorer_errors: 0,
      fail_open_rate_pct: 0,
      top_reasons: [] as unknown[],
      fail_open_breakdown: [] as unknown[],
      latency: { available: false },
      matrix_staleness: null,
      l2_enforce: null,
    };
  }
  if (route === "threshold-preview") {
    return {
      ...base,
      since_hours: sinceHours,
      threshold,
      total_scored_sessions: 0,
      flagged: { total: 0, good: 0, bad: 0, unlabeled: 0 },
      passed: { good: 0, bad: 0, unlabeled: 0 },
      precision: null,
      recall: null,
    };
  }
  if (route === "evaluation" || route === "evaluation/per-reason" || route === "curves") {
    const empty = emptyEvaluation(0, 0, false, null);
    if (route === "evaluation/per-reason") return { ...base, ...empty.evaluation_per_reason };
    if (route === "curves") return { ...base, ...empty.curves };
    return { ...base, ...empty.evaluation };
  }
  if (route.startsWith("sessions/")) {
    return { ...base, sid: opts.sid ?? "", since_days: sinceDays, event_count: 0, events: [] as unknown[] };
  }
  const empty = emptyEvaluation(0, 0, false, null);
  return {
    ...base,
    since_hours: sinceHours,
    capabilities: CLOUD_SCORING_CAPABILITIES,
    top_flagged: { rows: [] as unknown[], since_hours: sinceHours },
    score_distribution: { rows: [] as unknown[], since_hours: sinceHours },
    compliance_breakdown: { ...base, rows: [] as unknown[], since_hours: sinceHours },
    latency_timeseries: {
      ...base,
      rows: [] as unknown[],
      since_hours: sinceHours,
      has_latency: false,
      granularity: sinceHours <= 1 ? "minute" : "hour",
    },
    health: unavailableForRoute("health", reason, { supported, sinceHours }),
    evaluation: empty.evaluation,
    evaluation_per_reason: empty.evaluation_per_reason,
  };
}

const HLL14_M = 16_384;

function duckHashHllSql(source: string, filterSql: string): string {
  return `SELECT CAST(HASH(edge_sid) >> 50 AS INTEGER) AS idx,
    CAST(MIN(HASH(edge_sid) & 1125899906842623::UBIGINT) AS DOUBLE) AS min_w
    FROM ${source} WHERE ${filterSql} GROUP BY 1`;
}

function mergeDuckHashHll14(regs: Uint8Array, rows: Record<string, unknown>[]): void {
  for (const row of rows) {
    const idx = Number(row.idx);
    const w = Number(row.min_w);
    if (!Number.isInteger(idx) || idx < 0 || idx >= HLL14_M || !Number.isFinite(w) || w < 0) continue;
    const hi18 = Math.floor(w / 4294967296);
    const lo32 = w >>> 0;
    const lz50 = hi18 !== 0 ? Math.clz32(hi18) - 14 : 18 + Math.clz32(lo32);
    const rank = Math.max(1, Math.min(51, lz50 + 1));
    if (rank > regs[idx]) regs[idx] = rank;
  }
}

function estimateHll14(regs: Uint8Array): number {
  let sum = 0;
  let zeros = 0;
  for (let i = 0; i < HLL14_M; i++) {
    const r = regs[i];
    sum += 2 ** -r;
    if (r === 0) zeros++;
  }
  if (zeros === HLL14_M) return 0;
  let est = ((0.7213 / (1 + 1.079 / HLL14_M)) * HLL14_M * HLL14_M) / sum;
  if (est <= 2.5 * HLL14_M && zeros > 0) est = HLL14_M * Math.log(HLL14_M / zeros);
  return Math.round(est);
}

function summarizeLabels(labels: ScoringLabel[]) {
  const labelMap = new Map<string, string>();
  let nGood = 0;
  let nBad = 0;
  let nNeutral = 0;
  for (const item of labels) {
    const sid = labelSid(item);
    if (item.label === "good") nGood++;
    else if (item.label === "bad") nBad++;
    else if (item.label === "neutral") nNeutral++;
    if (sid && (item.label === "good" || item.label === "bad" || item.label === "neutral")) {
      labelMap.set(sid, item.label);
    }
  }
  const hasMinSamples =
    nGood >= SCORING_MIN_LABELS_PER_CLASS && nBad >= SCORING_MIN_LABELS_PER_CLASS;
  const labeledSqlList = [...labelMap.keys()].map((sid) => duckSqlString(sid));
  return { labelMap, nGood, nBad, nNeutral, hasMinSamples, labeledSqlList };
}

function bounded(value: string | null, fallback: number, max: number, min = 1): number {
  if (value == null || value === "") return fallback;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.min(max, Math.max(min, Math.floor(parsed))) : fallback;
}

type ScoringLabel = { sid?: string; edge_sid?: string; label: string } & Record<string, unknown>;

export type ScoringLabelsFetchResult =
  | { ok: true; status: number; labels: ScoringLabel[] }
  | { ok: false; status: number | null; body: string; contentType: string; labels: ScoringLabel[]; error?: unknown };

function labelSid(label: ScoringLabel): string {
  return label.sid ?? label.edge_sid ?? "";
}

function decodeScoringServiceId(pathname: string): string {
  const match = pathname.match(/^\/api\/services\/([^/]+)\/scoring\//);
  if (!match) return "";
  try {
    return decodeURIComponent(match[1]);
  } catch {
    return "";
  }
}

const SCORING_LABELS_CACHE_TTL_MS = 15_000;
type ScoringLabelsCacheEntry = {
  at: number;
  globalEpoch: number;
  serviceEpoch: number;
  metaEpoch: number;
  opsEpoch: number;
  identity: string | null;
  value: Promise<ScoringLabelsFetchResult>;
};
let scoringLabelsGlobalEpoch = 0;
const scoringLabelsServiceEpoch = new Map<string, number>();
const scoringLabelsCache = new Map<string, ScoringLabelsCacheEntry>();

export function invalidateScoringLabelsCache(serviceId?: string): void {
  if (!serviceId) {
    scoringLabelsGlobalEpoch += 1;
    scoringLabelsServiceEpoch.clear();
    scoringLabelsCache.clear();
    return;
  }
  scoringLabelsServiceEpoch.set(serviceId, (scoringLabelsServiceEpoch.get(serviceId) ?? 0) + 1);
  scoringLabelsCache.delete(serviceId);
}

async function raceWithSignal<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  if (signal.aborted) throw signal.reason ?? abortError();
  let onAbort!: () => void;
  const aborted = new Promise<never>((_, reject) => {
    onAbort = () => reject(signal.reason ?? abortError());
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([promise, aborted]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

export async function fetchScoringLabelsPayload(
  serviceId: string,
  signal?: AbortSignal,
  url?: string,
): Promise<ScoringLabelsFetchResult> {
  if (!serviceId) return { ok: true, status: 200, labels: [] };
  if (signal?.aborted) throw signal.reason ?? abortError();
  const now = Date.now();
  const globalEpoch = scoringLabelsGlobalEpoch;
  const serviceEpoch = scoringLabelsServiceEpoch.get(serviceId) ?? 0;
  const metaEpoch = currentCloudMetadataEpoch();
  const opsEpoch = currentOpsCacheEpoch();
  const identity = dashboardCacheIdentity();
  let entry = scoringLabelsCache.get(serviceId);
  const isFresh =
    entry !== undefined &&
    entry.globalEpoch === globalEpoch &&
    entry.serviceEpoch === serviceEpoch &&
    entry.metaEpoch === metaEpoch &&
    entry.opsEpoch === opsEpoch &&
    entry.identity === identity &&
    now - entry.at < SCORING_LABELS_CACHE_TTL_MS;
  if (!isFresh) {
    // Do not tie the shared fetch to any single caller's signal so aborting one
    // panel cannot cancel concurrent scoring reads sharing the same request.
    const targetUrl = url ?? `/api/services/${encodeURIComponent(serviceId)}/scoring/labels`;
    const value = (async (): Promise<ScoringLabelsFetchResult> => {
      try {
        const resp = await fetch(targetUrl, { credentials: "include" });
        if (!resp.ok) {
          const body = await resp.text();
          return {
            ok: false,
            status: resp.status,
            body,
            contentType: resp.headers.get("content-type") ?? "application/json",
            labels: [],
          };
        }
        const data = (await resp.json()) as { labels?: ScoringLabel[] };
        return {
          ok: true,
          status: resp.status,
          labels: Array.isArray(data.labels) ? data.labels : [],
        };
      } catch (error) {
        return { ok: false, status: null, body: "", contentType: "application/json", labels: [], error };
      }
    })();
    const created: ScoringLabelsCacheEntry = {
      at: now,
      globalEpoch,
      serviceEpoch,
      metaEpoch,
      opsEpoch,
      identity,
      value,
    };
    scoringLabelsCache.set(serviceId, created);
    value.then((result) => {
      const stale =
        globalEpoch !== scoringLabelsGlobalEpoch ||
        serviceEpoch !== (scoringLabelsServiceEpoch.get(serviceId) ?? 0) ||
        metaEpoch !== currentCloudMetadataEpoch() ||
        opsEpoch !== currentOpsCacheEpoch() ||
        identity !== dashboardCacheIdentity();
      if ((!result.ok || stale) && scoringLabelsCache.get(serviceId) === created) {
        scoringLabelsCache.delete(serviceId);
      }
    });
    entry = created;
  }
  return raceWithSignal(entry!.value, signal);
}

async function fetchScoringLabels(serviceId: string, signal?: AbortSignal): Promise<ScoringLabel[]> {
  const result = await fetchScoringLabelsPayload(serviceId, signal);
  return result.ok ? result.labels.slice() : [];
}

function trapezoidArea(points: Array<[number, number]>): number {
  if (points.length < 2) return 0;
  const sorted = [...points].sort((a, b) => a[0] - b[0]);
  let area = 0;
  for (let i = 1; i < sorted.length; i++) {
    area += (sorted[i][0] - sorted[i - 1][0]) * (sorted[i - 1][1] + sorted[i][1]) / 2;
  }
  return area;
}

function emptyEvaluation(nGood: number, nBad: number, hasMinSamples: boolean, auc: number | null = null) {
  return {
    evaluation: {
      n_good: nGood,
      n_bad: nBad,
      min_per_class: SCORING_MIN_LABELS_PER_CLASS,
      has_min_samples: hasMinSamples,
      auc,
      threshold: 0.85,
      default_min_auc: 0.85,
      passed: auc !== null && auc >= 0.85,
    },
    evaluation_per_reason: {
      buckets: [] as unknown[],
      n_good: nGood,
      n_bad: nBad,
      min_per_class: SCORING_MIN_LABELS_PER_CLASS,
      known_reasons: [...SCORING_KNOWN_REASON_ATOMS],
      has_min_samples_overall: hasMinSamples,
    },
    curves: {
      has_min_samples: hasMinSamples && auc !== null,
      min_per_class: SCORING_MIN_LABELS_PER_CLASS,
      n_good: nGood,
      n_bad: nBad,
      auc,
      average_precision: null as number | null,
      roc: [] as unknown[],
      pr: [] as unknown[],
    },
  };
}

/** Short-circuit scoring routes before any Parquet scan when edge_score is disabled or
 * evaluation/curves/per-reason do not need raw log data. */
export async function cloudScoringPreflight(request: Request): Promise<Response | null> {
  const url = new URL(request.url);
  const match = url.pathname.match(/^\/api\/services\/([^/]+)\/scoring\/(.+)$/);
  if (!match || request.method !== "GET") return null;
  const [, , route] = match;
  if (!CLOUD_SCORING_SCAN_ROUTES.has(route) && !/^sessions\/[^/]+\/events$/.test(route)) return null;
  const serviceId = decodeScoringServiceId(url.pathname);
  const sinceHours = bounded(url.searchParams.get("since_hours"), 24, 168);
  const sinceDays = bounded(url.searchParams.get("since_days"), 30, 90);
  const threshold = bounded(url.searchParams.get("threshold"), 75, 100, 0);
  if (!(await cloudActiveLogFieldIds(serviceId || undefined, request.signal)).has("edge_score")) {
    return Response.json(
      unavailableForRoute(route, "scoring_fields_not_present", {
        supported: false,
        sinceHours,
        sinceDays,
        threshold,
      }),
    );
  }
  if (route === "evaluation" || route === "evaluation/per-reason" || route === "curves") {
    const labels = await fetchScoringLabels(serviceId, request.signal);
    const nGood = labels.filter((l) => l.label === "good").length;
    const nBad = labels.filter((l) => l.label === "bad").length;
    const hasMinSamples =
      nGood >= SCORING_MIN_LABELS_PER_CLASS && nBad >= SCORING_MIN_LABELS_PER_CLASS;
    if (!hasMinSamples) {
      const empty = emptyEvaluation(nGood, nBad, false);
      if (route === "evaluation/per-reason") return Response.json(empty.evaluation_per_reason);
      return Response.json(route === "curves" ? empty.curves : empty.evaluation);
    }
  }
  return null;
}

function rowEnrichKey(tsMs: unknown, sid: unknown, score: unknown): string {
  return `${Number(tsMs)}|${sid == null ? "" : String(sid)}|${Number(score)}`;
}

function redactTopFlaggedRows(rows: Record<string, unknown>[]): Record<string, unknown>[] {
  return rows.map((row) => {
    const out: Record<string, unknown> = { ...row };
    if ("ip" in out) {
      out.ip = out.ip === "[redacted]" ? "[redacted]" : maskIp(out.ip == null ? null : String(out.ip));
    }
    if ("edge_sid" in out && out.edge_sid != null && out.edge_sid !== "") {
      out.edge_sid = "[redacted]";
    }
    for (const key of ["url", "ua", "edge_score_reason", "country"] as const) {
      if (typeof out[key] === "string" && out[key]) {
        out[key] = scrubIpText(out[key] as string);
      }
    }
    return out;
  });
}

async function enrichTopFlaggedRows(
  baseRows: Record<string, unknown>[],
  loadRange: ScoringRangeLoader,
  maskIps: boolean,
): Promise<{ rows: Record<string, unknown>[]; enrichmentPartial: boolean }> {
  if (baseRows.length === 0) return { rows: [], enrichmentPartial: false };
  const stripTsMs = (row: Record<string, unknown>, detail?: Record<string, unknown>) => {
    const rest = { ...row };
    delete rest.ts_ms;
    return {
      ...rest,
      ip: maskIps ? (detail?.ip != null ? maskIp(String(detail.ip)) : "[redacted]") : (detail?.ip ?? null),
      ua: detail?.ua ?? null,
      url: detail?.url ?? null,
      status: detail?.status ?? null,
      country: detail?.country ?? null,
    };
  };
  const finalizeRows = (inputRows: Record<string, unknown>[]) =>
    maskIps ? redactTopFlaggedRows(inputRows) : inputRows;
  const timestamps = baseRows.map((row) => Number(row.ts_ms)).filter((ms) => Number.isFinite(ms));
  if (timestamps.length === 0) return { rows: finalizeRows(baseRows.map((row) => stripTsMs(row))), enrichmentPartial: false };
  const distinctTs = [...new Set(timestamps)].sort((a, b) => a - b);
  const MAX_CLUSTER_SPAN_MS = 15 * 60_000;
  const clusters: { minTs: number; maxTs: number; tsList: number[] }[] = [];
  for (const ts of distinctTs) {
    const last = clusters[clusters.length - 1];
    // Cap each pass-2 cluster at a 15-minute span so hits across separate compacts do not
    // coalesce into multi-hour reads; CloudBudgetError still splits oversized clusters.
    if (last && ts - last.minTs <= MAX_CLUSTER_SPAN_MS) {
      last.maxTs = ts;
      last.tsList.push(ts);
    } else {
      clusters.push({ minTs: ts, maxTs: ts, tsList: [ts] });
    }
  }
  const enrichCols = maskIps
    ? SCORING_ENRICH_COLUMNS.filter((c) => c !== "ip")
    : [...SCORING_ENRICH_COLUMNS];
  const byKey = new Map<string, Record<string, unknown>[]>();
  let enrichmentPartial = false;

  const loadCluster = async (cluster: { minTs: number; maxTs: number; tsList: number[] }, depth = 0): Promise<void> => {
    let loaded: Awaited<ReturnType<ScoringRangeLoader>> | undefined;
    try {
      const clusterFilters: RowGroupFilterPredicate[] = [
        { field: "ts_ms", mode: "include", values: cluster.tsList.map(String) },
      ];
      loaded = await loadRange(cluster.minTs, cluster.maxTs + 2, enrichCols, clusterFilters);
    } catch (error) {
      if (!(error instanceof CloudBudgetError)) throw error;
      if (cluster.tsList.length > 1 && depth < 6) {
        const mid = Math.floor(cluster.tsList.length / 2);
        const left = cluster.tsList.slice(0, mid);
        const right = cluster.tsList.slice(mid);
        await loadCluster({ minTs: left[0], maxTs: left[left.length - 1], tsList: left }, depth + 1);
        await loadCluster({ minTs: right[0], maxTs: right[right.length - 1], tsList: right }, depth + 1);
        return;
      }
      enrichmentPartial = true;
      return;
    }
    try {
      const present = loaded.presentColumns ? await loaded.presentColumns() : new Set<string>(enrichCols);
      const enrichSource = buildScoringSourceSql("requests", present);
      const detailRows = await loaded.runSql(`SELECT ts_ms, edge_sid, edge_score,
        ${maskIps ? "CAST(NULL AS VARCHAR) AS ip" : "ip"}, ua, url, status, country FROM ${enrichSource}
        WHERE ts_ms >= ${cluster.minTs} AND ts_ms <= ${cluster.maxTs}
          AND ts_ms IN (${cluster.tsList.join(", ")})
          AND edge_score IS NOT NULL`);
      for (const detail of detailRows) {
        const key = rowEnrichKey(detail.ts_ms, detail.edge_sid, detail.edge_score);
        const list = byKey.get(key);
        if (list) list.push(detail);
        else byKey.set(key, [detail]);
      }
    } finally {
      loaded.release?.();
    }
  };

  for (const cluster of clusters) {
    await loadCluster(cluster);
  }
  return {
    rows: baseRows.map((row) => {
      const key = rowEnrichKey(row.ts_ms, row.edge_sid, row.edge_score);
      const detail = byKey.get(key)?.shift();
      return stripTsMs(row, detail);
    }),
    enrichmentPartial,
  };
}

export async function queryCloudScoring(
  request: Request,
  route: string,
  options?: ScoringReadOptions,
) {
  const url = new URL(request.url);
  const serviceId = decodeScoringServiceId(url.pathname) || undefined;
  const maskIps =
    Boolean(options?.maskIps) ||
    request.headers.get("x-mask-ips") === "1" ||
    ["1", "true"].includes(url.searchParams.get("mask_ips") ?? "") ||
    productRoleMasksPii(useSessionRoleStore.getState().role);
  const sinceHours = bounded(url.searchParams.get("since_hours"), 24, 168);
  const sinceDays = bounded(url.searchParams.get("since_days"), 30, 90);
  const previewThreshold = bounded(url.searchParams.get("threshold"), 75, 100, 0);
  const eventMatch = route.match(/^sessions\/([^/]+)\/events$/);
  if (eventMatch && maskIps) {
    throw new CloudScoringHttpError(403, {
      detail: {
        error: "pii_policy_violation",
        message: "Raw session event drill-down is blocked when IP masking is enabled",
        field: "sid",
      },
    });
  }
  // The log field settings say whether scoring is on; the column check only keeps the SQL off
  // files written before edge_score was logged.
  if (!(await cloudActiveLogFieldIds(serviceId, request.signal)).has("edge_score")) {
    return unavailableForRoute(route, "scoring_fields_not_present", {
      supported: false,
      sinceHours,
      sinceDays,
      threshold: previewThreshold,
      sid: eventMatch?.[1],
    });
  }
  const engine = cloudReadContext(request);
  const cols = await engine.getPresentColumns();
  if (!cols.has("edge_score")) {
    return unavailableForRoute(route, "no_scored_rows", {
      supported: true,
      sinceHours,
      sinceDays,
      threshold: previewThreshold,
      sid: eventMatch?.[1],
    });
  }
  const endText = url.searchParams.get("end_time") ?? url.searchParams.get("clamp_end");
  const end = endText ? Date.parse(endText) : Date.now();
  const startText = url.searchParams.get("start_time");
  const start = startText ? Date.parse(startText)
    : end - (route.startsWith("sessions/") ? sinceDays * 24 : sinceHours) * 3_600_000;
  if (!Number.isFinite(start) || !Number.isFinite(end) || start > end) {
    throw new Error("Invalid scoring time range");
  }
  const source = buildScoringSourceSql("requests", cols);
  const where = `ts_ms >= ${start} AND ts_ms <= ${end}`;
  const query = (sql: string) => engine.executeSql<Record<string, unknown>>(sql, [], request.signal);
  const hour = "strftime(timestamp, '%Y-%m-%dT%H:00:00Z')";
  const hasRtt = cols.has("edge_score_rtt_us");
  const hasExec = cols.has("edge_score_exec_us");
  const hasCompliance = cols.has("edge_cookie_compliance");
  const envelope = async (sql: string) => ({ rows: await query(sql), since_hours: sinceHours });
  const topLimit = bounded(url.searchParams.get("limit"), route === "analytics" ? 200 : 50, 500);
  const loadRange = options?.loadRange;
  const topPass1 = () => loadRange
    ? query(`SELECT timestamp::VARCHAR AS timestamp, ts_ms, edge_sid,
        edge_score, edge_score_l1, edge_score_l2, edge_cookie_compliance,
        edge_score_reason FROM ${source}
        WHERE ${where} AND edge_score IS NOT NULL ORDER BY edge_score DESC, timestamp DESC
        LIMIT ${topLimit}`)
    : query(`SELECT timestamp::VARCHAR AS timestamp, edge_sid,
        edge_score, edge_score_l1, edge_score_l2, edge_cookie_compliance,
        edge_score_reason, ip, ua, url, status, country FROM ${source}
        WHERE ${where} AND edge_score IS NOT NULL ORDER BY edge_score DESC, timestamp DESC
        LIMIT ${topLimit}`);
  const finishTop = async (rows: Record<string, unknown>[]) => {
    if (loadRange) {
      const enriched = await enrichTopFlaggedRows(rows, loadRange, maskIps);
      return {
        rows: maskIps ? redactTopFlaggedRows(enriched.rows) : enriched.rows,
        since_hours: sinceHours,
        ...(enriched.enrichmentPartial ? { enrichment_partial: true } : {}),
      };
    }
    return {
      rows: maskIps ? redactTopFlaggedRows(rows) : rows,
      since_hours: sinceHours,
    };
  };
  const distribution = () => envelope(`SELECT ${hour} AS hour,
    CASE WHEN edge_score < 25 THEN '0-25' WHEN edge_score < 50 THEN '25-50'
      WHEN edge_score < 75 THEN '50-75' ELSE '75-100' END AS bucket, COUNT(*) AS count
    FROM ${source} WHERE ${where} AND edge_score IS NOT NULL GROUP BY 1, 2 ORDER BY 1, 2`);
  const compliance = () => hasCompliance
    ? envelope(`SELECT ${hour} AS hour, edge_cookie_compliance AS compliance, COUNT(*) AS count
      FROM ${source} WHERE ${where} AND edge_cookie_compliance IS NOT NULL
      AND edge_cookie_compliance != '' GROUP BY 1, 2 ORDER BY 1, 2`)
    : Promise.resolve(unavailableForRoute("compliance-breakdown", "cookie_compliance_not_recorded", { sinceHours }));
  const edgeOnly = cols.has("edge") ? "(edge = TRUE OR edge_score IS NOT NULL)" : "edge_score IS NOT NULL";
  const quantiles = [
    ...(hasRtt ? [0.5, 0.95, 0.99].map((p) =>
      `quantile_cont(edge_score_rtt_us, ${p}) AS rtt_p${p * 100}_us`) : []),
    ...(hasExec ? [0.5, 0.95].map((p) =>
      `quantile_cont(edge_score_exec_us, ${p}) AS exec_p${p * 100}_us`) : []),
  ];
  const latency = async () => hasRtt || hasExec
    ? { ...await envelope(`SELECT ${sinceHours <= 1 ? "strftime(timestamp, '%Y-%m-%dT%H:%M:00Z')" : hour} AS hour,
      COUNT(*) FILTER (WHERE edge_score IS NOT NULL) AS scored_count,
      COUNT(*) FILTER (WHERE contains(lower(edge_score_reason), 'compute-unavailable')) AS fail_open_count,
      COUNT(*) AS total_count, ${quantiles.join(", ")} FROM ${source}
      WHERE ${where} AND ${edgeOnly} GROUP BY 1 ORDER BY 1`),
      has_latency: true, granularity: sinceHours <= 1 ? "minute" : "hour" }
    : unavailableForRoute("latency-timeseries", "scorer_latency_not_recorded", { sinceHours });
  const health = async () => {
    const [row] = await query(`SELECT COUNT(*) AS total_edge_rows,
      COUNT(edge_score) AS scored_rows,
      COUNT(DISTINCT edge_sid) FILTER (WHERE edge_score IS NOT NULL AND edge_sid != '') AS distinct_sids,
      AVG(edge_score) AS avg_score, quantile_cont(edge_score, 0.5) AS p50_score,
      quantile_cont(edge_score, 0.95) AS p95_score, MAX(edge_score) AS max_score,
      COUNT(*) FILTER (WHERE edge_score IS NOT NULL AND contains(lower(edge_score_reason), 'compute-unavailable')) AS scorer_errors,
      COUNT(edge_score_l2) FILTER (WHERE edge_score IS NOT NULL) AS l2_evaluated,
      COUNT(*) FILTER (WHERE edge_score IS NOT NULL AND edge_score_l2 >= 50) AS l2_high_count
      ${quantiles.length ? `, ${quantiles.join(", ")}` : ""}
      FROM ${source} WHERE ${where} AND ${edgeOnly}`);
    const reasons = cols.has("edge_score_reason")
      ? await query(`SELECT trim(reason) AS reason, COUNT(*) AS count FROM ${source},
        unnest(string_split(edge_score_reason, ',')) AS reasons(reason)
        WHERE ${where} AND edge_score IS NOT NULL AND trim(reason) != ''
        GROUP BY 1 ORDER BY count DESC`) : null;
    const total = Number(row.total_edge_rows);
    const evaluated = Number(row.l2_evaluated);
    const high = Number(row.l2_high_count);
    const highPct = evaluated ? high / evaluated * 100 : null;
    return {
      ...row, since_hours: sinceHours,
      scored_rows: Number(row.scored_rows),
      distinct_sids: Number(row.distinct_sids),
      avg_score: row.avg_score == null ? null : Number(row.avg_score),
      p95_score: row.p95_score == null ? null : Number(row.p95_score),
      scorer_errors: cols.has("edge_score_reason") ? Number(row.scorer_errors) : null,
      fire_rate_pct: total ? Number(row.scored_rows) / total * 100 : null,
      fail_open_rate_pct: cols.has("edge_score_reason") && total ? Number(row.scorer_errors) / total * 100 : null,
      top_reasons: reasons?.slice(0, 10) ?? null,
      fail_open_breakdown: reasons?.filter((item) => /^(compute-unavailable|internal-error)/i.test(String(item.reason))) ?? null,
      latency: {
        available: hasRtt || hasExec,
        ...Object.fromEntries(["rtt_p50_us", "rtt_p95_us", "rtt_p99_us", "exec_p50_us", "exec_p95_us"]
          .map((key) => [key, row[key] ?? null])),
      },
      matrix_staleness: cols.has("edge_score_l2") ? {
        l2_evaluated: evaluated, l2_high_count: high, l2_high_pct: highPct,
        is_stale: evaluated >= 100 && Number(highPct) > 25, threshold_pct: 25,
      } : null,
      l2_enforce: null,
    };
  };
  const evaluateLabels = async (labels: ScoringLabel[]) => {
    const labelMap = new Map<string, string>();
    let nGood = 0;
    let nBad = 0;
    let nNeutral = 0;
    for (const item of labels) {
      const sid = labelSid(item);
      if (item.label === "good") nGood += 1;
      else if (item.label === "bad") nBad += 1;
      else if (item.label === "neutral") nNeutral += 1;
      if (sid && (item.label === "good" || item.label === "bad" || item.label === "neutral")) {
        labelMap.set(sid, item.label);
      }
    }
    const hasMinSamples =
      nGood >= SCORING_MIN_LABELS_PER_CLASS && nBad >= SCORING_MIN_LABELS_PER_CLASS;
    const base = emptyEvaluation(nGood, nBad, hasMinSamples, null);
    if (!hasMinSamples || !cols.has("edge_sid")) {
      return base;
    }

    const sids = Array.from(labelMap.keys()).map((sid) => duckSqlString(sid));
    if (sids.length === 0) return base;
    const scoreRows = await query(`SELECT edge_sid, MAX(edge_score) AS max_score,
      string_agg(COALESCE(edge_score_reason, ''), ',') AS reasons
      FROM ${source} WHERE ${where} AND edge_sid IN (${sids.join(", ")}) AND edge_score IS NOT NULL
      GROUP BY edge_sid`);

    const goodScores: number[] = [];
    const badScores: number[] = [];
    const reconstructed: Array<{ sid: string; label: string; score: number; atoms: Set<string> }> = [];
    for (const r of scoreRows) {
      const sid = String(r.edge_sid ?? "");
      const lbl = labelMap.get(sid);
      const score = Number(r.max_score);
      if (!lbl || !Number.isFinite(score)) continue;
      if (lbl === "good") goodScores.push(score);
      else if (lbl === "bad") badScores.push(score);
      const atoms = new Set(
        String(r.reasons ?? "")
          .split(",")
          .map((part) => part.trim())
          .filter(Boolean),
      );
      reconstructed.push({ sid, label: lbl, score, atoms });
    }

    const aucRaw = computeRocAuc(badScores, goodScores);
    const auc = aucRaw === null ? null : roundTo(aucRaw, 4);

    const buckets = SCORING_KNOWN_REASON_ATOMS.map((reason) => {
      const bucketGood: number[] = [];
      const bucketBad: number[] = [];
      for (const session of reconstructed) {
        if (!session.atoms.has(reason)) continue;
        if (session.label === "good") bucketGood.push(session.score);
        else if (session.label === "bad") bucketBad.push(session.score);
      }
      const bucketHasMin =
        bucketGood.length >= SCORING_MIN_LABELS_PER_CLASS &&
        bucketBad.length >= SCORING_MIN_LABELS_PER_CLASS;
      const bucketAucRaw = bucketHasMin ? computeRocAuc(bucketBad, bucketGood) : null;
      const bucketAuc = bucketAucRaw === null ? null : roundTo(bucketAucRaw, 4);
      return {
        reason,
        n_good: bucketGood.length,
        n_bad: bucketBad.length,
        min_per_class: SCORING_MIN_LABELS_PER_CLASS,
        has_min_samples: bucketHasMin,
        ...(bucketHasMin && bucketAuc !== null
          ? { auc: bucketAuc, passed: bucketAuc >= 0.85, threshold: 0.85 }
          : {}),
      };
    });

    const scoredBinary = reconstructed.filter((r) => r.label === "good" || r.label === "bad");
    let curves = {
      has_min_samples: false,
      min_per_class: SCORING_MIN_LABELS_PER_CLASS,
      n_good: nGood,
      n_bad: nBad,
      n_labels_total: labels.length,
      note: "labels exist but none of their sids have landed in parquet yet" as string | undefined,
      auc: null as number | null,
      average_precision: null as number | null,
      roc: [] as Array<{ threshold: number; fpr: number; tpr: number }>,
      pr: [] as Array<{ threshold: number; precision: number; recall: number }>,
    };
    if (scoredBinary.length > 0 && goodScores.length > 0 && badScores.length > 0) {
      const totalPos = badScores.length;
      const totalNeg = goodScores.length;
      const roc: Array<{ threshold: number; fpr: number; tpr: number }> = [];
      const pr: Array<{ threshold: number; precision: number; recall: number }> = [];
      for (let t = 100; t >= 0; t--) {
        let tp = 0;
        let fp = 0;
        for (const item of scoredBinary) {
          if (item.score < t) continue;
          if (item.label === "bad") tp += 1;
          else if (item.label === "good") fp += 1;
        }
        const tpr = tp / totalPos;
        const fpr = fp / totalNeg;
        const precision = tp + fp > 0 ? tp / (tp + fp) : 1.0;
        roc.push({ threshold: t, fpr: roundTo(fpr, 4), tpr: roundTo(tpr, 4) });
        pr.push({ threshold: t, precision: roundTo(precision, 4), recall: roundTo(tpr, 4) });
      }
      curves = {
        has_min_samples: true,
        min_per_class: SCORING_MIN_LABELS_PER_CLASS,
        n_good: totalNeg,
        n_bad: totalPos,
        n_labels_total: labels.length,
        note: undefined,
        auc: roundTo(trapezoidArea(roc.map((p) => [p.fpr, p.tpr])), 4),
        average_precision: roundTo(trapezoidArea(pr.map((p) => [p.recall, p.precision])), 4),
        roc,
        pr,
      };
    }

    return {
      evaluation: {
        n_good: nGood,
        n_bad: nBad,
        n_neutral: nNeutral,
        n_reconstructed: reconstructed.length,
        n_labels_total: labels.length,
        min_per_class: SCORING_MIN_LABELS_PER_CLASS,
        has_min_samples: hasMinSamples,
        auc,
        threshold: 0.85,
        default_min_auc: 0.85,
        passed: auc !== null && auc >= 0.85,
      },
      evaluation_per_reason: {
        buckets,
        n_good: nGood,
        n_bad: nBad,
        min_per_class: SCORING_MIN_LABELS_PER_CLASS,
        known_reasons: [...SCORING_KNOWN_REASON_ATOMS],
        has_min_samples_overall: hasMinSamples,
      },
      curves,
    };
  };
  if (route === "analytics") {
    const [topBaseRows, scoreDistribution, complianceBreakdown, latencyTimeseries, snapshot, labels] =
      await Promise.all([
        topPass1(), distribution(), compliance(), latency(), health(),
        fetchScoringLabels(serviceId ?? "", request.signal),
      ]);
    const evalBundle = await evaluateLabels(labels);
    // Pass-2 enrichment runs after all Pass-1 queries finish so DuckDB's active window isn't mutated mid-scan.
    const topFlagged = await finishTop(topBaseRows);
    return {
      available: true as const, capabilities: CLOUD_SCORING_CAPABILITIES,
      top_flagged: topFlagged, score_distribution: scoreDistribution,
      compliance_breakdown: complianceBreakdown, latency_timeseries: latencyTimeseries, health: snapshot,
      evaluation: evalBundle.evaluation,
      evaluation_per_reason: evalBundle.evaluation_per_reason,
      ...(topFlagged.enrichment_partial ? { enrichment_partial: true } : {}),
    };
  }
  if (route === "top-flagged") return finishTop(await topPass1());
  if (route === "score-distribution") return distribution();
  if (route === "compliance-breakdown") return compliance();
  if (route === "latency-timeseries") return latency();
  if (route === "health") return health();
  if (route === "threshold-preview") {
    const [totalsRows, labels] = await Promise.all([
      query(`WITH s AS (
        SELECT edge_sid, MAX(edge_score) AS max_score
        FROM ${source}
        WHERE ${where} AND edge_score IS NOT NULL AND edge_sid IS NOT NULL AND edge_sid != ''
        GROUP BY edge_sid
      ) SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE max_score >= ${previewThreshold}) AS flagged_total FROM s`),
      fetchScoringLabels(serviceId ?? "", request.signal),
    ]);
    const labelMap = new Map<string, string>();
    for (const item of labels) {
      const sid = labelSid(item);
      if (sid && (item.label === "good" || item.label === "bad")) {
        labelMap.set(sid, item.label);
      }
    }
    const labeledSqlList = [...labelMap.keys()].map((sid) => duckSqlString(sid));
    const labeledRows = labeledSqlList.length > 0
      ? await query(`SELECT edge_sid, MAX(edge_score) AS max_score
          FROM ${source}
          WHERE ${where} AND edge_sid IN (${labeledSqlList.join(", ")}) AND edge_score IS NOT NULL
          GROUP BY edge_sid`)
      : [];
    const totalsRow = totalsRows[0];
    const total = Number(totalsRow?.total ?? 0);
    const flaggedTotal = Number(totalsRow?.flagged_total ?? 0);
    let flaggedGood = 0;
    let flaggedBad = 0;
    let passedGood = 0;
    let passedBad = 0;
    for (const row of labeledRows) {
      const sid = String(row.edge_sid ?? "");
      const score = Number(row.max_score);
      const lbl = labelMap.get(sid);
      if (score >= previewThreshold) {
        if (lbl === "good") flaggedGood += 1;
        else if (lbl === "bad") flaggedBad += 1;
      } else {
        if (lbl === "good") passedGood += 1;
        else if (lbl === "bad") passedBad += 1;
      }
    }
    const passedTotal = Math.max(0, total - flaggedTotal);
    const flaggedUnlabeled = Math.max(0, flaggedTotal - (flaggedGood + flaggedBad));
    const passedUnlabeled = Math.max(0, passedTotal - (passedGood + passedBad));
    const flaggedLabeled = flaggedGood + flaggedBad;
    const allLabeledBad = flaggedBad + passedBad;
    return {
      threshold: previewThreshold,
      since_hours: sinceHours,
      total_scored_sessions: total,
      flagged: {
        total: flaggedTotal,
        good: flaggedGood,
        bad: flaggedBad,
        unlabeled: flaggedUnlabeled,
      },
      passed: {
        good: passedGood,
        bad: passedBad,
        unlabeled: passedUnlabeled,
      },
      precision: flaggedLabeled > 0 ? roundTo(flaggedBad / flaggedLabeled, 4) : null,
      recall: allLabeledBad > 0 ? roundTo(flaggedBad / allLabeledBad, 4) : null,
    };
  }
  if (route === "evaluation" || route === "evaluation/per-reason" || route === "curves") {
    const labels = await fetchScoringLabels(serviceId ?? "", request.signal);
    const evalBundle = await evaluateLabels(labels);
    if (route === "evaluation/per-reason") return evalBundle.evaluation_per_reason;
    if (route === "curves") return evalBundle.curves;
    return evalBundle.evaluation;
  }
  if (eventMatch) {
    if (!cols.has("edge_sid")) {
      return unavailableForRoute(route, "edge_session_ids_not_recorded", {
        supported: false,
        sinceHours,
        sinceDays,
        sid: eventMatch[1],
      });
    }
    let sid = eventMatch[1];
    try {
      sid = decodeURIComponent(eventMatch[1]);
    } catch {
      return unavailableForRoute(route, "invalid_session_id", {
        supported: false,
        sinceHours,
        sinceDays,
        sid,
      });
    }
    const rows = await query(`SELECT timestamp::VARCHAR AS ts, edge_score, edge_score_l1,
      edge_score_l2, edge_score_reason, edge_cookie_compliance, url, status FROM ${source}
      WHERE ${where} AND edge_sid = ${duckSqlString(sid)}
      ORDER BY timestamp ASC LIMIT 500`);
    return { sid, since_days: sinceDays, event_count: rows.length, events: rows };
  }
  throw new Error("Unsupported scoring scan route");
}

export async function queryCloudScoringChunked(
  request: Request,
  route: string,
  streamChunks: (onChunk: (read: DuckDBReadContext) => Promise<void>) => Promise<void>,
  options?: ScoringReadOptions,
) {
  const url = new URL(request.url);
  const serviceId = decodeScoringServiceId(url.pathname) || undefined;
  const maskIps =
    Boolean(options?.maskIps) ||
    request.headers.get("x-mask-ips") === "1" ||
    ["1", "true"].includes(url.searchParams.get("mask_ips") ?? "") ||
    productRoleMasksPii(useSessionRoleStore.getState().role);
  const sinceHours = bounded(url.searchParams.get("since_hours"), 24, 168);
  const sinceDays = bounded(url.searchParams.get("since_days"), 30, 90);
  const previewThreshold = bounded(url.searchParams.get("threshold"), 75, 100, 0);
  const eventMatch = route.match(/^sessions\/([^/]+)\/events$/);
  if (eventMatch && maskIps) {
    throw new CloudScoringHttpError(403, {
      detail: {
        error: "pii_policy_violation",
        message: "Raw session event drill-down is blocked when IP masking is enabled",
        field: "sid",
      },
    });
  }
  if (!(await cloudActiveLogFieldIds(serviceId, request.signal)).has("edge_score")) {
    return unavailableForRoute(route, "scoring_fields_not_present", {
      supported: false, sinceHours, sinceDays, threshold: previewThreshold, sid: eventMatch?.[1],
    });
  }
  const endText = url.searchParams.get("end_time") ?? url.searchParams.get("clamp_end");
  const end = endText ? Date.parse(endText) : Date.now();
  const startText = url.searchParams.get("start_time");
  const start = startText ? Date.parse(startText) : end - (route.startsWith("sessions/") ? sinceDays * 24 : sinceHours) * 3_600_000;
  if (!Number.isFinite(start) || !Number.isFinite(end) || start > end) {
    throw new Error("Invalid scoring time range");
  }
  const where = `ts_ms >= ${start} AND ts_ms <= ${end}`;
  const hourExpr = "strftime(timestamp, '%Y-%m-%dT%H:00:00Z')";
  const topLimit = bounded(url.searchParams.get("limit"), route === "analytics" ? 200 : 50, 500);
  const loadRange = options?.loadRange;

  let anyEdgeScore = false;
  let anyEdgeSid = false;
  let anyCompliance = false;
  let anyRtt = false;
  let anyExec = false;
  let anyL2 = false;
  let anyReason = false;

  const topRows: Record<string, unknown>[] = [];
  const distMap = new Map<string, { hour: string; bucket: string; count: number }>();
  const compMap = new Map<string, { hour: string; compliance: string; count: number }>();
  const latMap = new Map<string, {
    hour: string; scoredCount: number; failOpenCount: number; totalCount: number; rtt: TDigest; exec: TDigest;
  }>();
  let hTotalEdge = 0; let hScored = 0; let hErrors = 0; let hL2Eval = 0; let hL2High = 0;
  let hScoreSum = 0; let hScoreMax = -Infinity;
  const hSidRegs = new Uint8Array(HLL14_M);
  const previewAllRegs = new Uint8Array(HLL14_M);
  const previewFlaggedRegs = new Uint8Array(HLL14_M);
  const hScoreDigest = new TDigest();
  const hRttDigest = new TDigest();
  const hExecDigest = new TDigest();
  const hReasonMap = new Map<string, number>();
  const sessionMaxScores = new Map<string, { maxScore: number; reasons: string[] }>();
  const sessionEvents: Record<string, unknown>[] = [];

  const needTop = route === "analytics" || route === "top-flagged";
  const needDist = route === "analytics" || route === "score-distribution";
  const needComp = route === "analytics" || route === "compliance-breakdown";
  const needLat = route === "analytics" || route === "latency-timeseries";
  const needHealth = route === "analytics" || route === "health";
  const needSessions = route === "threshold-preview" || route === "evaluation" || route === "evaluation/per-reason" || route === "curves";

  let decodedSid = eventMatch?.[1] ?? "";
  if (eventMatch) {
    try { decodedSid = decodeURIComponent(eventMatch[1]); } catch {
      return unavailableForRoute(route, "invalid_session_id", { supported: false, sinceHours, sinceDays, sid: decodedSid });
    }
  }

  const labels: ScoringLabel[] = (route === "analytics" || route === "threshold-preview" || needSessions)
    ? await fetchScoringLabels(serviceId ?? "", request.signal)
    : [];
  const { labelMap, nGood, nBad, nNeutral, hasMinSamples, labeledSqlList } = summarizeLabels(labels);

  const addQ = (d: TDigest, n: number, r: Record<string, unknown>, p = "") => {
    if (n <= 0) return;
    const qs = r[`${p}qs`] as unknown[] | undefined;
    d.addQuantileSummary({
      count: n, min: r[`${p}min_v`] != null ? Number(r[`${p}min_v`]) : null,
      p10: qs?.[0] != null ? Number(qs[0]) : null, p25: qs?.[1] != null ? Number(qs[1]) : null,
      p50: qs?.[2] != null ? Number(qs[2]) : null, p75: qs?.[3] != null ? Number(qs[3]) : null,
      p90: qs?.[4] != null ? Number(qs[4]) : null, p95: qs?.[5] != null ? Number(qs[5]) : null,
      p99: qs?.[6] != null ? Number(qs[6]) : null, max: r[`${p}max_v`] != null ? Number(r[`${p}max_v`]) : null,
    });
  };

  await streamChunks(async (engine) => {
      const cols = await engine.getPresentColumns();
      if (!cols.has("edge_score")) return;
      anyEdgeScore = true;
      if (cols.has("edge_sid")) anyEdgeSid = true;
      const hasCompliance = cols.has("edge_cookie_compliance");
      const hasRtt = cols.has("edge_score_rtt_us");
      const hasExec = cols.has("edge_score_exec_us");
      const hasL2 = cols.has("edge_score_l2");
      const hasReason = cols.has("edge_score_reason");
      if (hasCompliance) anyCompliance = true;
      if (hasRtt) anyRtt = true;
      if (hasExec) anyExec = true;
      if (hasL2) anyL2 = true;
      if (hasReason) anyReason = true;

      const source = buildScoringSourceSql("requests", cols);
      const query = (sql: string) => engine.executeSql<Record<string, unknown>>(sql, [], request.signal);
      const edgeOnly = cols.has("edge") ? "(edge = TRUE OR edge_score IS NOT NULL)" : "edge_score IS NOT NULL";

      if (needTop) {
        const rows = await query(
          loadRange
            ? `SELECT timestamp::VARCHAR AS timestamp, ts_ms, edge_sid, edge_score, edge_score_l1, edge_score_l2, edge_cookie_compliance, edge_score_reason FROM ${source} WHERE ${where} AND edge_score IS NOT NULL ORDER BY edge_score DESC, timestamp DESC LIMIT ${topLimit}`
            : `SELECT timestamp::VARCHAR AS timestamp, edge_sid, edge_score, edge_score_l1, edge_score_l2, edge_cookie_compliance, edge_score_reason, ip, ua, url, status, country FROM ${source} WHERE ${where} AND edge_score IS NOT NULL ORDER BY edge_score DESC, timestamp DESC LIMIT ${topLimit}`,
        );
        topRows.push(...rows);
      }

      if (needDist) {
        const rows = await query(`SELECT ${hourExpr} AS hour,
          CASE WHEN edge_score < 25 THEN '0-25' WHEN edge_score < 50 THEN '25-50' WHEN edge_score < 75 THEN '50-75' ELSE '75-100' END AS bucket,
          COUNT(*) AS count FROM ${source} WHERE ${where} AND edge_score IS NOT NULL GROUP BY 1, 2`);
        for (const r of rows) {
          const hour = String(r.hour); const bucket = String(r.bucket);
          const k = `${hour}\0${bucket}`;
          const cur = distMap.get(k) ?? { hour, bucket, count: 0 };
          cur.count += Number(r.count ?? 0);
          distMap.set(k, cur);
        }
      }

      if (needComp && hasCompliance) {
        const rows = await query(`SELECT ${hourExpr} AS hour, edge_cookie_compliance AS compliance, COUNT(*) AS count
          FROM ${source} WHERE ${where} AND edge_cookie_compliance IS NOT NULL AND edge_cookie_compliance != '' GROUP BY 1, 2`);
        for (const r of rows) {
          const hour = String(r.hour); const compliance = String(r.compliance);
          const k = `${hour}\0${compliance}`;
          const cur = compMap.get(k) ?? { hour, compliance, count: 0 };
          cur.count += Number(r.count ?? 0);
          compMap.set(k, cur);
        }
      }

      if (needLat && (hasRtt || hasExec)) {
        const bExpr = sinceHours <= 1 ? "strftime(timestamp, '%Y-%m-%dT%H:%M:00Z')" : hourExpr;
        const rows = await query(`SELECT ${bExpr} AS hour,
          COUNT(*) FILTER (WHERE edge_score IS NOT NULL) AS scored_count,
          COUNT(*) FILTER (WHERE contains(lower(edge_score_reason), 'compute-unavailable')) AS fail_open_count,
          COUNT(*) AS total_count,
          ${hasRtt ? "COUNT(edge_score_rtt_us) AS rtt_n, MIN(edge_score_rtt_us) AS rtt_min_v, QUANTILE_CONT(edge_score_rtt_us, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS rtt_qs, MAX(edge_score_rtt_us) AS rtt_max_v" : "0 AS rtt_n"},
          ${hasExec ? "COUNT(edge_score_exec_us) AS exec_n, MIN(edge_score_exec_us) AS exec_min_v, QUANTILE_CONT(edge_score_exec_us, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS exec_qs, MAX(edge_score_exec_us) AS exec_max_v" : "0 AS exec_n"}
          FROM ${source} WHERE ${where} AND ${edgeOnly} GROUP BY 1`);
        for (const r of rows) {
          const hour = String(r.hour);
          const cur = latMap.get(hour) ?? { hour, scoredCount: 0, failOpenCount: 0, totalCount: 0, rtt: new TDigest(), exec: new TDigest() };
          cur.scoredCount += Number(r.scored_count ?? 0);
          cur.failOpenCount += Number(r.fail_open_count ?? 0);
          cur.totalCount += Number(r.total_count ?? 0);
          addQ(cur.rtt, Number(r.rtt_n ?? 0), r, "rtt_");
          addQ(cur.exec, Number(r.exec_n ?? 0), r, "exec_");
          latMap.set(hour, cur);
        }
      }

      if (needHealth) {
        const [row] = await query(`SELECT COUNT(*) AS total_edge_rows, COUNT(edge_score) AS scored_rows,
          SUM(edge_score) AS score_sum, MAX(edge_score) AS max_score,
          COUNT(edge_score) AS sc_n, MIN(edge_score) AS sc_min_v, QUANTILE_CONT(edge_score, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS sc_qs, MAX(edge_score) AS sc_max_v,
          COUNT(*) FILTER (WHERE edge_score IS NOT NULL AND contains(lower(edge_score_reason), 'compute-unavailable')) AS scorer_errors,
          COUNT(edge_score_l2) FILTER (WHERE edge_score IS NOT NULL) AS l2_evaluated,
          COUNT(*) FILTER (WHERE edge_score IS NOT NULL AND edge_score_l2 >= 50) AS l2_high_count
          ${hasRtt ? ", COUNT(edge_score_rtt_us) AS rtt_n, MIN(edge_score_rtt_us) AS rtt_min_v, QUANTILE_CONT(edge_score_rtt_us, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS rtt_qs, MAX(edge_score_rtt_us) AS rtt_max_v" : ""}
          ${hasExec ? ", COUNT(edge_score_exec_us) AS exec_n, MIN(edge_score_exec_us) AS exec_min_v, QUANTILE_CONT(edge_score_exec_us, [0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]) AS exec_qs, MAX(edge_score_exec_us) AS exec_max_v" : ""}
          FROM ${source} WHERE ${where} AND ${edgeOnly}`);
        if (row) {
          hTotalEdge += Number(row.total_edge_rows ?? 0);
          hScored += Number(row.scored_rows ?? 0);
          hScoreSum += Number(row.score_sum ?? 0);
          if (row.max_score != null) hScoreMax = Math.max(hScoreMax, Number(row.max_score));
          addQ(hScoreDigest, Number(row.sc_n ?? 0), row, "sc_");
          hErrors += Number(row.scorer_errors ?? 0);
          hL2Eval += Number(row.l2_evaluated ?? 0);
          hL2High += Number(row.l2_high_count ?? 0);
          if (hasRtt) addQ(hRttDigest, Number(row.rtt_n ?? 0), row, "rtt_");
          if (hasExec) addQ(hExecDigest, Number(row.exec_n ?? 0), row, "exec_");
        }
        const sidRows = await query(duckHashHllSql(source, `${where} AND edge_score IS NOT NULL AND edge_sid IS NOT NULL AND edge_sid != ''`));
        mergeDuckHashHll14(hSidRegs, sidRows);
        if (hasReason) {
          const reasons = await query(`SELECT trim(reason) AS reason, COUNT(*) AS count FROM ${source},
            unnest(string_split(edge_score_reason, ',')) AS reasons(reason)
            WHERE ${where} AND edge_score IS NOT NULL AND trim(reason) != '' GROUP BY 1`);
          for (const rr of reasons) {
            const r = String(rr.reason);
            hReasonMap.set(r, (hReasonMap.get(r) ?? 0) + Number(rr.count ?? 0));
          }
        }
      }

      if (route === "threshold-preview" && cols.has("edge_sid")) {
        const sidBase = `${where} AND edge_score IS NOT NULL AND edge_sid IS NOT NULL AND edge_sid != ''`;
        mergeDuckHashHll14(previewAllRegs, await query(duckHashHllSql(source, sidBase)));
        mergeDuckHashHll14(previewFlaggedRegs, await query(duckHashHllSql(source, `${sidBase} AND edge_score >= ${previewThreshold}`)));
      }

      if (cols.has("edge_sid") && labeledSqlList.length > 0 && (route === "threshold-preview" || ((needSessions || route === "analytics") && hasMinSamples))) {
        const rows = await query(`SELECT edge_sid, MAX(edge_score) AS max_score, string_agg(COALESCE(edge_score_reason, ''), ',') AS reasons
          FROM ${source} WHERE ${where} AND edge_score IS NOT NULL AND edge_sid IN (${labeledSqlList.join(", ")}) GROUP BY edge_sid`);
        for (const r of rows) {
          const sid = String(r.edge_sid ?? "");
          const sc = Number(r.max_score);
          if (!sid || !Number.isFinite(sc)) continue;
          const cur = sessionMaxScores.get(sid);
          const reasons = String(r.reasons ?? "").split(",").map((p) => p.trim()).filter(Boolean);
          if (!cur) sessionMaxScores.set(sid, { maxScore: sc, reasons });
          else { cur.maxScore = Math.max(cur.maxScore, sc); cur.reasons.push(...reasons); }
        }
      }

      if (eventMatch && cols.has("edge_sid")) {
        const rows = await query(`SELECT timestamp::VARCHAR AS ts, edge_score, edge_score_l1, edge_score_l2,
          edge_score_reason, edge_cookie_compliance, url, status FROM ${source}
          WHERE ${where} AND edge_sid = ${duckSqlString(decodedSid)} ORDER BY timestamp ASC LIMIT 500`);
        sessionEvents.push(...rows);
      }
    });

  if (!anyEdgeScore) {
    return unavailableForRoute(route, "no_scored_rows", {
      supported: true, sinceHours, sinceDays, threshold: previewThreshold, sid: eventMatch?.[1],
    });
  }

  if (eventMatch) {
    if (!anyEdgeSid) {
      return unavailableForRoute(route, "edge_session_ids_not_recorded", { supported: false, sinceHours, sinceDays, sid: eventMatch[1] });
    }
    sessionEvents.sort((a, b) => String(a.ts ?? "").localeCompare(String(b.ts ?? "")));
    const sliced = sessionEvents.slice(0, 500);
    return { sid: decodedSid, since_days: sinceDays, event_count: sliced.length, events: sliced };
  }

  const finishTop = async () => {
    topRows.sort((a, b) => Number(b.edge_score) - Number(a.edge_score) || String(b.timestamp ?? "").localeCompare(String(a.timestamp ?? "")));
    const sliced = topRows.slice(0, topLimit);
    if (loadRange) {
      const enriched = await enrichTopFlaggedRows(sliced, loadRange, maskIps);
      return {
        rows: maskIps ? redactTopFlaggedRows(enriched.rows) : enriched.rows,
        since_hours: sinceHours,
        ...(enriched.enrichmentPartial ? { enrichment_partial: true } : {}),
      };
    }
    return {
      rows: maskIps ? redactTopFlaggedRows(sliced) : sliced,
      since_hours: sinceHours,
    };
  };
  const distribution = () => ({
    rows: [...distMap.values()].sort((a, b) => a.hour.localeCompare(b.hour) || a.bucket.localeCompare(b.bucket)),
    since_hours: sinceHours,
  });
  const compliance = () => anyCompliance
    ? { rows: [...compMap.values()].sort((a, b) => a.hour.localeCompare(b.hour) || a.compliance.localeCompare(b.compliance)), since_hours: sinceHours }
    : unavailableForRoute("compliance-breakdown", "cookie_compliance_not_recorded", { sinceHours });
  const latency = () => (anyRtt || anyExec)
    ? {
        rows: [...latMap.values()].sort((a, b) => a.hour.localeCompare(b.hour)).map((b) => ({
          hour: b.hour, scored_count: b.scoredCount, fail_open_count: b.failOpenCount, total_count: b.totalCount,
          ...(anyRtt ? { rtt_p50_us: b.rtt.quantile(0.5), rtt_p95_us: b.rtt.quantile(0.95), rtt_p99_us: b.rtt.quantile(0.99) } : {}),
          ...(anyExec ? { exec_p50_us: b.exec.quantile(0.5), exec_p95_us: b.exec.quantile(0.95) } : {}),
        })),
        since_hours: sinceHours, has_latency: true, granularity: sinceHours <= 1 ? "minute" : "hour",
        _approx: true,
        _approx_note: "Latency percentiles are merged from per-chunk quantile summaries (TDigest).",
      }
    : unavailableForRoute("latency-timeseries", "scorer_latency_not_recorded", { sinceHours });
  const health = () => {
    const highPct = hL2Eval ? (hL2High / hL2Eval) * 100 : null;
    const sortedReasons = [...hReasonMap.entries()].sort((a, b) => b[1] - a[1]).map(([reason, count]) => ({ reason, count }));
    return {
      _approx: true,
      _approx_note: "Distinct session counts use a 14-bit HyperLogLog sketch and score/latency percentiles are merged from per-chunk quantile summaries (TDigest).",
      total_edge_rows: hTotalEdge, since_hours: sinceHours, scored_rows: hScored,
      distinct_sids: estimateHll14(hSidRegs),
      distinct_sids_estimated: true,
      avg_score: hScored > 0 ? hScoreSum / hScored : null,
      p50_score: hScoreDigest.quantile(0.5),
      p95_score: hScoreDigest.quantile(0.95),
      max_score: hScoreMax > -Infinity ? hScoreMax : null,
      scorer_errors: anyReason ? hErrors : null,
      fire_rate_pct: hTotalEdge ? (hScored / hTotalEdge) * 100 : null,
      fail_open_rate_pct: anyReason && hTotalEdge ? (hErrors / hTotalEdge) * 100 : null,
      top_reasons: anyReason ? sortedReasons.slice(0, 10) : null,
      fail_open_breakdown: anyReason ? sortedReasons.filter((i) => /^(compute-unavailable|internal-error)/i.test(i.reason)) : null,
      latency: {
        available: anyRtt || anyExec,
        rtt_p50_us: anyRtt ? hRttDigest.quantile(0.5) : null,
        rtt_p95_us: anyRtt ? hRttDigest.quantile(0.95) : null,
        rtt_p99_us: anyRtt ? hRttDigest.quantile(0.99) : null,
        exec_p50_us: anyExec ? hExecDigest.quantile(0.5) : null,
        exec_p95_us: anyExec ? hExecDigest.quantile(0.95) : null,
      },
      matrix_staleness: anyL2 ? {
        l2_evaluated: hL2Eval, l2_high_count: hL2High, l2_high_pct: highPct,
        is_stale: hL2Eval >= 100 && Number(highPct) > 25, threshold_pct: 25,
      } : null,
      l2_enforce: null,
    };
  };
  const evalBundle = () => {
    const base = emptyEvaluation(nGood, nBad, hasMinSamples, null);
    if (!hasMinSamples || !anyEdgeSid) return base;
    const goodScores: number[] = []; const badScores: number[] = [];
    const reconstructed: Array<{ sid: string; label: string; score: number; atoms: Set<string> }> = [];
    for (const [sid, lbl] of labelMap) {
      const found = sessionMaxScores.get(sid);
      if (!found) continue;
      if (lbl === "good") goodScores.push(found.maxScore);
      else if (lbl === "bad") badScores.push(found.maxScore);
      reconstructed.push({ sid, label: lbl, score: found.maxScore, atoms: new Set(found.reasons) });
    }
    const aucRaw = computeRocAuc(badScores, goodScores);
    const auc = aucRaw === null ? null : roundTo(aucRaw, 4);
    const buckets = SCORING_KNOWN_REASON_ATOMS.map((reason) => {
      const bg: number[] = []; const bb: number[] = [];
      for (const s of reconstructed) if (s.atoms.has(reason)) (s.label === "good" ? bg : s.label === "bad" ? bb : []).push(s.score);
      const bMin = bg.length >= SCORING_MIN_LABELS_PER_CLASS && bb.length >= SCORING_MIN_LABELS_PER_CLASS;
      const bAucRaw = bMin ? computeRocAuc(bb, bg) : null;
      const bAuc = bAucRaw === null ? null : roundTo(bAucRaw, 4);
      return {
        reason, n_good: bg.length, n_bad: bb.length, min_per_class: SCORING_MIN_LABELS_PER_CLASS, has_min_samples: bMin,
        ...(bMin && bAuc !== null ? { auc: bAuc, passed: bAuc >= 0.85, threshold: 0.85 } : {}),
      };
    });
    const scoredBinary = reconstructed.filter((r) => r.label === "good" || r.label === "bad");
    let curves: ReturnType<typeof emptyEvaluation>["curves"] & { n_labels_total?: number; note?: string } = {
      has_min_samples: false, min_per_class: SCORING_MIN_LABELS_PER_CLASS, n_good: nGood, n_bad: nBad,
      auc: null, average_precision: null, roc: [], pr: [],
    };
    if (scoredBinary.length > 0 && goodScores.length > 0 && badScores.length > 0) {
      const totalPos = badScores.length; const totalNeg = goodScores.length;
      const roc: Array<{ threshold: number; fpr: number; tpr: number }> = [];
      const pr: Array<{ threshold: number; precision: number; recall: number }> = [];
      for (let t = 100; t >= 0; t--) {
        let tp = 0; let fp = 0;
        for (const item of scoredBinary) {
          if (item.score >= t) {
            if (item.label === "bad") tp++;
            else fp++;
          }
        }
        const tpr = tp / totalPos; const fpr = fp / totalNeg;
        const precision = tp + fp > 0 ? tp / (tp + fp) : 1.0;
        roc.push({ threshold: t, fpr: roundTo(fpr, 4), tpr: roundTo(tpr, 4) });
        pr.push({ threshold: t, precision: roundTo(precision, 4), recall: roundTo(tpr, 4) });
      }
      curves = {
        has_min_samples: true, min_per_class: SCORING_MIN_LABELS_PER_CLASS, n_good: totalNeg, n_bad: totalPos,
        auc: roundTo(trapezoidArea(roc.map((p) => [p.fpr, p.tpr])), 4),
        average_precision: roundTo(trapezoidArea(pr.map((p) => [p.recall, p.precision])), 4),
        roc, pr,
      };
    }
    return {
      evaluation: {
        n_good: nGood, n_bad: nBad, n_neutral: nNeutral, n_reconstructed: reconstructed.length, n_labels_total: labels.length,
        min_per_class: SCORING_MIN_LABELS_PER_CLASS, has_min_samples: hasMinSamples, auc, threshold: 0.85, default_min_auc: 0.85,
        passed: auc !== null && auc >= 0.85,
      },
      evaluation_per_reason: {
        buckets, n_good: nGood, n_bad: nBad, min_per_class: SCORING_MIN_LABELS_PER_CLASS,
        known_reasons: [...SCORING_KNOWN_REASON_ATOMS], has_min_samples_overall: hasMinSamples,
      },
      curves,
    };
  };

  if (route === "analytics") {
    const eb = evalBundle();
    const topFlagged = await finishTop();
    return {
      available: true as const,
      _approx: true,
      _approx_note: "Distinct session counts use a 14-bit HyperLogLog sketch and score/latency percentiles are merged from per-chunk quantile summaries (TDigest).",
      capabilities: CLOUD_SCORING_CAPABILITIES,
      top_flagged: topFlagged, score_distribution: distribution(),
      compliance_breakdown: compliance(), latency_timeseries: latency(), health: health(),
      evaluation: eb.evaluation, evaluation_per_reason: eb.evaluation_per_reason,
      ...(topFlagged.enrichment_partial ? { enrichment_partial: true } : {}),
    };
  }
  if (route === "top-flagged") return finishTop();
  if (route === "score-distribution") return distribution();
  if (route === "compliance-breakdown") return compliance();
  if (route === "latency-timeseries") return latency();
  if (route === "health") return health();
  if (route === "threshold-preview") {
    let flaggedGood = 0; let flaggedBad = 0; let passedGood = 0; let passedBad = 0;
    for (const [sid, { maxScore }] of sessionMaxScores) {
      const lbl = labelMap.get(sid);
      if (lbl !== "good" && lbl !== "bad") continue;
      if (maxScore >= previewThreshold) {
        if (lbl === "good") flaggedGood++; else flaggedBad++;
      } else {
        if (lbl === "good") passedGood++; else passedBad++;
      }
    }
    const flaggedTotal = Math.max(flaggedGood + flaggedBad, estimateHll14(previewFlaggedRegs));
    const total = Math.max(estimateHll14(previewAllRegs), flaggedTotal + passedGood + passedBad);
    const passedTotal = Math.max(0, total - flaggedTotal);
    const flaggedLabeled = flaggedGood + flaggedBad; const allLabeledBad = flaggedBad + passedBad;
    return {
      _approx: true,
      _approx_note: "Unlabeled and total session counts are estimated using a 14-bit HyperLogLog sketch.",
      threshold: previewThreshold, since_hours: sinceHours, total_scored_sessions: total,
      total_scored_sessions_estimated: true,
      flagged: { total: flaggedTotal, good: flaggedGood, bad: flaggedBad, unlabeled: Math.max(0, flaggedTotal - flaggedLabeled) },
      passed: { good: passedGood, bad: passedBad, unlabeled: Math.max(0, passedTotal - (passedGood + passedBad)) },
      precision: flaggedLabeled > 0 ? roundTo(flaggedBad / flaggedLabeled, 4) : null,
      recall: allLabeledBad > 0 ? roundTo(flaggedBad / allLabeledBad, 4) : null,
    };
  }
  if (route === "evaluation" || route === "evaluation/per-reason" || route === "curves") {
    const eb = evalBundle();
    if (route === "evaluation/per-reason") return eb.evaluation_per_reason;
    if (route === "curves") return eb.curves;
    return eb.evaluation;
  }
  throw new Error("Unsupported scoring scan route");
}

export async function cloudScoringRead(
  request: Request,
  options?: ScoringReadOptions,
): Promise<Response | null> {
  const match = new URL(request.url).pathname.match(/^\/api\/services\/([^/]+)\/scoring\/(.+)$/);
  if (!match || request.method !== "GET") return null;
  const [, , route] = match;
  if (!CLOUD_SCORING_SCAN_ROUTES.has(route) && !/^sessions\/[^/]+\/events$/.test(route)) return null;
  try {
    return Response.json(await queryCloudScoring(request, route, options));
  } catch (err) {
    if (err instanceof CloudScoringHttpError) {
      return Response.json(err.body, { status: err.status });
    }
    throw err;
  }
}
