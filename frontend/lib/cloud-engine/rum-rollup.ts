import { parquetMetadata } from "hyparquet";
import { MissingCloudFileError } from "./dashboard/file-errors";
import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { fetchManifest, type Manifest, type ManifestFile } from "./dashboard/manifest";
import { readColumns } from "./dashboard/parquet";
import { projectedReader, wholeFileIdentity } from "./dashboard/projected-read";
import { DEFAULT_RESIDUAL_MAX_BYTES, planBundleCoverage, type queryRollup } from "./dashboard/rollup-query";
import { mapLimit } from "./dashboard/sources";
import { fetchLanes, rawLaneForBytes } from "./fetch-lanes";

export type RumRollupSource = Parameters<typeof queryRollup>[0];
import { decodePct, parseEpochMs, roundTo } from "./engine-utils";
import { parseParquetPartitionWindow } from "./parquet-key";
import { mergeNullableHistogram, mergeNullableHll, mergeNumberMap } from "./rollup-merge";
import { RUM_ERROR_COLUMNS, RUM_VITALS_COLUMNS, RumRows } from "./rum-residual";
import {
  emptyRumAnalytics,
  shapeRumEnvironments,
  type CwvMetricName,
  type RumQueryParams,
} from "./rum";

const RUM_FETCH_CONCURRENCY = 16;
const RESIDUAL_READ_CONCURRENCY = 6;
/** Largest summed size of raw files to summarize here; past it, the raw scan answers the whole range. */
const RESIDUAL_MAX_BYTES = DEFAULT_RESIDUAL_MAX_BYTES;
const DAY_FALLBACK_MAX_PAGES = 64;
/** `BUCKET_MS` and `MAX_METRIC_ENTRIES` of `compute/cloud/src/ingest/rum_summary.rs`. */
const BUCKET_MS = 300_000;
const MAX_METRIC_ENTRIES = 512;
const QUARTER_MS = 900_000;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;
const MAX_PADDED_TREND_BUCKETS = 2000;

const TEXT_COLUMNS = [
  "kind",
  "bucket",
  "key",
  "count",
  "good",
  "poor",
  "min_line",
  "min_col",
  "load_sum_ms",
  "load_count_w",
  "last_ts",
  "truncated",
] as const;

const BINARY_COLUMNS = [
  "value_hist",
  "lcp_hist",
  "cls_hist",
  "inp_hist",
  "cid_hll",
  "msg_hll",
] as const;

export type RumMetricAgg = {
  count: number;
  good: number;
  poor: number;
  hist: Histogram | null;
};

export type RumPageAgg = {
  count: number;
  errors: number;
  loadSumMs: number;
  loadCount: number;
  lcp: Histogram | null;
  cls: Histogram | null;
  inp: Histogram | null;
};

export type RumErrorAgg = {
  message: string;
  source: string;
  count: number;
  minLine: number | null;
  minCol: number | null;
  cidHll: Hll | null;
  lastTsMs: number | null;
};

export type RumBucketAgg = {
  vitalsCount: number;
  vitalsCidHll: Hll | null;
  errorsCount: number;
  errorsCidHll: Hll | null;
  beaconHlls: Map<string, Hll>;
  metrics: Map<string, RumMetricAgg>;
};

export type RumSummary = {
  vitalsCount: number;
  vitalsCidHll: Hll | null;
  errorsCount: number;
  errorsCidHll: Hll | null;
  errorsMsgHll: Hll | null;
  sampledUnweighted: boolean;
  minSampleRate: number;
  buckets: Map<number, RumBucketAgg>;
  metrics: Map<string, RumMetricAgg>;
  /** Some 5-minute metrics were dropped to fit the cap; summaries past it now keep metrics per hour instead. */
  metricsTruncated: boolean;
  pages: Map<string, RumPageAgg>;
  pagesTruncated: boolean;
  envs: {
    browser: Map<string, number>;
    os: Map<string, number>;
    device: Map<string, number>;
  };
  envsTruncated: boolean;
  errors: Map<string, RumErrorAgg>;
  errorsTruncated: boolean;
};

function num(value: unknown): number {
  return value == null ? 0 : Number(value);
}

function optNum(value: unknown): number | null {
  return value == null ? null : Number(value);
}

function tsMs(value: unknown): number | null {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "number" && Number.isFinite(value)) return value;
  return null;
}

const mergeHist = mergeNullableHistogram;
const mergeHll = mergeNullableHll;

function readHist(col: ArrayLike<unknown> | undefined, i: number): Histogram | null {
  const blob = col?.[i];
  return blob instanceof Uint8Array ? Histogram.fromBytes(blob) : null;
}

function readHll(col: ArrayLike<unknown> | undefined, i: number): Hll | null {
  const blob = col?.[i];
  return blob instanceof Uint8Array ? Hll.fromBytes(blob) : null;
}

function emptyRumBucket(): RumBucketAgg {
  return {
    vitalsCount: 0,
    vitalsCidHll: null,
    errorsCount: 0,
    errorsCidHll: null,
    beaconHlls: new Map(),
    metrics: new Map(),
  };
}

function getOrCreateBucket(buckets: Map<number, RumBucketAgg>, bucketMs: number): RumBucketAgg {
  let bucket = buckets.get(bucketMs);
  if (!bucket) {
    bucket = emptyRumBucket();
    buckets.set(bucketMs, bucket);
  }
  return bucket;
}

function addMetricAgg(
  target: Map<string, RumMetricAgg>,
  name: string,
  count: number,
  good: number,
  poor: number,
  hist: Histogram | null,
): void {
  const prev = target.get(name);
  if (prev) {
    prev.count += count;
    prev.good += good;
    prev.poor += poor;
    prev.hist = mergeHist(prev.hist, hist);
  } else {
    target.set(name, {
      count,
      good,
      poor,
      hist: mergeHist(null, hist),
    });
  }
}

export function emptyRumSummary(): RumSummary {
  return {
    vitalsCount: 0,
    vitalsCidHll: null,
    errorsCount: 0,
    errorsCidHll: null,
    errorsMsgHll: null,
    sampledUnweighted: false,
    minSampleRate: 1,
    buckets: new Map(),
    metrics: new Map(),
    metricsTruncated: false,
    pages: new Map(),
    pagesTruncated: false,
    envs: {
      browser: new Map(),
      os: new Map(),
      device: new Map(),
    },
    envsTruncated: false,
    errors: new Map(),
    errorsTruncated: false,
  };
}

const BEACON_TEXT_COLUMNS = ["kind", "bucket", "key", "count"] as const;
const BEACON_BINARY_COLUMNS = ["cid_hll"] as const;
const BEACON_RAW_VITALS_COLUMNS = ["timestamp", "metric_name", "cid", "req_id"] as const;
const BEACON_RAW_ERROR_COLUMNS = ["timestamp", "cid", "req_id"] as const;
const RUM_USAGE_NOTE =
  "Estimated from processed RUM beacon identities, not raw delivery receipts. One FOS Class A operation is estimated per beacon; these operations are included in total FOS usage.";

export type RumUsageRow = {
  date: string;
  beacon_count: number;
  estimated_class_a_ops: number;
  estimated_cost_usd: number;
};

export type RumUsageResult = {
  data: RumUsageRow[];
  total_beacons: number;
  total_estimated_class_a: number;
  total_estimated_cost_usd: number;
  class_a_rate_per_1k: number;
  average_beacons_per_day: number;
  note: string;
};

export function formatRumUsageResult(
  entries: Iterable<[string, number]>,
  params: Pick<RumQueryParams, "start_time" | "end_time">,
  classARate: number,
): RumUsageResult {
  const data = [...entries]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([date, rawCount]) => {
      const beacons = Math.round(rawCount);
      return {
        date,
        beacon_count: beacons,
        estimated_class_a_ops: beacons,
        estimated_cost_usd: roundTo((beacons / 1000) * classARate, 6),
      };
    });
  const total = data.reduce((sum, row) => sum + row.beacon_count, 0);
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  const days = startMs !== null && endMs !== null ? (endMs - startMs) / DAY_MS : 0;
  return {
    data,
    total_beacons: total,
    total_estimated_class_a: total,
    total_estimated_cost_usd: roundTo((total / 1000) * classARate, 6),
    class_a_rate_per_1k: classARate,
    average_beacons_per_day: days > 0 ? roundTo(total / days, 2) : 0,
    note: RUM_USAGE_NOTE,
  };
}

export async function decodeRumSummary(
  buffer: ArrayBuffer,
  options?: { beaconsOnly?: boolean },
): Promise<RumSummary | null> {
  const beaconsOnly = options?.beaconsOnly === true;
  const metadata = parquetMetadata(buffer);
  const kv = metadata.key_value_metadata;
  const version = kv?.find((entry) => entry.key === "flp_rum_summary")?.value;
  if (version !== "1" && version !== "2") return null;
  const weighted = kv?.some(
    (entry) => entry.key === "flp_rum_summary_weighted" && entry.value === "1",
  ) ?? false;
  const rawMinSampleRate = kv?.find(
    (entry) => entry.key === "flp_rum_summary_min_sample_rate",
  )?.value;
  const parsedMinSampleRate = rawMinSampleRate == null ? NaN : Number(rawMinSampleRate);

  const [text, bin] = await Promise.all([
    readColumns(buffer, beaconsOnly ? BEACON_TEXT_COLUMNS : TEXT_COLUMNS, true, { metadata }),
    readColumns(buffer, beaconsOnly ? BEACON_BINARY_COLUMNS : BINARY_COLUMNS, false, { metadata }),
  ]);

  const out = emptyRumSummary();
  if (Number.isFinite(parsedMinSampleRate) && parsedMinSampleRate > 0 && parsedMinSampleRate < 1) {
    out.minSampleRate = parsedMinSampleRate;
  }
  const kinds = text.columns.get("kind");
  const bucketsCol = text.columns.get("bucket");
  const keys = text.columns.get("key");
  const counts = text.columns.get("count");
  const goods = text.columns.get("good");
  const poors = text.columns.get("poor");
  const minLines = text.columns.get("min_line");
  const minCols = text.columns.get("min_col");
  const loadSumMsCol = text.columns.get("load_sum_ms");
  const loadCountWCol = text.columns.get("load_count_w");
  const lastTsCol = text.columns.get("last_ts");
  const truncatedCol = text.columns.get("truncated");

  const valueHists = bin.columns.get("value_hist");
  const lcpHists = bin.columns.get("lcp_hist");
  const clsHists = bin.columns.get("cls_hist");
  const inpHists = bin.columns.get("inp_hist");
  const cidHlls = bin.columns.get("cid_hll");
  const msgHlls = bin.columns.get("msg_hll");

  let metricRows = 0;
  let hourlyMetrics = false;
  for (let i = 0; i < text.rows; i++) {
    const kind = String(kinds?.[i] ?? "");
    const bucketMs = tsMs(bucketsCol?.[i]);
    switch (kind) {
      case "metric": {
        if (beaconsOnly) break;
        const name = String(keys?.[i] ?? "");
        metricRows++;
        hourlyMetrics ||= truncatedCol?.[i] === true;
        const count = num(counts?.[i]);
        const good = num(goods?.[i]);
        const poor = num(poors?.[i]);
        const hist = readHist(valueHists, i);
        addMetricAgg(out.metrics, name, count, good, poor, hist);
        if (bucketMs !== null) {
          addMetricAgg(getOrCreateBucket(out.buckets, bucketMs).metrics, name, count, good, poor, hist);
        }
        break;
      }
      case "vitals_total": {
        const count = num(counts?.[i]);
        const hll = beaconsOnly ? null : readHll(cidHlls, i);
        out.vitalsCount += count;
        if (!beaconsOnly) out.vitalsCidHll = mergeHll(out.vitalsCidHll, hll);
        if (bucketMs !== null) {
          const b = getOrCreateBucket(out.buckets, bucketMs);
          b.vitalsCount += count;
          if (!beaconsOnly) b.vitalsCidHll = mergeHll(b.vitalsCidHll, hll);
        }
        break;
      }
      case "beacon": {
        const cat = String(keys?.[i] ?? "");
        if (beaconsOnly && cat !== "all") break;
        const hll = readHll(cidHlls, i);
        if (cat && hll && bucketMs !== null) {
          const b = getOrCreateBucket(out.buckets, bucketMs);
          b.beaconHlls.set(cat, mergeHll(b.beaconHlls.get(cat) ?? null, hll)!);
        }
        break;
      }
      case "page": {
        if (beaconsOnly) break;
        const path = String(keys?.[i] ?? "/");
        if (truncatedCol?.[i] === true) out.pagesTruncated = true;
        const prev = out.pages.get(path);
        const lcp = readHist(lcpHists, i);
        const cls = readHist(clsHists, i);
        const inp = readHist(inpHists, i);
        const errs = num(poors?.[i]);
        const loadSum =
          loadSumMsCol?.[i] != null
            ? Number(loadSumMsCol[i])
            : version === "1" && minLines?.[i] != null
              ? Number(minLines[i]) / 1000
              : 0;
        const loadCnt =
          loadCountWCol?.[i] != null
            ? Number(loadCountWCol[i])
            : version === "1" && minCols?.[i] != null
              ? Number(minCols[i])
              : 0;
        if (prev) {
          prev.count += num(counts?.[i]);
          prev.errors += errs;
          prev.loadSumMs += loadSum;
          prev.loadCount += loadCnt;
          prev.lcp = mergeHist(prev.lcp, lcp);
          prev.cls = mergeHist(prev.cls, cls);
          prev.inp = mergeHist(prev.inp, inp);
        } else {
          out.pages.set(path, {
            count: num(counts?.[i]),
            errors: errs,
            loadSumMs: loadSum,
            loadCount: loadCnt,
            lcp,
            cls,
            inp,
          });
        }
        break;
      }
      case "env": {
        if (beaconsOnly) break;
        if (truncatedCol?.[i] === true) out.envsTruncated = true;
        const [dim, val] = JSON.parse(String(keys?.[i] ?? "[]")) as [string, string];
        if (dim === "browser" || dim === "os" || dim === "device") {
          const map = out.envs[dim];
          map.set(val, (map.get(val) ?? 0) + num(counts?.[i]));
        }
        break;
      }
      case "errors_total": {
        const count = num(counts?.[i]);
        const cHll = beaconsOnly ? null : readHll(cidHlls, i);
        out.errorsCount += count;
        if (!beaconsOnly) {
          out.errorsCidHll = mergeHll(out.errorsCidHll, cHll);
          out.errorsMsgHll = mergeHll(out.errorsMsgHll, readHll(msgHlls, i));
        }
        if (bucketMs !== null) {
          const b = getOrCreateBucket(out.buckets, bucketMs);
          b.errorsCount += count;
          if (!beaconsOnly) b.errorsCidHll = mergeHll(b.errorsCidHll, cHll);
        }
        break;
      }
      case "sampled": {
        if (!weighted) out.sampledUnweighted = true;
        break;
      }
      case "error": {
        if (beaconsOnly) break;
        if (truncatedCol?.[i] === true) out.errorsTruncated = true;
        const rawKey = String(keys?.[i] ?? "[]");
        const [message, source] = JSON.parse(rawKey) as [string, string];
        const prev = out.errors.get(rawKey);
        const line = optNum(minLines?.[i]);
        const col = optNum(minCols?.[i]);
        const last = tsMs(lastTsCol?.[i]);
        const hll = readHll(cidHlls, i);
        if (prev) {
          prev.count += num(counts?.[i]);
          if (line !== null) prev.minLine = prev.minLine === null ? line : Math.min(prev.minLine, line);
          if (col !== null) prev.minCol = prev.minCol === null ? col : Math.min(prev.minCol, col);
          if (last !== null) prev.lastTsMs = prev.lastTsMs === null ? last : Math.max(prev.lastTsMs, last);
          prev.cidHll = mergeHll(prev.cidHll, hll);
        } else {
          out.errors.set(rawKey, {
            message,
            source,
            count: num(counts?.[i]),
            minLine: line,
            minCol: col,
            cidHll: hll,
            lastTsMs: last,
          });
        }
        break;
      }
    }
  }
  out.metricsTruncated = metricRows >= MAX_METRIC_ENTRIES && !hourlyMetrics;
  return out;
}

export function mergeRumSummaries(parts: readonly RumSummary[]): RumSummary {
  const out = emptyRumSummary();
  for (const part of parts) {
    out.vitalsCount += part.vitalsCount;
    out.vitalsCidHll = mergeHll(out.vitalsCidHll, part.vitalsCidHll);
    out.errorsCount += part.errorsCount;
    out.errorsCidHll = mergeHll(out.errorsCidHll, part.errorsCidHll);
    out.errorsMsgHll = mergeHll(out.errorsMsgHll, part.errorsMsgHll);
    out.sampledUnweighted ||= part.sampledUnweighted;
    out.minSampleRate = Math.min(out.minSampleRate, part.minSampleRate);
    out.metricsTruncated ||= part.metricsTruncated;
    out.pagesTruncated ||= part.pagesTruncated;
    out.envsTruncated ||= part.envsTruncated;
    out.errorsTruncated ||= part.errorsTruncated;

    for (const [bucketMs, bucket] of part.buckets) {
      const dst = getOrCreateBucket(out.buckets, bucketMs);
      dst.vitalsCount += bucket.vitalsCount;
      dst.vitalsCidHll = mergeHll(dst.vitalsCidHll, bucket.vitalsCidHll);
      dst.errorsCount += bucket.errorsCount;
      dst.errorsCidHll = mergeHll(dst.errorsCidHll, bucket.errorsCidHll);
      for (const [cat, hll] of bucket.beaconHlls) {
        dst.beaconHlls.set(cat, mergeHll(dst.beaconHlls.get(cat) ?? null, hll)!);
      }
      for (const [name, agg] of bucket.metrics) {
        addMetricAgg(dst.metrics, name, agg.count, agg.good, agg.poor, agg.hist);
      }
    }

    for (const [name, agg] of part.metrics) {
      addMetricAgg(out.metrics, name, agg.count, agg.good, agg.poor, agg.hist);
    }

    for (const [path, page] of part.pages) {
      const prev = out.pages.get(path);
      if (prev) {
        prev.count += page.count;
        prev.errors += page.errors;
        prev.loadSumMs += page.loadSumMs;
        prev.loadCount += page.loadCount;
        prev.lcp = mergeHist(prev.lcp, page.lcp);
        prev.cls = mergeHist(prev.cls, page.cls);
        prev.inp = mergeHist(prev.inp, page.inp);
      } else {
        out.pages.set(path, {
          count: page.count,
          errors: page.errors,
          loadSumMs: page.loadSumMs,
          loadCount: page.loadCount,
          lcp: mergeHist(null, page.lcp),
          cls: mergeHist(null, page.cls),
          inp: mergeHist(null, page.inp),
        });
      }
    }

    for (const dim of ["browser", "os", "device"] as const) {
      mergeNumberMap(out.envs[dim], part.envs[dim]);
    }

    for (const [key, err] of part.errors) {
      const prev = out.errors.get(key);
      if (prev) {
        prev.count += err.count;
        if (err.minLine !== null) {
          prev.minLine = prev.minLine === null ? err.minLine : Math.min(prev.minLine, err.minLine);
        }
        if (err.minCol !== null) {
          prev.minCol = prev.minCol === null ? err.minCol : Math.min(prev.minCol, err.minCol);
        }
        if (err.lastTsMs !== null) {
          prev.lastTsMs = prev.lastTsMs === null ? err.lastTsMs : Math.max(prev.lastTsMs, err.lastTsMs);
        }
        prev.cidHll = mergeHll(prev.cidHll, err.cidHll);
      } else {
        out.errors.set(key, {
          ...err,
          cidHll: mergeHll(null, err.cidHll),
        });
      }
    }
  }
  return out;
}

export function rumAnalyticsFromSummary(summary: RumSummary) {
  if (summary.vitalsCount === 0 && summary.errorsCount === 0) {
    return emptyRumAnalytics();
  }

  const base = emptyRumAnalytics();
  const metrics = base.metrics;
  let totalGoodEvents = 0;

  for (const mName of ["LCP", "CLS", "INP", "FCP", "TTFB"] as const satisfies readonly CwvMetricName[]) {
    const agg = summary.metrics.get(mName);
    if (!agg) continue;
    const cnt = agg.count;
    const goodCnt = agg.good;
    const poorCnt = agg.poor;
    const niCnt = Math.max(0, cnt - goodCnt - poorCnt);
    const scale = mName === "CLS" ? 1_000_000 : 1_000;
    const dp = mName === "CLS" ? 3 : 1;
    totalGoodEvents += goodCnt;
    metrics[mName] = {
      p50: roundTo((agg.hist?.quantile(0.5) ?? 0) / scale, dp),
      p75: roundTo((agg.hist?.quantile(0.75) ?? 0) / scale, dp),
      p95: roundTo((agg.hist?.quantile(0.95) ?? 0) / scale, dp),
      good_pct: cnt > 0 ? roundTo((goodCnt * 100) / cnt, 2) : 0,
      needs_improvement_pct: cnt > 0 ? roundTo((niCnt * 100) / cnt, 2) : 0,
      poor_pct: cnt > 0 ? roundTo((poorCnt * 100) / cnt, 2) : 0,
      count: cnt,
    };
  }

  const worst_pages = [...summary.pages.entries()]
    .filter(([, p]) => p.count >= 3)
    .map(([page_url, p]) => ({
      page_url,
      sample_count: p.count,
      lcpRaw: p.lcp?.quantile(0.75) ?? null,
      clsRaw: p.cls?.quantile(0.75) ?? null,
      inpRaw: p.inp?.quantile(0.75) ?? null,
    }))
    .sort((a, b) => {
      if (a.lcpRaw === null && b.lcpRaw !== null) return 1;
      if (a.lcpRaw !== null && b.lcpRaw === null) return -1;
      if (a.lcpRaw !== null && b.lcpRaw !== null && b.lcpRaw !== a.lcpRaw) {
        return b.lcpRaw - a.lcpRaw;
      }
      return b.sample_count - a.sample_count;
    })
    .slice(0, 20)
    .map((r) => ({
      page_url: r.page_url,
      sample_count: r.sample_count,
      lcp_p75: roundTo((r.lcpRaw ?? 0) / 1_000, 1),
      cls_p75: roundTo((r.clsRaw ?? 0) / 1_000_000, 3),
      inp_p75: roundTo((r.inpRaw ?? 0) / 1_000, 1),
    }));

  const topEnv = (map: Map<string, number>) =>
    [...map.entries()]
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .slice(0, 20)
      .map(([name, count]) => ({ name, count }));

  const environments = shapeRumEnvironments({
    browsers: topEnv(summary.envs.browser),
    os: topEnv(summary.envs.os),
    devices: topEnv(summary.envs.device),
    connections: summary.vitalsCount > 0 ? [{ name: "Unknown", count: summary.vitalsCount }] : [],
  });

  const top_errors = [...summary.errors.values()]
    .sort((a, b) => b.count - a.count)
    .slice(0, 25)
    .map((e) => ({
      message: e.message,
      source: e.source,
      lineno: e.minLine,
      colno: e.minCol,
      count: e.count,
      affected_sessions: e.cidHll?.count() ?? 0,
      last_seen: e.lastTsMs ? new Date(e.lastTsMs).toISOString() : null,
    }));

  const rawSessions = summary.vitalsCidHll?.count() ?? 0;
  const uniqueSessions = Math.max(1, rawSessions);

  return {
    no_data: false,
    summary: {
      total_pageviews: Math.max(uniqueSessions, metrics.LCP.count),
      unique_sessions: rawSessions,
      total_vitals_events: summary.vitalsCount,
      total_errors: summary.errorsCount,
      error_rate_pct:
        summary.vitalsCount > 0 ? roundTo((summary.errorsCount * 100) / summary.vitalsCount, 2) : 0,
      overall_cwv_good_pct:
        summary.vitalsCount > 0 ? roundTo((totalGoodEvents * 100) / summary.vitalsCount, 2) : 0,
    },
    metrics,
    timeseries: [] as Record<string, unknown>[],
    worst_pages,
    environments,
    error_summary: {
      total_errors: summary.errorsCount,
      affected_sessions: summary.errorsCidHll?.count() ?? 0,
      unique_error_messages: summary.errorsMsgHll?.count() ?? 0,
    },
    top_errors,
    geo_breakdown: [] as Record<string, unknown>[],
    navigation_types: [] as Record<string, unknown>[],
    attributions: [] as Record<string, unknown>[],
  };
}

export function rumRollupEligible(params: RumQueryParams): boolean {
  if (params.device_type || params.country || params.page_url) return false;
  if (params.filters === undefined || params.filters === null) return true;
  let filters: unknown;
  try {
    filters = typeof params.filters === "string" ? JSON.parse(params.filters) : params.filters;
  } catch {
    return false;
  }
  if (!filters || typeof filters !== "object" || Array.isArray(filters)) return false;
  for (const spec of Object.values(filters as Record<string, { values?: unknown[] }>)) {
    if (spec && Array.isArray(spec.values) && spec.values.length > 0) return false;
  }
  return true;
}

function fileWindow(file: ManifestFile): [number, number] | null {
  const parsed = parseParquetPartitionWindow(file.key);
  if (parsed) return parsed;
  const start = Date.parse(file.start);
  const end = Date.parse(file.end);
  return Number.isFinite(start) && Number.isFinite(end) && end >= start ? [start, end] : null;
}

type WindowedFile = {
  file: ManifestFile;
  start: number;
  end: number;
};

function isDayBundleKey(file: ManifestFile): boolean {
  return file.kind === "day" || file.key.includes("/day_bundle=");
}

function isOpenBundleKey(file: ManifestFile): boolean {
  return file.key.includes("/open_bundle=");
}

function isHourBundleKey(file: ManifestFile): boolean {
  return (
    !isOpenBundleKey(file) &&
    (file.kind === "hour" ||
      file.key.includes("/hour_bundle=") ||
      file.key.includes("/sub_bundle="))
  );
}

function containedInAny(win: WindowedFile, containers: readonly WindowedFile[]): boolean {
  return containers.some((c) => c.start <= win.start && c.end >= win.end);
}

function mergeIntervals(intervals: readonly [number, number][]): [number, number][] {
  if (intervals.length === 0) return [];
  const sorted = [...intervals].sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const merged: [number, number][] = [[sorted[0][0], sorted[0][1]]];
  for (let i = 1; i < sorted.length; i++) {
    const [start, end] = sorted[i];
    const last = merged[merged.length - 1];
    if (start <= last[1]) {
      if (end > last[1]) last[1] = end;
    } else {
      merged.push([start, end]);
    }
  }
  return merged;
}

function intervalsCover(merged: readonly [number, number][], start: number, end: number): boolean {
  for (const [mStart, mEnd] of merged) {
    if (mStart > start) return false;
    if (mEnd >= end) return true;
  }
  return false;
}

/**
 * Deduplicates summary/bundle files inside `[fromMs, toMs]`: prefers complete
 * `day_bundle` over `hour_bundle`/`open_bundle`/`summary=`, `hour_bundle` over
 * `open_bundle`/`summary=`, and widest `open_bundle` over its covered prefix of
 * `summary=` files, while keeping trailing `summary=` files after `open_bundle`.
 * Several `summary=` files can share a window, each holding its own rows.
 */
export function selectRumSummaryFiles(
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): WindowedFile[] | null {
  const days = new Map<string, WindowedFile>();
  const hours = new Map<string, WindowedFile>();
  const opens = new Map<number, WindowedFile>();
  const windows: WindowedFile[] = [];

  for (const file of files) {
    const win = fileWindow(file);
    if (!win) return null;
    const [start, end] = win;
    // Page, env, and error rows have bucket=null, so every selected file must fit inside [fromMs, toMs].
    if (start < fromMs || end > toMs) continue;
    const entry: WindowedFile = { file, start, end };
    if (isDayBundleKey(file)) {
      days.set(`${start}:${end}`, entry);
    } else if (isHourBundleKey(file)) {
      hours.set(`${start}:${end}`, entry);
    } else if (isOpenBundleKey(file)) {
      const prev = opens.get(start);
      if (!prev || end > prev.end) opens.set(start, entry);
    } else {
      windows.push(entry);
    }
  }

  const keptDays = [...days.values()];
  const keptHours = [...hours.values()].filter((h) => !containedInAny(h, keptDays));
  const coarse = [...keptDays, ...keptHours];
  const keptOpens = [...opens.values()].filter((o) => !containedInAny(o, coarse));
  const bundles = [...coarse, ...keptOpens];
  const keptWindows = windows.filter((w) => !containedInAny(w, bundles));
  return [...bundles, ...keptWindows];
}

function secondsFromMs(value: number | null): number | null {
  if (value == null || !Number.isFinite(value)) return null;
  return roundTo(value > 20 ? value / 1000 : value, 2);
}

const PAGEVIEW_METRICS = ["LCP", "CLS", "FCP", "TTFB", "TIME_TO_FIRST_BYTE", "PAGE_LOAD"];

type RumCounts = Record<"beacons" | "pageviews" | "interactions" | "errors" | "views", number>;

/**
 * The distinct beacons first seen in a 5-minute bucket. A beacon's events are
 * seconds apart, so it can reach from the bucket before but no further. Adding
 * these up stays nearly exact, where one sketch of the whole range is off by a
 * few percent.
 */
function countBeacons(bucket: RumBucketAgg, before: RumBucketAgg | undefined): RumCounts {
  const { beaconHlls, errorsCount, metrics, vitalsCount } = bucket;
  if (beaconHlls.size > 0) {
    const count = (category: string) => {
      const hll = beaconHlls.get(category);
      const earlier = before?.beaconHlls.get(category);
      if (!hll || !earlier) return hll?.count();
      const both = earlier.clone();
      both.merge(hll);
      return Math.max(0, both.count() - earlier.count());
    };
    const pageviews = count("pageview") ?? 0;
    const interactions = count("interaction") ?? 0;
    return {
      beacons: count("all") ?? 0,
      pageviews,
      interactions,
      errors: count("error") ?? errorsCount,
      views: count("vitals") ?? pageviews + interactions,
    };
  }
  // A summary written before beacons were counted.
  let interactions = 0;
  for (const [name, agg] of metrics) {
    if (name.startsWith("EVENT_")) interactions += agg.count;
  }
  const pageviews = Math.max(
    bucket.vitalsCidHll?.count() ?? 0,
    ...PAGEVIEW_METRICS.map((name) => metrics.get(name)?.count ?? 0),
  ) || Math.max(0, vitalsCount - interactions);
  const views = pageviews + interactions;
  return { beacons: views + errorsCount, pageviews, interactions, errors: errorsCount, views };
}

export function rumWireFromSummary(summary: RumSummary, params: RumQueryParams) {
  const data = rumAnalyticsFromSummary(summary);
  const startMs = parseEpochMs(params.start_time);
  const endMs = parseEpochMs(params.end_time);
  const hourly = startMs == null || endMs == null || (endMs - startMs) <= 48 * HOUR_MS;
  const stepMs = hourly ? HOUR_MS : DAY_MS;

  const histQuantileScaled = (hist: Histogram | null | undefined, scale: number): number | null => {
    const q = hist?.quantile(0.75);
    return q == null ? null : q / scale;
  };

  const shapeCwv = (name: "LCP" | "CLS" | "INP" | "FCP" | "TTFB") => {
    const agg = summary.metrics.get(name);
    if (!agg || agg.count <= 0) {
      return { p75: null, distribution: data.no_data ? null : { good: 0, needs_improvement: 0, poor: 0 } };
    }
    const scale = name === "CLS" ? 1_000_000 : 1_000;
    const rawP75 = histQuantileScaled(agg.hist, scale);
    const p75 = rawP75 == null ? null
      : name === "CLS" ? roundTo(rawP75, 3)
      : name === "INP" ? Math.round(rawP75)
      : secondsFromMs(rawP75);
    const good = roundTo((agg.good * 100) / agg.count, 2);
    const poor = roundTo((agg.poor * 100) / agg.count, 2);
    return {
      p75,
      distribution: {
        good,
        needs_improvement: roundTo(Math.max(0, 100 - good - poor), 2),
        poor,
      },
    };
  };

  const fidRawP75 = histQuantileScaled(summary.metrics.get("FID")?.hist, 1_000);
  const fidP75 = fidRawP75 == null ? null : roundTo(fidRawP75, 1);
  const fcpVital = shapeCwv("FCP");
  const ttfbVital = shapeCwv("TTFB");

  const noCounts = (): RumCounts => ({ beacons: 0, pageviews: 0, interactions: 0, errors: 0, views: 0 });
  const totals = noCounts();
  const rolledBuckets = new Map<number, { counts: RumCounts; metrics: Map<string, RumMetricAgg> }>();
  for (const [bucket5Ms, b] of summary.buckets) {
    const aligned = Math.floor(bucket5Ms / stepMs) * stepMs;
    let dst = rolledBuckets.get(aligned);
    if (!dst) rolledBuckets.set(aligned, (dst = { counts: noCounts(), metrics: new Map() }));
    const counts = countBeacons(b, summary.buckets.get(bucket5Ms - BUCKET_MS));
    for (const key of Object.keys(counts) as (keyof RumCounts)[]) {
      totals[key] += counts[key];
      dst.counts[key] += counts[key];
    }
    for (const [name, agg] of b.metrics) {
      addMetricAgg(dst.metrics, name, agg.count, agg.good, agg.poor, agg.hist);
    }
  }

  const paddedBuckets: number[] = [];
  if (!data.no_data && startMs != null && endMs != null && endMs > startMs) {
    const firstBucket = Math.floor(startMs / stepMs) * stepMs;
    const lastBucket = Math.floor((endMs - 1) / stepMs) * stepMs;
    const totalBuckets = Math.floor((lastBucket - firstBucket) / stepMs) + 1;
    if (totalBuckets > 0 && totalBuckets <= MAX_PADDED_TREND_BUCKETS) {
      for (let b = firstBucket; b <= lastBucket; b += stepMs) paddedBuckets.push(b);
    }
  }
  const bucketKeys = paddedBuckets.length > 0
    ? paddedBuckets
    : [...rolledBuckets.keys()].sort((a, b) => a - b);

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
    const row = rolledBuckets.get(bucket);
    timestamps.push(new Date(bucket).toISOString());
    if (!row) {
      lcpSeries.push(null);
      clsSeries.push(null);
      fcpSeries.push(null);
      ttfbSeries.push(null);
      errorRateSeries.push(null);
      pageviewSeries.push(0);
      interactionSeries.push(0);
      errorSeries.push(0);
      continue;
    }
    const bLcp = histQuantileScaled(row.metrics.get("LCP")?.hist, 1_000);
    const bCls = histQuantileScaled(row.metrics.get("CLS")?.hist, 1_000_000);
    const bFcp = histQuantileScaled(row.metrics.get("FCP")?.hist, 1_000);
    const bTtfb = histQuantileScaled(row.metrics.get("TTFB")?.hist, 1_000);
    lcpSeries.push(secondsFromMs(bLcp));
    clsSeries.push(bCls == null ? null : roundTo(bCls, 3));
    fcpSeries.push(secondsFromMs(bFcp));
    ttfbSeries.push(secondsFromMs(bTtfb));

    const { pageviews, interactions, errors: errorBeacons, views } = row.counts;
    const denom = views + errorBeacons;
    errorRateSeries.push(denom > 0 ? roundTo((errorBeacons * 100) / denom, 2) : null);
    pageviewSeries.push(pageviews);
    interactionSeries.push(interactions);
    errorSeries.push(errorBeacons);
  }

  const worstPageCandidates = [...summary.pages.entries()].filter(([, p]) => p.count > 0);
  const worst_pages = worstPageCandidates
    .map(([page_url, p]) => {
      const pCls = histQuantileScaled(p.cls, 1_000_000);
      // rum_summary increments page.count on every vital row (~14 rows/pageview);
      // LCP and CLS histograms record one sample per pageview.
      const pageViews = Math.max(p.lcp?.count() ?? 0, p.cls?.count() ?? 0) || p.count;
      const denom = pageViews + p.errors;
      const avg_load_time = p.loadCount > 0 ? secondsFromMs(p.loadSumMs / p.loadCount) : null;
      return {
        path: decodePct(page_url),
        views: pageViews,
        avg_load_time,
        lcp_p75: secondsFromMs(histQuantileScaled(p.lcp, 1_000)),
        cls_p75: pCls == null ? null : roundTo(pCls, 3),
        error_rate: denom > 0 ? roundTo((p.errors * 100) / denom, 2) : 0,
      };
    })
    .sort((a, b) => {
      if (b.error_rate !== a.error_rate) return b.error_rate - a.error_rate;
      if (a.avg_load_time === null && b.avg_load_time !== null) return 1;
      if (a.avg_load_time !== null && b.avg_load_time === null) return -1;
      if (a.avg_load_time !== null && b.avg_load_time !== null && a.avg_load_time !== b.avg_load_time) {
        return b.avg_load_time - a.avg_load_time;
      }
      return a.path.localeCompare(b.path);
    })
    .slice(0, 5);

  const errors = [...summary.errors.values()]
    .sort(
      (a, b) =>
        b.count - a.count ||
        a.message.localeCompare(b.message) ||
        a.source.localeCompare(b.source) ||
        (a.minLine ?? 0) - (b.minLine ?? 0) ||
        (a.minCol ?? 0) - (b.minCol ?? 0),
    )
    .slice(0, 3)
    .map((e) => ({
      message: e.message,
      file: e.source || "unknown.js",
      line: e.minLine ?? 0,
      col: e.minCol ?? 0,
      count: e.count,
    }));

  // rum_summary increments browser/os/device on every vital row, so their sum
  // equals vitalsCount rather than pageviewCount; scale proportionally when so.
  let envScaled = false;
  const envRecord = (map: Map<string, number>) => {
    let total = 0;
    for (const count of map.values()) total += count;
    if (totals.pageviews > 0 && total > totals.pageviews) {
      envScaled = true;
      const scale = totals.pageviews / total;
      return Object.fromEntries(
        [...map.entries()].map(([k, v]) => [k, v > 0 ? Math.max(1, Math.round(v * scale)) : 0]),
      );
    }
    return Object.fromEntries(map.entries());
  };
  const browsers = envRecord(summary.envs.browser);
  const os = envRecord(summary.envs.os);
  const devices = envRecord(summary.envs.device);

  const hasHllCounts = [...summary.buckets.values()].some((b) => b.beaconHlls.size > 0);
  const hasHistPercentiles =
    summary.metrics.size > 0 ||
    [...summary.pages.values()].some((p) => p.lcp !== null || p.cls !== null || p.inp !== null);
  const worstPagesCapped = summary.pagesTruncated || worstPageCandidates.length > 5;
  const errorsCapped = summary.errorsTruncated || summary.errors.size > 3;
  const approxReasons: string[] = [];
  if (hasHllCounts) approxReasons.push("HLL distinct beacon counts");
  if (hasHistPercentiles) approxReasons.push("histogram CWV percentiles");
  if (envScaled) approxReasons.push("proportionally scaled environment counts");
  if (summary.envsTruncated) approxReasons.push("truncated environment dimensions");
  if (worstPagesCapped) approxReasons.push("top-5 worst pages cap");
  if (errorsCapped) approxReasons.push("top-3 errors cap");
  const sampled = summary.minSampleRate < 1;
  if (sampled) approxReasons.push("inverse-probability estimates from sampled RUM sessions");
  const estimated = approxReasons.length > 0;

  return {
    ...data,
    ...(data.no_data ? { message: "Waiting for real-time RUM user events..." } : {}),
    is_mock: false,
    estimated,
    ...(estimated
      ? {
          _approx: true,
          _approx_note: `Summary rollup values are approximate (${approxReasons.join(", ")}).`,
          estimation_reasons: approxReasons,
        }
      : {}),
    ...(sampled ? { sampling: { weighted: true, min_sample_rate: summary.minSampleRate } } : {}),
    beacon_count: totals.beacons,
    pageview_count: totals.pageviews,
    interaction_count: totals.interactions,
    error_count: totals.errors,
    vitals: {
      lcp: shapeCwv("LCP"),
      cls: shapeCwv("CLS"),
      inp: shapeCwv("INP"),
      fcp: fcpVital,
      ttfb: ttfbVital,
      fid: {
        p75: fidP75,
        fcp: fcpVital.p75,
        ttfb: ttfbVital.p75,
      },
    },
    worst_pages,
    slowest_urls: [] as Array<Record<string, unknown>>,
    slowest_networks: [] as Array<Record<string, unknown>>,
    errors,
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
    environments: {
      browsers,
      os,
      devices,
    },
  };
}

/**
 * Splits a range between summaries and the raw files they don't cover, such as
 * the period a range starts in the middle of. A summary overlapping one of those
 * files is given up for the raw files it covers, so no row is read twice.
 */
function splitRumRange(
  rawFiles: readonly ManifestFile[],
  selected: readonly WindowedFile[],
  fromMs: number,
  toMs: number,
): { summaries: readonly WindowedFile[]; residual: ManifestFile[] } | null {
  const raw: WindowedFile[] = [];
  for (const file of rawFiles) {
    const win = fileWindow(file);
    if (!win) return null;
    if (Math.max(win[0], fromMs) < Math.min(win[1], toMs)) raw.push({ file, start: win[0], end: win[1] });
  }
  let summaries = selected;
  for (;;) {
    const covered = mergeIntervals(summaries.map(({ start, end }) => [start, end]));
    const residual = raw.filter(
      ({ start, end }) => !intervalsCover(covered, Math.max(start, fromMs), Math.min(end, toMs)),
    );
    const kept = summaries.filter((s) => !residual.some((file) => file.start < s.end && file.end > s.start));
    if (kept.length === summaries.length) return { summaries, residual: residual.map(({ file }) => file) };
    summaries = kept;
  }
}

async function summarizeRawRum(
  source: RumRollupSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal?: AbortSignal,
): Promise<RumSummary> {
  const out = emptyRumSummary();
  const rows = new RumRows(out, fromMs, toMs);
  const project = source.fetchRange
    ? {
        errors: projectedReader(source, RUM_ERROR_COLUMNS, signal, { fromMs, toMs }, "rum"),
        vitals: projectedReader(source, RUM_VITALS_COLUMNS, signal, { fromMs, toMs }, "rum"),
      }
    : null;
  await mapLimit([...files], RESIDUAL_READ_CONCURRENCY, async (file) => {
    const table = file.key.includes("/client_errors/") ? "errors" : "vitals";
    let bytes: ArrayBuffer;
    if (project && file.size > 0) {
      const projected = await project[table](file);
      if (projected.empty) return;
      bytes = (await projected.read()).bytes;
    } else {
      bytes = (await fetchLanes.run(rawLaneForBytes(file.size), () => source.fetchFile(file.key, signal, {
        identity: wholeFileIdentity(source.cacheScope, file, "rum"),
        expectedEtag: file.etag,
      }), signal)).bytes;
    }
    signal?.throwIfAborted();
    await (table === "errors" ? rows.addErrors(bytes) : rows.addVitals(bytes));
  });
  return out;
}

async function summarizeRawRumBeacons(
  source: RumRollupSource,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal?: AbortSignal,
): Promise<RumSummary> {
  const out = emptyRumSummary();
  const project = source.fetchRange
    ? {
        errors: projectedReader(source, BEACON_RAW_ERROR_COLUMNS, signal, { fromMs, toMs }, "rum"),
        vitals: projectedReader(source, BEACON_RAW_VITALS_COLUMNS, signal, { fromMs, toMs }, "rum"),
      }
    : null;
  await mapLimit([...files], RESIDUAL_READ_CONCURRENCY, async (file) => {
    const isError = file.key.includes("/client_errors/");
    const table = isError ? "errors" : "vitals";
    let bytes: ArrayBuffer;
    if (project && file.size > 0) {
      const projected = await project[table](file);
      if (projected.empty) return;
      bytes = (await projected.read()).bytes;
    } else {
      bytes = (await fetchLanes.run(rawLaneForBytes(file.size), () => source.fetchFile(file.key, signal, {
        identity: wholeFileIdentity(source.cacheScope, file, "rum"),
        expectedEtag: file.etag,
      }), signal)).bytes;
    }
    signal?.throwIfAborted();
    const { rows, columns } = await readColumns(
      bytes,
      isError ? BEACON_RAW_ERROR_COLUMNS : BEACON_RAW_VITALS_COLUMNS,
      true,
    );
    const tsCol = columns.get("timestamp");
    const metricCol = isError ? undefined : columns.get("metric_name");
    const reqIdCol = columns.get("req_id");
    const cidCol = columns.get("cid");
    for (let i = 0; i < rows; i++) {
      const ts = tsMs(tsCol?.[i]);
      if (ts === null || ts < fromMs || ts >= toMs) continue;
      if (!isError && metricCol?.[i] === "ttlb") continue;
      const bucket = getOrCreateBucket(out.buckets, Math.floor(ts / BUCKET_MS) * BUCKET_MS);
      if (isError) {
        out.errorsCount++;
        bucket.errorsCount++;
      } else {
        out.vitalsCount++;
        bucket.vitalsCount++;
      }
      const rawReqId = reqIdCol?.[i];
      const rawCid = cidCol?.[i];
      const reqId = typeof rawReqId === "string" ? rawReqId : "";
      const cid = typeof rawCid === "string" ? rawCid : "";
      const sec = Math.sign(ts / 1000) * Math.round(Math.abs(ts / 1000));
      const id = reqId || (cid ? `${cid}_${sec}` : "");
      if (!id) continue;
      let hll = bucket.beaconHlls.get("all");
      if (!hll) bucket.beaconHlls.set("all", (hll = new Hll()));
      hll.add(id);
    }
  });
  return out;
}

async function fetchRumDayWithoutDayBundle(
  fetchJson: RumRollupSource["fetchJson"],
  startMs: number,
  endMs: number,
  signal?: AbortSignal,
): Promise<Manifest> {
  const from = new Date(startMs).toISOString();
  const to = new Date(endMs).toISOString();
  const files = new Map<string, ManifestFile>();
  const seen = new Set<string>();
  let cursor: string | null = null;
  for (let page = 0; page < DAY_FALLBACK_MAX_PAGES; page++) {
    const params = new URLSearchParams({
      from,
      to,
      dataset: "rum",
      view: "summary",
      allow_day: "0",
    });
    if (cursor) params.set("cursor", cursor);
    const body = (await fetchJson(`/api/files?${params}`, signal)) as {
      files?: ManifestFile[];
      next_cursor?: string | null;
      complete?: boolean;
    } | null;
    signal?.throwIfAborted();
    if (!body || !Array.isArray(body.files)) return { files: [], complete: false };
    for (const file of body.files) files.set(file.key, file);
    if (!body.next_cursor) {
      return body.complete
        ? { files: [...files.values()], complete: true }
        : { files: [], complete: false };
    }
    if (seen.has(body.next_cursor)) return { files: [], complete: false };
    seen.add(body.next_cursor);
    cursor = body.next_cursor;
  }
  return { files: [], complete: false };
}

async function loadMergedRumSummary(
  source: RumRollupSource,
  params: RumQueryParams,
  options?: { rawManifest?: Manifest; beaconsOnly?: boolean },
): Promise<RumSummary | null> {
  const beaconsOnly = options?.beaconsOnly === true;
  if (!rumRollupEligible(params)) return null;
  const fromMs = parseEpochMs(params.start_time);
  const toMs = parseEpochMs(params.end_time);
  if (fromMs === null || toMs === null || !(toMs > fromMs)) return null;

  const listFrom = new Date(Math.floor(fromMs / 1000) * 1000).toISOString();
  const listTo = new Date(Math.ceil(toMs / 1000) * 1000).toISOString();
  let rawManifest: Manifest | null = options?.rawManifest?.complete ? options.rawManifest : null;
  let rawPromise: Promise<Manifest> | null = rawManifest ? Promise.resolve(rawManifest) : null;
  let rawController: AbortController | null = null;
  let rawUsed = false;
  const loadRaw = async (): Promise<Manifest> => {
    rawUsed = true;
    if (!rawPromise) {
      rawPromise = fetchManifest(source.fetchJson, listFrom, listTo, params.signal, "rum", "raw");
    }
    rawManifest = await rawPromise;
    return rawManifest;
  };
  const decoded = new Map<string, Promise<RumSummary | null>>();
  const rowsRead = new Set<string>();
  const rows: Promise<RumSummary>[] = [];
  const cutShort = new Set<string>();
  try {
    const nowMs = Date.now();
    const openHourStartMs = Math.floor(nowMs / HOUR_MS) * HOUR_MS;
    const overlapRaw =
      !rawManifest &&
      (fromMs % QUARTER_MS !== 0 || toMs % QUARTER_MS !== 0 || (fromMs <= nowMs && toMs > openHourStartMs));
    const summaryPromise = fetchManifest(source.fetchJson, listFrom, listTo, params.signal, "rum", "summary");
    if (overlapRaw) {
      rawController = new AbortController();
      const rawSignal = params.signal ? AbortSignal.any([params.signal, rawController.signal]) : rawController.signal;
      rawPromise = fetchManifest(source.fetchJson, listFrom, listTo, rawSignal, "rum", "raw");
      rawPromise.catch(() => {});
    }
    const summaries = await summaryPromise;
    if (!summaries.complete) return null;

    const summaryByKey = new Map(summaries.files.map((file) => [file.key, file]));
    const decode = ({ file }: WindowedFile) => {
      let summary = decoded.get(file.key);
      if (!summary) {
        summary = fetchLanes.run("summary", () => {
          params.signal?.throwIfAborted();
          return source.fetchFile(file.key, params.signal, {
            identity: wholeFileIdentity(source.cacheScope, file, "rum"),
            expectedEtag: file.etag,
          });
        }).then(({ bytes }) => decodeRumSummary(bytes, beaconsOnly ? { beaconsOnly: true } : undefined));
        decoded.set(file.key, summary);
      }
      return summary;
    };
    for (;;) {
      const available = [...summaryByKey.values()].filter((file) => !cutShort.has(file.key));
      const selected = selectRumSummaryFiles(available, fromMs, toMs);
      if (!selected) return null;
      if (!rawManifest && planBundleCoverage(available, fromMs, toMs).uncovered.length > 0) {
        const loadedRaw = await loadRaw();
        if (!loadedRaw.complete) return null;
      }
      const plan = rawManifest
        ? splitRumRange(rawManifest.files, selected, fromMs, toMs)
        : { summaries: selected, residual: [] as ManifestFile[] };
      if (!plan) return null;
      if (plan.summaries.length === 0) return plan.residual.length ? null : emptyRumSummary();
      if (plan.residual.reduce((sum, file) => sum + file.size, 0) > RESIDUAL_MAX_BYTES) return null;

      const unread = plan.residual.filter((file) => !rowsRead.has(file.key));
      if (unread.length) {
        for (const file of unread) rowsRead.add(file.key);
        const read = (beaconsOnly ? summarizeRawRumBeacons : summarizeRawRum)(source, unread, fromMs, toMs, params.signal);
        read.catch(() => {});
        rows.push(read);
      }
      const parts = await mapLimit([...plan.summaries], RUM_FETCH_CONCURRENCY, decode);
      if (parts.some((part) => part === null)) return null;
      // Legacy day bundles drop quieter 5-minute metrics at the cap; ask for that day's hour bundles before falling back to raw rows.
      const cut = beaconsOnly
        ? []
        : plan.summaries.filter(({ file }, i) => isDayBundleKey(file) && parts[i]!.metricsTruncated);
      if (!cut.length) return mergeRumSummaries([...(parts as RumSummary[]), ...(await Promise.all(rows))]);
      for (const { file } of cut) cutShort.add(file.key);
      await mapLimit(cut, RUM_FETCH_CONCURRENCY, async ({ file, start, end }) => {
        const dayListing = await fetchRumDayWithoutDayBundle(source.fetchJson, start, end, params.signal);
        const hasDayBundle = dayListing.files.some((f) => {
          if (f.key === file.key) return true;
          if (!isDayBundleKey(f)) return false;
          const win = fileWindow(f);
          return win !== null && win[0] < end && win[1] > start;
        });
        if (!dayListing.complete || hasDayBundle) return;
        const replacements = dayListing.files.filter((f) => {
          if (isDayBundleKey(f)) return false;
          const win = fileWindow(f);
          return win !== null && win[0] >= start && win[1] <= end;
        });
        if (!replacements.some(isHourBundleKey)) return;
        for (const replacement of replacements) summaryByKey.set(replacement.key, replacement);
      });
    }
  } catch (error) {
    params.signal?.throwIfAborted();
    if (!(error instanceof MissingCloudFileError)) throw error;
    console.warn(`fla: RUM summary ${error.key} is listed but missing; reading raw Parquet`);
    return null;
  } finally {
    if (!rawUsed) rawController?.abort();
  }
}

export async function queryRumFromRollup(
  source: RumRollupSource,
  params: RumQueryParams,
): Promise<ReturnType<typeof emptyRumAnalytics> | null> {
  const merged = await loadMergedRumSummary(source, params);
  if (!merged) return null;
  return rumAnalyticsFromSummary(merged);
}

export async function queryRumWireFromRollup(
  source: RumRollupSource,
  params: RumQueryParams,
  options?: { rawManifest?: Manifest },
): Promise<ReturnType<typeof rumWireFromSummary> | null> {
  const merged = await loadMergedRumSummary(source, params, options);
  if (!merged || merged.sampledUnweighted) return null;
  return rumWireFromSummary(merged, params);
}

/**
 * Computes per-UTC-day processed beacon counts from `rum_summary` `beacon` HLLs
 * (using projected raw reads only for uncovered spans). Returns null when summaries
 * are missing, incomplete, or predate `beacon` HLL rows so callers fall back to raw.
 * `acc.beacons` records every processed beacon regardless of `sample_rate`, matching
 * unweighted FOS Class A billing counts.
 */
export async function queryRumBeaconUsageFromRollup(
  source: RumRollupSource,
  params: RumQueryParams,
  classARate: number,
  options?: { rawManifest?: Manifest },
): Promise<RumUsageResult | null> {
  const merged = await loadMergedRumSummary(source, params, { ...options, beaconsOnly: true });
  if (!merged) return null;
  const byDate = new Map<string, number>();
  for (const [bucket5Ms, bucket] of merged.buckets) {
    if ((bucket.vitalsCount > 0 || bucket.errorsCount > 0) && !bucket.beaconHlls.has("all")) {
      return null;
    }
    if (!bucket.beaconHlls.has("all")) continue;
    const { beacons } = countBeacons(bucket, merged.buckets.get(bucket5Ms - BUCKET_MS));
    if (beacons <= 0) continue;
    const date = new Date(bucket5Ms).toISOString().slice(0, 10);
    byDate.set(date, (byDate.get(date) ?? 0) + beacons);
  }
  return formatRumUsageResult(byDate.entries(), params, classARate);
}
