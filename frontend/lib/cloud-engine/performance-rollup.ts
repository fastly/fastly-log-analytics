import type { PrefetchedRollupManifest, RollupAgg, RollupRejectedReason, RollupResult, RollupWaterfall } from "./dashboard/rollup-query";
import { allCacheOutcomesKnown, CACHE_V2_COLUMN, cacheOutcomesKnown, queryRollup, rollupGroup } from "./dashboard/rollup-query";
import { parseEpochMs } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import {
  aggregateWaterfallBuckets,
  comparePerfRankingRows,
  MIN_ASN_REQUESTS,
  MIN_URL_REQUESTS,
  PERF_TOP_N,
  resolveSortColumn,
  shapePerformanceAsnRows,
  shapePerfTopUrlRows,
  shapeWaterfall,
  waterfallBucketSeconds,
  type PerformanceAggregatesResponse,
  type PerfTtlDistItem,
  type PerfWaterfallTimePoint,
} from "./performance";
import { hasFilterValues, originStatusFilter, PERFORMANCE_ROLLUP_SECTIONS } from "./rollup-sections";
import { samplingMeta } from "./dashboard/summaries";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { loadAsnNames } from "./asn-names";
import { createPerformanceFilteredResidual, PERFORMANCE_RESIDUAL } from "./performance-residual";

export type PerformanceRollupBody = {
  start_time?: string | number | null;
  end_time?: string | number | null;
  filters?: unknown;
  custom_filters?: unknown;
  sections?: readonly string[] | null;
  sort_by?: string | null;
};

/** `buildTtlBucketCaseSql`'s buckets, in its `MIN(ttl)` order. */
const TTL_BUCKETS: [string, number][] = [["< 60s", 60], ["1m - 1h", 3600], ["1h - 1d", 86400], ["> 1d", Infinity]];

/** Exact pre-bucketed TTL distribution from `urls/ttl_bucket` (never top-K truncated). */
function ttlDistFromBuckets(rows: Map<string, RollupAgg>): PerfTtlDistItem[] {
  return TTL_BUCKETS.flatMap(([bucket]) => {
    const count = rows.get(bucket)?.requests ?? 0;
    return count > 0 ? [{ bucket, count }] : [];
  });
}

/** `buildPerfTtlDistSql` from the `all_fields` TTL counts; values `TRY_CAST(... AS DOUBLE)` drops are skipped. */
function ttlDist(counts: Map<string, number> | undefined): PerfTtlDistItem[] {
  const totals = new Map<string, number>();
  for (const [value, count] of counts ?? []) {
    const ttl = value.trim() === "" ? NaN : Number(value);
    if (Number.isNaN(ttl)) continue;
    const bucket = TTL_BUCKETS.find(([, below]) => ttl < below)?.[0] ?? "> 1d";
    totals.set(bucket, (totals.get(bucket) ?? 0) + count);
  }
  return TTL_BUCKETS.filter(([bucket]) => totals.has(bucket))
    .map(([bucket]) => ({ bucket, count: totals.get(bucket)! }));
}

/**
 * `buildPerfLatencyRankingSql` from the `urls` rows: requests and the average
 * count only rows with an elapsed, so both are exact; percentiles come from
 * the elapsed histogram and so does the ranking unless sorted by average.
 * Null when a summary predates the rows.
 */
function latencyRanking(result: RollupResult, key: "url" | "asn", minRequests: number, sortBy: string | null | undefined) {
  const rows = rollupGroup(result.rollup, "urls", key);
  if (!rows || !allCacheOutcomesKnown(rows.values())) return null;
  const sortColumn = resolveSortColumn(sortBy);
  const quantile = (agg: RollupAgg, q: number) => {
    const us = agg.hists.elapsed?.quantile(q);
    return us == null ? null : us / 1000;
  };
  return [...rows]
    .filter(([value, agg]) => value !== "" && agg.elapsedCount > minRequests)
    .map(([value, agg]) => ({
      [key]: value,
      req_count: agg.elapsedCount,
      avg_ms: agg.elapsedSum / agg.elapsedCount / 1000,
      p50_ms: quantile(agg, 0.5),
      p95_ms: quantile(agg, 0.95),
      p99_ms: quantile(agg, 0.99),
    } as Record<string, unknown>))
    .sort((a, b) => comparePerfRankingRows(a, b, sortColumn, key))
    .slice(0, PERF_TOP_N);
}

function shapeWaterfallTimeseries(
  series: ReadonlyMap<number, RollupWaterfall> | undefined,
  startTime?: string | number | null,
  endTime?: string | number | null,
): PerfWaterfallTimePoint[] {
  if (!series || series.size === 0) return [];
  const stepMs = Math.max(60, waterfallBucketSeconds(startTime, endTime)) * 1000;
  const rebucketed = new Map<number, Record<string, number>>();
  for (const [t, sums] of series) {
    if (!Number.isFinite(t) || sums.count <= 0) continue;
    const at = Math.floor(t / stepMs) * stepMs;
    let cur = rebucketed.get(at);
    if (!cur) {
      cur = {
        total_requests: 0,
        first_byte_requests: 0,
        last_byte_requests: 0,
        edge_processing_sum: 0,
        origin_wait_sum: 0,
        origin_download_sum: 0,
        client_download_sum: 0,
      };
      rebucketed.set(at, cur);
    }
    cur.total_requests += sums.count;
    cur.first_byte_requests += sums.firstByteCount;
    cur.last_byte_requests += sums.lastByteCount;
    cur.edge_processing_sum += sums.edgeProcessing;
    cur.origin_wait_sum += sums.originWait;
    cur.origin_download_sum += sums.originDownload;
    cur.client_download_sum += sums.clientDownload;
  }
  const rows = [...rebucketed.entries()]
    .sort(([a], [b]) => a - b)
    .map(([bucket_ms, sums]) => ({ bucket_ms, ...sums }));
  return aggregateWaterfallBuckets(rows).timeseries ?? [];
}

function performanceStatusFilter(body: PerformanceRollupBody): string | null {
  const statuses = originStatusFilter(body.filters, body.custom_filters);
  return statuses && statuses.length === 1 ? statuses[0] : null;
}

/** Whether summaries may answer this /performance read at all, before any range or listing is resolved. */
export function performanceRollupEligible(path: string, body: PerformanceRollupBody): boolean {
  if (!/^\/api\/performance(?:\/aggregates)?\/*$/.test(path)) return false;
  if (hasFilterValues(body.filters, body.custom_filters) && !performanceStatusFilter(body)) return false;
  if (!Array.isArray(body.sections) || body.sections.length === 0) return true;
  const servable = new Set<string>(PERFORMANCE_ROLLUP_SECTIONS);
  return body.sections.every((section) => servable.has(section));
}

/**
 * The requested /performance waterfall averages, TTL buckets, URL and network
 * rankings and scatter (currently returned empty) from merged summaries, shaped like
 * `executePerformanceAggregates`. Waterfall components average the rows with known
 * origin timing exactly; null (raw answers) when any summary row behind the waterfall
 * came from an older producer, whose sums can't be told apart. TTL buckets are exact: TTL counts every value
 * unless a summary cut TTLs to its top K, when the buckets are lower bounds.
 * Ranking percentiles are approximate, and their counts lower bounds when a
 * summary cut URLs or networks to its top K. Null when a summary predates the
 * ranking rows, or when an older producer wrote any `urls` row read.
 */
export function performanceAggregatesFromRollup(
  result: RollupResult,
  body: PerformanceRollupBody,
): (PerformanceAggregatesResponse & { rollup: NetworkRollupMeta; sampling?: { weighted: true; min_sample_prob: number } }) | null {
  const requested = Array.isArray(body.sections) && body.sections.length > 0
    ? body.sections
    : PERFORMANCE_ROLLUP_SECTIONS;
  const sections = new Set(requested);
  if (hasFilterValues(body.filters, body.custom_filters)) {
    const status = performanceStatusFilter(body);
    if (!status) return null;
    const projected = projectFilteredPerfRollup(result, status, sections);
    if (!projected) return null;
    return performanceAggregatesFromRollup(projected, { ...body, filters: undefined, custom_filters: undefined });
  }
  const sampling = samplingMeta(result.rollup.minSampleProb);
  const out: PerformanceAggregatesResponse = { _approx: Boolean(sampling.sampling) };
  const { waterfall, fields, truncated } = result.rollup;
  const approximate: string[] = [];
  const lowerBound: string[] = [];
  for (const [section, key, minRequests] of [
    ["top_urls", "url", MIN_URL_REQUESTS], ["top_asns", "asn", MIN_ASN_REQUESTS],
  ] as const) {
    if (!sections.has(section)) continue;
    const rows = latencyRanking(result, key, minRequests, body.sort_by);
    if (!rows) return null;
    if (section === "top_urls") out.top_urls = shapePerfTopUrlRows(rows);
    else out.top_asns = shapePerformanceAsnRows(rows);
    out._approx = true;
    approximate.push(`${section}.p50`, `${section}.p95`, `${section}.p99`);
    if (truncated.has(`urls/${key}`)) lowerBound.push(`${section}.requests`);
  }
  if (sections.has("waterfall")) {
    if (waterfall && !cacheOutcomesKnown(waterfall)) return null;
    const timeseries = shapeWaterfallTimeseries(result.rollup.waterfallSeries, body.start_time, body.end_time);
    out.waterfall = shapeWaterfall(
      waterfall && {
        total_requests: waterfall.count,
        first_byte_requests: waterfall.firstByteCount,
        last_byte_requests: waterfall.lastByteCount,
        edge_processing_sum: waterfall.edgeProcessing,
        origin_wait_sum: waterfall.originWait,
        origin_download_sum: waterfall.originDownload,
        client_download_sum: waterfall.clientDownload,
      },
      timeseries,
    );
  }
  let ttlFromBuckets = false;
  if (sections.has("ttl_dist")) {
    const exactTtl = rollupGroup(result.rollup, "urls", "ttl_bucket");
    if (exactTtl && !allCacheOutcomesKnown(exactTtl.values())) return null;
    if (exactTtl) {
      out.ttl_dist = ttlDistFromBuckets(exactTtl);
      ttlFromBuckets = true;
    } else {
      out.ttl_dist = ttlDist(fields.get("ttl"));
    }
  }
  if (sections.has("scatter")) {
    out.scatter = [];
  }
  return {
    ...out,
    ...sampling,
    rollup: {
      data_from: new Date(result.dataFromMs).toISOString(),
      data_through: new Date(result.dataThroughMs).toISOString(),
      approximate,
      lower_bound: sections.has("ttl_dist") && !ttlFromBuckets && truncated.has("all_fields/ttl")
        ? [...lowerBound, "ttl_dist"]
        : lowerBound,
    },
  };
}

/** The summary groups and columns /performance reads. */
export const PERFORMANCE_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "urls", "all_fields", "field_totals", "dim_totals"],
  columns: [
    "count", "requests", "elapsed_sum", "elapsed_count", "elapsed_hist", "waterfall_count", "edge_processing_sum",
    "origin_wait_sum", "origin_download_sum", "client_download_sum", "waterfall_first_byte_count",
    "waterfall_last_byte_count", CACHE_V2_COLUMN,
  ],
  only: {
    count: ["all_fields"],
    requests: ["overview", "urls"],
    elapsed_sum: ["urls"],
    elapsed_count: ["urls"],
    elapsed_hist: ["urls"],
    waterfall_count: ["overview"],
    waterfall_first_byte_count: ["overview"],
    waterfall_last_byte_count: ["overview"],
    [CACHE_V2_COLUMN]: ["overview", "urls"],
    edge_processing_sum: ["overview"],
    origin_wait_sum: ["overview"],
    origin_download_sum: ["overview"],
    client_download_sum: ["overview"],
  },
});

/** The summary groups and columns single-value `status`-filtered `/performance` reads. */
export const FILTERED_PERFORMANCE_SUMMARY_SPEC = defineSummarySpec({
  groups: ["filtered_perf", "filtered_perf_series", "dim_totals"],
  columns: [
    "requests",
    CACHE_V2_COLUMN,
    "elapsed_sum",
    "elapsed_count",
    "elapsed_hist",
    "waterfall_count",
    "waterfall_first_byte_count",
    "waterfall_last_byte_count",
    "edge_processing_sum",
    "origin_wait_sum",
    "origin_download_sum",
    "client_download_sum",
  ],
  only: {
    requests: ["filtered_perf", "filtered_perf_series"],
    [CACHE_V2_COLUMN]: ["filtered_perf", "filtered_perf_series"],
    elapsed_sum: ["filtered_perf"],
    elapsed_count: ["filtered_perf"],
    elapsed_hist: ["filtered_perf"],
    waterfall_count: ["filtered_perf", "filtered_perf_series"],
    waterfall_first_byte_count: ["filtered_perf", "filtered_perf_series"],
    waterfall_last_byte_count: ["filtered_perf", "filtered_perf_series"],
    edge_processing_sum: ["filtered_perf", "filtered_perf_series"],
    origin_wait_sum: ["filtered_perf", "filtered_perf_series"],
    origin_download_sum: ["filtered_perf", "filtered_perf_series"],
    client_download_sum: ["filtered_perf", "filtered_perf_series"],
  },
  fields: {
    filtered_perf: ["status:url", "status:asn", "status:ttl_bucket", "status:waterfall"],
    filtered_perf_series: ["status:waterfall"],
  },
  wholeBelowBytes: 512 * 1024,
  requiredGroups: ["filtered_perf"],
});

const FILTERED_PERF_SECTION_KEYS: Record<string, readonly string[]> = {
  top_urls: ["filtered_perf/status:url"],
  top_asns: ["filtered_perf/status:asn"],
  ttl_dist: ["filtered_perf/status:ttl_bucket"],
  waterfall: ["filtered_perf/status:waterfall", "filtered_perf_series/status:waterfall"],
};

const FILTERED_PERF_NO_OVERFLOW_KEYS = new Set([
  "filtered_perf/status:ttl_bucket",
  "filtered_perf/status:waterfall",
  "filtered_perf_series/status:waterfall",
]);

function decodeFilteredPairKey(rawKey: string, status: string): string | null | false {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawKey);
  } catch {
    return false;
  }
  if (!Array.isArray(parsed) || parsed.length !== 2 || typeof parsed[0] !== "string" || typeof parsed[1] !== "string") {
    return false;
  }
  return parsed[0] === status ? parsed[1] : null;
}

function requiredFilteredPerfKeys(sections: ReadonlySet<string>): string[] {
  const required: string[] = [];
  for (const section of sections) {
    const keys = FILTERED_PERF_SECTION_KEYS[section];
    if (keys) required.push(...keys);
  }
  return required;
}

function matchingFilteredPerfAggs(
  byKey: ReadonlyMap<string, RollupAgg> | undefined,
  status: string,
): RollupAgg[] | null {
  const matched: RollupAgg[] = [];
  for (const [rawKey, agg] of byKey ?? []) {
    const dim = decodeFilteredPairKey(rawKey, status);
    if (dim === false) return null;
    if (dim !== null) matched.push(agg);
  }
  return matched;
}

function projectFilteredPerfRollup(
  result: RollupResult,
  status: string,
  sections: ReadonlySet<string>,
): RollupResult | null {
  const required = requiredFilteredPerfKeys(sections);
  const needWaterfall = sections.has("waterfall");
  const { rollup } = result;
  if (required.length === 0) {
    return {
      rollup: {
        dims: new Map(),
        series: new Map(),
        seriesStepMs: rollup.seriesStepMs,
        fields: new Map(),
        truncated: new Set(),
      },
      dataFromMs: result.dataFromMs,
      dataThroughMs: result.dataThroughMs,
      missingRanges: result.missingRanges,
    };
  }
  if (rollup.loaded && (!rollup.loaded.has("filtered_perf") || (needWaterfall && !rollup.loaded.has("filtered_perf_series")))) {
    return null;
  }
  const sourcePresent = rollup.present;
  if (!sourcePresent?.size) return null;
  if (required.some((key) => !sourcePresent.has(key))) return null;
  if (required.some((key) => FILTERED_PERF_NO_OVERFLOW_KEYS.has(key) && rollup.truncated.has(key))) return null;
  // Status overflow truncates status:waterfall too, so reject top_urls/top_asns when status #17+ may have dropped.
  if ((sections.has("top_urls") || sections.has("top_asns")) && rollup.truncated.has("filtered_perf/status:waterfall")) {
    return null;
  }

  const urlsGroup = new Map<string, Map<string, RollupAgg>>();
  const present = new Set<string>();
  const truncated = new Set<string>();
  const projectGroup = (srcField: string, dstField: string): boolean => {
    const srcKey = `filtered_perf/${srcField}`;
    if (!sourcePresent.has(srcKey)) return true;
    const dstKey = `urls/${dstField}`;
    present.add(dstKey);
    if (rollup.truncated.has(srcKey)) truncated.add(dstKey);
    const target = new Map<string, RollupAgg>();
    urlsGroup.set(dstField, target);
    for (const [rawKey, agg] of rollup.filteredPerf?.get(srcField) ?? []) {
      const dim = decodeFilteredPairKey(rawKey, status);
      if (dim === false) return false;
      if (dim === null) continue;
      target.set(dim, agg);
    }
    return true;
  };

  if (sections.has("top_urls") && !projectGroup("status:url", "url")) return null;
  if (sections.has("top_asns") && !projectGroup("status:asn", "asn")) return null;
  if (sections.has("ttl_dist") && !projectGroup("status:ttl_bucket", "ttl_bucket")) return null;

  const overallKey = JSON.stringify([status, ""]);
  const waterfall = needWaterfall ? rollup.filteredPerfWaterfall?.get(overallKey) : undefined;
  const waterfallSeries = needWaterfall ? rollup.filteredPerfSeries?.get(overallKey) : undefined;

  return {
    rollup: {
      ...(rollup.minSampleProb !== undefined ? { minSampleProb: rollup.minSampleProb } : {}),
      ...(rollup.weightsExact !== undefined ? { weightsExact: rollup.weightsExact } : {}),
      dims: new Map(),
      series: new Map(),
      seriesStepMs: rollup.seriesStepMs,
      fields: new Map(),
      groups: new Map([["urls", urlsGroup]]),
      waterfall,
      waterfallSeries,
      truncated,
      present,
    },
    dataFromMs: result.dataFromMs,
    dataThroughMs: result.dataThroughMs,
    missingRanges: result.missingRanges,
  };
}

/**
 * Answers an unfiltered or single-value `status`-filtered Cloud /performance
 * read of the waterfall, TTL, ranking and scatter (empty) sections from v3 summaries,
 * or returns null when the raw scan must: unsupported filters, summaries
 * without the required rows, or a range the summaries don't cover (see `queryRollup`).
 */
export async function performanceFromRollup(
  path: string,
  body: PerformanceRollupBody,
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  spec?: SummarySpec | null,
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!performanceRollupEligible(path, body)) return null;
  const fromMs = parseEpochMs(body.start_time ?? undefined);
  const toMs = parseEpochMs(body.end_time ?? undefined);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  const requested = Array.isArray(body.sections) && body.sections.length > 0
    ? body.sections
    : PERFORMANCE_ROLLUP_SECTIONS;
  const sections = new Set(requested);
  const needAsns = sections.has("top_asns");
  const statusFilter = hasFilterValues(body.filters, body.custom_filters)
    ? performanceStatusFilter(body)
    : null;
  if (statusFilter !== null) {
    if (sections.size === 1 && sections.has("scatter")) {
      return {
        _approx: false,
        scatter: [],
        rollup: {
          data_from: new Date(fromMs).toISOString(),
          data_through: new Date(toMs).toISOString(),
          approximate: [],
          lower_bound: [],
        },
      };
    }
    const needWaterfall = sections.has("waterfall");
    const requiredKeys = requiredFilteredPerfKeys(sections);
    const overallKey = JSON.stringify([statusFilter, ""]);
    const effectiveSpec = spec === undefined ? FILTERED_PERFORMANCE_SUMMARY_SPEC : spec;
    const acceptPartId = `filtered-perf-v1:${statusFilter}:${[...sections].sort().join(",")}`;
    const warnedReasons = new Set<string>();
    const collectRejectionReasons = (part: RollupResult["rollup"]): string[] => {
      const reasons: string[] = [];
      if (!part.present?.size) reasons.push("present");
      const hasFilteredPerf = !part.loaded || part.loaded.has("filtered_perf");
      const hasFilteredPerfSeries = !part.loaded || part.loaded.has("filtered_perf_series");
      if (!hasFilteredPerf) reasons.push("loaded:filtered_perf");
      if (needWaterfall && !hasFilteredPerfSeries) reasons.push("loaded:filtered_perf_series");
      if (part.present?.size) {
        for (const key of requiredKeys) {
          if (!part.present.has(key)) reasons.push(`missing:${key}`);
          else if (FILTERED_PERF_NO_OVERFLOW_KEYS.has(key) && part.truncated.has(key)) {
            reasons.push(`truncated:${key}`);
          }
        }
        if (
          (sections.has("top_urls") || sections.has("top_asns")) &&
          part.truncated.has("filtered_perf/status:waterfall") &&
          !reasons.includes("truncated:filtered_perf/status:waterfall")
        ) {
          reasons.push("truncated:filtered_perf/status:waterfall");
        }
      }
      if (hasFilteredPerf) {
        const cacheChecked: Array<[string, string]> = [
          ["top_urls", "status:url"],
          ["top_asns", "status:asn"],
          ["ttl_dist", "status:ttl_bucket"],
        ];
        for (const [section, field] of cacheChecked) {
          if (!sections.has(section)) continue;
          const aggs = matchingFilteredPerfAggs(part.filteredPerf?.get(field), statusFilter);
          if (!aggs) reasons.push(`invalid_key:${field}`);
          else if (!allCacheOutcomesKnown(aggs)) reasons.push(`cache_unknown:${field}`);
        }
        if (needWaterfall) {
          const wf = part.filteredPerfWaterfall?.get(overallKey);
          if (wf && !cacheOutcomesKnown(wf)) reasons.push("cache_unknown:filtered_perf_waterfall");
        }
      }
      if (needWaterfall && hasFilteredPerfSeries) {
        for (const bw of part.filteredPerfSeries?.get(overallKey)?.values() ?? []) {
          if (!cacheOutcomesKnown(bw)) {
            reasons.push("cache_unknown:filtered_perf_series");
            break;
          }
        }
      }
      return reasons;
    };
    const acceptPart = (part: RollupResult["rollup"]) => {
      const reasons = collectRejectionReasons(part);
      if (reasons.length === 0) return true;
      const reasonKey = reasons.join(",");
      if (!warnedReasons.has(reasonKey) && warnedReasons.size < 5) {
        warnedReasons.add(reasonKey);
        console.warn(`fla: filtered_perf rejected part path=${path} reasons=${reasonKey}`);
      }
      return false;
    };
    const describeRejection = (part: RollupResult["rollup"]): RollupRejectedReason | null =>
      collectRejectionReasons(part).length > 0 ? "missing_parts" : null;
    const [result] = await Promise.all([
      queryRollup(source, {
        fromMs,
        toMs,
        signal,
        spec: effectiveSpec ?? undefined,
        residual: createPerformanceFilteredResidual(statusFilter),
        acceptPart,
        acceptPartId,
        describeRejection,
        rejectWithoutReplan: "all",
        ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
      }),
      needAsns ? loadAsnNames() : Promise.resolve(null),
    ]);
    return result ? performanceAggregatesFromRollup(result, body) : null;
  }
  const effectiveSpec = spec === undefined ? PERFORMANCE_SUMMARY_SPEC : spec;
  const acceptPartId = `perf-v2:${[...sections].sort().join(",")}`;
  const acceptPart = (part: RollupResult["rollup"]) => {
    if (sections.has("top_urls") && !allCacheOutcomesKnown(rollupGroup(part, "urls", "url")?.values())) return false;
    if (sections.has("top_asns") && !allCacheOutcomesKnown(rollupGroup(part, "urls", "asn")?.values())) return false;
    if (sections.has("ttl_dist") && !allCacheOutcomesKnown(rollupGroup(part, "urls", "ttl_bucket")?.values())) return false;
    if (sections.has("waterfall") && part.waterfall && !cacheOutcomesKnown(part.waterfall)) return false;
    return true;
  };
  const describeRejection = (part: RollupResult["rollup"]): RollupRejectedReason | null =>
    acceptPart(part) ? null : "missing_parts";
  const [result] = await Promise.all([
    queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: effectiveSpec ?? undefined,
      residual: PERFORMANCE_RESIDUAL,
      acceptPart,
      acceptPartId,
      describeRejection,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    }),
    needAsns ? loadAsnNames() : Promise.resolve(null),
  ]);
  return result ? performanceAggregatesFromRollup(result, body) : null;
}
