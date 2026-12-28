import { parquetMetadata } from "hyparquet";
import type { Histogram } from "./dashboard/histogram";
import { readColumns } from "./dashboard/parquet";
import type { PrefetchedRollupManifest, Rollup, RollupAgg, RollupPivotSlice, RollupResidual, RollupResult } from "./dashboard/rollup-query";
import { allCacheOutcomesKnown, CACHE_V2_COLUMN, cacheOutcomesKnown, DEFAULT_RESIDUAL_MAX_BYTES, queryRollup, rebucketSeries, rollupGroup, SHIELD_ROUTE_PROOF, sumAggs } from "./dashboard/rollup-query";
import { parquetKind, toFiniteNumber, type ParquetKind } from "./residual-primitives";
import { rangeSources } from "./source-coverage";
import { parseEpochMs, roundTo } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import {
  applyOriginCoverage,
  ORIGIN_SOURCES,
  emptyOriginAggregates,
  emptyOriginSummary,
  enrichShieldingRouteWithPopDistance,
  shapeOriginPathBreakdownRows,
  shapeOriginPopLatencyRows,
  shapeOriginSlowUrlsRows,
  shapeOriginSummaryRow,
  type OriginAggregatesResponse,
  type OriginIpHealthRow,
  type OriginIpHealthSection,
  type OriginPathBreakdownSection,
  type OriginPopLatencySection,
  type OriginSlowUrlsSection,
  type OriginStatusCodesSection,
  type OriginSummarySection,
  type OriginTimeseriesPoint,
  type OriginTimeseriesSection,
} from "./origin";
import { hasFilterValues, originRollupSections, originStatusFilter } from "./rollup-sections";
import { countsEqual, samplingMeta } from "./dashboard/summaries";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { createOriginFilteredResidual, ORIGIN_RESIDUAL } from "./origin-residual";

export type OriginRollupBody = {
  start_time?: string | number;
  end_time?: string | number;
  filters?: unknown;
  custom_filters?: unknown;
  bucket_minutes?: number;
  split_by_leg?: boolean;
  timeseries_metric?: string;
  timeseries_percentile?: string;
  ip_health_limit?: number;
  slow_urls_limit?: number;
  slow_urls_min_requests?: number;
  pop_latency_limit?: number;
  sections?: readonly string[] | null;
  active_log_field_ids?: readonly string[];
  edge_only?: boolean;
};

const PERCENTILES: Record<string, number> = { p50: 0.5, p95: 0.95, p99: 0.99 };

/**
 * The histogram that holds an origin IP's raw latency, `COALESCE(ottfb, ttfb * 1e6)`:
 * OTTFB when every row with a latency has one, client TTFB when none does. A mix
 * is in neither histogram, so it returns undefined and raw must answer.
 */
function latencyHistogram(agg: RollupAgg): Histogram | null | undefined {
  if (agg.latUsCount === 0) return null;
  const { ottfb, ttfb } = agg.hists;
  const ottfbCount = ottfb?.count() ?? 0;
  if (ottfbCount === agg.latUsCount) return ottfb;
  if (ottfbCount === 0 && (ttfb?.count() ?? 0) === agg.latUsCount) return ttfb;
  return undefined;
}

const ms = (h: Histogram | null, q: number) => {
  const us = h?.quantile(q);
  return us == null ? null : roundTo(us / 1000, 2);
};

/**
 * `queryOriginIpHealthWithFallback` from the `dims` origin IP rows. Requests
 * count rows with an origin status, as raw does, so a row is only served when
 * every row for that IP has one; error shares are exact; latency comes from the
 * IP's OTTFB or TTFB histogram. Undefined when a shown IP fails either check.
 */
function ipHealth(result: RollupResult, limit: number): OriginIpHealthSection | undefined {
  const all = [...result.rollup.dims.get("oip") ?? []]
    .filter(([oip]) => oip !== "" && oip !== "-")
    .map(([oip, agg]) => ({
      oip, agg,
      errorPct: agg.ostTotal ? roundTo((agg.ost5xx * 100) / agg.ostTotal, 1) : null,
      hist: latencyHistogram(agg),
    }));
  const kept = all.filter(({ agg }) => agg.ostTotal >= 10);
  const rows: OriginIpHealthRow[] = [];
  for (const { oip, agg, hist } of kept) {
    if (hist === undefined || !countsEqual(agg.ostTotal, agg.requests)) return undefined;
    rows.push({
      oip,
      requests: agg.ostTotal,
      p50_ms: ms(hist, 0.5),
      p95_ms: ms(hist, 0.95),
      error_pct: agg.ostTotal ? roundTo((agg.ost5xx * 100) / agg.ostTotal, 1) : null,
    });
  }
  const sorted = rows
    .sort((a, b) => (b.p95_ms ?? -Infinity) - (a.p95_ms ?? -Infinity) || b.requests - a.requests ||
      (a.oip < b.oip ? -1 : a.oip > b.oip ? 1 : 0))
    .slice(0, Math.max(1, Math.min(100, Math.trunc(limit))));
  return { has_data: sorted.length > 0, rows: sorted };
}

/**
 * `buildOriginStatusCodesSql` from the `all_fields` origin status counts (or
 * `pivot_totals`/`slice_fields` for an exact `status` include filter), which
 * skip null statuses as raw does; null when cut to a top K or lacking slices.
 */
function statusCodes(
  result: RollupResult,
  statusValues?: readonly string[] | null,
): OriginStatusCodesSection | null {
  let source: Iterable<[string, number]>;
  if (statusValues) {
    if (result.rollup.loaded && !result.rollup.loaded.has("pivot_totals")) return null;
    const pivot = result.rollup.slices?.get("status");
    if (!pivot || pivot.truncated) return null;
    const merged = new Map<string, number>();
    for (const statusValue of statusValues) {
      const slice = pivot.values.get(statusValue);
      if (!slice) continue;
      if (slice.truncated.has("ost")) return null;
      for (const [value, count] of slice.fields.get("ost") ?? []) {
        merged.set(value, (merged.get(value) ?? 0) + count);
      }
    }
    source = merged;
  } else {
    if (result.rollup.truncated.has("all_fields/ost")) return null;
    source = result.rollup.fields.get("ost") ?? [];
  }
  const counts = new Map<number, number>();
  for (const [value, count] of source) {
    const ost = Number(value);
    if (value === "" || !Number.isFinite(ost) || count <= 0) continue;
    const status = ost >= 100 && ost <= 599 ? ost : -1;
    counts.set(status, (counts.get(status) ?? 0) + count);
  }
  let total = 0;
  for (const count of counts.values()) total += count;
  const rows = [...counts]
    .sort((a, b) => b[1] - a[1] || a[0] - b[0])
    .map(([status, count]) => ({ status, count, pct: roundTo((count * 100) / total, 2) }));
  return { has_data: rows.length > 0, rows };
}

const clampLimit = (limit: number | undefined, fallback: number) =>
  Math.max(1, Math.min(100, Math.trunc(limit ?? fallback)));

const legValue = (leg: string) => leg === "true" ? true : leg === "false" ? false : null;

/**
 * `buildOriginSummarySql` from the overall `origin` row, which sums rows with an
 * origin latency as raw does: MISS and PASS counts and the 5xx share are exact,
 * percentiles come from histograms. Undefined when a summary predates the row,
 * or when the median CDN overhead falls among negative values, which a histogram
 * reads as its minimum, or when an older producer classified any of its rows.
 */
function originSummary(result: RollupResult): OriginSummarySection | undefined {
  const agg = rollupGroup(result.rollup, "origin", "overall")?.get("");
  if (agg === undefined) return result.rollup.present?.has("origin/overall") ? emptyOriginSummary() : undefined;
  if (!cacheOutcomesKnown(agg)) return undefined;
  const { ttfb, ottlb, overhead, obytes } = agg.hists;
  if (!ttfb?.count()) return emptyOriginSummary();
  const n = overhead?.count() ?? 0;
  if (overhead && overhead.min < 0 && Math.ceil(n / 2) <= overhead.under) return undefined;
  return shapeOriginSummaryRow({
    total_misses: agg.missRequests,
    total_passes: agg.passRequests,
    ottfb_p50_ms: ms(ttfb, 0.5),
    ottfb_p75_ms: ms(ttfb, 0.75),
    ottfb_p95_ms: ms(ttfb, 0.95),
    ottfb_p99_ms: ms(ttfb, 0.99),
    ottlb_p50_ms: ms(ottlb, 0.5),
    ottlb_p95_ms: ms(ottlb, 0.95),
    cdn_overhead_p50_ms: ms(overhead, 0.5),
    origin_error_rate: agg.ostTotal ? agg.ost5xx / agg.ostTotal : null,
    obytes_p50: obytes?.quantile(0.5) ?? null,
  });
}

/**
 * `queryOriginSlowUrlsWithFallback` from the `urls` rows: per URL, the origin
 * latency histogram counts the rows raw ranks, so requests are exact unless the
 * URLs were cut to a top K. Ranked by the histograms' p50.
 */
function slowUrls(result: RollupResult, body: OriginRollupBody): OriginSlowUrlsSection | null {
  const urls = rollupGroup(result.rollup, "urls", "url");
  if (!urls || !allCacheOutcomesKnown(urls.values())) return null;
  const all = [...urls].flatMap(([url, agg]) => {
    if (!url) return [];
    const requests = agg.hists.ttfb?.count() ?? 0;
    return requests ? [{ url, requests, hist: agg.hists.ttfb }] : [];
  });
  const min = Math.max(1, Math.trunc(body.slow_urls_min_requests ?? 50));
  const kept = all.filter((row) => row.requests >= min);
  const rows = kept
    .map((row) => ({ ...row, p50: row.hist!.quantile(0.5)! }))
    .sort((a, b) => b.p50 - a.p50 || b.requests - a.requests || (a.url < b.url ? -1 : a.url > b.url ? 1 : 0))
    .slice(0, clampLimit(body.slow_urls_limit, 20))
    .map(({ url, requests, hist }) => ({
      url, requests, p50_ms: ms(hist, 0.5), p95_ms: ms(hist, 0.95), p99_ms: ms(hist, 0.99),
    }));
  return shapeOriginSlowUrlsRows(rows);
}

/** `buildOriginPathBreakdownSql` from the `origin` rows per edge flag (true, false, then null). */
function pathBreakdown(result: RollupResult): OriginPathBreakdownSection | null {
  const legs = rollupGroup(result.rollup, "origin", "edge");
  if (!legs || !allCacheOutcomesKnown(legs.values())) return null;
  const rows = ["true", "false", ""].flatMap((leg) => {
    const agg = legs.get(leg);
    const hist = agg?.hists.ttfb ?? null;
    return agg?.requests ? [{ edge: legValue(leg), requests: agg.requests, p50_ms: ms(hist, 0.5), p95_ms: ms(hist, 0.95) }] : [];
  });
  return shapeOriginPathBreakdownRows(rows);
}

/** `buildOriginPopLatencySql` from the `origin` rows per POP, ranked by the histograms' p95. */
function popLatency(result: RollupResult, body: OriginRollupBody): OriginPopLatencySection | null {
  const pops = rollupGroup(result.rollup, "origin", "pop");
  if (!pops || !allCacheOutcomesKnown(pops.values())) return null;
  const rows = [...pops]
    .filter(([pop, agg]) => pop !== "" && agg.requests > 0)
    .map(([pop, agg]) => ({ pop, requests: agg.requests, p50_ms: ms(agg.hists.ttfb, 0.5), p95_ms: ms(agg.hists.ttfb, 0.95) }))
    .sort((a, b) => (b.p95_ms ?? -1) - (a.p95_ms ?? -1) || b.requests - a.requests || (a.pop < b.pop ? -1 : 1))
    .slice(0, clampLimit(body.pop_latency_limit, 30));
  const requiresGroupC = Array.isArray(body.active_log_field_ids)
    ? !body.active_log_field_ids.includes("edge")
    : false;
  return shapeOriginPopLatencyRows(rows, { requiresGroupC });
}

/** Whether the series bucket needs the per-minute `series1` rows: it doesn't tile 5 minutes. */
const minuteSeries = (body: OriginRollupBody) => (body.bucket_minutes ?? 5) % 5 !== 0;

/**
 * The origin TTFB latency series of `buildOriginTimeseriesSql` per bucket, and
 * per path leg when split, from the `series5` `origin` histograms (`series1`
 * for buckets that don't tile 5 minutes). OTTLB series return null so raw SQL
 * supplies exact miss counts conditioned on `ottlb IS NOT NULL`. Older
 * summaries lacking v2 cache classification on `origin` series rows also return
 * null; ones lacking only `miss_requests` leave those buckets' count null.
 */
function latencySeries(result: RollupResult, body: OriginRollupBody): OriginTimeseriesSection | null {
  const metric = body.timeseries_metric === "ttlb" ? "ttlb" : "ttfb";
  if (metric === "ttlb") return null;
  const percentile = body.timeseries_percentile ?? "p95";
  const bucketMinutes = body.bucket_minutes ?? 5;
  const group = minuteSeries(body) ? "series1" : "series5";
  if (!result.rollup.present?.has(`${group}/origin`)) return null;
  const rebucketed = rebucketSeries(result.rollup, "origin", bucketMinutes * 60_000, group);
  if (!rebucketed || ![...rebucketed.values()].every((buckets) => allCacheOutcomesKnown(buckets.values()))) return null;
  const q = PERCENTILES[percentile] ?? 0.95;
  const point = (t: number, agg: RollupAgg, leg?: string): OriginTimeseriesPoint[] => {
    const count = agg.hists.ttfb?.count() ?? 0;
    if (!count) return [];
    const p: OriginTimeseriesPoint = {
      time: new Date(t).toISOString(),
      miss_count: agg.missRequestsKnown ? agg.missRequests : null,
      value: ms(agg.hists.ttfb, q),
    };
    if (leg !== undefined) p.edge = legValue(leg);
    return [p];
  };
  const times = [...new Set([...rebucketed.values()].flatMap((buckets) => [...buckets.keys()]))].sort((a, b) => a - b);
  const series = times.flatMap((t) => body.split_by_leg
    ? ["true", "false", ""].flatMap((leg) => {
      const agg = rebucketed.get(leg)?.get(t);
      return agg ? point(t, agg, leg) : [];
    })
    : point(t, sumAggs([...rebucketed.values()].flatMap((buckets) => buckets.get(t) ?? []))));
  return { has_data: series.length > 0, series };
}

/** Whether summaries may answer this /origin read at all, before any range or listing is resolved. */
export function originRollupEligible(path: string, body: OriginRollupBody): boolean {
  if (path !== "/api/origin/aggregates") return false;
  if (!Array.isArray(body.sections) || body.sections.length === 0) return false;
  if (hasFilterValues(body.filters, body.custom_filters)) {
    const statusFilter = originStatusFilter(body.filters, body.custom_filters);
    if (!statusFilter) return false;
    if (statusFilter.length > 1) {
      return body.sections.every((section) => section === "status_codes");
    }
    const servable = new Set<string>(originRollupSections({
      metric: body.timeseries_metric ?? "ttfb",
      bucketMinutes: body.bucket_minutes ?? 5,
      splitByLeg: body.split_by_leg,
      filteredStatus: true,
    }));
    return body.sections.every((section) => servable.has(section));
  }
  const servable = new Set<string>(originRollupSections({
    metric: body.timeseries_metric ?? "ttfb",
    bucketMinutes: body.bucket_minutes ?? 5,
    splitByLeg: body.split_by_leg,
  }));
  return body.sections.every((section) => servable.has(section));
}

const APPROX_EXACT_NOTE = "Percentiles are estimated from summary histograms (≈). Counts are exact.";
const APPROX_LOWER_BOUND_NOTE =
  "Percentiles are estimated from summary histograms (≈). Request counts are lower bounds (≥): summaries keep only their busiest values.";
const APPROX_TIMESERIES_NOTE = "Percentiles are estimated from summary histograms (≈). Miss counts are exact.";

/**
 * The requested /origin aggregates sections from merged summaries, shaped like
 * `queryOriginAggregates`, or null when a section can't match raw (a summary
 * without its rows, a cut status list, a series bucket that doesn't tile; see
 * each section's reader). Counts and shares are exact unless a top K cut them;
 * percentiles come from histograms.
 */
export function originAggregatesFromRollup(
  result: RollupResult,
  body: OriginRollupBody,
): (OriginAggregatesResponse & { rollup: NetworkRollupMeta; sampling?: { weighted: true; min_sample_prob: number } }) | null {
  const sections = new Set(body.sections ?? []);
  const filtered = hasFilterValues(body.filters, body.custom_filters);
  const statusFilter = filtered ? originStatusFilter(body.filters, body.custom_filters) : null;
  if (filtered && !statusFilter) return null;
  if (statusFilter && statusFilter.length === 1) {
    if (sections.has("timeseries") && (body.split_by_leg || (body.bucket_minutes ?? 5) % 5 !== 0)) {
      return null;
    }
    const projected = projectFilteredOriginRollup(result, statusFilter[0], sections);
    if (projected) {
      return originAggregatesFromRollup(projected, { ...body, filters: undefined, custom_filters: undefined });
    }
    if ([...sections].some((section) => section !== "status_codes")) return null;
  } else if (statusFilter && [...sections].some((section) => section !== "status_codes")) {
    return null;
  }
  const out = emptyOriginAggregates();
  const approximate: string[] = [];
  const lowerBound: string[] = [];
  if (sections.has("ip_health")) {
    const section = ipHealth(result, body.ip_health_limit ?? 30);
    if (!section) return null;
    const truncatedIp = result.rollup.truncated.has("dims/oip");
    if (section.has_data) {
      out.ip_health = {
        ...section,
        _approx: true,
        _approx_note: truncatedIp ? APPROX_LOWER_BOUND_NOTE : APPROX_EXACT_NOTE,
      };
      approximate.push("ip_health.p50_ms", "ip_health.p95_ms");
      if (truncatedIp) {
        approximate.push("ip_health.error_pct");
        lowerBound.push("ip_health.requests");
      }
    } else {
      out.ip_health = section;
    }
  }
  if (sections.has("status_codes")) {
    const section = statusCodes(result, statusFilter);
    if (!section) return null;
    out.status_codes = section;
  }
  if (sections.has("timeseries")) {
    const section = latencySeries(result, body);
    if (!section) return null;
    if (section.has_data) {
      out.timeseries = { ...section, _approx: true, _approx_note: APPROX_TIMESERIES_NOTE };
      approximate.push("timeseries.value");
    } else {
      out.timeseries = section;
    }
  }
  if (sections.has("summary")) {
    const section = originSummary(result);
    if (!section) return null;
    if (section.has_data) {
      out.summary = { ...section, _approx: true, _approx_note: APPROX_EXACT_NOTE };
      approximate.push(
        "summary.ottfb_p50_ms", "summary.ottfb_p75_ms", "summary.ottfb_p95_ms", "summary.ottfb_p99_ms",
        "summary.ottlb_p50_ms", "summary.ottlb_p95_ms", "summary.cdn_overhead_p50_ms", "summary.obytes_p50",
      );
    } else {
      out.summary = section;
    }
  }
  if (sections.has("slow_urls")) {
    const section = slowUrls(result, body);
    if (!section) return null;
    const truncatedUrls = result.rollup.truncated.has("urls/url");
    if (section.has_data) {
      out.slow_urls = {
        ...section,
        _approx: true,
        _approx_note: truncatedUrls ? APPROX_LOWER_BOUND_NOTE : APPROX_EXACT_NOTE,
      };
      approximate.push("slow_urls.p50_ms", "slow_urls.p95_ms", "slow_urls.p99_ms");
      if (truncatedUrls) lowerBound.push("slow_urls.requests");
    } else {
      out.slow_urls = section;
    }
  }
  if (sections.has("path_breakdown")) {
    const section = pathBreakdown(result);
    if (!section) return null;
    if (section.has_data) {
      out.path_breakdown = { ...section, _approx: true, _approx_note: APPROX_EXACT_NOTE };
      approximate.push("path_breakdown.p50_ms", "path_breakdown.p95_ms");
    } else {
      out.path_breakdown = section;
    }
  }
  if (sections.has("pop_latency")) {
    const section = popLatency(result, body);
    if (!section) return null;
    const truncatedPops = result.rollup.truncated.has("origin/pop");
    if (section.has_data) {
      out.pop_latency = {
        ...section,
        _approx: true,
        _approx_note: truncatedPops ? APPROX_LOWER_BOUND_NOTE : APPROX_EXACT_NOTE,
      };
      approximate.push("pop_latency.p50_ms", "pop_latency.p95_ms");
      if (truncatedPops) lowerBound.push("pop_latency.requests");
    } else {
      out.pop_latency = section;
    }
  }
  applyOriginCoverage(out, field => result.rollup.present?.has(`ins_source/${field}`) === true, body);
  return {
    ...out,
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: {
      data_from: new Date(result.dataFromMs).toISOString(),
      data_through: new Date(result.dataThroughMs).toISOString(),
      approximate,
      lower_bound: lowerBound,
    },
  };
}

export function certifiedShieldRoutes(rollup: RollupResult["rollup"]) {
  if (!rollup.uncutGroups?.has(SHIELD_ROUTE_PROOF) || rollup.truncated.has("shield_routes/route")
    || !rollup.present?.has("series5/origin") || rollup.truncated.has("series5/origin")) return null;
  const routes = rollupGroup(rollup, "shield_routes", "route");
  if (!routes) return null;
  let matched = 0;
  for (const route of routes.values()) matched += route.requests;
  const shields = sumAggs(rollup.series.get("origin")?.get("false")?.values() ?? []).requests;
  return matched === shields ? routes : null;
}

export function unavailableShielding(
  options?: { active_log_field_ids?: readonly string[]; edge_only?: boolean },
) {
  const missing: string[] = [];
  if (!options?.edge_only && options?.active_log_field_ids) {
    const enabled = new Set(options.active_log_field_ids);
    for (const field of ["edge", "rid", "prid", "pop"]) if (!enabled.has(field)) missing.push(field);
    if (!enabled.has("ottfb") && !enabled.has("ttfb")) missing.push("ttfb");
  }
  if (!options?.edge_only && !missing.length) return null;
  return {
    has_data: false, requires_fields: missing, edge_only: Boolean(options?.edge_only),
    rows: [], total_routes: 0, truncated: false, error: false,
  };
}

export function shieldingFromRollup(
  result: RollupResult,
  limit = 50,
  options?: { active_log_field_ids?: readonly string[]; edge_only?: boolean },
) {
  const unavailable = unavailableShielding(options);
  if (unavailable) return unavailable;
  const routes = certifiedShieldRoutes(result.rollup);
  if (!routes) return null;
  return shapeShieldingRoutes(routes, limit);
}

export function shapeShieldingRoutes(
  routes: ReadonlyMap<string, RollupAgg>,
  limit: number,
) {
  const safeLimit = Math.max(1, Math.min(200, Math.trunc(limit)));
  const shaped = [...routes].map(([key, agg]) => {
    const [edge_pop, shield_pop] = JSON.parse(key) as [string, string];
    const h = agg.hists.overhead;
    return enrichShieldingRouteWithPopDistance({
      edge_pop,
      shield_pop,
      requests: agg.requests,
      p50_ms: ms(h, 0.5),
      p95_ms: ms(h, 0.95),
      p99_ms: ms(h, 0.99),
    });
  });
  const byReqs = [...shaped].sort((a, b) => b.requests - a.requests);
  const byP50 = [...shaped].sort(
    (a, b) => (b.p50_ms ?? -Infinity) - (a.p50_ms ?? -Infinity) || b.requests - a.requests,
  );
  const keep = new Set([...byReqs.slice(0, safeLimit), ...byP50.slice(0, safeLimit)]);
  const rows = byReqs.filter((r) => keep.has(r));
  const total_routes = routes.size;
  const truncated = total_routes > rows.length;
  return {
    has_data: rows.length > 0,
    requires_fields: [],
    edge_only: false,
    rows,
    total_routes,
    truncated,
    error: false,
    _approx: true as const,
    _approx_note: APPROX_EXACT_NOTE,
  };
}

const ORIGIN_COLUMNS = [
  "count", "requests", "ost_5xx_count", "ost_total_count", "lat_us_count", "miss_requests", "pass_requests",
  CACHE_V2_COLUMN, "ttfb_hist", "ottfb_hist", "ottlb_hist", "overhead_hist", "obytes_hist",
];
const ORIGIN_GROUPS = ["dims", "all_fields", "field_totals", "origin", "urls", "dim_totals", "ins_source"];
const ORIGIN_ONLY_BASE = {
  count: ["all_fields"],
  requests: ["dims", "origin", "urls"],
  ost_5xx_count: ["dims", "origin"],
  ost_total_count: ["dims", "origin"],
  lat_us_count: ["dims"],
  miss_requests: ["origin"],
  pass_requests: ["origin"],
  ottfb_hist: ["dims"],
  overhead_hist: ["origin"],
  obytes_hist: ["origin"],
};
const COMPLETE_SOURCE_PROOF = "!source_coverage:complete_v1";
const BOUNDED_CAPTURE_PROOF = "!capture:bounded_v1";
const ORIGIN_FIELDS_BASE = {
  ins_source: [...ORIGIN_SOURCES, COMPLETE_SOURCE_PROOF, BOUNDED_CAPTURE_PROOF],
  all_fields: ["ost"],
  dims: ["oip"],
  urls: ["url"],
};

/** The summary groups and columns unfiltered /origin reads. */
export const ORIGIN_SUMMARY_SPEC = defineSummarySpec({
  groups: [...ORIGIN_GROUPS, "series5"],
  columns: ORIGIN_COLUMNS,
  only: {
    ...ORIGIN_ONLY_BASE,
    requests: [...ORIGIN_ONLY_BASE.requests, "series5"],
    miss_requests: [...ORIGIN_ONLY_BASE.miss_requests, "series5"],
    [CACHE_V2_COLUMN]: ["origin", "urls", "series5"],
    ttfb_hist: ["dims", "origin", "urls", "series5"],
    ottlb_hist: ["origin"],
  },
  fields: {
    ...ORIGIN_FIELDS_BASE,
    series5: ["origin"],
  },
});

/** `ORIGIN_SUMMARY_SPEC` for a series whose bucket doesn't tile 5 minutes: per-minute rows instead. */
export const ORIGIN_MINUTE_SUMMARY_SPEC = defineSummarySpec({
  groups: [...ORIGIN_GROUPS, "series1"],
  columns: ORIGIN_COLUMNS,
  only: {
    ...ORIGIN_ONLY_BASE,
    requests: [...ORIGIN_ONLY_BASE.requests, "series1"],
    miss_requests: [...ORIGIN_ONLY_BASE.miss_requests, "series1"],
    [CACHE_V2_COLUMN]: ["origin", "urls", "series1"],
    ttfb_hist: ["dims", "origin", "urls", "series1"],
    ottlb_hist: ["origin"],
  },
  fields: {
    ...ORIGIN_FIELDS_BASE,
    series1: ["origin"],
  },
});

/** The summary groups and columns `status`-filtered `/origin` `status_codes` reads from `PIVOT_FIELDS` slices. */
export const ORIGIN_STATUS_SLICE_SPEC = defineSummarySpec({
  groups: ["pivot_totals", "slice_totals", "slice_fields", "dim_totals", "ins_source"],
  columns: ["count", "pivot", "pivot_value"],
  only: {
    count: ["pivot_totals", "slice_totals", "slice_fields"],
    pivot: ["pivot_totals", "slice_totals", "slice_fields"],
    pivot_value: ["slice_totals", "slice_fields"],
  },
  fields: {
    ins_source: ["ost", COMPLETE_SOURCE_PROOF, BOUNDED_CAPTURE_PROOF],
    slice_totals: ["ost"],
    slice_fields: ["ost"],
  },
});

/** The summary groups and columns single-value `status`-filtered `/origin` reads. */
export const FILTERED_ORIGIN_SUMMARY_SPEC = defineSummarySpec({
  groups: ["filtered_origin", "filtered_origin_series", "dim_totals", "ins_source"],
  columns: [
    "requests", "count", "ost_5xx_count", "ost_total_count", "miss_requests", "pass_requests",
    CACHE_V2_COLUMN, "ttfb_hist", "ottlb_hist", "overhead_hist", "obytes_hist",
  ],
  only: {
    requests: ["filtered_origin", "filtered_origin_series"],
    count: ["filtered_origin"],
    ost_5xx_count: ["filtered_origin"],
    ost_total_count: ["filtered_origin"],
    miss_requests: ["filtered_origin", "filtered_origin_series"],
    pass_requests: ["filtered_origin"],
    [CACHE_V2_COLUMN]: ["filtered_origin", "filtered_origin_series"],
    ttfb_hist: ["filtered_origin", "filtered_origin_series"],
    ottlb_hist: ["filtered_origin"],
    overhead_hist: ["filtered_origin"],
    obytes_hist: ["filtered_origin"],
  },
  fields: {
    ins_source: [...ORIGIN_SOURCES, COMPLETE_SOURCE_PROOF, BOUNDED_CAPTURE_PROOF],
    filtered_origin: [
      "status:overall", "status:edge", "status:pop", "status:oip", "status:url", "status:ost",
    ],
    filtered_origin_series: ["status:overall"],
  },
  wholeBelowBytes: 512 * 1024,
});

const FILTERED_ORIGIN_SECTION_KEYS: Record<string, string> = {
  summary: "filtered_origin/status:overall",
  path_breakdown: "filtered_origin/status:edge",
  pop_latency: "filtered_origin/status:pop",
  ip_health: "filtered_origin/status:oip",
  slow_urls: "filtered_origin/status:url",
  status_codes: "filtered_origin/status:ost",
  timeseries: "filtered_origin_series/status:overall",
};

const FILTERED_ORIGIN_NO_OVERFLOW_KEYS = new Set([
  "filtered_origin/status:overall",
  "filtered_origin/status:edge",
  "filtered_origin/status:ost",
  "filtered_origin_series/status:overall",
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

function requiredFilteredOriginKeys(sections: ReadonlySet<string>): string[] {
  const required: string[] = [];
  for (const section of sections) {
    const key = FILTERED_ORIGIN_SECTION_KEYS[section];
    if (key) required.push(key);
  }
  return required;
}

function matchingFilteredAggs(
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

function projectFilteredOriginRollup(
  result: RollupResult,
  status: string,
  sections: ReadonlySet<string>,
): RollupResult | null {
  const { rollup } = result;
  const needSeries = sections.has("timeseries");
  if (rollup.loaded && (!rollup.loaded.has("filtered_origin") || (needSeries && !rollup.loaded.has("filtered_origin_series")))) {
    return null;
  }
  const sourcePresent = rollup.present;
  if (!sourcePresent?.size) return null;
  const required = requiredFilteredOriginKeys(sections);
  if (required.some((key) => !sourcePresent.has(key))) return null;
  if (required.some((key) => FILTERED_ORIGIN_NO_OVERFLOW_KEYS.has(key) && rollup.truncated.has(key))) return null;

  const dims = new Map<string, Map<string, RollupAgg>>();
  const series = new Map<string, Map<string, Map<number, RollupAgg>>>();
  const fields = new Map<string, Map<string, number>>();
  const groups = new Map<string, Map<string, Map<string, RollupAgg>>>();
  const present = new Set<string>();
  const truncated = new Set<string>();

  for (const key of sourcePresent) {
    if (key.startsWith("ins_source/")) present.add(key);
  }

  const projectGroup = (srcField: string, dstGroup: string, dstField: string): boolean => {
    const srcKey = `filtered_origin/${srcField}`;
    if (!sourcePresent.has(srcKey)) return true;
    const dstKey = `${dstGroup}/${dstField}`;
    present.add(dstKey);
    if (rollup.truncated.has(srcKey)) truncated.add(dstKey);
    const groupFields = groups.get(dstGroup) ?? new Map<string, Map<string, RollupAgg>>();
    groups.set(dstGroup, groupFields);
    const target = new Map<string, RollupAgg>();
    groupFields.set(dstField, target);
    for (const [rawKey, agg] of rollup.filteredOrigin?.get(srcField) ?? []) {
      const dim = decodeFilteredPairKey(rawKey, status);
      if (dim === false) return false;
      if (dim === null) continue;
      const prev = target.get(dim);
      target.set(dim, prev ? sumAggs([prev, agg]) : agg);
    }
    return true;
  };

  if (!projectGroup("status:overall", "origin", "overall")) return null;
  if (!projectGroup("status:edge", "origin", "edge")) return null;
  if (!projectGroup("status:pop", "origin", "pop")) return null;
  if (!projectGroup("status:url", "urls", "url")) return null;

  if (sourcePresent.has("filtered_origin/status:oip")) {
    present.add("dims/oip");
    if (rollup.truncated.has("filtered_origin/status:oip")) truncated.add("dims/oip");
    const target = new Map<string, RollupAgg>();
    dims.set("oip", target);
    for (const [rawKey, agg] of rollup.filteredOrigin?.get("status:oip") ?? []) {
      const oip = decodeFilteredPairKey(rawKey, status);
      if (oip === false) return null;
      if (oip === null) continue;
      const prev = target.get(oip);
      const merged = prev ? sumAggs([prev, agg]) : agg;
      target.set(oip, merged);
    }
    // `filtered_origin/status:oip` stores COALESCE(ottfb, ttfb * 1e6) directly in ttfb_hist.
    for (const [oip, agg] of target) {
      target.set(oip, {
        ...agg,
        latUsCount: agg.hists.ttfb?.count() ?? 0,
        hists: { ...agg.hists, ottfb: null },
      });
    }
  }

  if (sourcePresent.has("filtered_origin/status:ost")) {
    present.add("all_fields/ost");
    if (rollup.truncated.has("filtered_origin/status:ost")) truncated.add("all_fields/ost");
    const target = new Map<string, number>();
    fields.set("ost", target);
    for (const [rawKey, agg] of rollup.filteredOrigin?.get("status:ost") ?? []) {
      const ostStr = decodeFilteredPairKey(rawKey, status);
      if (ostStr === false) return null;
      if (ostStr === null) continue;
      target.set(ostStr, (target.get(ostStr) ?? 0) + agg.count);
    }
  }

  if (needSeries && sourcePresent.has("filtered_origin_series/status:overall")) {
    present.add("series5/origin");
    if (rollup.truncated.has("filtered_origin_series/status:overall")) return null;
    const target = new Map<string, Map<number, RollupAgg>>();
    series.set("origin", target);
    for (const [rawKey, buckets] of rollup.filteredOriginSeries?.get("status:overall") ?? []) {
      const dim = decodeFilteredPairKey(rawKey, status);
      if (dim === false) return null;
      if (dim === null) continue;
      const dstBuckets = target.get(dim) ?? new Map<number, RollupAgg>();
      target.set(dim, dstBuckets);
      for (const [t, agg] of buckets) {
        const normalized: RollupAgg = {
          ...agg,
          missRequestsKnown: agg.missRequestsKnown === false || Number.isNaN(agg.missRequests) ? false : true,
        };
        const prev = dstBuckets.get(t);
        dstBuckets.set(t, prev ? sumAggs([prev, normalized]) : normalized);
      }
    }
  }

  return {
    rollup: {
      ...(rollup.minSampleProb !== undefined ? { minSampleProb: rollup.minSampleProb } : {}),
      ...(rollup.weightsExact !== undefined ? { weightsExact: rollup.weightsExact } : {}),
      dims,
      series,
      seriesStepMs: rollup.seriesStepMs,
      fields,
      groups,
      truncated,
      present,
    },
    dataFromMs: result.dataFromMs,
    dataThroughMs: result.dataThroughMs,
    missingRanges: result.missingRanges,
  };
}

/**
 * Answers a Cloud /origin aggregates or shielding-analysis read from
 * v3 summaries, or returns null when the raw scan must: unsupported filters, a
 * section or series option summaries don't hold, or a range they don't cover
 * (see `queryRollup`).
 */
const STATUS_SLICE_RESIDUAL_COLUMNS = ["timestamp", "status", "ost", "_fla_source_fields_v1"] as const;
const STATUS_SLICE_RESIDUAL_KEYS = new Set(["pivot_totals", "slice_totals", "slice_fields", "ins_source/ost"]);
const STATUS_SLICE_KIND_POLICY = { boolean: true, int32: true, float32: true } as const;

function createOriginStatusSliceResidual(statusFilter: readonly string[]): RollupResidual {
  const wanted = new Set(statusFilter);
  return {
    id: `origin-status-slice-residual-v1:${[...wanted].sort().join(",")}`,
    columns: STATUS_SLICE_RESIDUAL_COLUMNS,
    maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    keys: STATUS_SLICE_RESIDUAL_KEYS,
    accumulate(fromMs, toMs) {
      const coverage = rangeSources(["ost"]);
      const values = new Map<string, RollupPivotSlice>();
      let total = 0;
      return {
        async add(file) {
          const kinds = new Map<string, ParquetKind>(
            parquetMetadata(file).schema.slice(1).map((element) => [
              element.name,
              parquetKind(element, STATUS_SLICE_KIND_POLICY),
            ]),
          );
          if (kinds.get("timestamp") !== "ts") return;
          const { rows, columns } = await readColumns(file, STATUS_SLICE_RESIDUAL_COLUMNS.filter((name) => kinds.get(name)));
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = columns.get("timestamp") ?? empty;
          const statusCol = columns.get("status") ?? empty;
          const ostCol = columns.get("ost") ?? empty;
          const markers = columns.get("_fla_source_fields_v1") ?? empty;

          for (let i = 0; i < rows; i++) {
            const tsMs = toFiniteNumber(ts[i]);
            if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
            coverage.observe(markers[i]);

            const statusNum = toFiniteNumber(statusCol[i]);
            if (statusNum === null) continue;
            const statusKey = String(Math.trunc(statusNum));
            total += 1;
            if (!wanted.has(statusKey)) continue;

            let slice = values.get(statusKey);
            if (!slice) {
              slice = {
                buckets: [],
                fields: new Map([["ost", new Map<string, number>()]]),
                fieldTotals: new Map([["ost", 0]]),
                truncated: new Set(),
                ipSketch: null,
                total: 0,
              };
              values.set(statusKey, slice);
            }
            slice.total += 1;

            const ostNum = toFiniteNumber(ostCol[i]);
            if (ostNum === null) continue;
            const ostKey = String(Math.trunc(ostNum));
            const ostMap = slice.fields.get("ost")!;
            ostMap.set(ostKey, (ostMap.get(ostKey) ?? 0) + 1);
            slice.fieldTotals.set("ost", (slice.fieldTotals.get("ost") ?? 0) + 1);
          }
        },
        finish(): Rollup {
          return {
            dims: new Map(),
            series: new Map(),
            seriesStepMs: 300_000,
            fields: new Map(),
            truncated: new Set(),
            slices: new Map([["status", { total, truncated: false, values }]]),
            present: new Set([...coverage.keys()]),
          };
        },
      };
    },
  };
}

export async function originFromRollup(
  path: string,
  body: OriginRollupBody & { limit?: number },
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  /** Null reads whole files; undefined picks the unfiltered, minute, filtered, or status-slice spec. */
  spec?: SummarySpec | null,
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!originRollupEligible(path, body)) return null;
  const fromMs = parseEpochMs(body.start_time);
  const toMs = parseEpochMs(body.end_time);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  const sections = new Set(body.sections ?? []);
  const statusFilter = hasFilterValues(body.filters, body.custom_filters)
    ? originStatusFilter(body.filters, body.custom_filters)
    : null;
  if (statusFilter) {
    const statusCodesOnly = sections.size === 1 && sections.has("status_codes");
    if (statusFilter.length === 1) {
      const targetStatus = statusFilter[0];
      const needSeries = sections.has("timeseries");
      const bucketMs = needSeries ? (body.bucket_minutes ?? 5) * 60_000 : 0;
      const requiredKeys = requiredFilteredOriginKeys(sections);
      const effectiveSpec = spec === undefined ? FILTERED_ORIGIN_SUMMARY_SPEC : spec;
      const acceptPartId = `filtered-origin-v1:${targetStatus}:${[...sections].sort().join(",")}:${bucketMs}`;
      const acceptPart = (part: RollupResult["rollup"]) => {
        if (!part.present?.size) return false;
        if (part.loaded && (!part.loaded.has("filtered_origin") || (needSeries && !part.loaded.has("filtered_origin_series")))) {
          return false;
        }
        if (bucketMs && bucketMs % part.seriesStepMs !== 0) return false;
        for (const key of requiredKeys) {
          if (!part.present.has(key)) return false;
          if (FILTERED_ORIGIN_NO_OVERFLOW_KEYS.has(key) && part.truncated.has(key)) return false;
        }
        const hasProof =
          part.present.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) ||
          part.present.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) ||
          (statusCodesOnly
            ? part.present.has("ins_source/ost")
            : ORIGIN_SOURCES.some((field) => part.present?.has(`ins_source/${field}`) === true));
        if (!hasProof) return false;

        const cacheChecked: Array<[string, string]> = [
          ["summary", "status:overall"],
          ["slow_urls", "status:url"],
          ["path_breakdown", "status:edge"],
          ["pop_latency", "status:pop"],
        ];
        for (const [section, field] of cacheChecked) {
          if (!sections.has(section)) continue;
          const aggs = matchingFilteredAggs(part.filteredOrigin?.get(field), targetStatus);
          if (!aggs || !allCacheOutcomesKnown(aggs)) return false;
        }
        if (needSeries) {
          for (const [rawKey, buckets] of part.filteredOriginSeries?.get("status:overall") ?? []) {
            const dim = decodeFilteredPairKey(rawKey, targetStatus);
            if (dim === false) return false;
            if (dim !== null && !allCacheOutcomesKnown(buckets.values())) return false;
          }
        }
        return true;
      };
      const result = await queryRollup(source, {
        fromMs,
        toMs,
        signal,
        spec: effectiveSpec ?? undefined,
        residual: createOriginFilteredResidual(targetStatus),
        acceptPart,
        acceptPartId,
        rejectWithoutReplan: "all",
        ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
      });
      if (result) {
        const answer = originAggregatesFromRollup(result, body);
        if (answer) return answer;
      }
      if (!statusCodesOnly || spec !== undefined) return null;
    }

    const effectiveSpec = spec === undefined ? ORIGIN_STATUS_SLICE_SPEC : spec;
    const acceptPartId = `origin-v6-status:${statusFilter.join(",")}`;
    const acceptPart = (part: RollupResult["rollup"]) => {
      if (
        !part.present?.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) &&
        !part.present?.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) &&
        !part.present?.has("ins_source/ost")
      ) {
        return false;
      }
      if (part.loaded && !part.loaded.has("pivot_totals")) return false;
      const pivot = part.slices?.get("status");
      if (!pivot || pivot.truncated) return false;
      return statusFilter.every((value) => !pivot.values.get(value)?.truncated.has("ost"));
    };
    const result = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: effectiveSpec ?? undefined,
      residual: createOriginStatusSliceResidual(statusFilter),
      acceptPart,
      acceptPartId,
      rejectWithoutReplan: "all",
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    });
    if (!result) return null;
    return originAggregatesFromRollup(result, body);
  }
  const effectiveSpec = spec === undefined
    ? (body.sections?.includes("timeseries") && minuteSeries(body)
      ? ORIGIN_MINUTE_SUMMARY_SPEC
      : ORIGIN_SUMMARY_SPEC)
    : spec;
  const needSeriesOrigin = sections.has("timeseries");
  const seriesGroup = minuteSeries(body) ? "series1" : "series5";
  const bucketMs = sections.has("timeseries") ? (body.bucket_minutes ?? 5) * 60_000 : 0;
  const acceptPartId = `origin-v6:${[...sections].sort().join(",")}:${needSeriesOrigin ? seriesGroup : ""}:${bucketMs}`;
  const acceptPart = (part: RollupResult["rollup"]) => {
    if (bucketMs && seriesGroup === "series5" && bucketMs % part.seriesStepMs !== 0) return false;
    if (needSeriesOrigin && !part.present?.has(`${seriesGroup}/origin`)) return false;
    // Replan legacy or upgrade-stripped slices lacking bounded source capture claims.
    if (
      part.present?.size &&
      !part.present.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) &&
      !part.present.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) &&
      !ORIGIN_SOURCES.some((field) => part.present?.has(`ins_source/${field}`) === true)
    ) {
      return false;
    }
    if (sections.has("summary")) {
      const agg = rollupGroup(part, "origin", "overall")?.get("");
      if (agg && !cacheOutcomesKnown(agg)) return false;
    }
    if (sections.has("slow_urls") && !allCacheOutcomesKnown(rollupGroup(part, "urls", "url")?.values())) return false;
    if (sections.has("path_breakdown") && !allCacheOutcomesKnown(rollupGroup(part, "origin", "edge")?.values())) return false;
    if (sections.has("pop_latency") && !allCacheOutcomesKnown(rollupGroup(part, "origin", "pop")?.values())) return false;
    if (needSeriesOrigin) {
      const originSeries = seriesGroup === "series1" ? part.series1?.get("origin") : part.series.get("origin");
      if (originSeries && ![...originSeries.values()].every((buckets) => allCacheOutcomesKnown(buckets.values()))) {
        return false;
      }
    }
    return true;
  };
  const result = await queryRollup(source, {
    fromMs,
    toMs,
    signal,
    spec: effectiveSpec ?? undefined,
    residual: ORIGIN_RESIDUAL,
    acceptPart,
    acceptPartId,
    ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
  });
  if (!result) return null;
  return originAggregatesFromRollup(result, body);
}
