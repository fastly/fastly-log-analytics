import { UNSAMPLED_SOURCE_COVERAGE } from "./source-coverage";
import { abortError } from "./abort";
import { MissingCloudFileError } from "./dashboard/file-errors";
import type { PrefetchedRollupManifest, Rollup, RollupAgg, RollupResult, TimeInterval } from "./dashboard/rollup-query";
import {
  allCacheOutcomesKnown, CACHE_V2_COLUMN, createRollupTelemetryCollector, decodeCached, hasCachedSummaryRollup,
  mergeRollups, mergeTimeIntervals, perfNow, planBundleCoverage, planRollupParts, queryRollup, rebucketSeries, recordInterval,
  rollupCacheEpoch, rollupGroup, SHIELD_ROUTE_PROOF, snapshotTelemetry, sumAggs,
} from "./dashboard/rollup-query";
import {
  fetchManifest, fetchManifestWithSummaries, filesOverlapping, IncompleteManifestError, type FetchJson, type ManifestFile,
} from "./dashboard/manifest";
import { certifiedShieldRoutes, shieldingFromRollup, unavailableShielding } from "./origin-rollup";
import { cacheRatio, cacheRatioCounts } from "./cache-state";
import {
  asnTrendFromBuckets,
  computeGlobalHealthScoreFromLeaderboard,
  computeNetworkHealthScore,
  deduplicateMetroLeaderboard,
  emptyNetworkHealth,
  emptyNetworkQuality,
  emptyPopHealth,
  hasTcpRttField,
  isUnknownCity,
  medianRtt,
  missingTcpFieldsFromActiveIds,
  networkBundle,
  normalizeProtocolDistribution,
  parseEpochMs,
  parseMetroCode,
  pickWorstSignificant,
  popRtt,
  qualityProtocols,
  roundTo,
  rttMs,
  TCP_FIELDS,
  type MetroRow,
  type NetworkQualityParts,
  type NetworkQueryParams,
  type QualityPart,
} from "./network";
import { countsEqual, samplingMeta } from "./dashboard/summaries";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { createNetworkFilteredResidual, NETWORK_RESIDUAL, POP_HEALTH_RESIDUAL, SHIELDING_PREFLIGHT_RESIDUAL } from "./network-residual";
import { hasFilterValues, singleLowCardFilter } from "./rollup-sections";
import { formatAsnDisplayLabel, formatCityCountryLabel, loadAsnNames } from "./asn-names";
import { resolveCountryName } from "@/lib/format";

/**
 * How a response answered from v3 summaries differs from the raw scan: it
 * covers only whole raw windows from `data_from` through `data_through` (at most
 * one newer window is omitted), the `approximate` fields come from latency
 * histograms, and the `lower_bound` fields or tables count only the values a
 * summary kept in its top K.
 */
export type NetworkRollupMeta = {
  data_from: string;
  data_through: string;
  approximate: string[];
  lower_bound: string[];
};

const HEALTH_SECTIONS = new Set(["summary", "leaderboard", "metro_leaderboard", "heatmap", "buckets"]);
/** The city map's sections, from the `series5` `city` rows (summaries before them leave it to raw). */
const MAP_SECTIONS = new Set(["cities", "map_buckets"]);

const HEALTH_APPROXIMATE = [
  "median_rtt_ms", "p95_rtt_ms", "p95_rtt_us", "p99_rtt_us", "rtt_med_us", "rtt_med_ms", "health_score",
  "global_health_score", "health_score_now", "worst_asn", "worst_country",
];

const POP_APPROXIMATE = ["p50_rtt_us", "p95_ttfb_ms", "p50_ms", "p95_ms", "baseline_p50_ms", "is_elevated"];

/** Tables whose counts become lower bounds when the named summary group was cut to its top K. */
const TRUNCATION_BOUNDS: Record<string, string[]> = {
  "dims/asn": ["by_asn", "leaderboard"],
  "dims/country": ["by_country"],
  "series5/asn": ["heatmap"],
  "series5/city": ["cities", "map_buckets"],
  "series5/metro_city": ["metro_leaderboard"],
  "quality/asn": ["by_asn"],
  "quality/region": ["by_region"],
};

const lowerBounds = (rollup: RollupResult["rollup"]) =>
  [...new Set([...rollup.truncated].flatMap((group) => TRUNCATION_BOUNDS[group] ?? []))];

/**
 * True when every requested /network-health section can come from summaries:
 * the core sections and the city map (for every ASN; one map ASN needs rows).
 * Standalone shielding can reuse certified cross-shard joins.
 */
export function canServeHealthFromRollup(sections: readonly string[] | undefined, mapAsn?: string): boolean {
  return Boolean(sections?.length) && sections!.every((section) =>
    HEALTH_SECTIONS.has(section) ||
    (MAP_SECTIONS.has(section) && (!mapAsn || mapAsn === "all")) ||
    (section === "shielding_analysis" && (!mapAsn || mapAsn === "all")));
}

function meta(result: RollupResult, approximate: string[], lowerBound: string[]): NetworkRollupMeta {
  return {
    data_from: new Date(result.dataFromMs).toISOString(),
    data_through: new Date(result.dataThroughMs).toISOString(),
    approximate,
    lower_bound: lowerBound,
  };
}

type Stats = {
  reqs: number;
  avgRttUs: number | null;
  medRttUs: number | null;
  p95RttUs: number | null;
  p99RttUs: number | null;
  p10RttUs: number | null;
  avgPloss: number | null;
  errorPct: number;
};

function stats(agg: RollupAgg): Stats {
  const rtt = agg.hists.rtt;
  return {
    reqs: agg.requests,
    avgRttUs: agg.rttCount ? agg.rttSum / agg.rttCount : null,
    medRttUs: rtt?.quantile(0.5) ?? null,
    p95RttUs: rtt?.quantile(0.95) ?? null,
    p99RttUs: rtt?.quantile(0.99) ?? null,
    p10RttUs: rtt?.quantile(0.1) ?? null,
    avgPloss: agg.plossCount ? agg.plossSum / agg.plossCount : null,
    errorPct: agg.requests ? (agg.status5xx * 100) / agg.requests : 0,
  };
}

/** The raw path's per-group fields (see `queryNetworkHealth`), from one aggregate. */
function scored(s: Stats) {
  const rttMedUs = s.medRttUs;
  const ploss = s.avgPloss ?? 0;
  return {
    reqs: s.reqs,
    ...medianRtt(rttMedUs),
    p95_rtt_us: s.p95RttUs == null ? null : roundTo(s.p95RttUs, 1),
    p99_rtt_us: s.p99RttUs == null ? null : roundTo(s.p99RttUs, 1),
    avg_ploss: roundTo(ploss, 4),
    avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
    error_pct: roundTo(s.errorPct, 2),
    health_score: rttMedUs == null ? null : computeNetworkHealthScore(
      rttMedUs, Math.max(1, s.p10RttUs ?? rttMedUs), ploss, s.errorPct,
    ),
  };
}

function ranked(values: Iterable<[string, RollupAgg]> | undefined, limit: number): [string, RollupAgg][] {
  return [...values ?? []]
    .sort((a, b) => b[1].requests - a[1].requests || a[0].localeCompare(b[0]))
    .slice(0, limit);
}

/** TCP fields missing from active log field settings, falling back to summary observation in isolated tests. */
function missingTcpFields(all: RollupAgg, activeLogFieldIds?: readonly string[]): string[] {
  if (Array.isArray(activeLogFieldIds)) {
    return missingTcpFieldsFromActiveIds(new Set(activeLogFieldIds));
  }
  const seen: Record<string, boolean> = {
    client_rtt_us: all.rttCount > 0,
    client_tcpi_rtt: all.rttCount > 0,
    client_ploss: all.plossCount > 0,
    client_cwnd: all.cwndCount > 0,
    client_tcpi_rttvar: all.rttvarCount > 0,
  };
  return TCP_FIELDS.filter((field) => seen[field] === false);
}

/**
 * The /network-health core sections (summary, country, ASN and metro tables,
 * leaderboard and ASN heatmap) from merged summaries, shaped like
 * `queryNetworkHealth`. Counts, bytes, average RTT, loss and 5xx shares are
 * exact; RTT percentiles and health scores come from histograms. Returns null
 * when the heatmap bucket is not a whole number of the summaries' steps.
 */
export function networkHealthFromRollup(
  result: RollupResult,
  params: Pick<NetworkQueryParams, "bucket_seconds" | "top_n" | "active_log_field_ids">,
) {
  const { rollup } = result;
  const bucketMs = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const topN = Math.max(1, Math.min(100, Math.floor(params.top_n ?? 30)));
  const overall = rebucketSeries(rollup, "overall", bucketMs);
  const asnSeries = rebucketSeries(rollup, "asn", bucketMs);
  if (!overall || !asnSeries) return null;
  const rollupMeta = meta(result, HEALTH_APPROXIMATE, lowerBounds(rollup));
  const missing = missingTcpFields(sumAggs(rollup.dims.get("country")?.values() ?? []), params.active_log_field_ids);
  const total = stats(sumAggs(overall.get("")?.values() ?? []));
  if (total.reqs === 0) return { ...emptyNetworkHealth(missing), ...samplingMeta(result.rollup.minSampleProb), rollup: rollupMeta };

  const by_country = ranked(rollup.dims.get("country"), 100).map(([country, agg]) => {
    const row = scored(stats(agg));
    return { country, ...row, total_reqs: row.reqs };
  });
  const by_asn = ranked(rollup.dims.get("asn"), 100)
    .filter(([asn]) => Number(asn) > 0)
    .map(([asn, agg]) => {
      const { avg_ploss_pct: _pct, ...row } = scored(stats(agg));
      return { asn: Number(asn), as_name: formatAsnDisplayLabel(asn, agg.label), ...row };
    });
  // A map cell's label is the minimum observed CBSA, not proof every request had one.
  const metroCities = new Map<string, RollupAgg>();
  for (const [key, buckets] of rollup.series.get("metro_city") ?? []) {
    metroCities.set(key, sumAggs(buckets.values()));
  }
  const metros = ranked(metroCities, 400).map(([key, agg]): MetroRow => {
    const [country, city] = JSON.parse(key) as [string, string];
    const row = scored(stats(agg));
    return { city, country, raw_city: city, region: "", ...row, total_reqs: row.reqs };
  });
  const metro_leaderboard = deduplicateMetroLeaderboard(metros).map((row) => ({
    ...row,
    city: formatCityCountryLabel(String(row.raw_city ?? row.city ?? ""), String(row.country ?? "")),
  }));

  const buckets = [...overall.get("")?.keys() ?? []].sort((a, b) => a - b);
  const bucketIndexes = new Map(buckets.map((t, index) => [t, index]));
  const heatmap = [...asnSeries]
    .filter(([asn]) => Number(asn) > 0)
    .map(([asn, cells]) => ({
    asn: Number(asn),
    label: formatAsnDisplayLabel(asn),
    total_reqs: sumAggs(cells.values()).requests,
    buckets: [...cells].sort((a, b) => a[0] - b[0]).map(([t, agg]) => {
      const s = stats(agg);
      return {
        reqs: s.reqs,
        rtt_med_us: s.medRttUs,
        avg_ploss: s.avgPloss,
        error_pct: s.errorPct,
        health_score: s.medRttUs == null ? null : computeNetworkHealthScore(
          s.medRttUs, Math.max(1, s.p10RttUs ?? 0), s.avgPloss ?? 0, s.errorPct,
        ),
        bucket: new Date(t).toISOString(),
        bucket_idx: bucketIndexes.get(t),
      };
    }),
  })).sort((a, b) => b.total_reqs - a.total_reqs).slice(0, topN);

  const medRttUs = total.medRttUs;
  const avgPloss = total.avgPloss ?? 0;
  const healthScore = medRttUs == null ? null : computeNetworkHealthScore(
    medRttUs, Math.max(1, total.p10RttUs ?? medRttUs), avgPloss, total.errorPct,
  );
  const heatmapByAsn = new Map(heatmap.map((entry) => [entry.asn, entry.buckets]));
  const leaderboard = by_asn.slice(0, topN).map((row) => ({
    ...row, label: row.as_name, total_reqs: row.reqs,
    health_score_now: row.health_score,
    ...asnTrendFromBuckets(heatmapByAsn.get(row.asn), buckets.length, bucketMs / 1000, row.health_score),
  }));
  const worstAsn = pickWorstSignificant(
    leaderboard,
    total.reqs,
    (row) => row.as_name,
    (row) => row.asn,
  );
  const worstCountry = pickWorstSignificant(
    by_country,
    total.reqs,
    (row) => resolveCountryName(row.country),
    (row) => row.country,
  );

  return {
    available: true,
    has_data: true,
    buckets: buckets.map((t) => new Date(t).toISOString()),
    cities: [] as { name: string; lat: number | null; lon: number | null }[],
    map_buckets: [] as Record<string, unknown>[],
    heatmap,
    shielding_analysis: undefined,
    has_metro: metro_leaderboard.length > 0,
    leaderboard,
    summary: {
      total_requests: total.reqs,
      total_reqs: total.reqs,
      global_health_score: computeGlobalHealthScoreFromLeaderboard(leaderboard),
      worst_asn: worstAsn ? { label: worstAsn.as_name, score: worstAsn.health_score } : null,
      worst_country: worstCountry ? { label: resolveCountryName(worstCountry.country), score: worstCountry.health_score } : null,
      avg_rtt_ms: total.avgRttUs == null ? null : roundTo(total.avgRttUs / 1000, 2),
      median_rtt_ms: rttMs(medRttUs),
      p95_rtt_ms: rttMs(total.p95RttUs),
      avg_ploss_pct: roundTo(avgPloss <= 1 ? avgPloss * 100 : avgPloss, 2),
      health_score: healthScore,
    },
    timeseries: [] as Record<string, unknown>[],
    by_country,
    by_asn,
    metro_leaderboard,
    missing_tcp_fields: missing,
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: rollupMeta,
  };
}

/**
 * The /network-health city map (`buckets`, `cities`, `map_buckets`) from the
 * `series5` `city` rows, shaped like `queryNetworkBuckets`: counts, loss and 5xx
 * shares are exact, coordinates are each cell's average, and RTT medians and
 * health scores come from histograms. Cities beyond the summaries' top K are
 * absent. Null when a summary predates the rows or the bucket is not a whole
 * number of the summaries' steps.
 */
export function mapFromRollup(result: RollupResult, params: Pick<NetworkQueryParams, "bucket_seconds">) {
  const { rollup } = result;
  if (!rollup.present?.has("series5/city")) return null;
  const bucketMs = Math.max(1, Math.min(14400, Math.floor(params.bucket_seconds ?? 300))) * 1000;
  const overall = rebucketSeries(rollup, "overall", bucketMs);
  const series = rebucketSeries(rollup, "city", bucketMs);
  if (!overall || !series) return null;
  const buckets = [...overall.get("")?.keys() ?? []].sort((a, b) => a - b);
  const bucketIndexes = new Map(buckets.map((t, index) => [t, index]));
  const cells = [...series].flatMap(([key, values]) => [...values].map(([t, agg]) => ({ key, t, agg })))
    .filter((cell) => cell.agg.requests > 0)
    .sort((a, b) => a.t - b.t || b.agg.requests - a.agg.requests || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  const cities: { name: string; lat: number | null; lon: number | null }[] = [];
  const cityIndexes = new Map<string, number>();
  const mapBuckets = new Map<number, { bucket: string; bucket_idx: number; cities: Record<string, unknown>[] }>();
  for (const { key, t, agg } of cells) {
    const [country, city] = JSON.parse(key) as [string | null, string];
    if (isUnknownCity(city)) continue;
    if (!cityIndexes.has(key)) {
      cityIndexes.set(key, cities.length);
      const geo = (sum: number) => (agg.geoCount ? sum / agg.geoCount : null);
      cities.push({ name: city, lat: geo(agg.latSum), lon: geo(agg.lonSum) });
    }
    const s = stats(agg);
    const entry = mapBuckets.get(t) ??
      { bucket: new Date(t).toISOString(), bucket_idx: bucketIndexes.get(t) ?? buckets.length, cities: [] };
    entry.cities.push({
      reqs: s.reqs,
      rtt_med_us: s.medRttUs,
      avg_ploss: s.avgPloss,
      error_pct: s.errorPct,
      health_score: s.medRttUs == null ? null : computeNetworkHealthScore(
        s.medRttUs, Math.max(1, s.p10RttUs ?? 0), s.avgPloss ?? 0, s.errorPct,
      ),
      city_idx: cityIndexes.get(key),
      country,
      metro_code: parseMetroCode(agg.label),
    });
    mapBuckets.set(t, entry);
  }
  return {
    buckets: buckets.map((t) => new Date(t).toISOString()),
    cities,
    map_buckets: [...mapBuckets.values()],
  };
}

function metroNeedsRawFallback(rollup: RollupResult["rollup"]): boolean {
  if (rollup.present?.has("series5/metro_city")) return false;
  if (!rollup.present?.has("series5/city") || rollup.truncated.has("series5/city")) return true;
  for (const buckets of rollup.series.get("city")?.values() ?? []) {
    for (const cell of buckets.values()) if (parseMetroCode(cell.label) != null) return true;
  }
  return false;
}

function missingMixedNetworkKeys(
  result: RollupResult,
  path: string,
  params: NetworkQueryParams,
): string[] {
  const missing = result.missingRanges;
  if (!missing?.size) return [];
  const present = result.rollup.present;
  const sections = params.sections ?? [];
  const needed = new Set<string>();
  const addIfMixed = (key: string) => {
    if (!present?.has(key) && missing.has(key)) needed.add(key);
  };
  if (sections.includes("metro_leaderboard") && metroNeedsRawFallback(result.rollup)) {
    addIfMixed("series5/metro_city");
  }
  if (sections.some((section) => MAP_SECTIONS.has(section))) {
    addIfMixed("series5/city");
  }
  if (path === "/api/network/bundle") {
    if (sections.includes("transport")) {
      addIfMixed("transport/overall");
      addIfMixed("transport/proto");
    }
    if (sections.includes("quality")) {
      addIfMixed("quality/overall");
      addIfMixed("quality/region");
      addIfMixed("quality/asn");
    }
  }
  return [...needed].sort();
}

function healthFromRollup(result: RollupResult, params: NetworkQueryParams) {
  const sections = params.sections ?? [];
  if (sections.includes("metro_leaderboard") && metroNeedsRawFallback(result.rollup)) return null;
  const wantsMap = sections.some((section) => MAP_SECTIONS.has(section));
  const wantsCore = sections.some((section) => HEALTH_SECTIONS.has(section) && section !== "buckets");
  const wantsShielding = sections.includes("shielding_analysis");
  let shieldingAnalysis: {
    has_data: boolean;
    requires_fields: string[];
    edge_only: boolean;
    rows: unknown[];
    total_routes: number;
    truncated: boolean;
    error: boolean;
  } | undefined;
  if (wantsShielding) {
    const hasNoPridProof =
      result.rollup.present?.has("ins_source/!prid:none_v1") === true &&
      !result.rollup.groups?.get("shield_routes")?.get("route")?.size;
    if (
      !hasNoPridProof &&
      (!result.rollup.present?.has("series5/origin") ||
        result.rollup.truncated.has("series5/origin") ||
        sumAggs(result.rollup.series.get("origin")?.get("false")?.values() ?? []).requests > 0)
    ) {
      return null;
    }
    shieldingAnalysis = {
      has_data: false,
      requires_fields: [],
      edge_only: Boolean((params as { edge_only?: boolean }).edge_only),
      rows: [],
      total_routes: 0,
      truncated: false,
      error: false,
    };
  }
  const map = wantsMap ? mapFromRollup(result, params) : null;
  if (wantsMap && !map) return null;
  if (!wantsCore) {
    const missing = missingTcpFields(sumAggs(result.rollup.dims.get("country")?.values() ?? []), params.active_log_field_ids);
    return {
      ...emptyNetworkHealth(missing),
      has_data: Boolean(map?.buckets.length),
      ...(map ?? {}),
      ...(shieldingAnalysis ? { shielding_analysis: shieldingAnalysis } : {}),
      ...samplingMeta(result.rollup.minSampleProb),
      rollup: meta(result, map ? HEALTH_APPROXIMATE : [], map ? lowerBounds(result.rollup) : []),
    };
  }
  const core = networkHealthFromRollup(result, params);
  if (!core) return null;
  return {
    ...core,
    ...(map ? { cities: map.cities, map_buckets: map.map_buckets } : {}),
    ...(shieldingAnalysis ? { shielding_analysis: shieldingAnalysis } : {}),
  };
}

const QUALITY_APPROXIMATE = ["scatter"];
const SCATTER_LIMIT = 2000;

/** /network-quality parts a summary answer lacked, which a raw read of only those must fill in. */
export type NetworkPartial = {
  network_partial: true;
  answer: QualityAnswer;
  residual: {
    quality_parts: QualityPart[];
    quality_asns?: number[];
    /** The summaries' own range, so raw and summary figures cover the same rows. */
    start_time: string;
    end_time: string;
  };
};

export function isNetworkPartial(value: unknown): value is NetworkPartial {
  return typeof value === "object" && value !== null && (value as { network_partial?: unknown }).network_partial === true;
}

const avg = (sum: number, count: number) => (count ? sum / count : null);

type QualityAnswer = NonNullable<ReturnType<typeof qualityAnswer>>["answer"];

function qualityAnswer(
  result: RollupResult,
  regionCountry: string,
  rollupMeta: NetworkRollupMeta,
  activeLogFieldIds?: readonly string[],
) {
  const { rollup } = result;
  const total = sumAggs(rollup.series.get("overall")?.get("")?.values() ?? []);
  const all = sumAggs(rollup.dims.get("country")?.values() ?? []);
  const missing = missingTcpFields(all, activeLogFieldIds);
  const overall = rollupGroup(rollup, "quality", "overall");
  const regions = rollupGroup(rollup, "quality", "region");
  const asnClient = rollupGroup(rollup, "quality", "asn");
  const missingParts: QualityPart[] = [
    ...overall ? [] : ["throughput" as const],
    ...regions ? [] : ["region" as const],
    ...asnClient ? [] : ["asn_client" as const],
  ];
  const popsCut = rollup.truncated.has("dims/pop");
  if (total.requests === 0) return null;

  const measured = (field: string) => ranked(
    [...rollup.dims.get(field) ?? []].filter(([, agg]) => agg.rttCount > 0), 100,
  );
  const by_country = measured("country").map(([country, agg]) => ({
    value: country, label: resolveCountryName(country), rtt_ms: roundTo(agg.rttSum / agg.rttCount / 1000, 2), reqs: agg.requests,
  }));
  const by_asn = measured("asn")
    .filter(([asn]) => Number(asn) > 0)
    .map(([asn, agg]) => {
    const client = asnClient?.get(asn);
    const row = {
      asn: Number(asn),
      as_name: formatAsnDisplayLabel(asn, agg.label),
      requests: agg.requests,
      avg_rtt_ms: roundTo(agg.rttSum / agg.rttCount / 1000, 2),
      avg_rttvar_ms: roundTo((avg(client?.rttvarSum ?? 0, client?.rttvarCount ?? 0) ?? 0) / 1000, 2),
      avg_ploss_pct: roundTo((avg(agg.plossSum, agg.plossCount) ?? 0) * 100, 2),
      avg_cwnd: roundTo(avg(agg.cwndSum, agg.cwndCount) ?? 0, 1),
    };
    return { ...row, value: asn, label: row.as_name, rtt_ms: row.avg_rtt_ms, reqs: row.requests };
  });

  const protocol_distribution = qualityProtocols([...rollup.dims.get("proto") ?? []].map(([proto, agg]) => ({
    proto, requests: agg.requests, rttSum: agg.rttSum, rttCount: agg.rttCount,
  })), total.requests);

  const popRow = (pop: string, agg: Pick<RollupAgg, "requests" | "rttSum" | "rttCount">) => {
    const us = avg(agg.rttSum, agg.rttCount);
    if (us == null) return [];
    return [{ pop, rtt_ms: roundTo(us / 1000, 2), reqs: agg.requests, value: pop, label: pop }];
  };
  const pops = [...rollup.dims.get("pop") ?? []].flatMap(([pop, agg]) => popRow(pop, agg));
  // Rows without a PoP: what the PoP rows leave of the total, unless some PoPs were cut.
  const popped = sumAggs(rollup.dims.get("pop")?.values() ?? []);
  if (!popsCut && total.requests > popped.requests) {
    pops.push(...popRow("Unknown", {
      requests: total.requests - popped.requests,
      rttSum: total.rttSum - popped.rttSum,
      rttCount: total.rttCount - popped.rttCount,
    }));
  }
  const by_pop = pops.sort((a, b) => b.reqs - a.reqs);

  const by_region = regions ? [...regions].flatMap(([key, agg]) => {
    const [country, region] = JSON.parse(key) as [string, string];
    if (country !== regionCountry) return [];
    const us = avg(agg.rttSum, agg.rttCount);
    if (us == null) return [];
    return [{ value: region, rtt_ms: roundTo(us / 1000, 2), reqs: agg.requests, label: region }];
  }).sort((a, b) => b.reqs - a.reqs) : [];

  const scatter = (rollup.samples ?? [])
    .filter((sample) => sample.rttUs != null)
    .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : a.tsMs - b.tsMs))
    .slice(0, SCATTER_LIMIT)
    .map((sample) => ({
      rtt_ms: roundTo(sample.rttUs! / 1000, 2),
      ttfb_ms: roundTo(sample.ttfbS * 1000, 2),
      cache: sample.cache || "UNKNOWN",
    }));

  const tp = overall?.get("");
  const available = Array.isArray(activeLogFieldIds)
    ? hasTcpRttField(new Set(activeLogFieldIds))
    : total.rttCount > 0;
  return {
    answer: {
      available,
      by_country,
      by_pop,
      countries: by_country.map((row) => row.value),
      region_country: regionCountry,
      summary: {
        total_requests: total.requests,
        avg_throughput_mbps: roundTo(avg(tp?.throughputSum ?? 0, tp?.throughputCount ?? 0) ?? 0, 2),
        avg_cwnd: roundTo(avg(all.cwndSum, all.cwndCount) ?? 0, 1),
        avg_rtt_ms: rttMs(avg(total.rttSum, total.rttCount)),
        avg_rttvar_ms: roundTo((avg(all.rttvarSum, all.rttvarCount) ?? 0) / 1000, 2),
        retrans_rate_pct: roundTo((all.retrans * 100) / total.requests, 2),
      },
      scatter,
      by_region,
      by_asn,
      protocol_distribution,
      missing_tcp_fields: missing,
      ...samplingMeta(result.rollup.minSampleProb),
      rollup: rollupMeta,
    },
    missingParts,
  };
}

const QUALITY_PART_KEYS: Record<QualityPart, string> = {
  throughput: "quality/overall",
  region: "quality/region",
  asn_client: "quality/asn",
};

/**
 * /network-quality from summaries, shaped like `queryNetworkQuality`. Counts,
 * averages and shares are exact; the scatter is a hashed sample of the rows
 * with a TTFB (≈), and tables cut to a top K are lower bounds (≥). Summaries
 * written before the `quality` rows lack the throughput, region table and
 * client-only ASN loss and RTT variance: then this returns a `NetworkPartial`
 * naming only those parts, for a raw read of just their columns.
 */
export function qualityFromRollup(result: RollupResult, params: NetworkQueryParams) {
  const { rollup } = result;
  const lowerBound = lowerBounds(rollup).filter((field) => ["by_asn", "by_country", "by_region"].includes(field));
  if (rollup.truncated.has("dims/pop")) lowerBound.push("by_pop");
  const rollupMeta = meta(result, QUALITY_APPROXIMATE, lowerBound);
  const quality = qualityAnswer(result, String(params.region_country ?? "US"), rollupMeta, params.active_log_field_ids);
  if (!quality) {
    const missing = missingTcpFields(sumAggs(rollup.dims.get("country")?.values() ?? []), params.active_log_field_ids);
    const available = Array.isArray(params.active_log_field_ids)
      ? hasTcpRttField(new Set(params.active_log_field_ids))
      : false;
    return {
      ...emptyNetworkQuality(missing, String(params.region_country ?? "US")),
      available,
      ...samplingMeta(result.rollup.minSampleProb),
      rollup: rollupMeta,
    };
  }
  const { answer, missingParts } = quality;
  if (!missingParts.length) return answer;
  let startMs = result.dataThroughMs;
  let endMs = result.dataFromMs;
  for (const part of missingParts) {
    const span = result.missingRanges?.get(QUALITY_PART_KEYS[part]);
    startMs = Math.min(startMs, span?.startMs ?? result.dataFromMs);
    endMs = Math.max(endMs, span?.endMs ?? result.dataThroughMs);
  }
  const partial: NetworkPartial = {
    network_partial: true,
    answer,
    residual: {
      quality_parts: missingParts,
      ...missingParts.includes("asn_client") ? { quality_asns: answer.by_asn.map((row) => row.asn) } : {},
      start_time: new Date(startMs).toISOString(),
      end_time: new Date(endMs).toISOString(),
    },
  };
  return partial;
}

/** A partial summary answer with the raw read of its missing parts (`{ quality_parts }`) filled in. */
export function mergeNetworkPartial(partial: NetworkPartial, raw: { quality_parts?: NetworkQualityParts }) {
  const parts = raw.quality_parts ?? {};
  const answer = { ...partial.answer, summary: { ...partial.answer.summary } };
  if (parts.throughput && "avg_throughput_mbps" in answer.summary) {
    answer.summary.avg_throughput_mbps = roundTo(parts.throughput.avg_throughput_mbps ?? 0, 2);
  }
  if (parts.region) answer.by_region = parts.region;
  if (parts.asn_client && answer.by_asn) {
    const byAsn = new Map(parts.asn_client.map((row) => [row.asn, row]));
    answer.by_asn = answer.by_asn.map((row) => {
      const client = byAsn.get(row.asn);
      return {
        ...row,
        avg_rttvar_ms: roundTo((client?.avg_rttvar_us ?? 0) / 1000, 2),
        avg_ploss_pct: roundTo((client?.avg_ploss ?? 0) * 100, 2),
      };
    });
  }
  return answer;
}

/**
 * The PoP health table from merged summaries, shaped like `queryPopHealth`.
 * Requests, bytes and 5xx counts are exact; latency comes from histograms; the
 * hit ratio is exact, hits ÷ (hits + misses). Null (raw answers) when an older
 * producer wrote any PoP row shown, whose hit and miss counts can't be trusted.
 * Rows without a PoP, which raw groups as `Unknown`, are absent.
 */
export function popHealthFromRollup(result: RollupResult) {
  const rollupMeta = meta(result, POP_APPROXIMATE, []);
  const rows = ranked(result.rollup.dims.get("pop"), 200);
  if (!allCacheOutcomesKnown(rows.map(([, agg]) => agg))) return null;
  if (!rows.length) return { ...emptyPopHealth(), ...samplingMeta(result.rollup.minSampleProb), rollup: rollupMeta };
  let elevatedCount = 0;
  const pops = rows.map(([pop, agg]) => {
    const s = stats(agg);
    const p95TtfbUs = agg.hists.ttfb?.quantile(0.95) ?? null;
    const latency = popRtt(s.medRttUs, s.p95RttUs, s.p10RttUs);
    if (latency.is_elevated) elevatedCount++;
    const cache = { hit: agg.cacheHits, miss: agg.missRequests };
    const { numerator: cacheHits, denominator: cacheCacheable } = cacheRatioCounts(cache);
    return {
      pop,
      requests: agg.requests,
      errors: agg.status5xx,
      error_rate: s.errorPct,
      bandwidth_bytes: agg.respBytes,
      cache_hit_rate: cacheRatio(cache, "hit_ratio", 100) ?? 0,
      cache_hits: cacheHits,
      cache_cacheable: cacheCacheable,
      ...latency,
      p95_ttfb_ms: p95TtfbUs == null ? null : p95TtfbUs / 1000,
      avg_ploss_pct: roundTo((s.avgPloss ?? 0) * 100, 2),
      error_pct: roundTo(s.errorPct, 2),
    };
  });
  return {
    data: pops,
    pops,
    by_pop: pops,
    elevated_count: elevatedCount,
    total_pops: pops.length,
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: rollupMeta,
  };
}

const TRANSPORT_APPROXIMATE = ["tcp_rtt_p50_ms", "tcp_rtt_p90_ms", "tcp_rtt_p95_ms", "tcp_rtt_p99_ms"];

/**
 * `queryNetworkTransport` from the `transport` rows: requests, bytes, packet
 * loss, delivery rate and the protocol split are exact; RTT percentiles come
 * from the coalesced RTT histogram. Null when a summary predates the rows.
 */
export function transportFromRollup(result: RollupResult, activeLogFieldIds?: readonly string[]) {
  const overall = rollupGroup(result.rollup, "transport", "overall");
  const protos = rollupGroup(result.rollup, "transport", "proto");
  if (!overall || !protos) return null;
  const agg = overall.get("");
  const total = agg?.requests ?? 0;
  const rtt = (q: number) => {
    const us = total ? agg!.hists.rtt?.quantile(q) : null;
    return us == null ? null : us / 1000;
  };
  const p50 = rtt(0.5);
  const lowerBound = result.rollup.truncated.has("transport/proto") ? ["protocol_distribution"] : [];
  const connections = rollupGroup(result.rollup, "transport", "connection");
  const tcp = connections?.get("tcp");
  const knownConnections = (tcp?.requests ?? 0) + (connections?.get("quic")?.requests ?? 0);
  const retransCovered = !result.rollup.truncated.has("transport/connection")
    && result.rollup.present?.has(UNSAMPLED_SOURCE_COVERAGE)
    && countsEqual(knownConnections, total) && tcp != null && tcp.requests > 0 && countsEqual(tcp.count, tcp.requests);
  const transportFields = ["tcp_rtt", "retrans", "ploss", "delivery_rate"] as const;
  const missingFields = Array.isArray(activeLogFieldIds)
    ? (() => {
        const enabled = new Set(activeLogFieldIds);
        return [...transportFields, "transport"].filter((f) => !enabled.has(f));
      })()
    : (p50 == null ? ["tcp_rtt"] : []);
  return {
    total_requests: total,
    bandwidth_bytes: total ? agg!.respBytes : null,
    tcp_rtt_p50_ms: p50,
    tcp_rtt_p90_ms: rtt(0.9),
    tcp_rtt_p95_ms: rtt(0.95),
    tcp_rtt_p99_ms: rtt(0.99),
    retrans_rate_pct: retransCovered ? roundTo((tcp.retrans * 100) / tcp.requests, 2) : null,
    packet_loss_pct: agg?.plossCount ? (agg.plossSum / agg.plossCount) * 100 : null,
    delivery_rate_mbps: agg?.deliveryCount ? ((agg.deliverySum / agg.deliveryCount) * 8) / 1_000_000 : null,
    has_transport_data: Array.isArray(activeLogFieldIds)
      ? transportFields.some((field) => !missingFields.includes(field))
      : total > 0,
    missing_fields: missingFields,
    protocol_distribution: normalizeProtocolDistribution(
      [...protos].map(([protocol, p]) => ({ protocol, requests: p.requests })),
      total,
    ),
    _approx: true,
    _approx_note: lowerBound.length
      ? "TCP RTT percentiles are estimated from summary histograms (≈); protocol counts are lower bounds (≥)."
      : "TCP RTT percentiles are estimated from summary histograms (≈); the other figures are exact.",
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: meta(result, TRANSPORT_APPROXIMATE, lowerBound),
  };
}

/**
 * True when every requested /network/bundle section can come from summaries:
 * the health core sections, the PoP table and transport. Quality, the map and
 * shielding are read alone (/network-health, /network-quality).
 */
function canServeBundleFromRollup(sections: readonly string[] | undefined, mapAsn?: string): boolean {
  return Boolean(sections?.length) &&
    sections!.every((section) =>
      HEALTH_SECTIONS.has(section) ||
      (MAP_SECTIONS.has(section) && (!mapAsn || mapAsn === "all")) ||
      section === "pop_health" ||
      section === "quality" ||
      section === "transport",
    );
}

function hasAnyNetworkFilter(params: NetworkQueryParams): boolean {
  return Boolean(
    params.filter_country ||
    params.filter_pop ||
    (params.filter_asn !== undefined && params.filter_asn !== "") ||
    hasFilterValues(params.filters, params.custom_filters),
  );
}

function filteredNetworkStatus(params: NetworkQueryParams): string | null {
  if (
    params.filter_country ||
    params.filter_pop ||
    (params.filter_asn !== undefined && params.filter_asn !== "")
  ) {
    return null;
  }
  if (!hasFilterValues(params.filters, params.custom_filters)) return null;
  const range =
    params.start_time !== undefined || params.end_time !== undefined ? params : undefined;
  const filter = singleLowCardFilter(params.filters, params.custom_filters, range, {
    requireHourAlignment: false,
  });
  return filter?.field === "status" ? filter.value : null;
}

function isStandaloneShieldingPreflight(path: string, params: NetworkQueryParams): boolean {
  return (
    path === "/api/network-health" &&
    params.sections?.length === 1 &&
    params.sections[0] === "shielding_analysis"
  );
}

/** Whether summaries may answer this read at all, before any range or listing is resolved. */
export function networkRollupEligible(path: string, params: NetworkQueryParams): boolean {
  if (params.network_residual || params.quality_parts?.length) return false;
  if (hasAnyNetworkFilter(params)) {
    if (isStandaloneShieldingPreflight(path, params)) {
      return !params.map_asn || params.map_asn === "all";
    }
    if (filteredNetworkStatus(params) === null) return false;
    if (path === "/api/network/bundle") return canServeBundleFromRollup(params.sections, params.map_asn);
    if (path === "/api/network-health") {
      return Boolean(params.sections?.length) && params.sections!.every((section) =>
        HEALTH_SECTIONS.has(section) ||
        (MAP_SECTIONS.has(section) && (!params.map_asn || params.map_asn === "all")));
    }
    return path === "/api/network-quality";
  }
  if (path === "/api/network/bundle") return canServeBundleFromRollup(params.sections, params.map_asn);
  if (path === "/api/network-health") return canServeHealthFromRollup(params.sections, params.map_asn);
  return path === "/api/network-quality";
}

/**
 * The summary groups and columns unfiltered /network reads: one spec for all
 * its paths, so they share one projection per file, with per-group column
 * narrowing so heavy histograms and group-specific columns are only read from
 * the row groups that hold them.
 */
export const NETWORK_SUMMARY_SPEC = defineSummarySpec({
  groups: ["dims", "series5", "quality", "transport", "sample", "shield_routes", "dim_totals", "ins_source"],
  columns: [
    "label", "requests", "count", "status_5xx", "cache_hits", "miss_requests", CACHE_V2_COLUMN, "resp_bytes_sum", "rtt_sum", "rtt_count", "ploss_sum",
    "ploss_count", "cwnd_sum", "cwnd_count", "rttvar_sum", "rttvar_count", "retrans_count", "lat_sum", "lon_sum",
    "geo_count", "delivery_rate_sum", "delivery_rate_count", "throughput_sum", "throughput_count", "ttfb_sum",
    "sample_key", "rtt_hist", "ttfb_hist", "overhead_hist",
  ],
  only: {
    label: ["dims", "series5"],
    requests: ["dims", "series5", "quality", "transport", "shield_routes"],
    count: ["transport"],
    status_5xx: ["dims", "series5"],
    cache_hits: ["dims"],
    miss_requests: ["dims"],
    [CACHE_V2_COLUMN]: ["dims"],
    resp_bytes_sum: ["dims", "transport"],
    rtt_sum: ["dims", "series5", "quality", "sample"],
    rtt_count: ["dims", "series5", "quality"],
    ploss_sum: ["dims", "series5", "transport"],
    ploss_count: ["dims", "series5", "transport"],
    cwnd_sum: ["dims"],
    cwnd_count: ["dims"],
    rttvar_sum: ["dims", "quality"],
    rttvar_count: ["dims", "quality"],
    retrans_count: ["dims", "transport"],
    lat_sum: ["series5"],
    lon_sum: ["series5"],
    geo_count: ["series5"],
    delivery_rate_sum: ["transport"],
    delivery_rate_count: ["transport"],
    throughput_sum: ["quality"],
    throughput_count: ["quality"],
    ttfb_sum: ["sample"],
    sample_key: ["sample"],
    rtt_hist: ["dims", "series5", "transport"],
    ttfb_hist: ["dims"],
    overhead_hist: ["shield_routes"],
  },
  fields: {
    dims: ["country", "asn", "metro", "city", "pop", "proto"],
    series5: ["overall", "asn", "city", "metro_city", "origin"],
    quality: ["overall", "region", "asn"],
    transport: ["overall", "proto", "connection"],
    shield_routes: ["route", "!complete_v2"],
  },
  wholeBelowBytes: 512 * 1024,
});

export const FILTERED_NETWORK_SUMMARY_SPEC = defineSummarySpec({
  groups: ["filtered_net", "filtered_net_series", "dim_totals", "ins_source"],
  columns: [
    "label", "requests", "count", "status_5xx", "cache_hits", "miss_requests", CACHE_V2_COLUMN,
    "resp_bytes_sum", "rtt_sum", "rtt_count", "ploss_sum", "ploss_count", "cwnd_sum", "cwnd_count",
    "rttvar_sum", "rttvar_count", "retrans_count", "lat_sum", "lon_sum", "geo_count",
    "delivery_rate_sum", "delivery_rate_count", "throughput_sum", "throughput_count",
    "rtt_hist", "ttfb_hist",
  ],
  only: {
    label: ["filtered_net", "filtered_net_series"],
    requests: ["filtered_net", "filtered_net_series"],
    count: ["filtered_net"],
    status_5xx: ["filtered_net", "filtered_net_series"],
    cache_hits: ["filtered_net"],
    miss_requests: ["filtered_net"],
    [CACHE_V2_COLUMN]: ["filtered_net"],
    resp_bytes_sum: ["filtered_net"],
    rtt_sum: ["filtered_net", "filtered_net_series"],
    rtt_count: ["filtered_net", "filtered_net_series"],
    ploss_sum: ["filtered_net", "filtered_net_series"],
    ploss_count: ["filtered_net", "filtered_net_series"],
    cwnd_sum: ["filtered_net"],
    cwnd_count: ["filtered_net"],
    rttvar_sum: ["filtered_net"],
    rttvar_count: ["filtered_net"],
    retrans_count: ["filtered_net"],
    lat_sum: ["filtered_net_series"],
    lon_sum: ["filtered_net_series"],
    geo_count: ["filtered_net_series"],
    delivery_rate_sum: ["filtered_net"],
    delivery_rate_count: ["filtered_net"],
    throughput_sum: ["filtered_net"],
    throughput_count: ["filtered_net"],
    rtt_hist: ["filtered_net", "filtered_net_series"],
    ttfb_hist: ["filtered_net"],
  },
  fields: {
    filtered_net: [
      "status:country", "status:asn", "status:pop", "status:proto",
      "status:q_overall", "status:q_region", "status:q_asn",
      "status:t_overall", "status:t_proto", "status:t_connection",
    ],
    filtered_net_series: [
      "status:overall", "status:asn", "status:city", "status:metro_city",
    ],
    ins_source: ["!sampling:unsampled_v2"],
  },
  wholeBelowBytes: 512 * 1024,
});

type FilteredKeyKind = "pair" | "triple_str" | "triple_nullable";

const FILTERED_NET_MAPPINGS = [
  ["status:country", "dims", "country", "pair"],
  ["status:asn", "dims", "asn", "pair"],
  ["status:pop", "dims", "pop", "pair"],
  ["status:proto", "dims", "proto", "pair"],
  ["status:q_overall", "quality", "overall", "pair"],
  ["status:q_region", "quality", "region", "triple_str"],
  ["status:q_asn", "quality", "asn", "pair"],
  ["status:t_overall", "transport", "overall", "pair"],
  ["status:t_proto", "transport", "proto", "pair"],
  ["status:t_connection", "transport", "connection", "pair"],
] as const satisfies readonly (readonly [string, "dims" | "quality" | "transport", string, FilteredKeyKind])[];

const FILTERED_NET_SERIES_MAPPINGS = [
  ["status:overall", "overall", "pair"],
  ["status:asn", "asn", "pair"],
  ["status:city", "city", "triple_nullable"],
  ["status:metro_city", "metro_city", "triple_nullable"],
] as const satisfies readonly (readonly [string, string, FilteredKeyKind])[];

function decodeFilteredNetKey(rawKey: string, status: string, kind: FilteredKeyKind): string | null | false {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawKey);
  } catch {
    return false;
  }
  if (!Array.isArray(parsed) || typeof parsed[0] !== "string") return false;
  if (kind === "pair") {
    if (parsed.length !== 2 || typeof parsed[1] !== "string") return false;
    return parsed[0] === status ? parsed[1] : null;
  }
  if (parsed.length !== 3 || typeof parsed[2] !== "string") return false;
  if (kind === "triple_str") {
    if (typeof parsed[1] !== "string") return false;
  } else if (parsed[1] !== null && typeof parsed[1] !== "string") {
    return false;
  }
  return parsed[0] === status ? JSON.stringify([parsed[1], parsed[2]]) : null;
}

function requiredFilteredNetKeys(path: string, params: NetworkQueryParams): string[] {
  const sections = params.sections ?? [];
  const isBundle = path === "/api/network/bundle";
  const isQuality = path === "/api/network-quality";
  const wantsCoreHealth = !isQuality && sections.some((section) => HEALTH_SECTIONS.has(section) && (isBundle || section !== "buckets"));
  const wantsMap = !isQuality && sections.some((section) => MAP_SECTIONS.has(section));
  const wantsPop = isBundle && sections.includes("pop_health");
  const wantsTransport = isBundle && sections.includes("transport");
  const wantsQuality = isQuality || (isBundle && sections.includes("quality"));

  const required: string[] = [];
  if (wantsCoreHealth) {
    required.push(
      "filtered_net/status:country",
      "filtered_net/status:asn",
      "filtered_net_series/status:overall",
      "filtered_net_series/status:asn",
    );
  }
  if (wantsMap && !wantsCoreHealth) {
    required.push("filtered_net_series/status:overall", "filtered_net_series/status:city");
  }
  if (wantsPop) required.push("filtered_net/status:pop");
  if (wantsTransport) required.push("filtered_net/status:t_overall", "filtered_net/status:t_proto");
  if (wantsQuality) {
    required.push(
      "filtered_net/status:country",
      "filtered_net/status:asn",
      "filtered_net/status:pop",
      "filtered_net/status:proto",
      "filtered_net_series/status:overall",
    );
  }
  return required;
}

function projectFilteredNetRollup(
  result: RollupResult,
  status: string,
  path: string,
  params: NetworkQueryParams,
): RollupResult | null {
  const { rollup } = result;
  if (rollup.loaded && (!rollup.loaded.has("filtered_net") || !rollup.loaded.has("filtered_net_series"))) {
    return null;
  }
  const sourcePresent = rollup.present;
  if (!sourcePresent?.size) return null;

  const required = requiredFilteredNetKeys(path, params);
  if (required.some((key) => !sourcePresent.has(key))) return null;

  const dims = new Map<string, Map<string, RollupAgg>>();
  const series = new Map<string, Map<string, Map<number, RollupAgg>>>();
  const groups = new Map<string, Map<string, Map<string, RollupAgg>>>();
  const present = new Set<string>();
  const truncated = new Set<string>();
  const missingRanges = new Map<string, { startMs: number; endMs: number }>();

  if (sourcePresent.has(UNSAMPLED_SOURCE_COVERAGE)) {
    present.add(UNSAMPLED_SOURCE_COVERAGE);
  }

  for (const [srcField, dstGroup, dstField, kind] of FILTERED_NET_MAPPINGS) {
    const srcKey = `filtered_net/${srcField}`;
    const dstKey = `${dstGroup}/${dstField}`;
    if (!sourcePresent.has(srcKey)) {
      const span = result.missingRanges?.get(srcKey);
      if (span) missingRanges.set(dstKey, span);
      continue;
    }
    present.add(dstKey);
    if (rollup.truncated.has(srcKey)) truncated.add(dstKey);
    let target: Map<string, RollupAgg>;
    if (dstGroup === "dims") {
      target = new Map<string, RollupAgg>();
      dims.set(dstField, target);
    } else {
      const fields = groups.get(dstGroup) ?? new Map<string, Map<string, RollupAgg>>();
      groups.set(dstGroup, fields);
      target = new Map<string, RollupAgg>();
      fields.set(dstField, target);
    }
    for (const [rawKey, agg] of rollup.filteredNet?.get(srcField) ?? []) {
      const projectedKey = decodeFilteredNetKey(rawKey, status, kind);
      if (projectedKey === false) return null;
      if (projectedKey === null) continue;
      const prev = target.get(projectedKey);
      target.set(projectedKey, prev ? sumAggs([prev, agg]) : agg);
    }
  }

  for (const [srcField, dstField, kind] of FILTERED_NET_SERIES_MAPPINGS) {
    const srcKey = `filtered_net_series/${srcField}`;
    const dstKey = `series5/${dstField}`;
    if (!sourcePresent.has(srcKey)) {
      const span = result.missingRanges?.get(srcKey);
      if (span) missingRanges.set(dstKey, span);
      continue;
    }
    present.add(dstKey);
    if (rollup.truncated.has(srcKey)) truncated.add(dstKey);
    const target = new Map<string, Map<number, RollupAgg>>();
    series.set(dstField, target);
    for (const [rawKey, buckets] of rollup.filteredNetSeries?.get(srcField) ?? []) {
      const projectedKey = decodeFilteredNetKey(rawKey, status, kind);
      if (projectedKey === false) return null;
      if (projectedKey === null) continue;
      const dstBuckets = target.get(projectedKey) ?? new Map<number, RollupAgg>();
      target.set(projectedKey, dstBuckets);
      for (const [t, agg] of buckets) {
        const prev = dstBuckets.get(t);
        dstBuckets.set(t, prev ? sumAggs([prev, agg]) : agg);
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
      fields: new Map(),
      groups,
      truncated,
      present,
      samples: [],
    },
    dataFromMs: result.dataFromMs,
    dataThroughMs: result.dataThroughMs,
    missingRanges,
  };
}

export const POP_HEALTH_SUMMARY_SPEC = defineSummarySpec({
  groups: ["dims", "dim_totals"],
  columns: [
    "requests",
    "status_5xx",
    "cache_hits",
    "miss_requests",
    CACHE_V2_COLUMN,
    "resp_bytes_sum",
    "ploss_sum",
    "ploss_count",
    "rtt_hist",
    "ttfb_hist",
  ],
  fields: {
    dims: ["pop"],
  },
  wholeBelowBytes: 512 * 1024,
});

export const SHIELDING_PREFLIGHT_SUMMARY_SPEC = defineSummarySpec({
  groups: ["series5", "dims", "dim_totals", "shield_routes", "ins_source"],
  columns: ["requests", "rtt_count", "ploss_count", "cwnd_count", "rttvar_count", "retrans_count", "overhead_hist"],
  only: {
    overhead_hist: ["shield_routes"],
    rtt_count: ["dims"],
    ploss_count: ["dims"],
    cwnd_count: ["dims"],
    rttvar_count: ["dims"],
    retrans_count: ["dims"],
  },
  fields: {
    series5: ["origin"],
    dims: ["country"],
    shield_routes: ["route", "!complete_v2"],
    ins_source: ["!prid:none_v1"],
  },
  wholeBelowBytes: 512 * 1024,
});

/** Worker-safe route counts and histograms, before any percentile or top-N selection. */
export type ShieldingPartial = {
  shielding_partial: true;
  intervals: TimeInterval[];
  routes: [string, number, Uint8Array | null][];
};

export function isShieldingPartial(value: unknown): value is ShieldingPartial {
  return typeof value === "object" && value !== null && "shielding_partial" in value && value.shielding_partial === true;
}

const SHIELDING_PREFLIGHT_QUERY_RESIDUAL = {
  ...SHIELDING_PREFLIGHT_RESIDUAL,
  id: `${SHIELDING_PREFLIGHT_RESIDUAL.id}-prid-v1`,
  keys: new Set([
    ...SHIELDING_PREFLIGHT_RESIDUAL.keys,
    "ins_source/!prid:none_v1",
    "shield_routes/route",
  ]),
};

const SHIELDING_DAY_MS = 86_400_000;
const isoFloorSec = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString();
const isoCeilSec = (ms: number) => new Date(Math.ceil(ms / 1000) * 1000).toISOString();

function subtractShieldIntervals(
  intervals: readonly TimeInterval[],
  covered: readonly TimeInterval[],
): TimeInterval[] {
  const mergedNeeded = mergeTimeIntervals(intervals);
  const mergedCovered = mergeTimeIntervals(covered);
  if (!mergedNeeded.length || !mergedCovered.length) return mergedNeeded;
  const out: TimeInterval[] = [];
  let ci = 0;
  for (const iv of mergedNeeded) {
    let cursor = iv.startMs;
    while (ci < mergedCovered.length && mergedCovered[ci].endMs <= cursor) ci++;
    for (let j = ci; j < mergedCovered.length && mergedCovered[j].startMs < iv.endMs; j++) {
      if (mergedCovered[j].startMs > cursor) {
        out.push({ startMs: cursor, endMs: mergedCovered[j].startMs });
      }
      cursor = Math.max(cursor, mergedCovered[j].endMs);
      if (cursor >= iv.endMs) break;
    }
    if (cursor < iv.endMs) out.push({ startMs: cursor, endMs: iv.endMs });
  }
  return out;
}

function rawCoveredIntervals(files: readonly ManifestFile[]): TimeInterval[] {
  const out: TimeInterval[] = [];
  for (const file of files) {
    if (Array.isArray(file.row_group_spans) && file.row_group_spans.length > 0) {
      for (const [lo, hi] of file.row_group_spans) {
        if (Number.isFinite(lo) && Number.isFinite(hi) && hi >= lo) {
          out.push({ startMs: lo, endMs: hi + 1 });
        }
      }
    } else {
      const s = Date.parse(file.start);
      const e = Date.parse(file.end);
      if (Number.isFinite(s) && Number.isFinite(e) && e > s) out.push({ startMs: s, endMs: e });
    }
  }
  return out;
}

function mergeManifestFiles(existing: readonly ManifestFile[], added: readonly ManifestFile[]): ManifestFile[] {
  const byKey = new Map(existing.map((file) => [file.key, file]));
  for (const file of added) byKey.set(file.key, file);
  return [...byKey.values()];
}

async function fetchShieldRawIntervals(
  fetchJson: FetchJson,
  intervals: readonly TimeInterval[],
  signal?: AbortSignal,
): Promise<ManifestFile[] | null> {
  const chunks: TimeInterval[] = [];
  for (const iv of mergeTimeIntervals(intervals)) {
    let cursor = iv.startMs;
    while (cursor < iv.endMs) {
      const nextDay = (Math.floor(cursor / SHIELDING_DAY_MS) + 1) * SHIELDING_DAY_MS;
      const endMs = Math.min(iv.endMs, nextDay);
      chunks.push({ startMs: cursor, endMs });
      cursor = endMs;
    }
  }
  if (!chunks.length) return [];
  const results = await Promise.all(
    chunks.map(async (chunk) => {
      try {
        const raw = await fetchManifest(fetchJson, isoFloorSec(chunk.startMs), isoCeilSec(chunk.endMs), signal);
        return raw.complete ? raw.files : null;
      } catch (error) {
        if (error instanceof IncompleteManifestError) return null;
        throw error;
      }
    }),
  );
  if (results.some((files) => files === null)) return null;
  const rawByKey = new Map<string, ManifestFile>();
  for (const files of results) {
    for (const file of files!) rawByKey.set(file.key, file);
  }
  return [...rawByKey.values()];
}

function isShieldingBundleKey(key: string): boolean {
  return key.includes("/day_bundle=") || (key.includes("/hour_bundle=") && !key.includes("/open_bundle="));
}

function planShieldingParts(
  rawFiles: ManifestFile[],
  summaries: ManifestFile[],
  startMs: number,
  endMs: number,
  summaryFirst: boolean,
) {
  if (!summaryFirst) {
    return planRollupParts(rawFiles, summaries, startMs, endMs, { capWindowFanout: true });
  }
  const { bundles, uncovered } = planBundleCoverage(summaries, startMs, endMs);
  if (!bundles.length) {
    return planRollupParts(rawFiles, summaries, startMs, endMs, { capWindowFanout: true });
  }
  const plannedSummaries = bundles.map((file) => ({ file, covers: [file] }));
  const plannedRaw: ManifestFile[] = [];
  const seenRaw = new Set<string>();
  for (const iv of uncovered) {
    const ivRaw = filesOverlapping(rawFiles, iv.startMs, iv.endMs);
    if (!ivRaw.length) continue;
    const ivSummaries = filesOverlapping(summaries, iv.startMs, iv.endMs);
    const sub = planRollupParts(ivRaw, ivSummaries, iv.startMs, iv.endMs, { capWindowFanout: true });
    plannedSummaries.push(...sub.summaries);
    for (const rf of sub.raw) {
      if (!seenRaw.has(rf.key)) {
        seenRaw.add(rf.key);
        plannedRaw.push(rf);
      }
    }
  }
  return { summaries: plannedSummaries, raw: plannedRaw };
}

async function standaloneShielding(
  params: NetworkQueryParams,
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  spec?: SummarySpec,
  signal?: AbortSignal,
  prefetched?: PrefetchedRollupManifest,
  filtered = false,
) {
  const unavailable = unavailableShielding(params);
  if (unavailable) return { available: true, shielding_analysis: unavailable };
  const onTelemetry = source.onRollupTelemetry;
  const telemetry = onTelemetry ? createRollupTelemetryCollector() : undefined;
  try {
    const epoch = rollupCacheEpoch();
    const fetchManifestStart = telemetry ? perfNow() : 0;
    const manifest = prefetched
      ? prefetched
      : await fetchManifestWithSummaries(
          source.fetchJson, isoFloorSec(fromMs), isoCeilSec(toMs), signal,
        );
    if (telemetry && !prefetched) {
      recordInterval(telemetry.fetchIntervals, fetchManifestStart, perfNow());
    }
    if (!manifest.raw.complete || !manifest.summaries.complete) return null;
    const isSummaryFirst = Boolean(prefetched?.summaryFirst);
    // Reuse a warm NETWORK_SUMMARY_SPEC entry from bundleQuery; fetch uncached files with the lean preflight spec.
    const partSpec = (file: ManifestFile): SummarySpec | undefined =>
      spec && !filtered && spec === NETWORK_SUMMARY_SPEC && !hasCachedSummaryRollup(source, file, spec)
        ? SHIELDING_PREFLIGHT_SUMMARY_SPEC
        : spec;
    const confirmedShieldBundles = new Map<string, TimeInterval>();
    const read = async (plan: ReturnType<typeof planRollupParts>) => {
      const parts = await Promise.all(plan.summaries.map(async ({ file }) => {
        const part = await decodeCached(source, file, partSpec(file), signal, epoch, telemetry).catch((error: unknown) => {
          if (!(error instanceof MissingCloudFileError) || error.key !== file.key) throw error;
          console.warn(`fla: summary ${file.key} is listed but missing; planning shielding without it`);
          if (telemetry) {
            telemetry.rejectedCount += 1;
            telemetry.rejectedReason ??= "missing_parts";
            telemetry.rejectedCounts.missing_parts = (telemetry.rejectedCounts.missing_parts ?? 0) + 1;
          }
          return null;
        });
        const noShieldRows =
          part?.present?.has("ins_source/!prid:none_v1") === true ||
          (part?.present?.has("series5/origin") && !part.truncated.has("series5/origin")
            && !sumAggs(part.series.get("origin")?.get("false")?.values() ?? []).requests);
        if (noShieldRows && !part?.groups?.get("shield_routes")?.get("route")?.size) return "empty" as const;
        if (
          part &&
          (part.groups?.get("shield_routes")?.get("route")?.size ||
            (!part.present?.has("ins_source/!prid:none_v1") &&
              part.present?.has("series5/origin") &&
              !part.truncated.has("series5/origin") &&
              sumAggs(part.series.get("origin")?.get("false")?.values() ?? []).requests > 0))
        ) {
          const s = Date.parse(file.start);
          const e = Date.parse(file.end);
          if (Number.isFinite(s) && Number.isFinite(e) && e > s) {
            confirmedShieldBundles.set(file.key, { startMs: s, endMs: e });
          }
        }
        if (filtered) {
          return part?.groups?.get("shield_routes")?.get("route")?.size ? "nonempty" as const : null;
        }
        return part && certifiedShieldRoutes(part) ? part : null;
      }));
      signal?.throwIfAborted();
      if (epoch !== rollupCacheEpoch()) throw abortError();
      return parts;
    };
    const resolveCheckBounds = (files: readonly ManifestFile[]) => {
      let start = fromMs;
      let end = toMs;
      if (!filtered) return { start, end };
      let minStart = Infinity;
      let maxEnd = -Infinity;
      for (const file of files) {
        const s = Date.parse(file.start);
        const e = Date.parse(file.end);
        if (!Number.isFinite(s) || !Number.isFinite(e)) {
          minStart = Infinity;
          break;
        }
        if (e > fromMs && s < toMs) {
          if (s < minStart) minStart = s;
          if (e > maxEnd) maxEnd = e;
        }
      }
      if (minStart < maxEnd && Number.isFinite(minStart) && Number.isFinite(maxEnd)) {
        start = minStart;
        end = maxEnd;
      }
      return { start, end };
    };
    let rawFiles = manifest.raw.files;
    let summaries = manifest.summaries.files;
    const fetchedRawIntervals: TimeInterval[] = [...(prefetched?.fetchedRawIntervals ?? [])];
    let { start: checkFromMs, end: checkToMs } = resolveCheckBounds(rawFiles);
    if (isSummaryFirst) {
      const coverage = planBundleCoverage(summaries, checkFromMs, checkToMs);
      const missingRaw = subtractShieldIntervals(
        coverage.uncovered,
        mergeTimeIntervals([...rawCoveredIntervals(rawFiles), ...fetchedRawIntervals]),
      );
      if (missingRaw.length) {
        const fetchRawStart = telemetry ? perfNow() : 0;
        const fetched = await fetchShieldRawIntervals(source.fetchJson, missingRaw, signal);
        if (telemetry) recordInterval(telemetry.fetchIntervals, fetchRawStart, perfNow());
        if (!fetched) return null;
        rawFiles = mergeManifestFiles(rawFiles, fetched);
        fetchedRawIntervals.push(...missingRaw);
        ({ start: checkFromMs, end: checkToMs } = resolveCheckBounds(rawFiles));
      }
    }
    const planStart = telemetry ? perfNow() : 0;
    let plan = planShieldingParts(rawFiles, summaries, checkFromMs, checkToMs, isSummaryFirst);
    if (telemetry) telemetry.planMs += perfNow() - planStart;
    let parts = await read(plan);
    if (filtered && parts.includes("nonempty")) return null;
    const rejectedBundles = new Set(plan.summaries.flatMap(({ file }, i) =>
      !parts[i] && isShieldingBundleKey(file.key) ? [file.key] : []));
    const rejectedShieldSpans = [...rejectedBundles]
      .map((key) => confirmedShieldBundles.get(key))
      .filter((span): span is TimeInterval => span !== undefined);
    if (rejectedBundles.size) {
      if (telemetry) {
        telemetry.replanCount += 1;
        telemetry.rejectedCount += rejectedBundles.size;
        telemetry.rejectedReason ??= "missing_parts";
        telemetry.rejectedCounts.missing_parts = (telemetry.rejectedCounts.missing_parts ?? 0) + rejectedBundles.size;
        for (const key of rejectedBundles) {
          const kind = key.includes("/day_bundle=") ? "day" : "hour";
          telemetry.rejectedKinds[kind] = (telemetry.rejectedKinds[kind] ?? 0) + 1;
        }
      }
      summaries = summaries.filter(file => !rejectedBundles.has(file.key));
      if (isSummaryFirst) {
        const afterCoverage = planBundleCoverage(summaries, checkFromMs, checkToMs);
        const missingRaw = subtractShieldIntervals(
          afterCoverage.uncovered,
          mergeTimeIntervals([...rawCoveredIntervals(rawFiles), ...fetchedRawIntervals]),
        );
        if (missingRaw.length) {
          const fetchRawStart = telemetry ? perfNow() : 0;
          const fetched = await fetchShieldRawIntervals(source.fetchJson, missingRaw, signal);
          if (telemetry) recordInterval(telemetry.fetchIntervals, fetchRawStart, perfNow());
          if (!fetched) return null;
          rawFiles = mergeManifestFiles(rawFiles, fetched);
          fetchedRawIntervals.push(...missingRaw);
          ({ start: checkFromMs, end: checkToMs } = resolveCheckBounds(rawFiles));
        }
      }
      const replanStart = telemetry ? perfNow() : 0;
      plan = planShieldingParts(rawFiles, summaries, checkFromMs, checkToMs, isSummaryFirst);
      if (telemetry) telemetry.planMs += perfNow() - replanStart;
      parts = await read(plan);
      if (filtered && parts.includes("nonempty")) return null;
    }
    const spans: (TimeInterval & { part?: Rollup })[] = plan.raw.map(f => ({
      startMs: Math.max(checkFromMs, Date.parse(f.start)), endMs: Math.min(checkToMs, Date.parse(f.end)),
    }));
    for (const [i, { covers }] of plan.summaries.entries()) {
      const part = parts[i];
      if (part === "empty") continue;
      if (filtered || part === "nonempty") return null;
      const span = {
        startMs: Math.min(...covers.map(f => Date.parse(f.start))),
        endMs: Math.max(...covers.map(f => Date.parse(f.end))),
      };
      spans.push(part ? { ...span, part } : span);
    }
    if (spans.length === plan.raw.length) {
      if (filtered && plan.raw.some(f => !(Date.parse(f.end) > fromMs && Date.parse(f.start) < toMs))) return null;
      if (
        rejectedShieldSpans.some(
          (rej) =>
            rej.startMs >= checkFromMs &&
            rej.endMs <= checkToMs &&
            plan.raw.some((rf) => {
              const s = Date.parse(rf.start);
              const e = Date.parse(rf.end);
              return Number.isFinite(s) && Number.isFinite(e) && e > rej.startMs && s < rej.endMs;
            }),
        )
      ) {
        return null;
      }
      const querySpec =
        spec && !filtered && spec === NETWORK_SUMMARY_SPEC &&
        plan.summaries.length > 0 &&
        plan.summaries.every(({ file }) => !hasCachedSummaryRollup(source, file, spec))
          ? SHIELDING_PREFLIGHT_SUMMARY_SPEC
          : spec;
      const result = await queryRollup(source, {
        fromMs: checkFromMs, toMs: checkToMs, signal, spec: querySpec, residual: SHIELDING_PREFLIGHT_QUERY_RESIDUAL,
        manifest: {
          ...manifest,
          raw: { files: rawFiles, complete: true },
          summaries: { ...manifest.summaries, files: summaries },
        },
      });
      return result && healthFromRollup(result, params);
    }

    // Several summaries may own the same compact. A time-clipped raw scan cannot
    // separate their shards, so each overlapping set must use one source.
    spans.sort((a, b) => a.startMs - b.startMs);
    const certified: Rollup[] = [];
    const uncovered: TimeInterval[] = [];
    for (let i = 0; i < spans.length;) {
      const { startMs } = spans[i];
      let endMs = spans[i].endMs;
      const cluster: Rollup[] = [];
      const first = i;
      do {
        const span = spans[i++];
        endMs = Math.max(endMs, span.endMs);
        if (span.part) cluster.push(span.part);
      } while (i < spans.length && spans[i].startMs < endMs);
      if (cluster.length === i - first) certified.push(...cluster);
      else uncovered.push({ startMs, endMs });
    }
    if (!certified.length) return null;
    const intervals = mergeTimeIntervals(uncovered);
    const mergeStart = telemetry ? perfNow() : 0;
    const rollup = mergeRollups(certified, new Set(["series5/origin", "shield_routes/route", SHIELD_ROUTE_PROOF]));
    if (telemetry) telemetry.mergeMs += perfNow() - mergeStart;
    if (!intervals.length) {
      const analysis = shieldingFromRollup({ rollup, dataFromMs: fromMs, dataThroughMs: toMs }, params.top_n ?? 30);
      return analysis && { available: true, shielding_analysis: analysis };
    }
    const routes = certifiedShieldRoutes(rollup);
    if (!routes) return null;
    return {
      shielding_partial: true, intervals,
      routes: [...routes].map(([key, agg]) => [key, agg.requests, agg.hists.overhead?.toBytes() ?? null]),
    } satisfies ShieldingPartial;
  } finally {
    if (onTelemetry && telemetry && !signal?.aborted) {
      onTelemetry(snapshotTelemetry(telemetry));
    }
  }
}

/**
 * Answers a Cloud /network read from v3 summaries, or returns null when the raw
 * scan must: unsupported filters, a section that needs rows (shielding,
 * or the map for one ASN), a bucket finer than the summaries, summaries older
 * than the map rows, or a range the summaries don't cover (see `queryRollup`).
 * /network-quality over summaries older than its `quality` rows returns a
 * `NetworkPartial`.
 */
export async function networkFromRollup(
  path: string,
  params: NetworkQueryParams,
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  /** Null reads whole files; undefined picks the unfiltered summary spec. */
  spec?: SummarySpec | null,
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!networkRollupEligible(path, params)) return null;
  const fromMs = parseEpochMs(params.start_time);
  const toMs = parseEpochMs(params.end_time);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  const shieldingPreflight = isStandaloneShieldingPreflight(path, params);
  const hasFilter = hasAnyNetworkFilter(params);
  const statusFilter = filteredNetworkStatus(params);
  // Reuse NETWORK_SUMMARY_SPEC for unfiltered standalone shielding so it hits the warm projection and decoded rollup from bundleQuery.
  const effectiveSpec = spec === undefined
    ? (shieldingPreflight
        ? (hasFilter ? SHIELDING_PREFLIGHT_SUMMARY_SPEC : NETWORK_SUMMARY_SPEC)
        : statusFilter !== null ? FILTERED_NETWORK_SUMMARY_SPEC : NETWORK_SUMMARY_SPEC)
    : spec;
  if (shieldingPreflight) {
    return standaloneShielding(
      params, source, fromMs, toMs, effectiveSpec ?? undefined, signal, options?.rollupManifest, hasFilter,
    );
  }
  const requiredFilteredKeys = statusFilter !== null ? requiredFilteredNetKeys(path, params) : [];
  let warnedFilteredReject = false;
  let [result] = await Promise.all([
    queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: effectiveSpec ?? undefined,
      residual: statusFilter === null ? NETWORK_RESIDUAL : createNetworkFilteredResidual(statusFilter),
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
      ...(statusFilter !== null
        ? {
            acceptPart: (part: RollupResult["rollup"]) => {
              const missing: string[] = [];
              if (!part.present?.size) missing.push("present");
              if (part.loaded) {
                if (!part.loaded.has("filtered_net")) missing.push("loaded:filtered_net");
                if (
                  requiredFilteredKeys.some((key) => key.startsWith("filtered_net_series/")) &&
                  !part.loaded.has("filtered_net_series")
                ) {
                  missing.push("loaded:filtered_net_series");
                }
              }
              if (part.present?.size) {
                for (const key of requiredFilteredKeys) {
                  if (part.present.has(key) !== true && !missing.includes(key)) missing.push(key);
                }
              }
              if (missing.length === 0) return true;
              if (!warnedFilteredReject) {
                warnedFilteredReject = true;
                console.warn(`fla: filtered_net rejected part path=${path} missing=${missing.join(",")}`);
              }
              return false;
            },
            acceptPartId: `filtered-net:${requiredFilteredKeys.join(",")}`,
            rejectWithoutReplan: "all",
          }
        : {}),
    }),
    loadAsnNames(),
  ]);
  if (!result) return null;
  if (statusFilter !== null) {
    const projected = projectFilteredNetRollup(result, statusFilter, path, params);
    if (!projected) return null;
    result = projected;
  }
  const mixedKeys = statusFilter === null ? missingMixedNetworkKeys(result, path, params) : [];
  if (mixedKeys.length > 0) {
    const replanned = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: effectiveSpec ?? undefined,
      residual: NETWORK_RESIDUAL,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
      acceptPart: (part: RollupResult["rollup"]) => mixedKeys.every((key) => part.present?.has(key) === true),
      acceptPartId: `net-req:${mixedKeys.join(",")}`,
    });
    console.warn(
      `fla: network mixed_keys replan path=${path} keys=${mixedKeys.join(",")} outcome=${replanned ? "replanned" : "kept_pass1"}`,
    );
    if (replanned) result = replanned;
  }
  if (path === "/api/network/bundle") {
    const sections = params.sections!;
    const wantsCoreHealth = sections.some((section) => HEALTH_SECTIONS.has(section));
    const wantsMap = sections.some((section) => MAP_SECTIONS.has(section));
    const healthSections = sections.filter((section) => HEALTH_SECTIONS.has(section) || MAP_SECTIONS.has(section));
    const rawCore = wantsCoreHealth || wantsMap ? healthFromRollup(result, { ...params, sections: healthSections }) : null;
    const core =
      (wantsCoreHealth || wantsMap) && rawCore === null && wantsMap
        ? (() => {
            const fallback = wantsCoreHealth
              ? healthFromRollup(result, { ...params, sections: sections.filter((section) => HEALTH_SECTIONS.has(section)) })
              : null;
            if (!fallback) return null;
            const { cities, map_buckets, ...rest } = fallback;
            void cities;
            void map_buckets;
            return rest;
          })()
        : rawCore;
    if (wantsCoreHealth && core === null) return null;
    const transport = sections.includes("transport") ? transportFromRollup(result, params.active_log_field_ids) : null;
    if (sections.includes("transport") && transport === null) return null;
    let pops = sections.includes("pop_health") ? popHealthFromRollup(result) : null;
    if (sections.includes("pop_health") && pops === null) {
      if (statusFilter !== null) return null;
      console.warn(`fla: network pop_health replan path=${path} reason=cache_unknown`);
      // Reuse Pass 1's spec (NETWORK_SUMMARY_SPEC is a strict superset of POP_HEALTH_SUMMARY_SPEC)
      // so decoded summary rollups and projections stay warm instead of re-fetching under a second spec id.
      const popsResult = await queryRollup(source, {
        fromMs,
        toMs,
        signal,
        spec: effectiveSpec ?? undefined,
        residual: POP_HEALTH_RESIDUAL,
        ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
        acceptPart: (part: RollupResult["rollup"]) => allCacheOutcomesKnown(part.dims.get("pop")?.values()),
        acceptPartId: "net-pop-v2",
      });
      pops = popsResult ? popHealthFromRollup(popsResult) : null;
      if (pops === null) return null;
    }
    const rawQuality = sections.includes("quality") ? qualityFromRollup(result, params) : null;
    const quality = rawQuality && !isNetworkPartial(rawQuality) ? rawQuality : null;
    if (core === null && pops === null && transport === null && quality === null) return null;
    return { ...networkBundle(core, quality, pops, transport), ...samplingMeta(result.rollup.minSampleProb) };
  }
  if (path === "/api/network-quality") return qualityFromRollup(result, params);
  return healthFromRollup(result, params);
}
