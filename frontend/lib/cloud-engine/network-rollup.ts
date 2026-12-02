import type { RollupAgg, RollupResult } from "./dashboard/rollup-query";
import { emptyAgg, queryRollup, rebucketSeries, rollupGroup, sumAggs } from "./dashboard/rollup-query";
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
  missingTcpFieldsFromActiveIds,
  networkBundle,
  normalizeProtocolBucket,
  normalizeProtocolDistribution,
  parseEpochMs,
  parseMetroCode,
  pickWorstSignificant,
  PROTOCOL_BUCKETS,
  roundTo,
  TCP_FIELDS,
  type MetroRow,
  type NetworkQualityParts,
  type NetworkQueryParams,
  type QualityPart,
} from "./network";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { NETWORK_RESIDUAL } from "./network-residual";
import { shieldingFromRollup } from "./origin-rollup";
import { hasFilterValues, singleLowCardFilter, type FilteredRollupFilter } from "./rollup-sections";
import { formatAsnDisplayLabel, formatCityCountryLabel, loadAsnNames } from "./asn-names";
import { resolveCountryName } from "@/lib/format";

/**
 * How a response answered from v3 summaries differs from the raw scan: it
 * covers only whole raw windows from `data_from` through `data_through` (at most
 * one newer window is omitted), the `approximate` fields come from latency
 * histograms, and the `lower_bound` fields or tables count only the values a
 * summary kept in its top K (or, for `cache_hit_rate`, only HIT and HIT-STALE).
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
  "dims/city": ["metro_leaderboard"],
  "dims/country": ["by_country"],
  "series5/asn": ["heatmap"],
  "series5/city": ["cities", "map_buckets"],
  "quality/asn": ["by_asn"],
  "quality/region": ["by_region"],
};

const lowerBounds = (rollup: RollupResult["rollup"]) =>
  [...new Set([...rollup.truncated].flatMap((group) => TRUNCATION_BOUNDS[group] ?? []))];

/**
 * True when every requested /network-health section can come from summaries:
 * the core sections and the city map (for every ASN; one map ASN needs rows).
 */
export function canServeHealthFromRollup(sections: readonly string[] | undefined, mapAsn?: string): boolean {
  return Boolean(sections?.length) && sections!.every((section) =>
    HEALTH_SECTIONS.has(section) ||
    section === "shielding_analysis" ||
    MAP_SECTIONS.has(section) && (!mapAsn || mapAsn === "all"));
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
  const rttMedUs = s.medRttUs ?? 0;
  const ploss = s.avgPloss ?? 0;
  return {
    reqs: s.reqs,
    rtt_med_us: roundTo(rttMedUs, 1),
    rtt_med_ms: roundTo(rttMedUs / 1000, 2),
    p95_rtt_us: s.p95RttUs == null ? null : roundTo(s.p95RttUs, 1),
    p99_rtt_us: s.p99RttUs == null ? null : roundTo(s.p99RttUs, 1),
    avg_ploss: roundTo(ploss, 4),
    avg_ploss_pct: roundTo(ploss <= 1 ? ploss * 100 : ploss, 2),
    error_pct: roundTo(s.errorPct, 2),
    health_score: s.medRttUs == null ? null : computeNetworkHealthScore(
      rttMedUs, Math.max(1, s.p10RttUs ?? rttMedUs), ploss, s.errorPct,
    ),
  };
}

function ranked(values: Map<string, RollupAgg> | undefined, limit: number): [string, RollupAgg][] {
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
  if (total.reqs === 0) return { ...emptyNetworkHealth(missing), rollup: rollupMeta };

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
  const metros = ranked(rollup.dims.get("city"), 400).map(([key, agg]): MetroRow => {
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

  const medRttUs = total.medRttUs ?? 0;
  const avgPloss = total.avgPloss ?? 0;
  const healthScore = total.medRttUs == null ? null : computeNetworkHealthScore(
    medRttUs, Math.max(1, total.p10RttUs ?? medRttUs), avgPloss, total.errorPct,
  );
  const heatmapByAsn = new Map(heatmap.map((entry) => [entry.asn, entry.buckets]));
  const worstAsn = pickWorstSignificant(
    by_asn,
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

  const leaderboard = by_asn.slice(0, topN).map((row) => ({
    ...row, label: row.as_name, total_reqs: row.reqs,
    health_score_now: row.health_score,
    ...asnTrendFromBuckets(heatmapByAsn.get(row.asn), buckets.length, bucketMs / 1000, row.health_score),
  }));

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
      global_health_score: computeGlobalHealthScoreFromLeaderboard(leaderboard, healthScore),
      worst_asn: worstAsn ? { label: worstAsn.as_name, score: worstAsn.health_score } : null,
      worst_country: worstCountry ? { label: resolveCountryName(worstCountry.country), score: worstCountry.health_score } : null,
      avg_rtt_ms: roundTo((total.avgRttUs ?? 0) / 1000, 2),
      median_rtt_ms: roundTo(medRttUs / 1000, 2),
      p95_rtt_ms: roundTo((total.p95RttUs ?? 0) / 1000, 2),
      avg_ploss_pct: roundTo(avgPloss <= 1 ? avgPloss * 100 : avgPloss, 2),
      health_score: healthScore,
    },
    timeseries: [] as Record<string, unknown>[],
    by_country,
    by_asn,
    metro_leaderboard,
    missing_tcp_fields: missing,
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

/** /network-health from summaries: the core sections, the city map, shielding, or any combination. */
function healthFromRollup(result: RollupResult, params: NetworkQueryParams) {
  const sections = params.sections ?? [];
  const wantsShielding = sections.includes("shielding_analysis");
  const shielding = wantsShielding ? shieldingFromRollup(result, params.top_n ?? 30) : undefined;
  if (wantsShielding && !shielding) return null;
  const wantsMap = sections.some((section) => MAP_SECTIONS.has(section));
  const wantsCore = sections.some((section) => HEALTH_SECTIONS.has(section) && section !== "buckets");
  const map = wantsMap ? mapFromRollup(result, params) : null;
  if (wantsMap && !map) return null;
  const shieldingLb = wantsShielding && result.rollup.truncated.has("shield_routes/route")
    ? ["shielding_analysis.total_routes"] : [];
  if (!wantsCore) {
    const missing = missingTcpFields(sumAggs(result.rollup.dims.get("country")?.values() ?? []), params.active_log_field_ids);
    const approx = [
      ...(map ? HEALTH_APPROXIMATE : []),
      ...(wantsShielding ? ["shielding_analysis"] : []),
    ];
    return {
      ...emptyNetworkHealth(missing),
      has_data: Boolean(map?.buckets.length) || Boolean(shielding?.has_data),
      ...(map ?? {}),
      ...(shielding ? { shielding_analysis: shielding } : {}),
      rollup: meta(result, approx, [...(map ? lowerBounds(result.rollup) : []), ...shieldingLb]),
    };
  }
  const core = networkHealthFromRollup(result, params);
  if (!core) return null;
  return {
    ...core,
    ...(map ? { cities: map.cities, map_buckets: map.map_buckets } : {}),
    ...(shielding ? { shielding_analysis: shielding } : {}),
    rollup: wantsShielding
      ? {
          ...core.rollup,
          approximate: [...core.rollup.approximate, "shielding_analysis"],
          lower_bound: [...core.rollup.lower_bound, ...shieldingLb],
        }
      : core.rollup,
  };
}

const QUALITY_APPROXIMATE = ["scatter"];
/** The raw scatter's row cap. */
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

/** Null when the summaries hold no rows. */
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

  const rttMs = (agg: RollupAgg) => roundTo((avg(agg.rttSum, agg.rttCount) ?? 0) / 1000, 2);
  const by_country = ranked(rollup.dims.get("country"), 100).map(([country, agg]) => ({
    value: country, label: resolveCountryName(country), rtt_ms: rttMs(agg), reqs: agg.requests,
  }));
  const by_asn = ranked(rollup.dims.get("asn"), 100)
    .filter(([asn]) => Number(asn) > 0)
    .map(([asn, agg]) => {
    const client = asnClient?.get(asn);
    const row = {
      asn: Number(asn),
      as_name: formatAsnDisplayLabel(asn, agg.label),
      requests: agg.requests,
      avg_rtt_ms: rttMs(agg),
      avg_rttvar_ms: roundTo((avg(client?.rttvarSum ?? 0, client?.rttvarCount ?? 0) ?? 0) / 1000, 2),
      avg_ploss_pct: roundTo((avg(agg.plossSum, agg.plossCount) ?? 0) * 100, 2),
      avg_cwnd: roundTo(avg(agg.cwndSum, agg.cwndCount) ?? 0, 1),
    };
    return { ...row, value: asn, label: row.as_name, rtt_ms: row.avg_rtt_ms, reqs: row.requests };
  });

  const protoTotals = new Map<string, { requests: number; rttSum: number; rttCount: number }>(
    PROTOCOL_BUCKETS.map((bucket) => [bucket, { requests: 0, rttSum: 0, rttCount: 0 }]),
  );
  for (const [proto, agg] of rollup.dims.get("proto") ?? []) {
    const into = protoTotals.get(normalizeProtocolBucket(proto))!;
    into.requests += agg.requests;
    into.rttSum += agg.rttSum;
    into.rttCount += agg.rttCount;
  }
  const protocol_distribution = PROTOCOL_BUCKETS.map((protocol) => {
    const entry = protoTotals.get(protocol)!;
    return {
      protocol,
      requests: entry.requests,
      pct: roundTo((entry.requests * 100) / total.requests, 2),
      avg_rtt_ms: entry.requests > 0 ? roundTo((avg(entry.rttSum, entry.rttCount) ?? 0) / 1000, 2) : 0,
    };
  });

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
        avg_rtt_ms: rttMs(total),
        avg_rttvar_ms: roundTo((avg(all.rttvarSum, all.rttvarCount) ?? 0) / 1000, 2),
        retrans_rate_pct: roundTo((all.retrans * 100) / total.requests, 2),
      },
      scatter,
      by_region,
      by_asn,
      protocol_distribution,
      missing_tcp_fields: missing,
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
 * hit rate counts HIT and HIT-STALE only (raw counts every `HIT*` state), so it
 * is a lower bound. Rows without a PoP, which raw groups as `Unknown`, are absent.
 */
export function popHealthFromRollup(result: RollupResult) {
  const rollupMeta = meta(result, POP_APPROXIMATE, ["cache_hit_rate"]);
  const rows = ranked(result.rollup.dims.get("pop"), 200);
  if (!rows.length) return { ...emptyPopHealth(), rollup: rollupMeta };
  let elevatedCount = 0;
  const pops = rows.map(([pop, agg]) => {
    const s = stats(agg);
    const p95TtfbUs = agg.hists.ttfb?.quantile(0.95) ?? null;
    const p50Ms = (s.medRttUs ?? 0) / 1000;
    const baselineMs = Math.max(0.1, (s.p10RttUs ?? 0) / 1000);
    const isElevated = p50Ms > baselineMs * 1.5;
    if (isElevated) elevatedCount++;
    return {
      pop,
      requests: agg.requests,
      errors: agg.status5xx,
      error_rate: s.errorPct,
      bandwidth_bytes: agg.respBytes,
      cache_hit_rate: agg.requests ? (agg.cacheHits * 100) / agg.requests : 0,
      p50_rtt_us: s.medRttUs,
      p95_ttfb_ms: p95TtfbUs == null ? null : p95TtfbUs / 1000,
      p50_ms: roundTo(p50Ms, 2),
      p95_ms: roundTo((s.p95RttUs ?? 0) / 1000, 2),
      baseline_p50_ms: roundTo(baselineMs, 2),
      avg_ploss_pct: roundTo((s.avgPloss ?? 0) * 100, 2),
      error_pct: roundTo(s.errorPct, 2),
      is_elevated: isElevated,
    };
  });
  return {
    data: pops,
    pops,
    by_pop: pops,
    elevated_count: elevatedCount,
    total_pops: pops.length,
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
  const dimsCountry = result.rollup.dims.get("country") ?? result.rollup.dims.get("asn");
  const retransCount = Math.max(agg?.retrans ?? 0, dimsCountry ? sumAggs(dimsCountry.values()).retrans : 0);
  const transportFields = ["tcp_rtt", "retrans", "ploss", "delivery_rate"] as const;
  const missingFields = Array.isArray(activeLogFieldIds)
    ? (() => {
        const enabled = new Set(activeLogFieldIds);
        return transportFields.filter((f) => !enabled.has(f));
      })()
    : (p50 == null ? ["tcp_rtt"] : []);
  return {
    total_requests: total,
    bandwidth_bytes: total ? agg!.respBytes : null,
    tcp_rtt_p50_ms: p50,
    tcp_rtt_p90_ms: rtt(0.9),
    tcp_rtt_p95_ms: rtt(0.95),
    tcp_rtt_p99_ms: rtt(0.99),
    retrans_rate_pct: total > 0 ? roundTo((retransCount * 100) / total, 2) : null,
    packet_loss_pct: agg?.plossCount ? (agg.plossSum / agg.plossCount) * 100 : null,
    delivery_rate_mbps: agg?.deliveryCount ? ((agg.deliverySum / agg.deliveryCount) * 8) / 1_000_000 : null,
    has_transport_data: Array.isArray(activeLogFieldIds)
      ? missingFields.length < transportFields.length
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
    rollup: meta(result, TRANSPORT_APPROXIMATE, lowerBound),
  };
}

/**
 * True when every requested /network/bundle section can come from summaries:
 * the health core sections, the PoP table and transport. Quality, the map and
 * shielding are read alone (/network-health, /network-quality).
 */
function canServeBundleFromRollup(sections: readonly string[] | undefined): boolean {
  return Boolean(sections?.length) &&
    sections!.every((section) => HEALTH_SECTIONS.has(section) || section === "pop_health" || section === "transport");
}

function hasAnyNetworkFilter(params: NetworkQueryParams): boolean {
  return Boolean(
    params.filter_country ||
    params.filter_pop ||
    (params.filter_asn !== undefined && params.filter_asn !== "") ||
    hasFilterValues(params.filters),
  );
}

function networkSingleFilter(params: NetworkQueryParams): FilteredRollupFilter | null {
  if (params.filter_asn !== undefined && params.filter_asn !== "") return null;
  const fromMs = parseEpochMs(params.start_time);
  const toMs = parseEpochMs(params.end_time);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  if (fromMs % 3_600_000 !== 0 || toMs % 3_600_000 !== 0) return null;
  const hasFilters = hasFilterValues(params.filters);
  if (params.filter_country && !params.filter_pop && !hasFilters) {
    return { field: "country", value: params.filter_country };
  }
  if (params.filter_pop && !params.filter_country && !hasFilters) {
    return { field: "pop", value: params.filter_pop };
  }
  if (!params.filter_country && !params.filter_pop) {
    return singleLowCardFilter(params.filters, undefined, params);
  }
  return null;
}

function filteredNetworkHealthSummary(
  result: RollupResult,
  filter: FilteredRollupFilter,
  activeLogFieldIds?: readonly string[],
) {
  const group = rollupGroup(result.rollup, "filtered_rollups", filter.field);
  if (!group) return null;
  const isTruncated = result.rollup.truncated.has(`filtered_rollups/${filter.field}`);
  const found = group.get(filter.value);
  if (!found && isTruncated) return null;
  const agg = found ?? emptyAgg();
  const rollupMeta = meta(result, HEALTH_APPROXIMATE, isTruncated ? ["summary"] : []);
  const missing = missingTcpFields(agg, activeLogFieldIds);
  const total = stats(agg);
  if (total.reqs === 0) return { ...emptyNetworkHealth(missing), rollup: rollupMeta };
  const medRttUs = total.medRttUs ?? 0;
  const avgPloss = total.avgPloss ?? 0;
  const healthScore = total.medRttUs == null ? null : computeNetworkHealthScore(
    medRttUs, Math.max(1, total.p10RttUs ?? medRttUs), avgPloss, total.errorPct,
  );
  return {
    ...emptyNetworkHealth(missing),
    has_data: true,
    summary: {
      total_requests: total.reqs,
      total_reqs: total.reqs,
      global_health_score: healthScore ?? 0,
      worst_asn: null,
      worst_country: null,
      avg_rtt_ms: roundTo((total.avgRttUs ?? 0) / 1000, 2),
      median_rtt_ms: roundTo(medRttUs / 1000, 2),
      p95_rtt_ms: roundTo((total.p95RttUs ?? 0) / 1000, 2),
      avg_ploss_pct: roundTo(avgPloss <= 1 ? avgPloss * 100 : avgPloss, 2),
      health_score: healthScore,
    },
    rollup: rollupMeta,
  };
}

/** Whether summaries may answer this read at all, before any range or listing is resolved. */
export function networkRollupEligible(path: string, params: NetworkQueryParams): boolean {
  if (params.network_residual || params.quality_parts?.length) return false;
  if (hasAnyNetworkFilter(params)) {
    if (path !== "/api/network/bundle" && path !== "/api/network-health") return false;
    if (!params.sections?.length || !params.sections.every((s) => s === "summary")) return false;
    return networkSingleFilter(params) !== null;
  }
  if (path === "/api/network/bundle") return canServeBundleFromRollup(params.sections);
  if (path === "/api/network-health") return canServeHealthFromRollup(params.sections, params.map_asn);
  return path === "/api/network/pop-health" || path === "/api/network-quality";
}

/**
 * The summary groups and columns unfiltered /network reads: one spec for all
 * its paths, so they share one projection per file, with per-group column
 * narrowing so heavy histograms and group-specific columns are only read from
 * the row groups that hold them.
 */
export const NETWORK_SUMMARY_SPEC = defineSummarySpec({
  groups: ["dims", "series5", "quality", "transport", "sample", "shield_routes", "dim_totals"],
  columns: [
    "label", "requests", "status_5xx", "cache_hits", "resp_bytes_sum", "rtt_sum", "rtt_count", "ploss_sum",
    "ploss_count", "cwnd_sum", "cwnd_count", "rttvar_sum", "rttvar_count", "retrans_count", "lat_sum", "lon_sum",
    "geo_count", "delivery_rate_sum", "delivery_rate_count", "throughput_sum", "throughput_count", "ttfb_sum",
    "sample_key", "rtt_hist", "ttfb_hist", "overhead_hist",
  ],
  only: {
    label: ["dims", "series5", "quality"],
    status_5xx: ["dims", "series5", "transport"],
    cache_hits: ["dims"],
    resp_bytes_sum: ["dims", "transport"],
    ploss_sum: ["dims", "series5", "quality", "transport"],
    ploss_count: ["dims", "series5", "quality", "transport"],
    cwnd_sum: ["dims", "transport"],
    cwnd_count: ["dims", "transport"],
    rttvar_sum: ["dims", "quality", "transport"],
    rttvar_count: ["dims", "quality", "transport"],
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
    rtt_hist: ["dims", "series5", "quality", "transport"],
    ttfb_hist: ["dims"],
    overhead_hist: ["shield_routes"],
  },
  fields: {
    dims: ["country", "asn", "metro", "city", "pop", "proto"],
    series5: ["overall", "asn", "city"],
    quality: ["overall", "region", "asn"],
    transport: ["overall", "proto"],
  },
  wholeBelowBytes: 64 * 1024,
});

/** Summary spec for single-filter /network summary reads (`filtered_rollups` only). */
export const NETWORK_FILTERED_SUMMARY_SPEC = defineSummarySpec({
  groups: ["filtered_rollups", "dim_totals"],
  columns: [
    "requests", "status_5xx", "rtt_sum", "rtt_count", "ploss_sum", "ploss_count",
    "cwnd_count", "rttvar_count", "rtt_hist",
  ],
});

/**
 * Answers a Cloud /network read from v3 summaries, or returns null when the raw
 * scan must: unsupported filters (only hour-aligned single low-card filters on
 * `summary` can use `filtered_rollups`), a section that needs rows (shielding,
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
  /** Null reads whole files; undefined picks the unfiltered or filtered spec. */
  spec?: SummarySpec | null,
) {
  if (!networkRollupEligible(path, params)) return null;
  const fromMs = parseEpochMs(params.start_time);
  const toMs = parseEpochMs(params.end_time);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  const filtered = hasAnyNetworkFilter(params);
  const effectiveSpec = spec === undefined
    ? (filtered ? NETWORK_FILTERED_SUMMARY_SPEC : NETWORK_SUMMARY_SPEC)
    : spec;
  const [result] = await Promise.all([
    queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: effectiveSpec ?? undefined,
      residual: filtered ? undefined : NETWORK_RESIDUAL,
    }),
    loadAsnNames(),
  ]);
  if (!result) return null;
  if (filtered) {
    const filter = networkSingleFilter(params);
    if (!filter) return null;
    const core = filteredNetworkHealthSummary(result, filter, params.active_log_field_ids);
    if (!core) return null;
    return path === "/api/network/bundle" ? networkBundle(core, null, null, null) : core;
  }
  if (path === "/api/network/bundle") {
    const sections = params.sections!;
    const wantsHealth = sections.some((section) => HEALTH_SECTIONS.has(section));
    const core = wantsHealth ? networkHealthFromRollup(result, params) : null;
    if (wantsHealth && core === null) return null;
    const transport = sections.includes("transport") ? transportFromRollup(result, params.active_log_field_ids) : null;
    if (sections.includes("transport") && transport === null) return null;
    return networkBundle(core, null, sections.includes("pop_health") ? popHealthFromRollup(result) : null, transport);
  }
  if (path === "/api/network-quality") return qualityFromRollup(result, params);
  return path === "/api/network-health" ? healthFromRollup(result, params) : popHealthFromRollup(result);
}
