import {
  BOT_UA_CLASSIFY_LIMIT,
  classifyUserAgentCountsSync,
  getCachedWellKnownBots,
  loadWellKnownBots,
  type WellKnownBot,
} from "./bots/classify";
import { parquetMetadata } from "hyparquet";
import { cacheOutcome, cacheRatio, isBlankCacheState, type CacheOutcome } from "./cache-state";
import { Histogram } from "./dashboard/histogram";
import { readColumns } from "./dashboard/parquet";
import type {
  PrefetchedRollupManifest, Rollup, RollupAgg, RollupAsset, RollupOverview, RollupResidual, RollupResult, RollupValue,
} from "./dashboard/rollup-query";
import {
  allCacheOutcomesKnown,
  CACHE_V2_COLUMN,
  cacheOutcomesKnown,
  DEFAULT_RESIDUAL_MAX_BYTES,
  emptyAgg,
  queryRollup,
  rebucketSeries,
  rollupGroup,
  sumAggs,
} from "./dashboard/rollup-query";
import { normalizeProtocolBucket, parseEpochMs, roundTo } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import {
  getOrCreateAgg, getOrCreateSeriesBucket, incrementFieldCount, parquetKind, toBoolean, toFiniteNumber, type ParquetKind,
} from "./residual-primitives";
import { sourceMarkerCompleteProbabilityV2 } from "./source-coverage";
import {
  hasFilterValues, normalizeContentType, singleLowCardFilter, VALUE_ROLLUP_SECTIONS, type FilteredRollupFilter,
} from "./rollup-sections";
import { emptyValueSummary, type ValueQueryParams } from "./value";
import { countsEqual, samplingMeta } from "./dashboard/summaries";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import type { LoggedHour } from "./value-stats";
import {
  VALUE_ALL_FIELDS_BASE,
  VALUE_RAW_ALIASES as RAW_ALIASES,
  VALUE_RAW_ONLY,
  VALUE_SUMMARY_TAB_RESIDUAL,
  VALUE_UNSAMPLED_COVERAGE,
} from "./value-residual";
import { CHART_INTERVAL_SECONDS } from "@/lib/chart-intervals";

export { VALUE_ALL_FIELDS_BASE };

export type ValueRollupBody = Pick<ValueQueryParams, "start_time" | "end_time" | "chart_interval"> & {
  filters?: unknown;
  custom_filters?: unknown;
  sections?: readonly string[] | null;
};

type ValueSummary = ReturnType<typeof emptyValueSummary>;
type ValuePoint = NonNullable<ValueSummary["network"]["protocol_time_series"]>[number];

/** The `value` fields each section reads; summaries without one leave the section to the raw scan. */
const VALUE_FIELDS: Partial<Record<keyof ValueSummary, readonly string[]>> = {
  caching: ["cache", "shield"],
  performance: ["cache"],
  security: ["waf_signal"],
  bots: ["bot_name"],
  io: ["cache", "io", "io_both", "io_pair"],
};

/** The `value` cache-class fields each section reads: a row an older producer classified sends it to raw. */
const CLASS_FIELDS: Partial<Record<keyof ValueSummary, readonly string[]>> = {
  overview: ["cache"],
  caching: ["cache", "shield"],
  performance: ["cache"],
  io: ["cache"],
};

/** Sections with a per-day series: summaries keep `value` rows per UTC day only. */
const DAILY_SECTIONS = new Set<keyof ValueSummary>(["caching", "performance", "io"]);

/** Raw column aliases from `VALUE_SECTION_COLUMNS` that each summary section must fall back on. */
const SECTION_RAW_ALIASES: Record<keyof ValueSummary, readonly (typeof RAW_ALIASES)[number][]> = {
  overview: ["cache_status", "resp_body_size", "resp_body_bytes", "time_elapsed_usec", "waf_action", "ngwaf_decision"],
  caching: ["cache_status", "resp_body_size", "resp_body_bytes", "fastly_is_shield", "is_shield"],
  performance: ["cache_status", "time_elapsed_usec"],
  network: ["protocol", "is_ssl", "tls_version", "ipv6"],
  security: ["waf_action", "ngwaf_decision"],
  bots: ["bot_verified", "verified_bot", "ngwaf_bot_name", "bot_category", "is_bot"],
  io: [
    "resp_body_size", "resp_body_bytes", "fastly_is_shield", "is_shield",
    "content_type", "resp_header_content_type", "ofmt", "ifmt",
  ],
};

const SUMMARY_TAB_SECTIONS: readonly (keyof ValueSummary)[] = ["overview", "caching", "network"];
const SUMMARY_TAB_ALL_FIELDS = [
  ...new Set(SUMMARY_TAB_SECTIONS.flatMap((section) => SECTION_RAW_ALIASES[section])),
  "waf", "cache", "proto", "tls", "is_ipv6",
] as const;

const MODERN_FORMATS = new Set(["webp", "avif", "jpegxl", "jxl"]);

const ASCII = /^[\x00-\x7f]*$/;
/** The exact states older summaries summed into the overview row's HIT and MISS latency sums. */
const LEGACY_LATENCY_STATES: Partial<Record<CacheOutcome, ReadonlySet<string>>> = {
  hit: new Set(["HIT", "HIT-STALE", "HIT-CLUSTER"]),
  miss: new Set(["MISS"]),
};

const FILTERED_VALUE_SECTIONS = new Set<string>(["overview", "caching", "network"]);

/** Whether summaries may answer this /fastly-value read at all, before any range or listing is resolved. */
export function valueRollupEligible(path: string, body: ValueRollupBody): boolean {
  if (!/^\/api\/value\/summary\/*$/.test(path)) return false;
  if (hasFilterValues(body.filters, body.custom_filters)) {
    if (!Array.isArray(body.sections) || body.sections.length === 0) return false;
    if (!body.sections.every((section) => FILTERED_VALUE_SECTIONS.has(section))) return false;
    return singleLowCardFilter(body.filters, body.custom_filters, body, { requireHourAlignment: false }) !== null;
  }
  const servable = new Set<string>(VALUE_ROLLUP_SECTIONS);
  return Array.isArray(body.sections) && body.sections.length > 0 &&
    body.sections.every((section) => servable.has(section));
}

function countWhere(values: Map<string, number> | undefined, match: (value: string) => boolean): number {
  let n = 0;
  for (const [value, count] of values ?? []) if (match(value)) n += count;
  return n;
}

function emptyValue(): RollupValue {
  return {
    requests: 0, respBytes: 0, bytesCount: 0, elapsedSum: 0, elapsedCount: 0, ioIn: 0, ioOut: 0, ratioSum: 0, ratioCount: 0,
    cacheV2Requests: 0,
  };
}

function addValue(into: RollupValue, from: RollupValue) {
  for (const key of Object.keys(into) as (keyof RollupValue)[]) into[key] += from[key];
}

function valueTotals(rollup: Rollup, field: string): Map<string, RollupValue> {
  const out = new Map<string, RollupValue>();
  for (const [value, days] of rollup.value?.get(field) ?? []) {
    const into = out.get(value) ?? emptyValue();
    out.set(value, into);
    for (const sums of days.values()) addValue(into, sums);
  }
  return out;
}

function valueByDay(rollup: Rollup, field: string): Map<number, Map<string, RollupValue>> {
  const out = new Map<number, Map<string, RollupValue>>();
  for (const [value, days] of rollup.value?.get(field) ?? []) {
    for (const [day, sums] of days) {
      const values = out.get(day) ?? new Map<string, RollupValue>();
      out.set(day, values);
      const into = values.get(value) ?? emptyValue();
      values.set(value, into);
      addValue(into, sums);
    }
  }
  return out;
}

const sumOf = (values: Iterable<RollupValue>) => {
  const out = emptyValue();
  for (const v of values) addValue(out, v);
  return out;
};

function trimmedValueTotals(rollup: Rollup, field: string): Map<string, RollupValue> {
  const out = new Map<string, RollupValue>();
  for (const [value, v] of valueTotals(rollup, field)) {
    const key = value.trim();
    if (!key) continue;
    const into = out.get(key) ?? emptyValue();
    out.set(key, into);
    addValue(into, v);
  }
  return out;
}

function topByRequests(totals: Map<string, RollupValue>, limit: number): [string, number][] {
  return [...totals]
    .map(([value, v]) => [value, v.requests] as [string, number])
    .sort(([a, x], [b, y]) => y - x || (a < b ? -1 : a > b ? 1 : 0))
    .slice(0, limit);
}

const observed = (value: string) => !["", "-", "null"].includes(value.trim().toLowerCase());

/**
 * The requested /fastly-value sections from merged summaries, shaped like
 * `queryValueSummary`, or null when they can't match it. Counts come from the
 * `all_fields` value counts (which skip nulls, as the raw `COUNT`s do) and the
 * per-day `value` rows; a field cut to its top K falls back, except the top-20
 * WAF signal, bot and format-pair lists, whose counts become lower bounds.
 * The overview, caching, performance and IO figures come from the `value`
 * cache-class rows, which split cache states as the shared classifier does;
 * any such row an older producer classified sends those sections to raw.
 * Summaries written before the rows answer the overview from the overview
 * row's HIT/MISS sums: exact when its producer classified every request, and
 * otherwise only while every cache state is one an older producer summed.
 * Day series need a "1 day" chart interval. The p99 latency comes from the
 * elapsed histogram (`approximate`). The protocol series rebuckets `series5`
 * request counts by protocol. WAF decisions, verified bots, image content
 * types and URL-level opportunities aren't in Cloud logs, so they read as the
 * raw scan's empty values, and any of those columns logged as a custom field
 * falls back.
 */
export function valueSummaryFromRollup(
  result: RollupResult,
  body: ValueRollupBody,
  preloadedBots?: readonly WellKnownBot[],
): (Partial<ValueSummary> & { rollup: NetworkRollupMeta & { logged_hours?: LoggedHour[] } }) | null {
  const { rollup } = result;
  const { fields, truncated, overview } = rollup;
  const sections = (body.sections ?? []) as (keyof ValueSummary)[];
  const want = (section: keyof ValueSummary) => sections.includes(section);
  if (!overview || sections.some((section) => (SECTION_RAW_ALIASES[section] ?? RAW_ALIASES).some((alias) => fields.has(alias)))) {
    return null;
  }
  const hasValue = (field: string) => rollup.present?.has(`value/${field}`) === true;
  const daily = (CHART_INTERVAL_SECONDS[body.chart_interval ?? "1 day"] ?? 86400) === 86400;
  for (const section of sections) {
    const needs = VALUE_FIELDS[section];
    if (!needs) continue;
    if (!needs.every(hasValue) || (DAILY_SECTIONS.has(section) && !daily)) return null;
  }
  const byClass = hasValue("cache") ? valueTotals(rollup, "cache") : null;
  if (byClass && ["cache", "shield", "io"].some((field) => truncated.has(`value/${field}`))) return null;
  const classified = (field: string) =>
    [...rollup.value?.get(field)?.values() ?? []].every((days) => allCacheOutcomesKnown(days.values()));
  if (byClass && sections.some((section) => !(CLASS_FIELDS[section] ?? []).every(classified))) return null;
  const wafMap = fields.get("waf");
  const hasWafField = (wafMap?.size ?? 0) > 0;
  if ((want("overview") || want("security")) && truncated.has("all_fields/waf")) return null;
  if (want("overview") || want("security")) {
    const inspected = countWhere(wafMap, (v) => /^(true|1)$/i.test(v));
    if (overview.threatsBlocked > inspected || (want("security") && inspected > 0)) return null;
  }
  const needed = [
    ...(want("overview") && !byClass ? ["cache"] : []),
    ...(want("network") ? ["proto", "tls", "is_ipv6"] : []),
    ...(want("io") ? ["io_output_format"] : []),
  ];
  if (needed.some((field) => truncated.has(`all_fields/${field}`))) return null;
  for (const field of ["cache", "proto"]) {
    if (needed.includes(field) && [...fields.get(field)?.keys() ?? []].some((value) => !ASCII.test(value))) return null;
  }
  const meta: NetworkRollupMeta & { logged_hours?: LoggedHour[] } = {
    data_from: new Date(result.dataFromMs).toISOString(),
    data_through: new Date(result.dataThroughMs).toISOString(),
    approximate: [],
    lower_bound: [],
  };
  if (want("overview")) {
    // The adapter compares these with Fastly Platform Metrics hours and drops them from the answer.
    const hourly = rebucketSeries(rollup, "overall", 3_600_000)?.get("") ?? new Map();
    meta.logged_hours = [...hourly].sort(([a], [z]) => a - z).map(([t, agg]) => [t, agg.requests, agg.respBytes]);
  }
  const out = emptyValueSummary();
  const total = overview.requests;
  const pick = () => ({
    ...Object.fromEntries(sections.map((section) => [section, out[section]])),
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: meta,
  });
  if (!total) return pick();

  const cls = (name: string) => byClass?.get(name) ?? emptyValue();
  const hasCache = byClass ? [...byClass].some(([name, v]) => name !== "" && v.requests > 0) : false;
  const hits = cls("HIT").requests;
  const offload = hasCache ? roundTo(hits * 100 / total, 1) : null;
  const avgOf = (v: RollupValue) => (v.elapsedCount ? roundTo(v.elapsedSum / v.elapsedCount / 1000, 2) : null);
  const avgHit = avgOf(cls("HIT"));
  const avgMiss = avgOf(cls("MISS"));
  const acceleration = avgHit !== null && avgHit > 0 && avgMiss !== null ? roundTo(avgMiss / avgHit, 1) : null;
  const days = byClass ? [...valueByDay(rollup, "cache")].sort(([a], [b]) => a - b) : [];

  if (want("overview")) {
    const threatsBlocked = hasWafField ? overview.threatsBlocked : null;
    if (byClass) {
      const bytes = sumOf(byClass.values());
      out.overview = {
        total_requests: total,
        total_bandwidth_bytes: bytes.bytesCount ? roundTo(bytes.respBytes, 2) : null,
        origin_offload_pct: offload,
        cache_acceleration_factor: acceleration,
        threats_blocked: threatsBlocked,
        edge_hit_requests: hasCache ? hits : null,
        origin_requests: hasCache
          ? cls("MISS").requests + cls("PASS").requests + cls("ERROR").requests
          : null,
      };
    } else {
      const cache = fields.get("cache");
      const state = (outcome: CacheOutcome) => countWhere(cache, (value) => cacheOutcome(value) === outcome);
      if (!cacheOutcomesKnown(overview)) {
        for (const value of cache?.keys() ?? []) {
          if (LEGACY_LATENCY_STATES[cacheOutcome(value)]?.has(value) === false) return null;
        }
      }
      if (overview.totalBandwidth === 0) return null;
      const hits = state("hit");
      const hasCache = countWhere(cache, (value) => value !== "") > 0;
      const avg = (sum: number, n: number) => (n ? roundTo(sum / n / 1000, 2) : null);
      const avgHit = avg(overview.hitElapsedSum, overview.hitElapsedCount);
      const avgMiss = avg(overview.missElapsedSum, overview.missElapsedCount);
      out.overview = {
        total_requests: total,
        total_bandwidth_bytes: roundTo(overview.totalBandwidth, 2),
        origin_offload_pct: hasCache ? roundTo(hits * 100 / total, 1) : null,
        cache_acceleration_factor: avgHit !== null && avgHit > 0 && avgMiss !== null ? roundTo(avgMiss / avgHit, 1) : null,
        threats_blocked: threatsBlocked,
        edge_hit_requests: hasCache ? hits : null,
        origin_requests: hasCache ? state("miss") + state("pass") + state("error") : null,
      };
    }
  }

  if (want("caching")) {
    const shieldByClass = valueTotals(rollup, "shield");
    const shieldHitRatio = cacheRatio({
      hit: shieldByClass.get("HIT")?.requests ?? 0,
      miss: shieldByClass.get("MISS")?.requests ?? 0,
    }, "hit_ratio", 100);
    const bytes = sumOf(byClass!.values());
    const offloadSeries: ValuePoint[] = [];
    const stateSeries: ValuePoint[] = [];
    if (hasCache) {
      for (const [day, values] of days) {
        const time = new Date(day).toISOString();
        const n = (name: string) => values.get(name)?.requests ?? 0;
        const dayTotal = sumOf(values.values()).requests;
        offloadSeries.push({ time, value: roundTo(n("HIT") * 100 / dayTotal, 1) });
        for (const name of ["HIT", "MISS", "PASS"]) stateSeries.push({ time, value: n(name), category: name });
        const other = dayTotal - n("HIT") - n("MISS") - n("PASS");
        if (other) stateSeries.push({ time, value: other, category: "OTHER" });
      }
    }
    out.caching = {
      total_requests: total,
      hit_requests: hasCache ? hits : 0,
      miss_requests: hasCache ? cls("MISS").requests : null,
      pass_requests: hasCache ? cls("PASS").requests : null,
      synth_requests: hasCache ? cls("SYNTH").requests : null,
      origin_offload_pct: offload,
      bandwidth_saved_bytes: bytes.bytesCount ? cls("HIT").respBytes : null,
      shield_effectiveness_pct: shieldHitRatio === null ? null : roundTo(shieldHitRatio, 1),
      offload_time_series: offloadSeries,
      cache_state_time_series: stateSeries,
    };
  }

  if (want("performance")) {
    const elapsed = sumAggs(rollup.series.get("overall")?.get("")?.values() ?? []).hists.elapsed;
    const p99 = elapsed?.quantile(0.99);
    const series: ValuePoint[] = [];
    for (const [day, values] of days) {
      const time = new Date(day).toISOString();
      for (const [name, category] of [["HIT", "hit"], ["MISS", "miss"]] as const) {
        const v = values.get(name);
        if (v?.elapsedCount) series.push({ time, value: v.elapsedSum / v.elapsedCount / 1000, category });
      }
    }
    out.performance = {
      total_requests: total,
      cache_accel_factor: acceleration,
      avg_hit_latency_ms: avgHit,
      avg_miss_latency_ms: avgMiss,
      p99_latency_ms: p99 == null ? null : roundTo(p99 / 1000, 2),
      latency_time_series: series,
    };
    if (p99 != null) meta.approximate.push("performance.p99_latency_ms");
  }

  if (want("security")) {
    out.security.total_requests = total;
    if (hasWafField) {
      out.security.waf_blocked = 0;
      out.security.waf_logged = 0;
      out.security.waf_passed = 0;
    }
    out.security.top_waf_signals = topByRequests(trimmedValueTotals(rollup, "waf_signal"), 10)
      .map(([signal, count]) => ({ signal, count }));
    if (truncated.has("value/waf_signal")) meta.lower_bound.push("security.top_waf_signals");
  }

  if (want("bots")) {
    const names = valueTotals(rollup, "bot_name");
    const bots = rollup.valueTotals?.get("bot_name") ?? sumOf(names.values()).requests;
    const verifiedCount = rollup.binsTotals?.get("verified_bot") ?? 0;
    const hasWafSig = valueTotals(rollup, "waf_signal").size > 0 || verifiedCount > 0;
    let botRequests: number | null = bots || null;
    let topBots = topByRequests(trimmedValueTotals(rollup, "bot_name"), 10).map(([name, count]) => ({ name, count }));
    if (bots === 0) {
      const uaEntries = [...fields.get("ua") ?? []]
        .filter(([ua, cnt]) => ua !== "" && cnt > 0)
        .sort(([a, x], [b, y]) => y - x || (a < b ? -1 : a > b ? 1 : 0));
      if (uaEntries.length > 0) {
        if (truncated.has("all_fields/ua")) return null;
        const wellKnown = preloadedBots ?? getCachedWellKnownBots();
        if (!wellKnown) return null;
        const classified = classifyUserAgentCountsSync(
          uaEntries.slice(0, BOT_UA_CLASSIFY_LIMIT),
          10,
          wellKnown,
        );
        botRequests = classified.matchedRequests;
        topBots = classified.top.map((b) => ({ name: b.name, count: b.request_count }));
      }
    }
    out.bots = {
      total_requests: total,
      bot_requests: botRequests,
      verified_bots: hasWafSig ? verifiedCount : null,
      top_bots: topBots,
    };
    if (truncated.has("value/bot_name")) meta.lower_bound.push("bots.top_bots");
  }

  if (want("io")) {
    if (truncated.has("assets/asset")) return null;
    let imageRequests = 0;
    for (const [key, asset] of rollup.assets ?? []) {
      if ((JSON.parse(key) as unknown[])[0] === "Images") imageRequests += asset.requests;
    }
    if (imageRequests > 0) return null;
    const legs = valueTotals(rollup, "io");
    const io = sumOf(legs.values());
    const shieldLeg = legs.get("false");
    const both = sumOf(valueTotals(rollup, "io_both").values());
    const ioDays = valueByDay(rollup, "io");
    const bothDays = valueByDay(rollup, "io_both");
    const ioSeries: ValuePoint[] = [];
    const bandwidthSeries: ValuePoint[] = [];
    const savedSeries: ValuePoint[] = [];
    for (const [day] of days) {
      const time = new Date(day).toISOString();
      const dayIo = sumOf(ioDays.get(day)?.values() ?? []);
      const dayBoth = sumOf(bothDays.get(day)?.values() ?? []);
      ioSeries.push({ time, value: dayIo.requests });
      if (dayIo.bytesCount) bandwidthSeries.push({ time, value: dayIo.respBytes });
      if (dayBoth.requests) savedSeries.push({ time, value: dayBoth.ioIn - dayBoth.ioOut });
    }
    const formats = [...fields.get("io_output_format") ?? []]
      .filter(([format, count]) => format !== "" && count > 0)
      .sort(([a, x], [b, y]) => y - x || (a < b ? -1 : a > b ? 1 : 0));
    const formatTotal = formats.reduce((sum, [, count]) => sum + count, 0);
    const modern = formats.reduce((sum, [format, count]) => sum + (MODERN_FORMATS.has(format.toLowerCase()) ? count : 0), 0);
    const pairs = valueTotals(rollup, "io_pair");
    out.io = {
      ...out.io,
      total_requests: total,
      io_transforms: io.requests,
      io_bandwidth_bytes: io.bytesCount ? io.respBytes : null,
      io_shield_bandwidth_bytes: shieldLeg?.bytesCount ? shieldLeg.respBytes : null,
      io_pct_of_traffic: total > 0 ? roundTo(io.requests * 100 / total, 2) : null,
      modern_format_pct: formatTotal ? roundTo(modern * 100 / formatTotal, 2) : null,
      image_request_count: 0,
      image_bandwidth_bytes: null,
      io_actual_bandwidth_saved_bytes: both.requests ? both.ioIn - both.ioOut : null,
      io_actual_compression_ratio: both.requests && both.ioOut > 0 ? roundTo(both.ioIn / both.ioOut, 2) : null,
      io_time_series: ioSeries,
      io_bandwidth_time_series: bandwidthSeries,
      io_compression_time_series: savedSeries,
      format_distribution: formats.map(([format, count]) => ({ format, count, pct: roundTo(count * 100 / formatTotal, 2) })),
      optimization_opportunities: [],
      io_format_conversion_pairs: topByRequests(pairs, 20).map(([key, count]) => {
        const [input_format, output_format] = JSON.parse(key) as [string, string];
        const v = pairs.get(key)!;
        return { input_format, output_format, count, avg_ratio: v.ratioCount ? roundTo(v.ratioSum / v.ratioCount, 2) : null };
      }),
    };
    if (truncated.has("value/io_pair")) meta.lower_bound.push("io.io_format_conversion_pairs");
  }

  if (want("network")) {
    const proto = fields.get("proto");
    const tls = fields.get("tls");
    const ipv6 = fields.get("is_ipv6");
    const protocolSamples = countWhere(proto, observed);
    const tlsSamples = countWhere(tls, (value) => value === "" || observed(value));
    const ipv6Samples = countWhere(ipv6, () => true);
    const pct = (samples: number, n: number) => (samples ? roundTo(n * 100 / total, 1) : null);
    const series: ValuePoint[] = [];
    if (protocolSamples) {
      if (truncated.has("series5/proto")) return null;
      const bucketMs = (CHART_INTERVAL_SECONDS[body.chart_interval ?? "1 day"] ?? 86400) * 1000;
      const overall = rebucketSeries(rollup, "overall", bucketMs);
      const byProto = rebucketSeries(rollup, "proto", bucketMs);
      if (!overall || !byProto) return null;
      const buckets = new Map<number, { total: number; h3: number; h2: number; h11: number }>();
      for (const [t, agg] of overall.get("") ?? []) buckets.set(t, { total: agg.requests, h3: 0, h2: 0, h11: 0 });
      for (const [value, byBucket] of byProto) {
        const protocol = normalizeProtocolBucket(value);
        const key = protocol === "HTTP/3" ? "h3" : protocol === "HTTP/2" ? "h2" : protocol === "HTTP/1.1" ? "h11" : null;
        if (!key) continue;
        for (const [t, agg] of byBucket) {
          const bucket = buckets.get(t);
          if (!bucket) return null;
          bucket[key] += agg.requests;
        }
      }
      for (const [t, b] of [...buckets].sort(([a], [z]) => a - z)) {
        const time = new Date(t).toISOString();
        for (const [key, category] of [["h3", "HTTP/3"], ["h2", "HTTP/2"], ["h11", "HTTP/1.1"]] as const) {
          if (b[key]) series.push({ time, value: b[key], category });
        }
        const other = b.total - b.h3 - b.h2 - b.h11;
        if (other) series.push({ time, value: other, category: "Other" });
      }
    }
    out.network = {
      total_requests: total,
      http3_pct: pct(protocolSamples, countWhere(proto, (value) => normalizeProtocolBucket(value) === "HTTP/3")),
      h2_pct: pct(protocolSamples, countWhere(proto, (value) => normalizeProtocolBucket(value) === "HTTP/2")),
      tls_pct: countsEqual(tlsSamples, total) ? pct(tlsSamples, countWhere(tls, observed)) : null,
      ipv6_pct: (rollup.present?.has(VALUE_RAW_ONLY) || rollup.present?.has(VALUE_UNSAMPLED_COVERAGE)) && countsEqual(ipv6Samples, total)
        ? pct(ipv6Samples, ipv6?.get("true") ?? 0) : null,
      protocol_time_series: series,
    };
  }
  return pick();
}

function filteredValueRows(
  rollup: Rollup,
  filter: FilteredRollupFilter,
  metric: string,
): { totals: Map<string, RollupValue>; byBucket: Map<number, Map<string, RollupValue>> } | null {
  if (rollup.loaded && !rollup.loaded.has("filtered_value")) return null;
  const field = `${filter.field}:${metric}`;
  if (!rollup.present?.has(`filtered_value/${field}`)) return null;
  if (rollup.truncated.has(`filtered_value/${field}`)) return null;
  const totals = new Map<string, RollupValue>();
  const byBucket = new Map<number, Map<string, RollupValue>>();
  for (const [encodedKey, buckets] of rollup.filteredValue?.get(field) ?? []) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(encodedKey);
    } catch {
      return null;
    }
    if (!Array.isArray(parsed) || parsed.length !== 2 || typeof parsed[0] !== "string" || typeof parsed[1] !== "string") {
      return null;
    }
    const [fVal, dimVal] = parsed;
    if (fVal !== filter.value) continue;
    const intoTotal = totals.get(dimVal) ?? emptyValue();
    totals.set(dimVal, intoTotal);
    for (const [bkt, sums] of buckets) {
      if (!cacheOutcomesKnown(sums)) return null;
      addValue(intoTotal, sums);
      const bucketMap = byBucket.get(bkt) ?? new Map<string, RollupValue>();
      byBucket.set(bkt, bucketMap);
      const intoBucket = bucketMap.get(dimVal) ?? emptyValue();
      bucketMap.set(dimVal, intoBucket);
      addValue(intoBucket, sums);
    }
  }
  return { totals, byBucket };
}

function filteredValueSummary(
  result: RollupResult,
  filter: FilteredRollupFilter,
  body: ValueRollupBody,
): (Partial<ValueSummary> & { rollup: NetworkRollupMeta & { logged_hours?: LoggedHour[] } }) | null {
  const { rollup } = result;
  const sections = (body.sections ?? []) as (keyof ValueSummary)[];
  const want = (section: keyof ValueSummary) => sections.includes(section);
  const daily = (CHART_INTERVAL_SECONDS[body.chart_interval ?? "1 day"] ?? 86400) === 86400;
  if (want("caching") && !daily) return null;

  const needCache = want("overview") || want("caching");
  const needShield = want("caching");
  const needNet = want("network");
  const cacheData = needCache ? filteredValueRows(rollup, filter, "cache") : null;
  const shieldData = needShield ? filteredValueRows(rollup, filter, "shield") : null;
  const protoData = needNet ? filteredValueRows(rollup, filter, "proto") : null;
  const tlsData = needNet ? filteredValueRows(rollup, filter, "tls") : null;
  const ipv6Data = needNet ? filteredValueRows(rollup, filter, "is_ipv6") : null;

  if ((needCache && !cacheData) || (needShield && !shieldData) || (needNet && (!protoData || !tlsData || !ipv6Data))) {
    return sections.length === 1 && sections[0] === "overview"
      ? filteredValueOverview(result, filter)
      : null;
  }

  const meta: NetworkRollupMeta & { logged_hours?: LoggedHour[] } = {
    data_from: new Date(result.dataFromMs).toISOString(),
    data_through: new Date(result.dataThroughMs).toISOString(),
    approximate: [],
    lower_bound: [],
  };
  const out = emptyValueSummary();
  const pick = () => ({
    ...Object.fromEntries(sections.map((section) => [section, out[section]])),
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: meta,
  });

  const total = sumOf((cacheData ?? protoData)!.totals.values()).requests;
  if (!total) return pick();

  if (cacheData) {
    const byClass = cacheData.totals;
    const cls = (name: string) => byClass.get(name) ?? emptyValue();
    const hasCache = [...byClass].some(([name, v]) => name !== "" && v.requests > 0);
    const hits = cls("HIT").requests;
    const offload = hasCache ? roundTo((hits * 100) / total, 1) : null;
    const avgOf = (v: RollupValue) => (v.elapsedCount ? roundTo(v.elapsedSum / v.elapsedCount / 1000, 2) : null);
    const avgHit = avgOf(cls("HIT"));
    const avgMiss = avgOf(cls("MISS"));
    const acceleration = avgHit !== null && avgHit > 0 && avgMiss !== null ? roundTo(avgMiss / avgHit, 1) : null;
    const bytes = sumOf(byClass.values());

    if (want("overview")) {
      out.overview = {
        total_requests: total,
        total_bandwidth_bytes: bytes.bytesCount ? roundTo(bytes.respBytes, 2) : null,
        origin_offload_pct: offload,
        cache_acceleration_factor: acceleration,
        threats_blocked: null,
        edge_hit_requests: hasCache ? hits : null,
        origin_requests: hasCache
          ? cls("MISS").requests + cls("PASS").requests + cls("ERROR").requests
          : null,
      };
    }

    if (want("caching")) {
      const shieldByClass = shieldData!.totals;
      const shieldHitRatio = cacheRatio({
        hit: shieldByClass.get("HIT")?.requests ?? 0,
        miss: shieldByClass.get("MISS")?.requests ?? 0,
      }, "hit_ratio", 100);
      const offloadSeries: ValuePoint[] = [];
      const stateSeries: ValuePoint[] = [];
      if (hasCache) {
        for (const [day, values] of [...cacheData.byBucket].sort(([a], [b]) => a - b)) {
          const time = new Date(day).toISOString();
          const n = (name: string) => values.get(name)?.requests ?? 0;
          const dayTotal = sumOf(values.values()).requests;
          offloadSeries.push({ time, value: roundTo((n("HIT") * 100) / dayTotal, 1) });
          for (const name of ["HIT", "MISS", "PASS"]) stateSeries.push({ time, value: n(name), category: name });
          const other = dayTotal - n("HIT") - n("MISS") - n("PASS");
          if (other) stateSeries.push({ time, value: other, category: "OTHER" });
        }
      }
      out.caching = {
        total_requests: total,
        hit_requests: hasCache ? hits : 0,
        miss_requests: hasCache ? cls("MISS").requests : null,
        pass_requests: hasCache ? cls("PASS").requests : null,
        synth_requests: hasCache ? cls("SYNTH").requests : null,
        origin_offload_pct: offload,
        bandwidth_saved_bytes: bytes.bytesCount ? cls("HIT").respBytes : null,
        shield_effectiveness_pct: shieldHitRatio === null ? null : roundTo(shieldHitRatio, 1),
        offload_time_series: offloadSeries,
        cache_state_time_series: stateSeries,
      };
    }
  }

  if (want("network")) {
    const protoTotals = protoData!.totals;
    let protocolSamples = 0;
    let h3Total = 0;
    let h2Total = 0;
    for (const [dimVal, sums] of protoTotals) {
      if (!observed(dimVal)) continue;
      protocolSamples += sums.requests;
      const bucket = normalizeProtocolBucket(dimVal);
      if (bucket === "HTTP/3") h3Total += sums.requests;
      else if (bucket === "HTTP/2") h2Total += sums.requests;
    }
    const tlsTrue = tlsData!.totals.get("true")?.requests ?? 0;
    const tlsSamples = tlsTrue + (tlsData!.totals.get("false")?.requests ?? 0);
    const ipv6True = ipv6Data!.totals.get("true")?.requests ?? 0;
    const ipv6Samples = ipv6True + (ipv6Data!.totals.get("false")?.requests ?? 0);
    const pct = (samples: number, n: number) => (samples ? roundTo((n * 100) / total, 1) : null);
    const series: ValuePoint[] = [];
    if (protocolSamples) {
      const bucketMs = (CHART_INTERVAL_SECONDS[body.chart_interval ?? "1 day"] ?? 86400) * 1000;
      if (bucketMs % rollup.seriesStepMs !== 0) return null;
      const buckets = new Map<number, { total: number; h3: number; h2: number; h11: number }>();
      for (const [rawT, dimMap] of protoData!.byBucket) {
        const t = Math.floor(rawT / bucketMs) * bucketMs;
        const b = buckets.get(t) ?? { total: 0, h3: 0, h2: 0, h11: 0 };
        buckets.set(t, b);
        for (const [dimVal, sums] of dimMap) {
          b.total += sums.requests;
          if (!observed(dimVal)) continue;
          const protocol = normalizeProtocolBucket(dimVal);
          if (protocol === "HTTP/3") b.h3 += sums.requests;
          else if (protocol === "HTTP/2") b.h2 += sums.requests;
          else if (protocol === "HTTP/1.1") b.h11 += sums.requests;
        }
      }
      for (const [t, b] of [...buckets].sort(([a], [z]) => a - z)) {
        const time = new Date(t).toISOString();
        for (const [key, category] of [["h3", "HTTP/3"], ["h2", "HTTP/2"], ["h11", "HTTP/1.1"]] as const) {
          if (b[key]) series.push({ time, value: b[key], category });
        }
        const other = b.total - b.h3 - b.h2 - b.h11;
        if (other) series.push({ time, value: other, category: "Other" });
      }
    }
    out.network = {
      total_requests: total,
      http3_pct: pct(protocolSamples, h3Total),
      h2_pct: pct(protocolSamples, h2Total),
      tls_pct: countsEqual(tlsSamples, total) ? pct(tlsSamples, tlsTrue) : null,
      ipv6_pct: (rollup.present?.has(VALUE_RAW_ONLY) || rollup.present?.has(VALUE_UNSAMPLED_COVERAGE)) && countsEqual(ipv6Samples, total)
        ? pct(ipv6Samples, ipv6True) : null,
      protocol_time_series: series,
    };
  }
  return pick();
}

function filteredValueOverview(
  result: RollupResult,
  filter: FilteredRollupFilter,
): (Partial<ValueSummary> & { rollup: NetworkRollupMeta & { logged_hours?: LoggedHour[] } }) | null {
  const group = rollupGroup(result.rollup, "filtered_rollups", filter.field);
  if (!group) return null;
  const isTruncated = result.rollup.truncated.has(`filtered_rollups/${filter.field}`);
  const found = group.get(filter.value);
  if (!found && isTruncated) return null;
  if (found && !cacheOutcomesKnown(found)) return null;
  const agg = found ?? emptyAgg();
  const total = agg.requests;
  const hits = agg.hitRequests;
  const originReqs = agg.missRequests + agg.passRequests + agg.errorRequests;
  const hasCache = hits + originReqs > 0;
  return {
    overview: {
      total_requests: total,
      total_bandwidth_bytes: agg.respBytes || null,
      origin_offload_pct: total > 0 && hasCache ? roundTo((hits * 100) / total, 1) : null,
      threats_blocked: null,
      cache_acceleration_factor: null,
      edge_hit_requests: hasCache ? hits : null,
      origin_requests: hasCache ? originReqs : null,
    },
    ...samplingMeta(result.rollup.minSampleProb),
    rollup: {
      data_from: new Date(result.dataFromMs).toISOString(),
      data_through: new Date(result.dataThroughMs).toISOString(),
      approximate: [],
      lower_bound: isTruncated ? ["overview"] : [],
    },
  };
}

const VALUE_SUMMARY_ONLY = {
  count: ["all_fields", "value"],
  requests: ["overview", "series5", "value", "bins", "assets"],
  [CACHE_V2_COLUMN]: ["overview", "value"],
  resp_bytes_sum: ["series5", "value", "assets"],
  total_bandwidth_bytes: ["overview"],
  threats_blocked: ["overview"],
  hit_elapsed_sum: ["overview"],
  hit_elapsed_count: ["overview"],
  miss_elapsed_sum: ["overview"],
  miss_elapsed_count: ["overview"],
  elapsed_sum: ["value"],
  elapsed_count: ["value"],
  io_in_sum: ["value"],
  io_out_sum: ["value"],
  ratio_sum: ["value"],
  ratio_count: ["value"],
} as const;

/** The summary groups and columns /fastly-value reads unfiltered. */
export const VALUE_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "series5", "all_fields", "field_totals", "dim_totals", "value", "bins", "assets", "ins_source"],
  columns: [
    "count", "requests", "resp_bytes_sum", "total_bandwidth_bytes", "threats_blocked", CACHE_V2_COLUMN,
    "hit_elapsed_sum", "hit_elapsed_count", "miss_elapsed_sum", "miss_elapsed_count",
    "elapsed_hist", "elapsed_sum", "elapsed_count", "io_in_sum", "io_out_sum", "ratio_sum", "ratio_count",
  ],
  only: {
    ...VALUE_SUMMARY_ONLY,
    elapsed_hist: ["series5"],
  },
  fields: {
    series5: ["overall", "proto"],
    all_fields: [...VALUE_ALL_FIELDS_BASE, "ua"],
    bins: ["verified_bot"],
    ins_source: ["!sampling:unsampled_v2"],
  },
  wholeBelowBytes: 512 * 1024,
});

/** Narrower summary spec for unfiltered Summary-tab reads (`overview`, `caching`, `network`). */
export const VALUE_SUMMARY_TAB_SPEC = defineSummarySpec({
  groups: ["overview", "series5", "all_fields", "field_totals", "dim_totals", "value", "ins_source"],
  columns: [
    "count", "requests", "resp_bytes_sum", "total_bandwidth_bytes", "threats_blocked", CACHE_V2_COLUMN,
    "hit_elapsed_sum", "hit_elapsed_count", "miss_elapsed_sum", "miss_elapsed_count",
    "elapsed_sum", "elapsed_count", "io_in_sum", "io_out_sum", "ratio_sum", "ratio_count",
  ],
  only: {
    ...VALUE_SUMMARY_ONLY,
    requests: ["overview", "series5", "value"],
    resp_bytes_sum: ["series5", "value"],
  },
  fields: {
    series5: ["overall", "proto"],
    all_fields: SUMMARY_TAB_ALL_FIELDS,
    value: ["cache", "shield"],
    ins_source: ["!sampling:unsampled_v2"],
  },
  wholeBelowBytes: 512 * 1024,
});

/** The summary groups and columns /fastly-value reads for filtered overview, caching, and network. */
export const VALUE_FILTERED_SUMMARY_SPEC = defineSummarySpec({
  groups: ["filtered_rollups", "filtered_value", "dim_totals", "ins_source"],
  columns: [
    "requests", "hit_requests", "miss_requests", "pass_requests", "error_requests",
    CACHE_V2_COLUMN, "resp_bytes_sum", "count", "elapsed_sum", "elapsed_count",
  ],
  only: {
    requests: ["filtered_rollups", "filtered_value"],
    [CACHE_V2_COLUMN]: ["filtered_rollups", "filtered_value"],
    hit_requests: ["filtered_rollups"],
    miss_requests: ["filtered_rollups"],
    pass_requests: ["filtered_rollups"],
    error_requests: ["filtered_rollups"],
    resp_bytes_sum: ["filtered_rollups", "filtered_value"],
    count: ["filtered_value"],
    elapsed_sum: ["filtered_value"],
    elapsed_count: ["filtered_value"],
  },
  fields: {
    ins_source: ["!sampling:unsampled_v2"],
  },
  wholeBelowBytes: 512 * 1024,
});

const FILTERED_SERIES_STEP_MS = 300_000;
const FILTERED_DAY_MS = 86_400_000;
const FILTERED_RESIDUAL_MAX_BYTES = DEFAULT_RESIDUAL_MAX_BYTES;
const FILTERED_PARQUET_KIND_POLICY = { boolean: true, int32: true, float32: true } as const;
const FILTERED_VALUE_METRICS = ["cache", "shield", "proto", "tls", "is_ipv6"] as const;
const FILTERED_CACHE_CLASS: Record<CacheOutcome, string> = {
  hit: "HIT", miss: "MISS", pass: "PASS", synthetic: "SYNTH", error: "ERROR", other: "OTHER",
};

function matchesFilteredValue(filter: FilteredRollupFilter, raw: unknown): boolean {
  if (raw == null) return false;
  if (filter.field === "edge") {
    const flag = toBoolean(raw);
    return flag !== null && (flag ? "true" : "false") === filter.value;
  }
  if (filter.field === "content_type") {
    if (typeof raw !== "string") return false;
    const label = normalizeContentType(raw);
    return label !== "" && label === filter.value;
  }
  let text: string | null = null;
  if (typeof raw === "string") text = raw;
  else if (typeof raw === "number" || typeof raw === "bigint") text = String(raw);
  else if (typeof raw === "boolean") text = raw ? "true" : "false";
  return text !== null && text !== "" && text === filter.value;
}

function residualProtoBucket(raw: unknown): string {
  const trimmed = typeof raw === "string" ? raw.trim() : "";
  const lower = trimmed.toLowerCase();
  if (trimmed === "" || lower === "-" || lower === "null") return "";
  const bucket = normalizeProtocolBucket(trimmed);
  return bucket === "HTTP/3" || bucket === "HTTP/2" || bucket === "HTTP/1.1" ? bucket : "Other";
}

function residualTlsState(raw: unknown): "true" | "false" | null {
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw !== "string") return null;
  if (raw === "") return "false";
  const trimmed = raw.trim().toLowerCase();
  if (trimmed === "" || trimmed === "-" || trimmed === "null") return null;
  return "true";
}

function residualIpv6State(raw: unknown): "true" | "false" | null {
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim().toLowerCase();
  return trimmed === "true" ? "true" : trimmed === "false" ? "false" : null;
}

function getOrCreateFilteredValue(
  table: Map<string, Map<string, Map<number, RollupValue>>>,
  field: string,
  key: string,
  bucket: number,
): RollupValue {
  let byKey = table.get(field);
  if (!byKey) {
    byKey = new Map();
    table.set(field, byKey);
  }
  let byBucket = byKey.get(key);
  if (!byBucket) {
    byBucket = new Map();
    byKey.set(key, byBucket);
  }
  let sums = byBucket.get(bucket);
  if (!sums) {
    sums = emptyValue();
    byBucket.set(bucket, sums);
  }
  return sums;
}

function createFilteredValueResidual(filter: FilteredRollupFilter): RollupResidual {
  const columns = [...new Set([
    "timestamp",
    filter.field,
    "cache",
    "edge",
    "resp_bytes",
    "elapsed",
    "proto",
    "tls",
    "is_ipv6",
    "sample_prob",
    "_fla_source_fields_v1",
  ])];
  const frKey = `filtered_rollups/${filter.field}`;
  const fvFields = FILTERED_VALUE_METRICS.map((metric) => `${filter.field}:${metric}`);
  const keys = new Set<string>([
    frKey,
    ...fvFields.map((field) => `filtered_value/${field}`),
    VALUE_UNSAMPLED_COVERAGE,
    VALUE_RAW_ONLY,
  ]);
  const [cacheField, shieldField, protoField, tlsField, ipv6Field] = fvFields;
  const keyCache = new Map<string, string>();
  const encodedKey = (dimVal: string): string => {
    let encoded = keyCache.get(dimVal);
    if (encoded === undefined) {
      encoded = JSON.stringify([filter.value, dimVal]);
      keyCache.set(dimVal, encoded);
    }
    return encoded;
  };
  return {
    id: `value-filtered-residual-v1:${filter.field}=${filter.value}`,
    columns,
    maxBytes: FILTERED_RESIDUAL_MAX_BYTES,
    preferRanges: true,
    keys,
    accumulate(fromMs, toMs) {
      const frValues = new Map<string, RollupAgg>();
      const filteredValue = new Map<string, Map<string, Map<number, RollupValue>>>();
      let unsampled = true;
      const samplingMarkers = new Map<unknown, boolean | null>();
      return {
        async add(file) {
          const kinds = new Map<string, ParquetKind>(
            parquetMetadata(file).schema.slice(1).map((element) => [
              element.name,
              parquetKind(element, FILTERED_PARQUET_KIND_POLICY),
            ]),
          );
          if (kinds.get("timestamp") !== "ts") return;
          const presentCols = columns.filter((name) => kinds.get(name));
          const { rows, columns: colMap } = await readColumns(file, presentCols);
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = colMap.get("timestamp") ?? empty;
          const filterCol = colMap.get(filter.field) ?? empty;
          const cacheCol = colMap.get("cache") ?? empty;
          const edgeCol = colMap.get("edge") ?? empty;
          const respBytesCol = colMap.get("resp_bytes") ?? empty;
          const elapsedCol = colMap.get("elapsed") ?? empty;
          const protoCol = colMap.get("proto") ?? empty;
          const tlsCol = colMap.get("tls") ?? empty;
          const ipv6Col = colMap.get("is_ipv6") ?? empty;
          const sampleProb = colMap.get("sample_prob") ?? empty;
          const sourceMarkers = colMap.get("_fla_source_fields_v1") ?? empty;
          const sampleProbKind = kinds.get("sample_prob");

          for (let i = 0; i < rows; i++) {
            const tsMs = toFiniteNumber(ts[i]);
            if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;

            if (unsampled) {
              const marker = sourceMarkers[i];
              if (!samplingMarkers.has(marker)) {
                if (samplingMarkers.size >= 128) unsampled = false;
                else samplingMarkers.set(marker, sourceMarkerCompleteProbabilityV2(marker));
              }
              const enabled = samplingMarkers.get(marker);
              const prob = sampleProb[i];
              if (
                enabled == null ||
                (sampleProbKind !== undefined && sampleProbKind !== "f") ||
                (enabled ? prob !== 1 : prob != null)
              ) {
                unsampled = false;
              }
            }

            if (!matchesFilteredValue(filter, filterCol[i])) continue;

            const body = toFiniteNumber(respBytesCol[i]);
            const bodyInt = body !== null ? Math.trunc(body) : 0;
            const elapsedVal = toFiniteNumber(elapsedCol[i]);
            const edgeBool = toBoolean(edgeCol[i]);
            const cacheCell = cacheCol[i];
            const rawCache = typeof cacheCell === "string" && cacheCell.length > 0 ? cacheCell : null;
            const outcome = rawCache && !isBlankCacheState(rawCache) ? cacheOutcome(rawCache) : null;
            const cls = outcome ? FILTERED_CACHE_CLASS[outcome] : "";

            const agg = getOrCreateAgg(frValues, filter.value);
            agg.requests += 1;
            agg.respBytes += bodyInt;
            if (outcome === "hit") {
              agg.cacheHits += 1;
              agg.hitRequests += 1;
            } else if (outcome === "miss") {
              agg.missRequests += 1;
            } else if (outcome === "pass") {
              agg.passRequests += 1;
            } else if (outcome === "error") {
              agg.errorRequests += 1;
            }

            const day = Math.floor(tsMs / FILTERED_DAY_MS) * FILTERED_DAY_MS;
            const clsKey = encodedKey(cls);
            const vCache = getOrCreateFilteredValue(filteredValue, cacheField, clsKey, day);
            vCache.requests += 1;
            if (body !== null) {
              vCache.respBytes += bodyInt;
              vCache.bytesCount += 1;
            }
            if (elapsedVal !== null) {
              vCache.elapsedSum += elapsedVal;
              vCache.elapsedCount += 1;
            }
            if (edgeBool === false) {
              getOrCreateFilteredValue(filteredValue, shieldField, clsKey, day).requests += 1;
            }
            const step = Math.floor(tsMs / FILTERED_SERIES_STEP_MS) * FILTERED_SERIES_STEP_MS;
            getOrCreateFilteredValue(filteredValue, protoField, encodedKey(residualProtoBucket(protoCol[i])), step).requests += 1;
            const tlsState = residualTlsState(tlsCol[i]);
            if (tlsState !== null) {
              getOrCreateFilteredValue(filteredValue, tlsField, encodedKey(tlsState), day).requests += 1;
            }
            const ipv6State = residualIpv6State(ipv6Col[i]);
            if (ipv6State !== null) {
              getOrCreateFilteredValue(filteredValue, ipv6Field, encodedKey(ipv6State), day).requests += 1;
            }
          }
        },
        finish(): Rollup {
          return {
            dims: new Map(),
            series: new Map(),
            seriesStepMs: FILTERED_SERIES_STEP_MS,
            fields: new Map(),
            truncated: new Set(),
            groups: new Map([["filtered_rollups", new Map([[filter.field, frValues]])]]),
            present: new Set([
              frKey,
              ...fvFields.map((field) => `filtered_value/${field}`),
              VALUE_RAW_ONLY,
              ...(unsampled ? [VALUE_UNSAMPLED_COVERAGE] : []),
            ]),
            filteredValue,
          };
        },
      };
    },
  };
}

/**
 * Answers an unfiltered Cloud /fastly-value read (or a single low-cardinality
 * filtered overview/caching/network read, using boundary/open-hour residuals)
 * from v3 summaries, or returns null when the raw scan must: unsupported
 * filters, summaries written before the `value` / `filtered_value` rows a
 * section reads, a chart interval other than a day for a section with a series,
 * or a range the summaries (and residual budget) don't cover (see `queryRollup`).
 */
const VALUE_SUMMARY_SERIES_STEP_MS = 300_000;
const VALUE_SUMMARY_DAY_MS = 86_400_000;
const VALUE_SUMMARY_RESIDUAL_FIELDS = [...VALUE_ALL_FIELDS_BASE, "ua"] as const;
const VALUE_SUMMARY_RESIDUAL_COLUMNS = [
  "timestamp",
  "url",
  "resp_bytes",
  "elapsed",
  "edge",
  "waf_resp",
  "waf_sig",
  "_bot_name",
  "io_input_format",
  "io_input_bytes",
  "io_output_bytes",
  "sample_prob",
  "_fla_source_fields_v1",
  ...VALUE_SUMMARY_RESIDUAL_FIELDS,
] as const;
const VALUE_SUMMARY_RESIDUAL_KEYS = new Set<string>([
  "overview",
  VALUE_UNSAMPLED_COVERAGE,
  VALUE_RAW_ONLY,
  "series5/overall",
  "series5/proto",
  "value/cache",
  "value/shield",
  "value/waf_signal",
  "value/bot_name",
  "value/io",
  "value/io_both",
  "value/io_pair",
  "bins/verified_bot",
  "assets/asset",
  ...VALUE_SUMMARY_RESIDUAL_FIELDS.map((f) => `all_fields/${f}`),
]);
const VALUE_SUMMARY_IMAGE_EXTS = [".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".avif", ".ico"] as const;
const VALUE_SUMMARY_CACHE_CLASS: Record<CacheOutcome, string> = {
  hit: "HIT", miss: "MISS", pass: "PASS", synthetic: "SYNTH", error: "ERROR", other: "OTHER",
};

function residualFieldString(v: unknown): string | null {
  if (v == null) return null;
  if (typeof v === "string") return v;
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "number" || typeof v === "bigint") return String(v);
  return null;
}

function getOrCreateResidualValue(
  table: Map<string, Map<string, Map<number, RollupValue>>>,
  field: string,
  value: string,
  day: number,
): RollupValue {
  let byVal = table.get(field);
  if (!byVal) {
    byVal = new Map();
    table.set(field, byVal);
  }
  let byDay = byVal.get(value);
  if (!byDay) {
    byDay = new Map();
    byVal.set(value, byDay);
  }
  let sums = byDay.get(day);
  if (!sums) {
    sums = emptyValue();
    byDay.set(day, sums);
  }
  return sums;
}

function isResidualImage(ct: string, urlLc: string): boolean {
  return ct === "image" || ct.startsWith("image/") || (ct === "" && VALUE_SUMMARY_IMAGE_EXTS.some((ext) => urlLc.endsWith(ext)));
}

const VALUE_SUMMARY_RESIDUAL: RollupResidual = {
  id: "value-summary-residual-v1",
  columns: VALUE_SUMMARY_RESIDUAL_COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: VALUE_SUMMARY_RESIDUAL_KEYS,
  accumulate(fromMs, toMs) {
    const series = new Map<string, Map<string, Map<number, RollupAgg>>>();
    const fields = new Map<string, Map<string, number>>();
    const value = new Map<string, Map<string, Map<number, RollupValue>>>();
    const assets = new Map<string, RollupAsset>();
    let botNameTotal = 0;
    let verifiedBotTotal = 0;
    let unsampled = true;
    const samplingMarkers = new Map<unknown, boolean | null>();
    const overview = {
      requests: 0,
      totalBandwidth: 0,
      threatsBlocked: 0,
      hitElapsedSum: 0,
      hitElapsedCount: 0,
      missElapsedSum: 0,
      missElapsedCount: 0,
      cacheV2Requests: 0,
    };
    const imageAssetKey = JSON.stringify(["Images", "", "", 0, 0, 1]);
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, FILTERED_PARQUET_KIND_POLICY),
          ]),
        );
        if (kinds.get("timestamp") !== "ts") return;
        const presentCols = VALUE_SUMMARY_RESIDUAL_COLUMNS.filter((name) => kinds.get(name));
        const { rows, columns } = await readColumns(file, presentCols);
        const empty: ArrayLike<unknown> = { length: rows };
        const ts = columns.get("timestamp") ?? empty;
        const urlCol = columns.get("url") ?? empty;
        const respBytesCol = columns.get("resp_bytes") ?? empty;
        const elapsedCol = columns.get("elapsed") ?? empty;
        const edgeCol = columns.get("edge") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;
        const protoCol = columns.get("proto") ?? empty;
        const wafCol = columns.get("waf") ?? empty;
        const wafRespCol = columns.get("waf_resp") ?? empty;
        const wafSigCol = columns.get("waf_sig") ?? empty;
        const botNameCol = columns.get("_bot_name") ?? empty;
        const ctCol = columns.get("content_type") ?? empty;
        const respCtCol = columns.get("resp_header_content_type") ?? empty;
        const ioOutFmtCol = columns.get("io_output_format") ?? empty;
        const ioInFmtCol = columns.get("io_input_format") ?? empty;
        const ioInBytesCol = columns.get("io_input_bytes") ?? empty;
        const ioOutBytesCol = columns.get("io_output_bytes") ?? empty;
        const sampleProb = columns.get("sample_prob") ?? empty;
        const sourceMarkers = columns.get("_fla_source_fields_v1") ?? empty;
        const sampleProbKind = kinds.get("sample_prob");
        const presentFieldCols = VALUE_SUMMARY_RESIDUAL_FIELDS
          .map((name) => [name, columns.get(name)] as const)
          .filter((entry): entry is readonly [typeof VALUE_SUMMARY_RESIDUAL_FIELDS[number], ArrayLike<unknown>] => entry[1] !== undefined);

        for (let i = 0; i < rows; i++) {
          const tsMs = toFiniteNumber(ts[i]);
          if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;

          if (unsampled) {
            const marker = sourceMarkers[i];
            if (!samplingMarkers.has(marker)) {
              if (samplingMarkers.size >= 128) unsampled = false;
              else samplingMarkers.set(marker, sourceMarkerCompleteProbabilityV2(marker));
            }
            const enabled = samplingMarkers.get(marker);
            const prob = sampleProb[i];
            if (
              enabled == null ||
              (sampleProbKind !== undefined && sampleProbKind !== "f") ||
              (enabled ? prob !== 1 : prob != null)
            ) {
              unsampled = false;
            }
          }

          const body = toFiniteNumber(respBytesCol[i]);
          const bodyInt = body !== null ? Math.trunc(body) : 0;
          const elapsedVal = toFiniteNumber(elapsedCol[i]);
          const edgeBool = toBoolean(edgeCol[i]);
          const wafBool = toBoolean(wafCol[i]);
          const wafResp = toFiniteNumber(wafRespCol[i]);
          const cacheCell = cacheCol[i];
          const rawCache = typeof cacheCell === "string" && cacheCell.length > 0 ? cacheCell : null;
          const cls = rawCache && !isBlankCacheState(rawCache) ? VALUE_SUMMARY_CACHE_CLASS[cacheOutcome(rawCache)] : "";
          const protoCell = protoCol[i];
          const protoStr = typeof protoCell === "string" && protoCell.length > 0 ? protoCell : "Other";

          overview.requests += 1;
          overview.totalBandwidth += bodyInt;
          if (wafBool === true && wafResp === 406) overview.threatsBlocked += 1;
          if (elapsedVal !== null) {
            if (cls === "HIT") {
              overview.hitElapsedSum += elapsedVal;
              overview.hitElapsedCount += 1;
            } else if (cls === "MISS") {
              overview.missElapsedSum += elapsedVal;
              overview.missElapsedCount += 1;
            }
          }

          const step = Math.floor(tsMs / VALUE_SUMMARY_SERIES_STEP_MS) * VALUE_SUMMARY_SERIES_STEP_MS;
          const overallAgg = getOrCreateSeriesBucket(series, "overall", "", step);
          overallAgg.requests += 1;
          overallAgg.respBytes += bodyInt;
          if (elapsedVal !== null) (overallAgg.hists.elapsed ??= new Histogram()).add(Math.round(elapsedVal));
          const protoAgg = getOrCreateSeriesBucket(series, "proto", protoStr, step);
          protoAgg.requests += 1;
          protoAgg.respBytes += bodyInt;

          const day = Math.floor(tsMs / VALUE_SUMMARY_DAY_MS) * VALUE_SUMMARY_DAY_MS;
          const vCache = getOrCreateResidualValue(value, "cache", cls, day);
          vCache.requests += 1;
          if (body !== null) {
            vCache.respBytes += bodyInt;
            vCache.bytesCount += 1;
          }
          if (elapsedVal !== null) {
            vCache.elapsedSum += elapsedVal;
            vCache.elapsedCount += 1;
          }
          if (edgeBool === false) {
            getOrCreateResidualValue(value, "shield", cls, day).requests += 1;
          }

          const wafSigRaw = typeof wafSigCol[i] === "string" ? wafSigCol[i] as string : "";
          if (wafSigRaw) {
            for (const part of wafSigRaw.split(",")) {
              if (part.length > 0) getOrCreateResidualValue(value, "waf_signal", part, day).requests += 1;
              const trimmed = part.trim();
              if (trimmed.length > 13 && trimmed.slice(0, 13).toLowerCase() === "verified-bot.") {
                if (trimmed.slice(13).length > 0) {
                  verifiedBotTotal += 1;
                }
              }
            }
          }

          const botNameRaw = typeof botNameCol[i] === "string" && (botNameCol[i] as string).length > 0 ? (botNameCol[i] as string) : null;
          if (botNameRaw !== null) {
            getOrCreateResidualValue(value, "bot_name", botNameRaw, day).requests += 1;
            botNameTotal += 1;
          }

          const rawCt = typeof ctCol[i] === "string" && (ctCol[i] as string).length > 0
            ? (ctCol[i] as string)
            : typeof respCtCol[i] === "string" ? (respCtCol[i] as string) : "";
          const rawUrl = typeof urlCol[i] === "string" ? (urlCol[i] as string) : "";
          if (isResidualImage(rawCt.toLowerCase(), rawUrl.toLowerCase())) {
            const cur = assets.get(imageAssetKey) ?? { requests: 0, respBytes: 0, ttfbSum: 0, originWaitSum: 0, originRequests: 0 };
            cur.requests += 1;
            assets.set(imageAssetKey, cur);
          }

          const outFmt = typeof ioOutFmtCol[i] === "string" && (ioOutFmtCol[i] as string).length > 0 ? (ioOutFmtCol[i] as string) : null;
          const inFmt = typeof ioInFmtCol[i] === "string" && (ioInFmtCol[i] as string).length > 0 ? (ioInFmtCol[i] as string) : null;
          const ioIn = toFiniteNumber(ioInBytesCol[i]);
          const ioOut = toFiniteNumber(ioOutBytesCol[i]);
          if (outFmt !== null) {
            const leg = edgeBool === true ? "true" : edgeBool === false ? "false" : "";
            const vIo = getOrCreateResidualValue(value, "io", leg, day);
            vIo.requests += 1;
            if (body !== null) {
              vIo.respBytes += bodyInt;
              vIo.bytesCount += 1;
            }
          }
          if (ioIn !== null && ioOut !== null) {
            const vBoth = getOrCreateResidualValue(value, "io_both", "", day);
            vBoth.requests += 1;
            vBoth.ioIn += Math.trunc(ioIn);
            vBoth.ioOut += Math.trunc(ioOut);
          }
          if (inFmt !== null && outFmt !== null) {
            const vPair = getOrCreateResidualValue(value, "io_pair", JSON.stringify([inFmt, outFmt]), day);
            vPair.requests += 1;
            if (ioIn !== null && ioOut !== null && ioOut !== 0) {
              vPair.ratioSum += ioIn / ioOut;
              vPair.ratioCount += 1;
            }
          }

          for (const [name, col] of presentFieldCols) {
            const sv = residualFieldString(col[i]);
            if (sv !== null) incrementFieldCount(fields, name, sv);
          }
        }
      },
      finish(): Rollup {
        return {
          dims: new Map(),
          series,
          seriesStepMs: VALUE_SUMMARY_SERIES_STEP_MS,
          fields,
          truncated: new Set(),
          groups: new Map(),
          present: new Set([
            "value/cache",
            "value/shield",
            "value/waf_signal",
            "value/bot_name",
            "value/io",
            "value/io_both",
            "value/io_pair",
            "bins/verified_bot",
            "assets/asset",
            VALUE_RAW_ONLY,
            ...(unsampled ? [VALUE_UNSAMPLED_COVERAGE] : []),
          ]),
          overview,
          value,
          valueTotals: new Map([["bot_name", botNameTotal]]),
          binsTotals: new Map([["verified_bot", verifiedBotTotal]]),
          assets: assets.size > 0 ? assets : undefined,
        };
      },
    };
  },
};

export async function valueFromRollup(
  path: string,
  body: ValueRollupBody,
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  /** Null reads whole files; undefined picks the summary-tab, unfiltered, or filtered spec. */
  spec?: SummarySpec | null,
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!valueRollupEligible(path, body)) return null;
  const fromMs = parseEpochMs(body.start_time ?? undefined);
  const toMs = parseEpochMs(body.end_time ?? undefined);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  if (hasFilterValues(body.filters, body.custom_filters)) {
    const filter = singleLowCardFilter(body.filters, body.custom_filters, body, { requireHourAlignment: false });
    if (!filter) return null;
    const reqSections = (body.sections ?? []) as (keyof ValueSummary)[];
    const daily = (CHART_INTERVAL_SECONDS[body.chart_interval ?? "1 day"] ?? 86400) === 86400;
    if (reqSections.includes("caching") && !daily) return null;
    const filteredSpec = spec === undefined ? VALUE_FILTERED_SUMMARY_SPEC : spec;
    const wantCache = reqSections.includes("overview") || reqSections.includes("caching");
    const wantShield = reqSections.includes("caching");
    const wantNet = reqSections.includes("network");
    const result = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: filteredSpec ?? undefined,
      residual: createFilteredValueResidual(filter),
      acceptPart: (part) => {
        if (!part.loaded || part.loaded.has("filtered_rollups")) {
          const found = rollupGroup(part, "filtered_rollups", filter.field)?.get(filter.value);
          if (found && !cacheOutcomesKnown(found)) return false;
        }
        if ((!part.loaded || part.loaded.has("filtered_value")) && (wantCache || wantShield || wantNet)) {
          const metrics = [
            ...(wantCache ? ["cache"] : []),
            ...(wantShield ? ["shield"] : []),
            ...(wantNet ? ["proto", "tls", "is_ipv6"] : []),
          ];
          for (const metric of metrics) {
            const rows = filteredValueRows(part, filter, metric);
            if (part.present?.has(`filtered_value/${filter.field}:${metric}`) && !rows && !part.truncated.has(`filtered_value/${filter.field}:${metric}`)) {
              return false;
            }
          }
        }
        return true;
      },
      acceptPartId: `val-filt-v3:${filter.field}=${filter.value}:${wantCache ? "c" : ""}${wantShield ? "s" : ""}${wantNet ? "n" : ""}`,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    });
    return result ? filteredValueSummary(result, filter, body) : null;
  }
  const effectiveSpec = spec === undefined
    ? (Array.isArray(body.sections) && body.sections.length > 0 &&
        body.sections.every((s) => s === "overview" || s === "caching" || s === "network")
      ? VALUE_SUMMARY_TAB_SPEC
      : VALUE_SUMMARY_SPEC)
    : spec;
  const preloadedBots = body.sections?.includes("bots") ? await loadWellKnownBots() : undefined;
  const residual = effectiveSpec === VALUE_SUMMARY_TAB_SPEC
    ? VALUE_SUMMARY_TAB_RESIDUAL
    : effectiveSpec === VALUE_SUMMARY_SPEC
      ? VALUE_SUMMARY_RESIDUAL
      : undefined;
  const reqSections = (body.sections ?? []) as (keyof ValueSummary)[];
  const classFields = new Set(reqSections.flatMap((section) => CLASS_FIELDS[section] ?? []));
  const acceptPartId = classFields.size > 0 ? `val-v2:${[...classFields].sort().join(",")}` : "val-v2";
  const result = await queryRollup(source, {
    fromMs,
    toMs,
    signal,
    spec: effectiveSpec ?? undefined,
    residual,
    acceptPart: (part) => {
      if (part.present?.has("value/cache")) {
        for (const field of classFields) {
          if (![...part.value?.get(field)?.values() ?? []].every((days) => allCacheOutcomesKnown(days.values()))) {
            return false;
          }
        }
      } else if (reqSections.includes("overview") && part.overview && !cacheOutcomesKnown(part.overview)) {
        for (const value of part.fields.get("cache")?.keys() ?? []) {
          if (LEGACY_LATENCY_STATES[cacheOutcome(value)]?.has(value) === false) return false;
        }
      }
      return true;
    },
    acceptPartId,
    ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
  });
  return result ? valueSummaryFromRollup(result, body, preloadedBots) : null;
}
