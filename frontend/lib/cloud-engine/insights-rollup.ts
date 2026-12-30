import type { DashboardFilter } from "./dashboard/filters";
import { cacheOutcome } from "./cache-state";
import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import {
  fetchManifest,
  filesOverlapping,
  IncompleteManifestError,
  type Manifest,
  type ManifestFile,
} from "./dashboard/manifest";
import {
  findRawDeltaBaseRanges,
  MAX_DELTA_STRIP_MS,
  type RawDeltaBaseRange,
} from "./dashboard/catalog-manifest";
import {
  allCacheOutcomesKnown,
  CACHE_V2_COLUMN,
  SHIELD_ROUTE_PROOF,
  SUMMARY_UNCUT_GROUPS,
  deserializeDecodedRollup,
  emptyAgg,
  mergeTimeIntervals,
  planBundleCoverage,
  prefetchSummaryRollups,
  queryRollup,
  rollupCacheEpoch,
  rollupGroup,
  serializeDecodedRollup,
  writeWhenIdle,
  type FillMissingGroupsOption,
  type MissingGroupGap,
  type PrefetchedRollupManifest,
  type Rollup,
  type RollupAgg,
  type RollupRejectedReason,
  type RollupResidual,
  type RollupResult,
  type TimeInterval,
} from "./dashboard/rollup-query";
import {
  BOTNET_MIN_WINDOW_IPS,
  CLOUD_INSIGHT_DETECTORS,
  CURRENT_WINDOW_INSIGHT_DETECTORS,
  fingerprintInputForInsight,
  handleInsightAvailability,
  handleInsights,
  insightSourceFields,
  INSIGHT_DEFINITIONS,
  IP_DETECTOR_MIN_HITS,
  isExcludedWafSignal,
  NEW_PROBE_PATTERN,
  resolveInsightWindow,
  type InsightCard,
  type InsightsRequest,
} from "./insights";
import type { NetworkRollupMeta } from "./network-rollup";
import { certifiedShieldRoutes } from "./origin-rollup";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import {
  COMPLETE_SOURCE_COVERAGE,
  INSIGHT_DIMENSION_COUNTERS,
  INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL,
  INSIGHTS_BASELINE_RESIDUAL,
  INSIGHTS_EDGE_ONLY_RESIDUAL,
  INSIGHTS_RESIDUAL,
  INSIGHTS_RESIDUAL_FIELDS,
  POSITIVE_STATUS_COVERAGE,
  UNSAMPLED_INSIGHT_COVERAGE,
} from "./insights-residual";
import { loadAsnNames } from "./asn-names";
import { stemsMatch } from "./bots/summarize";
import {
  GENERATED_INSIGHT_SUMMARY_CONTRACT,
  type GeneratedInsightSummaryRequirement,
} from "../generated/catalogMeta.generated";
import { createSharedRequests } from "./shared-request";

const RAW_INTERVAL_CACHE_MAX = 32;
type RawIntervalCacheEntry = { expiresAt: number; manifest: Manifest };
type SharedRawIntervalClient = {
  inflight: ReturnType<typeof createSharedRequests<Manifest | null>>;
  completed: Map<string, RawIntervalCacheEntry>;
};
type RawManifestCallback = (entry: { from: string; to: string; manifest: Manifest }) => void;
type RawListingMemo = {
  files: Map<string, ManifestFile>;
  fetchedIntervals: TimeInterval[];
};

const sharedFetchRawIntervalsByClient = new WeakMap<object, SharedRawIntervalClient>();

function getSharedFetchRawInterval(fetchJson: object): SharedRawIntervalClient {
  let shared = sharedFetchRawIntervalsByClient.get(fetchJson);
  if (!shared) {
    shared = {
      inflight: createSharedRequests<Manifest | null>(),
      completed: new Map(),
    };
    sharedFetchRawIntervalsByClient.set(fetchJson, shared);
  }
  return shared;
}

/**
 * How an /insights response whose baseline came from v3 summaries differs from
 * the raw scan: the baseline covers only whole raw windows from `data_from`
 * through `data_through` (the window itself is read raw), detectors in
 * `approximate` compare against a baseline the summaries can only estimate,
 * and those in `lower_bound` against counts cut to a summary's top K.
 */
export type InsightsRollupMeta = NetworkRollupMeta;

/** How each detector's baseline stands when it comes from summaries. */
export type InsightsBaselineSource = {
  approximate: ReadonlySet<string>;
  lowerBound: ReadonlySet<string>;
  /** Detectors whose baseline the summaries do not keep; a raw follow-up computes them. */
  deferred: ReadonlySet<string>;
  samplingDeferred?: ReadonlySet<string>;
  /** Detectors whose baseline fields are absent from older summaries; marked `not_evaluated` (`summary_schema`). */
  notEvaluated?: ReadonlySet<string>;
};

/**
 * Detectors whose baselines need raw Parquet fields not present in v3 summaries:
 * deferred in summary-backed mode unless ruled out or explicitly requested via follow-up.
 */
export const INSIGHTS_DEFERRED: ReadonlySet<string> = new Set([
  ...Object.entries(GENERATED_INSIGHT_SUMMARY_CONTRACT)
    .filter(([, requirement]) => requirement.initially_deferred)
    .map(([id]) => id),
]);

/** Window-only detectors that need raw window Parquet when Tier 1 evaluates summaries-only. */
const SUMMARY_WINDOW_DEFERRED: ReadonlySet<string> = new Set([
  "cache_ttl_mismatch",
  "origin_retries",
  "image_optimization_opportunities",
  "impossible_distance",
  "repeated_patterns",
  "repeated_patterns_fp",
]);

const INS_IP_DETECTORS = ["credential_enumeration", "content_discovery"] as const;

function hasSummaryCoverage(
  rollup: Rollup,
  requirement: GeneratedInsightSummaryRequirement,
  range: "baseline" | "window",
  fingerprint?: "ja3" | "ja4",
): boolean {
  const hasGroup = (key: string) => {
    const [group, field] = key.split("/");
    return rollupGroup(rollup, group, field) !== null;
  };
  const hasSource = (field: string) => rollup.present?.has(`ins_source/${field}`) === true;
  return (requirement.all?.every(hasGroup) ?? true)
    && (range !== "window" || !requirement.window_all || requirement.window_all.every((key) =>
      hasGroup(key) && !rollup.truncated.has(key)))
    && requirement.required_fields.every(hasSource)
    && (!requirement.required_fields.includes("status") || rollup.present?.has(POSITIVE_STATUS_COVERAGE) === true)
    && (requirement.any?.some(({ group, field }) => (!fingerprint || field === fingerprint) && hasGroup(group) && hasSource(field)) ?? true)
    && (requirement.uncut?.every((group) => rollup.uncutGroups?.has(group) && !rollup.truncated.has(group)) ?? true);
}

function hasRequiredSourceFields(
  rollup: Rollup,
  id: string,
  fingerprint?: "ja3" | "ja4",
): boolean {
  const hasSource = (field: string) => rollup.present?.has(`ins_source/${field}`) === true;
  const fields = insightSourceFields(id);
  return fields.every(hasSource)
    && (!fields.includes("status") || rollup.present?.has(POSITIVE_STATUS_COVERAGE) === true)
    && (GENERATED_INSIGHT_SUMMARY_CONTRACT[id].any?.some(({ field }) =>
      (!fingerprint || field === fingerprint) && hasSource(field)) ?? true);
}

/** Detectors whose rollup fields are missing from legacy summaries and cannot run from summaries alone. */
export function insightsSchemaUnevaluatedDetectors(rollup: Rollup, fingerprint?: "ja3" | "ja4"): ReadonlySet<string> {
  const out = new Set<string>();
  const completeCoverage = rollup.present?.has(COMPLETE_SOURCE_COVERAGE) === true;
  if (!insightShieldRoutes(rollup, "baseline")) {
    out.add("shield_path_degradation");
  }
  if (
    !hasSummaryCoverage(rollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.botnet_grouping, "baseline", fingerprint)
    && (!completeCoverage || hasRequiredSourceFields(rollup, "botnet_grouping", fingerprint))
  ) {
    out.add("botnet_grouping");
  }
  return out;
}

/** Detectors that read the `ins_url` hit, miss and pass counts. */
const URL_CACHE_DETECTORS = ["cache_collapse", "cacheability_regression"];

function hasDdosEvents(rollup: Rollup): boolean {
  const counts = rollup.fields.get("ddos_detected");
  if (!counts) return false;
  for (const [value, count] of counts) {
    if (count > 0 && value !== "false" && value !== "0" && value !== "") return true;
  }
  return false;
}

function deferredCoverageReason(
  rollup: Rollup,
  id: string,
  requirement: GeneratedInsightSummaryRequirement,
  range: "baseline" | "window",
  fingerprint?: "ja3" | "ja4",
): string | null {
  if (range === "baseline" && requirement.window_only) return null;
  if (requirement.raw_only) return "raw_only";
  const hasGroup = (key: string) => {
    const [group, field] = key.split("/");
    return rollupGroup(rollup, group, field) !== null;
  };
  const hasSource = (field: string) => rollup.present?.has(`ins_source/${field}`) === true;
  for (const key of requirement.all ?? []) {
    if (!hasGroup(key)) return `missing_group:${key}`;
  }
  if (range === "window") {
    for (const key of requirement.window_all ?? []) {
      if (!hasGroup(key)) return `missing_group:${key}`;
      if (rollup.truncated.has(key)) return `truncated:${key}`;
    }
  }
  for (const field of requirement.required_fields) {
    if (!hasSource(field)) return `missing_source:${field}`;
  }
  if (requirement.required_fields.includes("status") && rollup.present?.has(POSITIVE_STATUS_COVERAGE) !== true) {
    return "status_coverage";
  }
  if (requirement.any && !requirement.any.some(({ group, field }) => (!fingerprint || field === fingerprint) && hasGroup(group) && hasSource(field))) {
    const choice = requirement.any.find(({ field }) => !fingerprint || field === fingerprint) ?? requirement.any[0];
    return hasGroup(choice.group) ? `missing_source:${choice.field}` : `missing_group:${choice.group}`;
  }
  for (const group of requirement.uncut ?? []) {
    if (rollup.truncated.has(group)) return `truncated:${group}`;
    if (!rollup.uncutGroups?.has(group)) return `missing_uncut:${group}`;
  }
  const dimField = INSIGHT_DIMENSION_COUNTERS[id];
  if (dimField) {
    const total = rollup.fieldTotals?.get(dimField);
    let counted = 0;
    for (const n of rollup.fields.get(dimField)?.values() ?? []) counted += n;
    const valid = total !== undefined && Number.isSafeInteger(total) && total >= 0
      && (counted === total || (rollup.truncated.has(`all_fields/${dimField}`) && counted > 0 && counted < total));
    if (!valid) return `dim_counter:${dimField}`;
  }
  if (id === "connection_type_mix") {
    let total = 0;
    for (const agg of rollupGroup(rollup, "ins_asn", "c_type_mix")!.values()) {
      total += agg.requests;
      if (!Number.isSafeInteger(agg.requests) || agg.requests < 0 || !Number.isSafeInteger(total)) {
        return "c_type_mix_total";
      }
    }
  }
  if ((URL_CACHE_DETECTORS as readonly string[]).includes(id)
    && !allCacheOutcomesKnown(rollup.groups?.get("ins_url")?.get("url")?.values())) {
    return "cache_outcomes";
  }
  return null;
}

/**
 * Detectors deferred for this rollup: always-deferred ones, any whose group is
 * absent, and the per-URL cache detectors when an older producer classified
 * any `ins_url` row.
 */
export function insightsDeferredDetectors(
  rollup: Rollup,
  range: "baseline" | "window" = "baseline",
  fingerprint?: "ja3" | "ja4",
): ReadonlySet<string> {
  const out = new Set(INSIGHTS_DEFERRED);
  for (const [id, requirement] of Object.entries(GENERATED_INSIGHT_SUMMARY_CONTRACT)) {
    if (requirement.schema_unevaluated) continue;
    let eligible = range === "baseline" && requirement.window_only
      ? true
      : !requirement.raw_only && hasSummaryCoverage(rollup, requirement, range, fingerprint);
    const field = INSIGHT_DIMENSION_COUNTERS[id];
    if (eligible && field) {
      const total = rollup.fieldTotals?.get(field);
      let counted = 0;
      for (const n of rollup.fields.get(field)?.values() ?? []) counted += n;
      eligible = total !== undefined && Number.isSafeInteger(total) && total >= 0
        && (counted === total || (rollup.truncated.has(`all_fields/${field}`) && counted > 0 && counted < total));
    }
    if (eligible && id === "connection_type_mix") {
      let total = 0;
      for (const agg of rollupGroup(rollup, "ins_asn", "c_type_mix")!.values()) {
        total += agg.requests;
        if (!Number.isSafeInteger(agg.requests) || agg.requests < 0 || !Number.isSafeInteger(total)) {
          eligible = false;
          break;
        }
      }
    }
    if (eligible) out.delete(id);
    else out.add(id);
  }
  if (!allCacheOutcomesKnown(rollup.groups?.get("ins_url")?.get("url")?.values())) {
    for (const id of URL_CACHE_DETECTORS) out.add(id);
  }
  return out;
}

function insightShieldRoutes(rollup: Rollup, range: "baseline" | "window") {
  if (!hasSummaryCoverage(rollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.shield_path_degradation, range)) return null;
  const routes = certifiedShieldRoutes(rollup);
  if (!routes) return null;
  for (const route of routes.values()) {
    const hist = route.hists.overhead ?? (route.overheadHist ? Histogram.fromBytes(route.overheadHist) : null);
    if (!hist || hist.count() !== route.requests) return null;
  }
  return routes;
}

/**
 * The IP detectors the summaries prove can't fire, so the raw follow-up can skip
 * them. The window's `ins_ip` must be uncut, so it lists every IP with a 404 or
 * an auth-path 401/403 with exact counts; a non-empty `ins_url` and either a
 * non-empty `ins_ip` or `all_fields/ip` values show the columns exist. An empty
 * uncut `ins_ip` (the usual window: no 404 or denial at all) rules both out.
 * Otherwise, for every IP:
 * - credential_enumeration needs `IP_DETECTOR_MIN_HITS` denials above 3x its
 *   scaled baseline denials + 5. The baseline `ins_ip` count is the one the
 *   follow-up uses and never above the true count.
 * - content_discovery needs `IP_DETECTOR_MIN_HITS` 404s that are 70% of the
 *   IP's window requests. Its `all_fields` count sums exact per-file counts of
 *   only the files that kept it, so it never exceeds the true request count.
 */
export function ipDetectorsRuledOut(
  window: Rollup,
  baseline: Rollup,
  windowHours: number,
  baselineHours: number,
): ReadonlySet<string> {
  if (!GENERATED_INSIGHT_SUMMARY_CONTRACT.credential_enumeration.required_fields
    .every((field) => window.present?.has(`ins_source/${field}`))) return new Set();
  const ips = rollupGroup(window, "ins_ip", "ip");
  const ipWin = rollupGroup(window, "ins_ip", "ip_win");
  const requests = window.fields.get("ip");
  if (!ips || (!ips.size && !requests?.size && !ipWin?.size) || window.truncated.has("ins_ip/ip")
    || !rollupGroup(window, "ins_url", "url")?.size) return new Set();
  const baselineIps = rollupGroup(baseline, "ins_ip", "ip");
  // insights.ts `scaled` and `pct`, in the same operation order.
  const scaled = (count: number) => count * windowHours / baselineHours;
  let credential = true;
  let content = true;
  for (const [ip, agg] of ips) {
    const denied = agg.errors;
    if (denied >= IP_DETECTOR_MIN_HITS && denied > scaled(baselineIps?.get(ip)?.errors ?? 0) * 3 + 5) credential = false;
    const seen = Math.max(requests?.get(ip) ?? 0, ipWin?.get(ip)?.ipTotalReqs ?? 0);
    if (agg.count >= IP_DETECTOR_MIN_HITS && !(seen > 0 && agg.count * 100 / seen < 70)) content = false;
  }
  return new Set([...credential ? ["credential_enumeration"] : [], ...content ? ["content_discovery"] : []]);
}

/** Summaries merge a city's regions and count status 0 as an error. */
const ALWAYS_APPROXIMATE = ["city_surges", "city_error_spikes", "new_city_traffic"];

const BASELINE_FIELDS: Record<string, string> = {
  network_asn_health: "ins_asn/health",
  timeout_split: "ins_lat/timeout_split",
  origin_latency_spike: "ins_lat/ottfb",
  region_latency: "ins_lat/server_region",
  request_size_anomaly: "ins_ip/ip_rsa",
  payload_compression_regression: "ins_url/pcr",
  origin_retries: "ins_url/url",
  cache_ttl_mismatch: "ins_url/url",
  asn_metro_performance: "ins_lat/asn_metro",
  connection_type_mix: "ins_asn/c_type_mix",
  metro_delivery_degradation: "ins_lat/metro_dr",
  new_probe_urls: "ins_url/url",
  stale_browser_version: "ins_ip/stale_browser",
  connection_abuse: "ins_ip/ip_ca",
  crawler_disparity: "crawler_ua/ua",
  orphaned_deep_crawl: "ins_ip/ip_odc",
  residential_fingerprint_dispersion: "ins_ip/rfd_ja4",
  session_harvesting: "ins_ip/ip_sh",
  low_and_slow: "ins_ip/ip_ls",
  city_surges: "dims/city",
  new_city_traffic: "dims/city",
  city_error_spikes: "dims/city",
  new_country_traffic: "all_fields/country",
  ua_monoculture: "all_fields/ua",
  referer_monoculture: "all_fields/referer",
  method_drift: "all_fields/method",
  proxy_surge: "all_fields/p_type",
  asn_concentration: "all_fields/asn",
  new_asn_traffic: "all_fields/asn",
  cache_hit_cliff: "all_fields/cache",
  http3_fallback: "all_fields/transport",
  error_spikes: "ins_url/url",
  cache_collapse: "ins_url/url",
  cacheability_regression: "ins_url/url",
  credential_enumeration: "ins_ip/ip",
  content_discovery: "ins_ip/ip",
  city_latency_regressions: "ins_lat/city",
  pop_latency_regression: "ins_lat/pop",
  asn_hosting_shift: "ins_asn/asn",
  cipher_spread: "all_fields/tls_ciphers_sha",
  botnet_grouping: "all_fields/ja4",
  waf_signal_spikes: "all_fields/waf_sig_ind",
  ddos_detection_events: "all_fields/ddos_detected",
  fastly_error_spike: "all_fields/fastly_error",
  origin_error_rate: "all_fields/ost",
  shield_path_degradation: "shield_routes/route",
};

/** Ratios of two cut counts are estimates rather than bounds. */
const RATIO_DETECTORS = new Set([
  "cache_hit_cliff", "http3_fallback", "error_spikes", "cache_collapse", "cacheability_regression",
  "asn_hosting_shift", "origin_error_rate", "payload_compression_regression", "request_size_anomaly",
]);

const DIMENSIONS = ["country", "p_type", "method", "referer", "ua"] as const;

const REF_STEM = "_ref_stem";
const IP_SKETCH_FIELDS = ["tls_ciphers_sha", REF_STEM, "ja4", "ja3"] as const;
const SUMMARY_ALL_FIELDS = [...INSIGHTS_RESIDUAL_FIELDS, REF_STEM] as const;

const INSIGHTS_ROLLUP_EXTRA_KEYS = [
  "series5/origin",
  SHIELD_ROUTE_PROOF,
  `all_fields/${REF_STEM}`,
  `all_fields_ip/${REF_STEM}`,
  "ins_ip/stale_browser",
  "ins_ip/ip_ls",
  "ins_ip/ip_odc",
  "ins_ip/ip_ca",
  "ins_ip/ip_sh",
  "ins_ip/rfd_ja4",
  "ins_ip/rfd_ja3",
  "ins_lat/server_region",
  "ins_lat/ottfb",
  "ins_lat/timeout_split",
  "ins_lat/metro_dr",
  "ins_lat/asn_metro",
  "ins_asn/c_type_mix",
  "ins_asn/health",
  "crawler_ua/ua",
];

const INSIGHTS_ROLLUP_RESIDUAL: RollupResidual = {
  ...INSIGHTS_RESIDUAL,
  id: `${INSIGHTS_RESIDUAL.id}-p2-5`,
  keys: new Set([
    ...INSIGHTS_RESIDUAL.keys,
    ...INSIGHTS_ROLLUP_EXTRA_KEYS,
  ]),
  forKeys: INSIGHTS_RESIDUAL.forKeys,
};

const INSIGHTS_EDGE_ONLY_ROLLUP_RESIDUAL: RollupResidual = {
  ...INSIGHTS_EDGE_ONLY_RESIDUAL,
  id: `${INSIGHTS_EDGE_ONLY_RESIDUAL.id}-p2-5`,
  keys: new Set([
    ...INSIGHTS_EDGE_ONLY_RESIDUAL.keys,
    ...INSIGHTS_ROLLUP_EXTRA_KEYS.filter((key) => key !== SHIELD_ROUTE_PROOF),
  ]),
  forKeys: INSIGHTS_EDGE_ONLY_RESIDUAL.forKeys,
};

const INSIGHTS_BASELINE_ROLLUP_RESIDUAL: RollupResidual = {
  ...INSIGHTS_BASELINE_RESIDUAL,
  id: `${INSIGHTS_BASELINE_RESIDUAL.id}-p2-5`,
  keys: new Set([
    ...INSIGHTS_BASELINE_RESIDUAL.keys,
    ...INSIGHTS_ROLLUP_EXTRA_KEYS,
  ]),
  forKeys: INSIGHTS_BASELINE_RESIDUAL.forKeys,
};

const INSIGHTS_BASELINE_EDGE_ONLY_ROLLUP_RESIDUAL: RollupResidual = {
  ...INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL,
  id: `${INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.id}-p2-5`,
  keys: new Set([
    ...INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.keys,
    ...INSIGHTS_ROLLUP_EXTRA_KEYS.filter((key) => key !== SHIELD_ROUTE_PROOF),
  ]),
  forKeys: INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL.forKeys,
};

const MAX_DIAG_KEYS = 8;
const MAX_DIAG_INTERVALS = 8;
const MAX_DIAG_REASONS = 10;
const MAX_DIAG_IDS_PER_REASON = 5;

function formatDiagnosticList(items: readonly string[], cap = MAX_DIAG_KEYS): string {
  const unique = [...new Set(items)];
  if (!unique.length) return "[]";
  const head = unique.slice(0, cap).join(",");
  return unique.length > cap ? `[${head},...](total=${unique.length})` : `[${head}]`;
}

function formatDiagnosticIntervals(intervals: readonly TimeInterval[], cap = MAX_DIAG_INTERVALS): string {
  const merged = mergeTimeIntervals(intervals);
  if (!merged.length) return "[]";
  const head = merged.slice(0, cap)
    .map((iv) => `${new Date(iv.startMs).toISOString()}..${new Date(iv.endMs).toISOString()}`)
    .join(",");
  return merged.length > cap ? `[${head},...](total=${merged.length})` : `[${head}]`;
}

function formatDeferredReasonsSummary(reasons: Readonly<Record<string, string>>): string {
  const grouped = new Map<string, string[]>();
  for (const [id, reason] of Object.entries(reasons)) {
    const list = grouped.get(reason);
    if (list) list.push(id);
    else grouped.set(reason, [id]);
  }
  const entries = [...grouped.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]));
  if (!entries.length) return "{}";
  const parts = entries.slice(0, MAX_DIAG_REASONS).map(([reason, ids]) => {
    const sample = ids.slice(0, MAX_DIAG_IDS_PER_REASON).join(",");
    return `${reason}:${ids.length}[${sample}${ids.length > MAX_DIAG_IDS_PER_REASON ? ",..." : ""}]`;
  });
  return entries.length > MAX_DIAG_REASONS ? `{${parts.join(",")},...}(reasons=${entries.length})` : `{${parts.join(",")}}`;
}

function formatMissingRanges(missingRanges?: ReadonlyMap<string, { startMs: number; endMs: number }>): string {
  if (!missingRanges?.size) return "[]";
  const priority = [UNSAMPLED_INSIGHT_COVERAGE, POSITIVE_STATUS_COVERAGE];
  const entries = [...missingRanges.entries()].sort(([a], [b]) => {
    const ai = priority.indexOf(a);
    const bi = priority.indexOf(b);
    if (ai !== -1 || bi !== -1) return (ai === -1 ? priority.length : ai) - (bi === -1 ? priority.length : bi);
    return a.localeCompare(b);
  });
  const head = entries.slice(0, MAX_DIAG_KEYS)
    .map(([key, span]) => `${key}@${new Date(span.startMs).toISOString()}..${new Date(span.endMs).toISOString()}`)
    .join(",");
  return entries.length > MAX_DIAG_KEYS ? `[${head},...](total=${entries.length})` : `[${head}]`;
}

/**
 * Skip footer-tail probes on <=256 KiB bundles where a tail probe and extra
 * round trips outweigh projection savings, while projecting larger hour and
 * day bundles now that `planSummary` counts the footer once.
 */
const INSIGHTS_WHOLE_BELOW_BYTES = 256 * 1024;

/** The summary groups and columns the /insights baseline reads. */
export const INSIGHTS_SUMMARY_SPEC = defineSummarySpec({
  groups: [
    "dims", "series5", "all_fields", "all_fields_ip", "field_totals", "field_ip_totals",
    "dim_totals", "ins_source", "urls", "ins_url", "ins_ip", "ins_lat", "ins_asn", "shield_routes", "crawler_ua",
  ],
  columns: [
    "count", "requests", "errors", "resp_bytes_sum",
    "status_5xx", "hit_requests", "miss_requests", "pass_requests", CACHE_V2_COLUMN,
    "ost_5xx_count", "ost_total_count",
    "ploss_sum", "ploss_count", "rttvar_sum", "rttvar_count", "retrans_sum", "retrans_count",
    "elapsed_sum", "elapsed_count", "elapsed_hist", "overhead_hist",
    "ip_sketch", "auth_attempts", "ip_total_reqs", "auth_path_sketch", "not_found_path_sketch",
  ],
  only: {
    count: ["all_fields", "field_totals", "ins_url", "ins_ip", "ins_asn"],
    requests: ["dims", "series5", "ins_url", "ins_ip", "ins_asn", "shield_routes", "crawler_ua"],
    errors: ["dims", "ins_ip", "ins_url"],
    resp_bytes_sum: ["dims", "crawler_ua"],
    status_5xx: ["ins_url"],
    hit_requests: ["ins_url"],
    miss_requests: ["ins_url"],
    pass_requests: ["ins_url"],
    [CACHE_V2_COLUMN]: ["ins_url"],
    ost_5xx_count: ["dims"],
    ost_total_count: ["dims"],
    ploss_sum: ["ins_asn"],
    ploss_count: ["ins_asn"],
    rttvar_sum: ["ins_asn"],
    rttvar_count: ["ins_asn"],
    retrans_sum: ["ins_asn"],
    retrans_count: ["ins_asn"],
    elapsed_sum: ["ins_ip"],
    elapsed_count: ["urls", "ins_lat"],
    elapsed_hist: ["urls", "ins_lat", "ins_ip"],
    overhead_hist: ["shield_routes"],
    ip_sketch: ["all_fields_ip"],
    auth_attempts: ["ins_ip"],
    ip_total_reqs: ["ins_ip"],
    auth_path_sketch: ["ins_ip"],
    not_found_path_sketch: ["ins_ip"],
  },
  fields: {
    dims: ["city", "proto", "oip"],
    series5: ["origin"],
    all_fields: SUMMARY_ALL_FIELDS,
    all_fields_ip: IP_SKETCH_FIELDS,
  },
  wholeBelowBytes: INSIGHTS_WHOLE_BELOW_BYTES,
});

/** Narrower summary projection for /insights baseline (omits window-only oip, dims bytes/ost, and ip_win counters). */
export const INSIGHTS_BASELINE_SUMMARY_SPEC = defineSummarySpec({
  groups: [
    "dims", "series5", "all_fields", "all_fields_ip", "field_totals", "field_ip_totals",
    "dim_totals", "ins_source", "urls", "ins_url", "ins_ip", "ins_lat", "ins_asn", "shield_routes", "crawler_ua",
  ],
  columns: [
    "count", "requests", "errors", "resp_bytes_sum",
    "status_5xx", "hit_requests", "miss_requests", "pass_requests", CACHE_V2_COLUMN,
    "ploss_sum", "ploss_count", "rttvar_sum", "rttvar_count", "retrans_sum", "retrans_count",
    "elapsed_sum", "elapsed_count", "elapsed_hist", "overhead_hist",
    "ip_sketch", "auth_path_sketch", "not_found_path_sketch",
  ],
  only: {
    count: ["all_fields", "field_totals", "ins_url", "ins_ip", "ins_asn"],
    requests: ["dims", "series5", "ins_url", "ins_ip", "ins_asn", "shield_routes", "crawler_ua"],
    errors: ["dims", "ins_ip"],
    resp_bytes_sum: ["crawler_ua"],
    status_5xx: ["ins_url"],
    hit_requests: ["ins_url"],
    miss_requests: ["ins_url"],
    pass_requests: ["ins_url"],
    [CACHE_V2_COLUMN]: ["ins_url"],
    ploss_sum: ["ins_asn"],
    ploss_count: ["ins_asn"],
    rttvar_sum: ["ins_asn"],
    rttvar_count: ["ins_asn"],
    retrans_sum: ["ins_asn"],
    retrans_count: ["ins_asn"],
    elapsed_sum: ["ins_ip"],
    elapsed_count: ["urls", "ins_lat"],
    elapsed_hist: ["urls", "ins_lat", "ins_ip"],
    overhead_hist: ["shield_routes"],
    ip_sketch: ["all_fields_ip"],
    auth_path_sketch: ["ins_ip"],
    not_found_path_sketch: ["ins_ip"],
  },
  fields: {
    dims: ["city", "proto"],
    series5: ["origin"],
    all_fields: SUMMARY_ALL_FIELDS,
    all_fields_ip: IP_SKETCH_FIELDS,
  },
  wholeBelowBytes: INSIGHTS_WHOLE_BELOW_BYTES,
});

function sumTotalRequests(rollup: Rollup): number {
  const protos = rollup.dims.get("proto");
  if (protos?.size) {
    let total = 0;
    for (const agg of protos.values()) total += agg.requests;
    return total;
  }
  if (!rollup.loaded || rollup.loaded.has("series5")) {
    let total = 0;
    for (const agg of rollup.series.get("overall")?.get("")?.values() ?? []) total += agg.requests;
    return total;
  }
  return 0;
}

function sumTotalBytes(rollup: Rollup): number {
  const protos = rollup.dims.get("proto");
  if (protos?.size) {
    let total = 0;
    for (const agg of protos.values()) {
      if (Number.isFinite(agg.respBytes)) total += agg.respBytes;
    }
    return total;
  }
  if ((!rollup.loaded || rollup.loaded.has("overview")) && rollup.overview && Number.isFinite(rollup.overview.totalBandwidth)) {
    return rollup.overview.totalBandwidth;
  }
  return 0;
}

const BASELINE_ROLLUP_CACHE_TTL_MS = 30_000;
const BASELINE_ROLLUP_CACHE_MAX = 8;
export const SAMPLED_UNEVALUATED = new Set([
  "latency_regression", "tail_latency", "city_latency_regressions", "pop_latency_regression",
  "region_latency", "metro_delivery_degradation", "asn_metro_performance", "connection_abuse",
  "shield_path_degradation", "origin_latency_spike", "timeout_split", "repeated_patterns", "repeated_patterns_fp",
  "crawler_disparity", "low_and_slow",
]);

export function isExactWeightedRollup(rollup: Rollup): boolean {
  return rollup.weightsExact === true
    && rollup.minSampleProb !== undefined
    && Number.isFinite(rollup.minSampleProb)
    && rollup.minSampleProb > 0
    && rollup.minSampleProb <= 1;
}

function hasTrustedSampling(rollup: Rollup): boolean {
  return rollup.present?.has(UNSAMPLED_INSIGHT_COVERAGE) === true
    || isExactWeightedRollup(rollup);
}

const INSIGHTS_BASELINE_DERIVED_VERSION = 2;
const INSIGHTS_BASELINE_DERIVED_KEY = "processed/summary_bundle/request/insights-baseline.bin";

type BaselineFileDigest = [key: string, size: number, etag: string, schemaVersion: string];

type BaselineRecoveryCacheMeta = {
  recoveredIntervals: TimeInterval[];
  excludedSummaryKeys: string[];
  remainingSummariesDigest: string;
  verifiedRawDigest: string;
  resolvedRaw: BaselineFileDigest[];
};

const baselineRollupCache = new Map<
  string,
  { expiresAt: number; revision: string; result: RollupResult; recovery?: BaselineRecoveryCacheMeta }
>();

type BaselineRecoveryMeta = {
  recoveredIntervals: TimeInterval[];
  excludedSummaryKeys: string[];
  resolvedRawFiles?: readonly ManifestFile[];
};

function fnv1aHashDigests(digests: readonly BaselineFileDigest[]): string {
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (const d of digests) {
    const token = `${d[0]}\0${d[1]}\0${d[2]}\0${d[3]}\n`;
    for (let i = 0; i < token.length; i++) {
      const code = token.charCodeAt(i);
      h1 = Math.imul(h1 ^ code, 0x01000193) >>> 0;
      h2 = Math.imul(h2 ^ (code + i), 0x85ebca6b) >>> 0;
    }
  }
  return `${digests.length}:${h1.toString(16)}-${h2.toString(16)}`;
}

function buildRecoveryCacheMeta(
  fromMs: number,
  toMs: number,
  manifest: PrefetchedRollupManifest,
  recoveredIntervals: readonly TimeInterval[],
  excludedSummaryKeys: readonly string[],
  resolvedRaw: readonly BaselineFileDigest[],
): BaselineRecoveryCacheMeta {
  const excludedSet = new Set(excludedSummaryKeys);
  const remainingSummaries = manifest.summaries.files.filter((f) => !excludedSet.has(f.key));
  return {
    recoveredIntervals: mergeTimeIntervals(recoveredIntervals),
    excludedSummaryKeys: [...new Set(excludedSummaryKeys)].sort(),
    remainingSummariesDigest: fnv1aHashManifest(filesOverlapping(remainingSummaries, fromMs, toMs)),
    verifiedRawDigest: fnv1aHashDigests(resolvedRaw),
    resolvedRaw: resolvedRaw.map((d) => [...d] as BaselineFileDigest),
  };
}

function baselineRawDigests(files: readonly ManifestFile[]): BaselineFileDigest[] {
  return [...files]
    .sort((a, b) => a.key.localeCompare(b.key))
    .map((f) => [f.key, f.size, f.etag ?? "", String(f.schema_version ?? "")]);
}

function baselineDigestsEqual(a: readonly BaselineFileDigest[], b: readonly BaselineFileDigest[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i][0] !== b[i][0] || a[i][1] !== b[i][1] || a[i][2] !== b[i][2] || a[i][3] !== b[i][3]) {
      return false;
    }
  }
  return true;
}

function fnv1aHashManifest(files: readonly ManifestFile[]): string {
  const sorted = [...files].sort((a, b) => a.key.localeCompare(b.key));
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  let totalSize = 0;
  for (const file of sorted) {
    totalSize += file.size;
    const token = `${file.key}\0${file.size}\0${file.etag ?? ""}\0${file.schema_version ?? ""}\n`;
    for (let i = 0; i < token.length; i++) {
      const code = token.charCodeAt(i);
      h1 = Math.imul(h1 ^ code, 0x01000193) >>> 0;
      h2 = Math.imul(h2 ^ (code + i), 0x85ebca6b) >>> 0;
    }
  }
  return `${sorted.length}:${totalSize}:${h1.toString(16)}-${h2.toString(16)}`;
}

function baselineManifestRevision(
  fromMs: number,
  toMs: number,
  manifest: PrefetchedRollupManifest,
): string {
  const sumSig = fnv1aHashManifest(filesOverlapping(manifest.summaries.files, fromMs, toMs));
  const rawSig = fnv1aHashManifest(filesOverlapping(manifest.raw.files, fromMs, toMs));
  return `${sumSig}|${rawSig}`;
}

function baselineDerivedIdentity(
  cacheScope: string | undefined,
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  manifest: PrefetchedRollupManifest,
  residualId = INSIGHTS_BASELINE_ROLLUP_RESIDUAL.id,
): string {
  return `insights-baseline-v${INSIGHTS_BASELINE_DERIVED_VERSION}|${residualId}|${cacheScope ?? "default"}|${fromMs}|${toMs}|${spec?.id ?? "whole"}|${baselineManifestRevision(fromMs, toMs, manifest)}`;
}

type PersistedBaselineMeta = {
  v: number;
  from: number;
  through: number;
  missing: [string, { startMs: number; endMs: number }][];
  recoveredIntervals?: TimeInterval[];
  excludedSummaryKeys?: string[];
  resolvedRaw?: BaselineFileDigest[];
};

async function verifyRecoveredBaseline(
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  manifest: PrefetchedRollupManifest,
  recoveredIntervals: readonly TimeInterval[],
  excludedSummaryKeys: readonly string[],
  expectedRaw: readonly BaselineFileDigest[],
  signal?: AbortSignal,
): Promise<BaselineRecoveryCacheMeta | null> {
  const validIntervals = recoveredIntervals.every(
    (iv) => iv && Number.isFinite(iv.startMs) && Number.isFinite(iv.endMs) && iv.endMs > iv.startMs,
  );
  if (!validIntervals) return null;
  const excludedSet = new Set(excludedSummaryKeys);
  const remainingSummaries = manifest.summaries.files.filter((f) => !excludedSet.has(f.key));
  const verifiedRaw = await fetchUncoveredRawFiles(
    source,
    recoveredIntervals,
    signal,
    bundleIntervals(planBundleCoverage(remainingSummaries, fromMs, toMs).bundles),
  );
  if (!verifiedRaw) return null;
  const mergedRaw = new Map(manifest.raw.files.map((f) => [f.key, f]));
  for (const f of verifiedRaw) mergedRaw.set(f.key, f);
  const actualDigests = baselineRawDigests(filesOverlapping([...mergedRaw.values()], fromMs, toMs));
  if (!baselineDigestsEqual(actualDigests, expectedRaw)) return null;
  return buildRecoveryCacheMeta(fromMs, toMs, manifest, recoveredIntervals, excludedSummaryKeys, actualDigests);
}

async function readDerivedBaselineRollup(
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  manifest: PrefetchedRollupManifest,
  signal?: AbortSignal,
  residualId = INSIGHTS_BASELINE_ROLLUP_RESIDUAL.id,
): Promise<{ result: RollupResult; verifiedRecovered: boolean; recovery?: BaselineRecoveryCacheMeta } | null> {
  if (!source.readDerivedFile) return null;
  try {
    const identity = baselineDerivedIdentity(source.cacheScope, fromMs, toMs, spec, manifest, residualId);
    const hit = await source.readDerivedFile(INSIGHTS_BASELINE_DERIVED_KEY, identity);
    if (!hit) return null;
    const meta = JSON.parse(hit.meta) as PersistedBaselineMeta;
    if (
      !meta ||
      meta.v !== INSIGHTS_BASELINE_DERIVED_VERSION ||
      typeof meta.from !== "number" ||
      typeof meta.through !== "number" ||
      !Array.isArray(meta.missing)
    ) {
      return null;
    }
    let verifiedRecovered = false;
    let recovery: BaselineRecoveryCacheMeta | undefined;
    if (meta.recoveredIntervals && meta.recoveredIntervals.length > 0) {
      if (!Array.isArray(meta.resolvedRaw)) return null;
      const excludedSummaryKeys = Array.isArray(meta.excludedSummaryKeys) ? meta.excludedSummaryKeys : [];
      const verified = await verifyRecoveredBaseline(
        source,
        fromMs,
        toMs,
        manifest,
        meta.recoveredIntervals,
        excludedSummaryKeys,
        meta.resolvedRaw,
        signal,
      );
      if (!verified) return null;
      verifiedRecovered = true;
      recovery = verified;
    }
    const bytes = await hit.bytes();
    const rollup = deserializeDecodedRollup(bytes, spec ?? undefined);
    if (!rollup) return null;
    const missingRanges = meta.missing.length ? new Map(meta.missing) : undefined;
    return {
      result: {
        rollup,
        dataFromMs: meta.from,
        dataThroughMs: meta.through,
        ...(missingRanges ? { missingRanges } : {}),
      },
      verifiedRecovered,
      ...(recovery ? { recovery } : {}),
    };
  } catch {
    return null;
  }
}

async function writeDerivedBaselineRollup(
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  manifest: PrefetchedRollupManifest,
  result: RollupResult | null,
  recovery?: BaselineRecoveryMeta,
  residualId = INSIGHTS_BASELINE_ROLLUP_RESIDUAL.id,
): Promise<void> {
  if (!result || !source.writeDerivedFile) return;
  try {
    const identity = baselineDerivedIdentity(source.cacheScope, fromMs, toMs, spec, manifest, residualId);
    const bytes = serializeDecodedRollup(result.rollup);
    const recoveredIntervals = recovery?.recoveredIntervals ?? [];
    const excludedSummaryKeys = recovery?.excludedSummaryKeys ?? [];
    const resolvedRaw = recoveredIntervals.length
      ? baselineRawDigests(filesOverlapping([...(recovery?.resolvedRawFiles ?? manifest.raw.files)], fromMs, toMs))
      : undefined;
    const meta: PersistedBaselineMeta = {
      v: INSIGHTS_BASELINE_DERIVED_VERSION,
      from: result.dataFromMs,
      through: result.dataThroughMs,
      missing: result.missingRanges ? [...result.missingRanges.entries()] : [],
      ...(recoveredIntervals.length ? { recoveredIntervals, excludedSummaryKeys, resolvedRaw } : {}),
    };
    await source.writeDerivedFile(INSIGHTS_BASELINE_DERIVED_KEY, identity, bytes, JSON.stringify(meta));
  } catch {
    // Derived OPFS cache is best-effort; query result stays valid in memory.
  }
}

function baselineCacheKey(
  cacheScope: string | undefined,
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  residualId = INSIGHTS_BASELINE_ROLLUP_RESIDUAL.id,
): string {
  return `${rollupCacheEpoch()}|${cacheScope ?? "default"}|${fromMs}|${toMs}|${spec?.id ?? "whole"}|${residualId}`;
}

function getCachedBaselineRollup(key: string, expectedRevision?: string): RollupResult | null {
  const hit = baselineRollupCache.get(key);
  if (!hit) return null;
  if (Date.now() >= hit.expiresAt) {
    baselineRollupCache.delete(key);
    return null;
  }
  if (hit.recovery) return null;
  if (expectedRevision !== undefined && hit.revision !== expectedRevision) {
    baselineRollupCache.delete(key);
    return null;
  }
  baselineRollupCache.delete(key);
  baselineRollupCache.set(key, hit);
  return hit.result;
}

async function getVerifiedCachedBaselineRollup(
  source: Parameters<typeof queryRollup>[0],
  key: string,
  fromMs: number,
  toMs: number,
  manifest: PrefetchedRollupManifest,
  signal?: AbortSignal,
): Promise<{ result: RollupResult; recovery?: BaselineRecoveryCacheMeta } | null> {
  const hit = baselineRollupCache.get(key);
  if (!hit) return null;
  if (Date.now() >= hit.expiresAt) {
    baselineRollupCache.delete(key);
    return null;
  }
  if (!hit.recovery) {
    const revision = baselineManifestRevision(fromMs, toMs, manifest);
    if (hit.revision !== revision) {
      baselineRollupCache.delete(key);
      return null;
    }
    baselineRollupCache.delete(key);
    baselineRollupCache.set(key, hit);
    return { result: hit.result };
  }
  const excludedSet = new Set(hit.recovery.excludedSummaryKeys);
  const remainingSummaries = manifest.summaries.files.filter((f) => !excludedSet.has(f.key));
  const currentRemainingDigest = fnv1aHashManifest(filesOverlapping(remainingSummaries, fromMs, toMs));
  if (currentRemainingDigest !== hit.recovery.remainingSummariesDigest) {
    baselineRollupCache.delete(key);
    return null;
  }
  const verified = await verifyRecoveredBaseline(
    source,
    fromMs,
    toMs,
    manifest,
    hit.recovery.recoveredIntervals,
    hit.recovery.excludedSummaryKeys,
    hit.recovery.resolvedRaw,
    signal,
  );
  if (!verified || verified.verifiedRawDigest !== hit.recovery.verifiedRawDigest) {
    baselineRollupCache.delete(key);
    return null;
  }
  baselineRollupCache.delete(key);
  baselineRollupCache.set(key, hit);
  return { result: hit.result, recovery: verified };
}

function setCachedBaselineRollup(
  key: string,
  result: RollupResult | null,
  revision: string,
  recovery?: BaselineRecoveryCacheMeta,
): void {
  if (!result) return;
  if (baselineRollupCache.has(key)) baselineRollupCache.delete(key);
  baselineRollupCache.set(key, {
    expiresAt: Date.now() + BASELINE_ROLLUP_CACHE_TTL_MS,
    revision,
    result,
    ...(recovery ? { recovery } : {}),
  });
  while (baselineRollupCache.size > BASELINE_ROLLUP_CACHE_MAX) {
    baselineRollupCache.delete(baselineRollupCache.keys().next().value!);
  }
}

const isoFloor = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString();
const isoCeil = (ms: number) => new Date(Math.ceil(ms / 1000) * 1000).toISOString();

function bundleIntervals(bundles: readonly ManifestFile[]): TimeInterval[] {
  const out: TimeInterval[] = [];
  for (const b of bundles) {
    const startMs = Date.parse(b.start);
    const endMs = Date.parse(b.end);
    if (Number.isFinite(startMs) && Number.isFinite(endMs) && endMs > startMs) {
      out.push({ startMs, endMs });
    }
  }
  return out;
}

function filterFilesToIntervals(
  files: ManifestFile[],
  intervals: readonly TimeInterval[],
): ManifestFile[] {
  const kept = new Map<string, ManifestFile>();
  for (const iv of intervals) {
    const fromMs = Math.floor(iv.startMs / 1000) * 1000;
    const toMs = Math.ceil(iv.endMs / 1000) * 1000;
    for (const f of filesOverlapping(files, fromMs, toMs)) {
      kept.set(f.key, f);
    }
  }
  return [...kept.values()];
}

function canMergeGroupsAsDelta(
  base: RawDeltaBaseRange,
  startMs: number,
  endMs: number,
  coveredIntervals: readonly TimeInterval[],
): boolean {
  const qFrom = Math.floor(startMs / 1000) * 1000;
  const qTo = Math.ceil(endMs / 1000) * 1000;
  if (Math.min(qTo, base.toMs) <= Math.max(qFrom, base.fromMs)) return false;
  const leftStripMs = Math.max(0, base.fromMs - qFrom);
  const rightStripMs = Math.max(0, qTo - base.toMs);
  if (leftStripMs + rightStripMs > MAX_DELTA_STRIP_MS) return false;
  if (leftStripMs > 0) {
    const stripEnd = Math.min(qTo, base.fromMs);
    if (coveredIntervals.some((c) => c.startMs < stripEnd && c.endMs > qFrom)) return false;
  }
  if (rightStripMs > 0) {
    const stripStart = Math.max(qFrom, base.toMs);
    if (coveredIntervals.some((c) => c.startMs < qTo && c.endMs > stripStart)) return false;
  }
  return true;
}

async function fetchUncoveredRawFiles(
  source: Pick<Parameters<typeof queryRollup>[0], "fetchJson"> & { cacheScope?: string },
  uncoveredIntervals: readonly TimeInterval[],
  signal?: AbortSignal,
  coveredIntervals?: readonly TimeInterval[],
  onRawManifest?: RawManifestCallback,
): Promise<ManifestFile[] | null> {
  const uncoveredGroups = coalesceUncoveredIntervals(
    uncoveredIntervals,
    UNCOVERED_COALESCE_MAX_SPAN_MS,
    UNCOVERED_COALESCE_MAX_GAP_MS,
    UNCOVERED_COALESCE_MAX_ADJACENT_GAP_MS,
    coveredIntervals,
  );
  if (!uncoveredGroups.length) return [];
  const sharedFetchRawInterval = getSharedFetchRawInterval(source.fetchJson);
  const scope = source.cacheScope ?? "";
  const epoch = rollupCacheEpoch();
  const fetchRawInterval = async (startMs: number, endMs: number): Promise<ManifestFile[] | null> => {
    const fromIso = isoFloor(startMs);
    const toIso = isoCeil(endMs);
    const key = `${epoch}|${scope}|${fromIso}|${toIso}`;
    const cached = sharedFetchRawInterval.completed.get(key);
    let raw: Manifest | null;
    if (cached) {
      if (Date.now() < cached.expiresAt) {
        sharedFetchRawInterval.completed.delete(key);
        sharedFetchRawInterval.completed.set(key, cached);
        raw = cached.manifest;
      } else {
        sharedFetchRawInterval.completed.delete(key);
        raw = null;
      }
    } else {
      raw = null;
    }
    if (!raw) {
      raw = await sharedFetchRawInterval.inflight(
        key,
        async (sharedSignal) => {
          try {
            const manifest = await fetchManifest(
              source.fetchJson,
              fromIso,
              toIso,
              sharedSignal,
            );
            if (!manifest.complete) return null;
            if (epoch === rollupCacheEpoch()) {
              if (sharedFetchRawInterval.completed.has(key)) sharedFetchRawInterval.completed.delete(key);
              sharedFetchRawInterval.completed.set(key, {
                expiresAt: Date.now() + BASELINE_ROLLUP_CACHE_TTL_MS,
                manifest: { ...manifest, files: manifest.files.slice() },
              });
              while (sharedFetchRawInterval.completed.size > RAW_INTERVAL_CACHE_MAX) {
                sharedFetchRawInterval.completed.delete(sharedFetchRawInterval.completed.keys().next().value!);
              }
            }
            return manifest;
          } catch (error) {
            if (error instanceof IncompleteManifestError) return null;
            throw error;
          }
        },
        { signal },
      );
    }
    if (!raw) return null;
    onRawManifest?.({ from: fromIso, to: toIso, manifest: raw });
    return raw.files.slice();
  };
  type FetchPlanGroup = CoalescedUncoveredGroup & {
    deltaCoalesced?: boolean;
    fallbackGroups?: CoalescedUncoveredGroup[];
  };
  let fetchGroups: FetchPlanGroup[] = uncoveredGroups;
  if (uncoveredGroups.length > 1) {
    const covered = coveredIntervals ?? [];
    const bases = await findRawDeltaBaseRanges(
      source.fetchJson,
      uncoveredGroups[0].startMs,
      uncoveredGroups[uncoveredGroups.length - 1].endMs,
    );
    if (bases.length > 0) {
      const merged: FetchPlanGroup[] = [];
      for (let i = 0; i < uncoveredGroups.length; ) {
        let bestEnd = i;
        for (let j = uncoveredGroups.length - 1; j > i; j--) {
          if (bases.some((b) => canMergeGroupsAsDelta(b, uncoveredGroups[i].startMs, uncoveredGroups[j].endMs, covered))) {
            bestEnd = j;
            break;
          }
        }
        if (bestEnd > i) {
          const slice = uncoveredGroups.slice(i, bestEnd + 1);
          merged.push({
            startMs: slice[0].startMs,
            endMs: slice[slice.length - 1].endMs,
            intervals: slice.flatMap((g) => g.intervals),
            deltaCoalesced: true,
            fallbackGroups: slice,
          });
          i = bestEnd + 1;
        } else {
          merged.push(uncoveredGroups[i]);
          i += 1;
        }
      }
      fetchGroups = merged;
    }
  }
  const fetchCoalescedGroup = async (group: CoalescedUncoveredGroup): Promise<ManifestFile[] | null> => {
    const coalescedFiles = await fetchRawInterval(group.startMs, group.endMs);
    if (coalescedFiles !== null) return coalescedFiles;
    if (group.intervals.length <= 1) return null;
    const individual = await Promise.all(
      group.intervals.map((iv) => fetchRawInterval(iv.startMs, iv.endMs)),
    );
    if (individual.some((files) => files === null)) return null;
    return individual.flatMap((files) => files!);
  };
  const groupResults = await Promise.all(
    fetchGroups.map(async (group) => {
      if (group.deltaCoalesced && group.fallbackGroups) {
        const coalescedFiles = await fetchRawInterval(group.startMs, group.endMs);
        if (coalescedFiles !== null) {
          return filterFilesToIntervals(coalescedFiles, group.intervals);
        }
        const fallbackResults = await Promise.all(group.fallbackGroups.map(fetchCoalescedGroup));
        if (fallbackResults.some((files) => files === null)) return null;
        return fallbackResults.flatMap((files) => files!);
      }
      return fetchCoalescedGroup(group);
    }),
  );
  if (groupResults.some((files) => files === null)) return null;
  const rawByKey = new Map<string, ManifestFile>();
  for (const files of groupResults) {
    for (const f of files!) rawByKey.set(f.key, f);
  }
  return [...rawByKey.values()];
}

async function buildSummaryFirstManifest(
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  signal?: AbortSignal,
  onRawManifest?: RawManifestCallback,
): Promise<PrefetchedRollupManifest | null> {
  let summaryFiles: ManifestFile[];
  try {
    const sum = await fetchManifest(source.fetchJson, isoFloor(fromMs), isoCeil(toMs), signal, undefined, "summary");
    if (!sum.complete) return null;
    summaryFiles = sum.files;
  } catch (error) {
    if (error instanceof IncompleteManifestError) return null;
    throw error;
  }
  const coverage = planBundleCoverage(summaryFiles, fromMs, toMs);
  if (coverage.uncovered.length && coverage.bundles.length) {
    prefetchSummaryRollups(source, coverage.bundles, spec ?? undefined, signal);
  }
  const rawFiles = await fetchUncoveredRawFiles(
    source,
    coverage.uncovered,
    signal,
    bundleIntervals(coverage.bundles),
    onRawManifest,
  );
  if (!rawFiles) return null;
  return {
    raw: { files: filesOverlapping(rawFiles, fromMs, toMs), complete: true },
    summaries: { files: summaryFiles, complete: true },
    summaryFirst: true,
  };
}

function subtractTimeIntervals(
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

async function querySummaryFirstWithRecovery(
  source: Parameters<typeof queryRollup>[0],
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  manifest: PrefetchedRollupManifest,
  signal?: AbortSignal,
  options?: {
    clipIntervals?: (intervals: readonly TimeInterval[]) => TimeInterval[];
    acceptPart?: (part: Rollup) => boolean;
    acceptPartId?: string;
    describeRejection?: (part: Rollup) => RollupRejectedReason | null;
    initialFetchedIntervals?: readonly TimeInterval[];
    rawListing?: RawListingMemo;
    onRawManifest?: RawManifestCallback;
    abortIfNoRemainingSummaries?: boolean;
    residual?: RollupResidual;
    fillMissingGroups?: FillMissingGroupsOption;
  },
): Promise<{
  result: RollupResult | null;
  manifest: PrefetchedRollupManifest;
  recoveredIntervals: TimeInterval[];
  excludedSummaryKeys: string[];
}> {
  const excluded = new Set<string>();
  const rawByKey = new Map(manifest.raw.files.map((f) => [f.key, f]));
  const summaryByKey = new Map(manifest.summaries.files.map((f) => [f.key, f]));
  let fetchedIntervals = mergeTimeIntervals(options?.initialFetchedIntervals ?? []);
  let recoveredIntervals: TimeInterval[] = [];
  let curManifest = manifest;
  let gapFetchAttempted = false;
  const fillMissingGroups = options?.fillMissingGroups ?? "summary-disagreement";

  for (;;) {
    const rejected: string[] = [];
    const gaps: MissingGroupGap[] = [];
    const result = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: spec ?? undefined,
      residual: options?.residual ?? INSIGHTS_ROLLUP_RESIDUAL,
      manifest: curManifest,
      fillMissingGroups,
      ...(!gapFetchAttempted && fillMissingGroups
        ? { onMissingGroupGaps: (found: readonly MissingGroupGap[]) => gaps.push(...found) }
        : {}),
      ...(options?.acceptPart
        ? {
            acceptPart: options.acceptPart,
            acceptPartId: options.acceptPartId,
            describeRejection:
              options.describeRejection ??
              ((part: Rollup) => (hasTrustedSampling(part) ? null : "sampling_untrusted")),
          }
        : {}),
      onSummaryRejected: (keys) => rejected.push(...keys),
    });
    if (result !== null) {
      const deferToCertification =
        !options?.acceptPart &&
        !hasTrustedSampling(result.rollup);
      if (
        !gapFetchAttempted &&
        gaps.length > 0 &&
        !deferToCertification &&
        (!options?.acceptPart || options.acceptPart(result.rollup))
      ) {
        gapFetchAttempted = true;
        const remainingSummaries = manifest.summaries.files.filter((f) => !excluded.has(f.key));
        const coverage = planBundleCoverage(remainingSummaries, fromMs, toMs);
        const gapIntervals = gaps.flatMap((g) => g.intervals);
        const clippedGaps = options?.clipIntervals ? options.clipIntervals(gapIntervals) : gapIntervals;
        const toFetch = subtractTimeIntervals(clippedGaps, fetchedIntervals);
        if (toFetch.length) {
          const missingToFetch = options?.rawListing
            ? subtractTimeIntervals(toFetch, options.rawListing.fetchedIntervals)
            : toFetch;
          if (options?.rawListing && missingToFetch.length < toFetch.length) {
            for (const f of options.rawListing.files.values()) rawByKey.set(f.key, f);
          }
          let fetchedRaw: ManifestFile[] | null = [];
          if (missingToFetch.length) {
            fetchedRaw = await fetchUncoveredRawFiles(
              source,
              missingToFetch,
              signal,
              bundleIntervals(coverage.bundles),
              options?.onRawManifest,
            );
            if (!fetchedRaw) {
              return { result, manifest: curManifest, recoveredIntervals, excludedSummaryKeys: [...excluded] };
            }
            for (const f of fetchedRaw) {
              rawByKey.set(f.key, f);
              options?.rawListing?.files.set(f.key, f);
            }
            if (options?.rawListing) {
              options.rawListing.fetchedIntervals = mergeTimeIntervals([
                ...options.rawListing.fetchedIntervals,
                ...missingToFetch,
              ]);
            }
          }
          const availableRaw = [...rawByKey.values()];
          const hasOverlappingGapRaw = toFetch.some((iv) => filesOverlapping(availableRaw, iv.startMs, iv.endMs).length > 0);
          fetchedIntervals = mergeTimeIntervals([...fetchedIntervals, ...toFetch]);
          if (hasOverlappingGapRaw) {
            recoveredIntervals = mergeTimeIntervals([...recoveredIntervals, ...toFetch]);
            curManifest = {
              raw: { files: filesOverlapping(availableRaw, fromMs, toMs), complete: true },
              summaries: { files: remainingSummaries, complete: true },
              summaryFirst: true,
            };
            continue;
          }
        }
      }
      return { result, manifest: curManifest, recoveredIntervals, excludedSummaryKeys: [...excluded] };
    }
    const newKeys = [...new Set(rejected)].filter((k) => !excluded.has(k));
    if (!newKeys.length) {
      return { result: null, manifest: curManifest, recoveredIntervals, excludedSummaryKeys: [...excluded] };
    }
    for (const k of newKeys) excluded.add(k);

    const remainingSummaries = manifest.summaries.files.filter((f) => !excluded.has(f.key));
    if (options?.abortIfNoRemainingSummaries && remainingSummaries.length === 0) {
      return { result: null, manifest: curManifest, recoveredIntervals, excludedSummaryKeys: [...excluded] };
    }
    const coverage = planBundleCoverage(remainingSummaries, fromMs, toMs);
    const needed: TimeInterval[] = [...coverage.uncovered];
    for (const k of newKeys) {
      const file = summaryByKey.get(k);
      if (!file) continue;
      // Failed day/hour bundles fall back through planBundleCoverage (e.g., day -> healthy hours) first.
      if (file.kind === "day" || file.kind === "hour"
        || file.key.includes("/day_bundle=")
        || (file.key.includes("/hour_bundle=") && !file.key.includes("/open_bundle="))) {
        continue;
      }
      const s = Date.parse(file.start);
      const e = Date.parse(file.end);
      if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
      const startMs = Math.max(fromMs, s);
      const endMs = Math.min(toMs, e);
      if (endMs > startMs) needed.push({ startMs, endMs });
    }
    const clipped = options?.clipIntervals ? options.clipIntervals(needed) : needed;
    const toFetch = subtractTimeIntervals(clipped, fetchedIntervals);
    if (toFetch.length) {
      const missingToFetch = options?.rawListing
        ? subtractTimeIntervals(toFetch, options.rawListing.fetchedIntervals)
        : toFetch;
      if (options?.rawListing && missingToFetch.length < toFetch.length) {
        for (const f of options.rawListing.files.values()) rawByKey.set(f.key, f);
      }
      if (missingToFetch.length) {
        const fetchedRaw = await fetchUncoveredRawFiles(
          source,
          missingToFetch,
          signal,
          bundleIntervals(coverage.bundles),
          options?.onRawManifest,
        );
        if (!fetchedRaw) {
          return { result: null, manifest: curManifest, recoveredIntervals, excludedSummaryKeys: [...excluded] };
        }
        for (const f of fetchedRaw) {
          rawByKey.set(f.key, f);
          options?.rawListing?.files.set(f.key, f);
        }
        if (options?.rawListing) {
          options.rawListing.fetchedIntervals = mergeTimeIntervals([
            ...options.rawListing.fetchedIntervals,
            ...missingToFetch,
          ]);
        }
      }
      recoveredIntervals = mergeTimeIntervals([...recoveredIntervals, ...toFetch]);
      fetchedIntervals = mergeTimeIntervals([...fetchedIntervals, ...toFetch]);
    }
    curManifest = {
      raw: { files: filesOverlapping([...rawByKey.values()], fromMs, toMs), complete: true },
      summaries: { files: remainingSummaries, complete: true },
      summaryFirst: true,
    };
  }
}

/**
 * Merges the v3 summaries for an unfiltered /insights baseline, the range
 * before the window, or returns null when the raw scan must cover it (filters,
 * which summaries cannot apply, or summaries that can't answer the range).
 */
export async function insightsBaselineFromRollup(
  body: InsightsRollupRequest,
  filters: readonly DashboardFilter[],
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  spec: SummarySpec | null = INSIGHTS_BASELINE_SUMMARY_SPEC,
  options?: { rollupManifest?: PrefetchedRollupManifest; onRawManifest?: RawManifestCallback; edgeOnly?: boolean },
): Promise<RollupResult | null> {
  if (filters.length) return null;
  const edgeOnly = options?.edgeOnly ?? body.edge_only === true;
  const baselineResidual = edgeOnly
    ? INSIGHTS_BASELINE_EDGE_ONLY_ROLLUP_RESIDUAL
    : INSIGHTS_BASELINE_ROLLUP_RESIDUAL;
  const { start, windowStart } = resolveInsightWindow(body);
  const key = baselineCacheKey(source.cacheScope, start, windowStart, spec, baselineResidual.id);
  const expectedRevision = options?.rollupManifest
    ? baselineManifestRevision(start, windowStart, options.rollupManifest)
    : undefined;
  const logBaselineDiagnostics = (
    target: RollupResult | null,
    excluded: readonly string[],
    recovered: readonly TimeInterval[],
    origin: "live" | "cache",
  ) => {
    const trustedSampling = Boolean(target && hasTrustedSampling(target.rollup));
    if (excluded.length === 0 && recovered.length === 0 && (!target || trustedSampling)) return;
    console.warn(
      `fla: insights baseline diagnostics source=${origin}`
      + ` trustedSampling=${trustedSampling}`
      + ` weightsExact=${Boolean(target?.rollup.weightsExact)}`
      + ` minSampleProb=${target?.rollup.minSampleProb ?? "none"}`
      + ` excludedSummaryKeys=${formatDiagnosticList(excluded)}`
      + ` recoveredIntervals=${formatDiagnosticIntervals(recovered)}`
      + ` missingRanges=${formatMissingRanges(target?.missingRanges)}`,
    );
  };
  const cached = getCachedBaselineRollup(key, expectedRevision);
  if (cached) {
    if (!hasTrustedSampling(cached.rollup)) {
      logBaselineDiagnostics(cached, [], [], "cache");
      return null;
    }
    return cached;
  }
  const manifest = options?.rollupManifest ?? await buildSummaryFirstManifest(
    source,
    start,
    windowStart,
    spec,
    signal,
    options?.onRawManifest,
  );
  if (!manifest) return null;
  const manifestRevision = expectedRevision ?? baselineManifestRevision(start, windowStart, manifest);
  const memVerifiedHit = await getVerifiedCachedBaselineRollup(source, key, start, windowStart, manifest, signal);
  if (memVerifiedHit) {
    if (!hasTrustedSampling(memVerifiedHit.result.rollup)) {
      logBaselineDiagnostics(memVerifiedHit.result, [], [], "cache");
      return null;
    }
    return memVerifiedHit.result;
  }
  const derivedHit = await readDerivedBaselineRollup(source, start, windowStart, spec, manifest, signal, baselineResidual.id);
  if (derivedHit) {
    setCachedBaselineRollup(key, derivedHit.result, manifestRevision, derivedHit.recovery);
    if (!hasTrustedSampling(derivedHit.result.rollup)) {
      logBaselineDiagnostics(derivedHit.result, [], [], "cache");
      return null;
    }
    return derivedHit.result;
  }
  const initial = manifest.summaryFirst
    ? await querySummaryFirstWithRecovery(source, start, windowStart, spec, manifest, signal, {
        onRawManifest: options?.onRawManifest,
        residual: baselineResidual,
      })
    : {
        result: await queryRollup(source, {
          fromMs: start,
          toMs: windowStart,
          signal,
          spec: spec ?? undefined,
          residual: baselineResidual,
          manifest,
        }),
        manifest,
        recoveredIntervals: [] as TimeInterval[],
        excludedSummaryKeys: [] as string[],
      };
  let result = initial.result;
  let usedManifest = initial.manifest;
  let recoveredIntervals = initial.recoveredIntervals;
  let excludedSummaryKeys = initial.excludedSummaryKeys;
  if (result && !hasTrustedSampling(result.rollup)) {
    const hasMissingUnsampled = result.missingRanges?.has(UNSAMPLED_INSIGHT_COVERAGE) === true;
    const canHaveMixedExact =
      result.rollup.weightsExact === false &&
      usedManifest.summaries.files.length > 0;
    if (hasMissingUnsampled || canHaveMixedExact) {
      const acceptTrusted = (part: Rollup) => hasTrustedSampling(part);
      const describeUntrusted = (part: Rollup): RollupRejectedReason | null =>
        hasTrustedSampling(part) ? null : "sampling_untrusted";
      const certified = usedManifest.summaryFirst
        ? await querySummaryFirstWithRecovery(source, start, windowStart, spec, usedManifest, signal, {
            acceptPart: acceptTrusted,
            acceptPartId: "ins-trusted-sampling-v1",
            describeRejection: describeUntrusted,
            onRawManifest: options?.onRawManifest,
            abortIfNoRemainingSummaries: true,
            residual: baselineResidual,
          })
        : {
            result: await queryRollup(source, {
              fromMs: start,
              toMs: windowStart,
              signal,
              spec: spec ?? undefined,
              residual: baselineResidual,
              manifest: usedManifest,
              acceptPart: acceptTrusted,
              acceptPartId: "ins-trusted-sampling-v1",
              describeRejection: describeUntrusted,
            }),
            manifest: usedManifest,
            recoveredIntervals: [] as TimeInterval[],
            excludedSummaryKeys: [] as string[],
          };
      if (certified.result) {
        result = certified.result;
        usedManifest = certified.manifest;
        recoveredIntervals = mergeTimeIntervals([...recoveredIntervals, ...certified.recoveredIntervals]);
        excludedSummaryKeys = [...new Set([...excludedSummaryKeys, ...certified.excludedSummaryKeys])];
      }
    }
  }
  writeWhenIdle(() =>
    writeDerivedBaselineRollup(source, start, windowStart, spec, manifest, result, {
      recoveredIntervals,
      excludedSummaryKeys,
      resolvedRawFiles: usedManifest.raw.files,
    }, baselineResidual.id));
  const recoveryCacheMeta = recoveredIntervals.length > 0
    ? buildRecoveryCacheMeta(
        start,
        windowStart,
        manifest,
        recoveredIntervals,
        excludedSummaryKeys,
        baselineRawDigests(filesOverlapping([...usedManifest.raw.files], start, windowStart)),
      )
    : undefined;
  setCachedBaselineRollup(key, result, manifestRevision, recoveryCacheMeta);
  logBaselineDiagnostics(result, excludedSummaryKeys, recoveredIntervals, "live");
  return result && hasTrustedSampling(result.rollup) ? result : null;
}

type Row = Record<string, unknown>;

/** Window-only rows of the coalesced scans whose baseline the summaries can fill. */
export type InsightScanRows = {
  url?: Row[];
  ip?: Row[];
  fp?: Row[];
  waf?: Row[];
  ost?: Row[];
  oip?: Row[];
  shield?: Row[];
  city: Row[];
  dimension: Row[];
  asn: Row[];
  geo?: Row[];
  scalar: Row[];
  asnMetro?: Row[];
  staleBrowser?: Row[];
  crawlerDisparity?: Row[];
  fastlyError?: Row[];
};

const toHll = (hll: Hll | Uint8Array | null | undefined): Hll | null => {
  if (!hll) return null;
  if (hll instanceof Uint8Array) return Hll.fromBytes(hll);
  return hll;
};

const hllCount = (hll: Hll | Uint8Array | null | undefined): number => {
  if (!hll) return 0;
  if (hll instanceof Uint8Array) return Hll.fromBytes(hll)?.count() ?? 0;
  return hll.count();
};

/**
 * A baseline rollup cut to what `rollupInsightsBaseline` reads (field counts,
 * city request and error counts, the overall request series, `ins_url`/`urls`,
 * `ins_ip`, `shield_routes`, `all_fields_ip` sketches and truncation), so the worker that merged
 * it posts a small, plain-data copy to the page.
 */
export function insightsBaselineRollup(result: RollupResult): RollupResult {
  const { rollup } = result;
  const bare = <K>(values: Map<K, RollupAgg>) =>
    new Map([...values].map(([key, agg]) => [key, { ...emptyAgg(), requests: agg.requests, errors: agg.errors }]));
  const cities = rollup.dims.get("city");
  const protos = rollup.dims.get("proto");
  const overall = !protos?.size && (!rollup.loaded || rollup.loaded.has("series5"))
    ? rollup.series.get("overall")?.get("")
    : undefined;
  const insUrl = rollup.groups?.get("ins_url")?.get("url");
  const insUrlPcr = rollup.groups?.get("ins_url")?.get("pcr");
  const urls = rollup.groups?.get("urls")?.get("url");
  const insIp = rollup.groups?.get("ins_ip")?.get("ip");
  const insIpRsa = rollup.groups?.get("ins_ip")?.get("ip_rsa");
  const insLatCity = rollup.groups?.get("ins_lat")?.get("city");
  const insLatPop = rollup.groups?.get("ins_lat")?.get("pop");
  const insAsn = rollup.groups?.get("ins_asn")?.get("asn");
  const shieldRoutes = rollup.groups?.get("shield_routes")?.get("route");
  const crawlerUa = rollup.groups?.get("crawler_ua")?.get("ua");
  const groups = new Map<string, Map<string, Map<string, RollupAgg>>>();
  if (insUrl || insUrlPcr) {
    const insUrlFields = new Map<string, Map<string, RollupAgg>>();
    if (insUrl) {
      insUrlFields.set("url", new Map([...insUrl].map(([k, a]) => [k, {
        ...emptyAgg(),
        requests: a.requests,
        cacheV2Requests: a.cacheV2Requests,
        status5xx: a.status5xx,
        hitRequests: a.hitRequests,
        missRequests: a.missRequests,
        passRequests: a.passRequests,
      }])));
    }
    if (insUrlPcr) {
      insUrlFields.set("pcr", new Map([...insUrlPcr].map(([k, a]) => [k, {
        ...emptyAgg(),
        requests: a.requests,
        count: a.count,
      }])));
    }
    groups.set("ins_url", insUrlFields);
  }
  const copyElapsed = (values: Map<string, RollupAgg>) => new Map([...values].map(([k, a]) => {
    const bytes = a.hists.elapsed?.toBytes();
    return [k, {
      ...emptyAgg(),
      elapsedCount: a.elapsedCount,
      ...(bytes ? { elapsedHist: bytes } : {}),
    }];
  }));
  if (urls) {
    groups.set("urls", new Map([["url", copyElapsed(urls)]]));
  }
  const copySketch = (sk: Hll | Uint8Array | undefined): Uint8Array | undefined =>
    sk instanceof Uint8Array ? sk.slice() : sk?.toBytes();
  const copyInsIp = (values: Map<string, RollupAgg>, withElapsed = false) =>
    new Map([...values].map(([k, a]) => {
      const authBytes = copySketch(a.sketches.authPath ?? undefined);
      const nfBytes = copySketch(a.sketches.notFoundPath ?? undefined);
      const elapsedBytes = withElapsed ? (a.hists.elapsed?.toBytes() ?? a.elapsedHist ?? undefined) : undefined;
      return [k, {
        ...emptyAgg(),
        requests: a.requests,
        ...(withElapsed ? { elapsedSum: a.elapsedSum } : {}),
        ...(elapsedBytes ? { elapsedHist: elapsedBytes } : {}),
        ...(authBytes || nfBytes
          ? {
              sketches: {
                authPath: (authBytes ?? null) as unknown as Hll | null,
                notFoundPath: (nfBytes ?? null) as unknown as Hll | null,
              },
            }
          : {}),
      }];
    }));
  const insIpFields = new Map<string, Map<string, RollupAgg>>();
  if (insIp) {
    insIpFields.set("ip", new Map([...insIp].map(([k, a]) => [k, {
      ...emptyAgg(),
      errors: a.errors,
      count: a.count,
    }])));
  }
  if (insIpRsa) {
    insIpFields.set("ip_rsa", new Map([...insIpRsa].map(([k, a]) => [k, {
      ...emptyAgg(),
      requests: a.requests,
      count: a.count,
      elapsedSum: a.elapsedSum,
    }])));
  }
  for (const f of ["stale_browser", "ip_odc", "ip_sh", "rfd_ja4", "rfd_ja3", "fp_cov"] as const) {
    const m = rollup.groups?.get("ins_ip")?.get(f);
    if (m) insIpFields.set(f, copyInsIp(m));
  }
  for (const f of ["ip_ls", "ip_ca"] as const) {
    const m = rollup.groups?.get("ins_ip")?.get(f);
    if (m) insIpFields.set(f, copyInsIp(m, true));
  }
  if (insIpFields.size) groups.set("ins_ip", insIpFields);

  const insLatServerRegion = rollup.groups?.get("ins_lat")?.get("server_region");
  const insLatOttfb = rollup.groups?.get("ins_lat")?.get("ottfb");
  const insLatTimeoutSplit = rollup.groups?.get("ins_lat")?.get("timeout_split");
  const insLatMetroDr = rollup.groups?.get("ins_lat")?.get("metro_dr");
  const insLatAsnMetro = rollup.groups?.get("ins_lat")?.get("asn_metro");
  if (insLatCity || insLatPop || insLatServerRegion || insLatOttfb || insLatTimeoutSplit || insLatMetroDr || insLatAsnMetro) {
    const latFields = new Map<string, Map<string, RollupAgg>>();
    if (insLatCity) latFields.set("city", copyElapsed(insLatCity));
    if (insLatPop) latFields.set("pop", copyElapsed(insLatPop));
    if (insLatServerRegion) latFields.set("server_region", copyElapsed(insLatServerRegion));
    if (insLatOttfb) latFields.set("ottfb", copyElapsed(insLatOttfb));
    if (insLatTimeoutSplit) latFields.set("timeout_split", copyElapsed(insLatTimeoutSplit));
    if (insLatMetroDr) latFields.set("metro_dr", copyElapsed(insLatMetroDr));
    if (insLatAsnMetro) latFields.set("asn_metro", copyElapsed(insLatAsnMetro));
    groups.set("ins_lat", latFields);
  }
  const insAsnCTypeMix = rollup.groups?.get("ins_asn")?.get("c_type_mix");
  const insAsnHealth = rollup.groups?.get("ins_asn")?.get("health");
  if (insAsn || insAsnCTypeMix || insAsnHealth) {
    const asnFields = new Map<string, Map<string, RollupAgg>>();
    if (insAsn) {
      asnFields.set("asn", new Map([...insAsn].map(([k, a]) => [k, {
        ...emptyAgg(),
        requests: a.requests,
        count: a.count,
      }])));
    }
    if (insAsnCTypeMix) {
      asnFields.set("c_type_mix", new Map([...insAsnCTypeMix].map(([k, a]) => [k, {
        ...emptyAgg(),
        requests: a.requests,
      }])));
    }
    if (insAsnHealth) {
      asnFields.set("health", new Map([...insAsnHealth].map(([k, a]) => [k, {
        ...emptyAgg(),
        requests: a.requests,
        plossSum: a.plossSum,
        plossCount: a.plossCount,
        rttvarSum: a.rttvarSum,
        rttvarCount: a.rttvarCount,
        retransSum: a.retransSum,
        retrans: a.retrans,
      }])));
    }
    groups.set("ins_asn", asnFields);
  }
  if (shieldRoutes) {
    groups.set("shield_routes", new Map([["route", new Map([...shieldRoutes].map(([k, a]) => {
      const bytes = a.hists.overhead?.toBytes();
      return [k, {
        ...emptyAgg(),
        requests: a.requests,
        ...(bytes ? { overheadHist: bytes } : {}),
      }];
    }))]]));
  }
  if (crawlerUa) {
    groups.set("crawler_ua", new Map([["ua", new Map([...crawlerUa].map(([k, a]) => [k, {
      ...emptyAgg(),
      requests: a.requests,
      respBytes: a.respBytes,
    }]))]]));
  }
  const fieldIpSketchBytes = new Map<string, Map<string, Uint8Array>>();
  for (const field of IP_SKETCH_FIELDS) {
    const src = rollup.fieldIpSketches?.get(field);
    if (!src?.size) continue;
    fieldIpSketchBytes.set(field, new Map([...src].map(([v, hll]) => [v, hll.toBytes()])));
  }
  const present = new Set([
    ...[...rollup.present ?? []].filter((key) =>
      key.startsWith("ins_source/") || (key !== "dims/oip" && SUMMARY_UNCUT_GROUPS.has(key)),
    ),
    ...[
      "ins_url/url", "ins_url/pcr", "urls/url", "ins_ip/ip", "ins_ip/ip_rsa", "ins_ip/fp_cov",
      "ins_ip/stale_browser", "ins_ip/ip_ls", "ins_ip/ip_odc", "ins_ip/ip_ca", "ins_ip/ip_sh",
      "ins_ip/rfd_ja4", "ins_ip/rfd_ja3",
      "ins_lat/city", "ins_lat/pop", "ins_lat/server_region", "ins_lat/ottfb", "ins_lat/timeout_split", "ins_lat/metro_dr", "ins_lat/asn_metro",
      "ins_asn/asn", "ins_asn/c_type_mix", "ins_asn/health",
      "shield_routes/route",
      "crawler_ua/ua",
      ...IP_SKETCH_FIELDS.map((field) => `all_fields_ip/${field}`),
    ].filter((key) => rollup.present?.has(key)),
  ]);
  const dims = new Map<string, Map<string, RollupAgg>>();
  if (cities) dims.set("city", bare(cities));
  if (protos) dims.set("proto", bare(protos));
  return {
    ...result,
    rollup: {
      ...(rollup.minSampleProb !== undefined ? { minSampleProb: rollup.minSampleProb } : {}),
      ...(rollup.weightsExact !== undefined ? { weightsExact: rollup.weightsExact } : {}),
      dims,
      series: new Map(overall ? [["overall", new Map([["", bare(overall)]])]] : []),
      seriesStepMs: rollup.seriesStepMs,
      fieldTotals: rollup.fieldTotals,
      fields: new Map(
        [...rollup.fields].filter(([k]) =>
          (SUMMARY_ALL_FIELDS as readonly string[]).includes(k),
        ),
      ),
      ...(fieldIpSketchBytes.size ? { fieldIpSketchBytes } : {}),
      groups,
      present,
      uncutGroups: new Set([...rollup.uncutGroups ?? []].filter((key) => key !== "dims/oip" && SUMMARY_UNCUT_GROUPS.has(key))),
      truncated: new Set(
        [...Object.values(BASELINE_FIELDS), "urls/url"].filter((key) => rollup.truncated.has(key)),
      ),
    },
  };
}

/**
 * Fills the `b_*` columns of window-only scan rows from summaries, the way the
 * raw scan over window and baseline would have counted them: per city, per
 * dimension value (adding values seen only in the baseline and an unnamed row
 * for the rest, so the rows still sum to every baseline request), per ASN and
 * service-wide cache and transport shares.
 */
export function rollupInsightsBaseline(result: RollupResult, rows: InsightScanRows, fingerprint?: "ja3" | "ja4"): {
  rows: InsightScanRows;
  baselineRequests: number;
  source: InsightsBaselineSource;
  meta: InsightsRollupMeta;
} {
  const { rollup } = result;
  const fields = (name: string) => rollup.fields.get(name) ?? new Map<string, number>();
  const baselineRequests = sumTotalRequests(rollup);

  const cities = rollup.dims.get("city");
  const insLatCity = rollupGroup(rollup, "ins_lat", "city");
  const histOf = (agg: RollupAgg | undefined) =>
    agg && agg.elapsedCount > 0
      ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
      : null;
  const p95Us = (agg: RollupAgg | undefined) => histOf(agg)?.quantile(0.95) ?? null;
  const p95Ms = (agg: RollupAgg | undefined) => {
    const q95 = p95Us(agg);
    return q95 == null ? null : q95 / 1000;
  };
  const city = rows.city.map((row) => {
    const agg = cities?.get(JSON.stringify([row.country == null ? "Unknown" : String(row.country), String(row.city)]));
    const latAgg = insLatCity?.get(JSON.stringify([String(row.city), row.region ?? null, row.country ?? null]));
    return {
      ...row,
      b_cnt: agg?.requests ?? 0,
      b_errors_4xx: agg?.errors ?? 0,
      ...(insLatCity ? { b_lat_total: latAgg?.elapsedCount ?? 0, b_p95: p95Ms(latAgg) } : {}),
    };
  });

  const dimension: Row[] = [];
  for (const key of DIMENSIONS) {
    const counts = fields(key);
    const own = rows.dimension.filter((row) => row.dimension === key);
    const seen = new Set<string>();
    let named = 0;
    for (const row of own) {
      if (row[key] == null) continue;
      const value = String(row[key]);
      seen.add(value);
      dimension.push({ ...row, b_cnt: counts.get(value) ?? 0 });
    }
    for (const [value, n] of counts) {
      named += n;
      if (!seen.has(value)) dimension.push({ dimension: key, [key]: value, w_cnt: 0, b_cnt: n });
    }
    const unnamed = own.find((row) => row[key] == null);
    dimension.push({ ...(unnamed ?? { dimension: key, [key]: null, w_cnt: 0 }), b_cnt: Math.max(0, baselineRequests - named) });
  }

  const insAsnCTypeMix = rollupGroup(rollup, "ins_asn", "c_type_mix");
  if (insAsnCTypeMix) {
    const seenCT = new Set<string>();
    const ownCT = rows.dimension.filter((r) => r.dimension === "connection_type");
    for (const row of ownCT) {
      if (row.c_type == null || String(row.c_type) === "") continue;
      const key = JSON.stringify([String(row.c_type), row.c_speed == null ? null : String(row.c_speed)]);
      seenCT.add(key);
      dimension.push({ ...row, b_cnt: insAsnCTypeMix.get(key)?.requests ?? 0 });
    }
    for (const [key, agg] of insAsnCTypeMix) {
      if (seenCT.has(key)) continue;
      try {
        const [c_type, c_speed] = JSON.parse(key) as [string, string | null];
        dimension.push({ dimension: "connection_type", c_type, c_speed, w_cnt: 0, b_cnt: agg.requests });
      } catch {  }
    }
  }

  const asnCounts = fields("asn");
  const insAsn = rollupGroup(rollup, "ins_asn", "asn");
  const insAsnHealth = rollupGroup(rollup, "ins_asn", "health");
  const asn = rows.asn.map((row) => {
    const key = row.asn == null ? null : String(row.asn);
    const hosting = key == null ? undefined : insAsn?.get(key);
    const health = key == null ? undefined : insAsnHealth?.get(key);
    return {
      ...row,
      b_cnt: key == null ? 0 : asnCounts.get(key) ?? 0,
      ...(insAsn ? { b_proxy_total: hosting?.requests ?? 0, b_hosting: hosting?.count ?? 0 } : {}),
      ...(insAsnHealth ? {
        b_ploss_sum: health?.plossSum ?? 0,
        b_ploss_count: health?.plossCount ?? 0,
        b_rttvar_sum: health?.rttvarSum ?? 0,
        b_rttvar_count: health?.rttvarCount ?? 0,
        b_retrans_sum: health?.retransSum ?? 0,
        b_retrans_count: health?.retrans ?? 0,
      } : {}),
    };
  });

  const insLatPop = rollupGroup(rollup, "ins_lat", "pop");
  const insLatServerRegion = rollupGroup(rollup, "ins_lat", "server_region");
  const insLatMetroDr = rollupGroup(rollup, "ins_lat", "metro_dr");
  const geo = rows.geo?.map((row) => {
    if (insLatPop && row.pop) {
      const agg = insLatPop.get(String(row.pop));
      return { ...row, b_lat_total: agg?.elapsedCount ?? 0, b_p95: p95Ms(agg) };
    }
    if (insLatServerRegion && row.server_region) {
      const agg = insLatServerRegion.get(String(row.server_region));
      return { ...row, b_lat_total: agg?.elapsedCount ?? 0, b_p95: p95Ms(agg) };
    }
    if (insLatMetroDr && row.metro != null && row.pop == null && row.server_region == null) {
      const agg = insLatMetroDr.get(String(row.metro));
      const hist = agg && agg.elapsedCount > 0
        ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
        : null;
      return {
        ...row,
        b_dr_total: agg?.elapsedCount ?? 0,
        b_med_dr: hist?.quantile(0.5) ?? 0,
      };
    }
    return row;
  });

  const sum = (counts: Map<string, number>, pred: (value: string) => boolean) =>
    [...counts].reduce((total, [value, n]) => total + (pred(value) ? n : 0), 0);
  const cache = fields("cache");
  const transport = fields("transport");
  const insLatOttfb = rollupGroup(rollup, "ins_lat", "ottfb");
  const insLatTimeoutSplit = rollupGroup(rollup, "ins_lat", "timeout_split");
  const ottfbB = insLatOttfb?.get("all");
  const tsConnectB = insLatTimeoutSplit?.get("connect");
  const tsReadB = insLatTimeoutSplit?.get("read");
  const scalar = rows.scalar.map((row) => ({
    ...row,
    b_quic: sum(transport, (v) => v.toLowerCase() === "quic"),
    b_tr_total: sum(transport, (v) => v !== ""),
    b_hits: sum(cache, (v) => cacheOutcome(v) === "hit"),
    b_miss: sum(cache, (v) => cacheOutcome(v) === "miss"),
    ...(insLatOttfb ? {
      ottfb_b_cnt: ottfbB?.elapsedCount ?? 0,
      ottfb_b_p95: p95Us(ottfbB),
    } : {}),
    ...(insLatTimeoutSplit ? {
      oconnect_b_cnt: tsReadB?.elapsedCount ?? 0,
      oconnect_ms_b_p95: p95Us(tsConnectB),
      read_ms_b_p95: p95Us(tsReadB),
    } : {}),
  }));

  const insUrl = rollupGroup(rollup, "ins_url", "url");
  const insUrlPcr = rollupGroup(rollup, "ins_url", "pcr");
  const urls = rollupGroup(rollup, "urls", "url");
  const insUrlTruncated = rollup.truncated.has("ins_url/url");
  const url = (rows.url ?? []).map((row) => {
    if ((!insUrl || !urls) && !insUrlPcr) return row;
    const key = row.url == null ? null : String(row.url);
    const ins = key == null ? undefined : insUrl?.get(key);
    const pcr = key == null ? undefined : insUrlPcr?.get(key);
    const u = key == null ? undefined : urls?.get(key);
    return {
      ...row,
      b_total: ins?.requests ?? 0,
      b_5xx: ins?.status5xx ?? 0,
      b_hits: ins?.hitRequests ?? 0,
      b_miss: ins?.missRequests ?? 0,
      b_pass: ins?.passRequests ?? 0,
      ...(insUrlPcr ? {
        pcr_b_total: pcr?.requests ?? 0,
        pcr_b_uncomp: pcr?.count ?? 0,
      } : {}),
      b_lat_total: u?.elapsedCount ?? 0,
      b_p95: p95Ms(u),
      ...(insUrlTruncated && !ins ? { b_ins_url_absent: true } : {}),
    };
  });

  const insIp = rollupGroup(rollup, "ins_ip", "ip");
  const insIpRsa = rollupGroup(rollup, "ins_ip", "ip_rsa");
  const insIpLs = rollupGroup(rollup, "ins_ip", "ip_ls");
  const insIpOdc = rollupGroup(rollup, "ins_ip", "ip_odc");
  const insIpCa = rollupGroup(rollup, "ins_ip", "ip_ca");
  const insIpSh = rollupGroup(rollup, "ins_ip", "ip_sh");
  const seenLsIps = new Set<string>();
  let lowAndSlowAmbiguous = false;
  const ip: Row[] = (rows.ip ?? []).map((row) => {
    const key = row.ip == null ? null : String(row.ip);
    if (key != null) seenLsIps.add(key);
    const agg = key == null ? undefined : insIp?.get(key);
    const rsaAgg = key == null ? undefined : insIpRsa?.get(key);
    const lsAgg = key == null ? undefined : insIpLs?.get(key);
    const lsHist = lsAgg ? (lsAgg.hists.elapsed ?? (lsAgg.elapsedHist ? Histogram.fromBytes(lsAgg.elapsedHist) : null)) : null;
    const wLsHits = Number(row.ls_hits ?? 0);
    if (wLsHits > 0 && (lsAgg?.requests ?? 0) > 0) lowAndSlowAmbiguous = true;
    const lsMin = Math.min(
      wLsHits > 0 && row.ls_min_sec != null ? Number(row.ls_min_sec) : Infinity,
      lsHist && lsHist.count() > 0 ? lsHist.min : Infinity,
    );
    const lsMax = Math.max(
      wLsHits > 0 && row.ls_max_sec != null ? Number(row.ls_max_sec) : -Infinity,
      lsHist && lsHist.count() > 0 ? lsHist.max : -Infinity,
    );
    const caAgg = key == null ? undefined : insIpCa?.get(key);
    const caHist = caAgg ? (caAgg.hists.elapsed ?? (caAgg.elapsedHist ? Histogram.fromBytes(caAgg.elapsedHist) : null)) : null;
    const shAgg = key == null ? undefined : insIpSh?.get(key);
    return {
      ...row,
      ...(insIp ? { ce_b_denied: agg?.errors ?? 0, cd_b_404: agg?.count ?? 0 } : {}),
      ...(insIpRsa && key != null ? {
        b_total: rsaAgg?.requests ?? 0,
        rsa_b_avg: rsaAgg && rsaAgg.count > 0 ? rsaAgg.elapsedSum / rsaAgg.count : null,
      } : {}),
      ...(insIpOdc && key != null ? { odc_b_reqs: insIpOdc.get(key)?.requests ?? 0 } : {}),
      ...(insIpCa && key != null ? { ca_b_p95: caHist && caHist.count() > 0 ? caHist.quantile(0.95) : null } : {}),
      ...(insIpSh && !rollup.truncated.has("ins_ip/ip_sh") && key != null
        ? { sh_b_sessions: hllCount(shAgg?.sketches.authPath ?? undefined) }
        : {}),
      ...(insIpLs && key != null ? {
        ls_hits: wLsHits + (lsAgg?.requests ?? 0),
        ls_distinct: Math.max(Number(row.ls_distinct ?? 0), hllCount(lsAgg?.sketches.authPath)),
        ls_min_sec: Number.isFinite(lsMin) ? lsMin : null,
        ls_max_sec: Number.isFinite(lsMax) ? lsMax : null,
      } : {}),
    };
  });
  if (insIpLs) {
    for (const [key, lsAgg] of insIpLs) {
      if (seenLsIps.has(key) || lsAgg.requests < 5) continue;
      const lsHist = lsAgg.hists.elapsed ?? (lsAgg.elapsedHist ? Histogram.fromBytes(lsAgg.elapsedHist) : null);
      ip.push({
        ip: key,
        ls_hits: lsAgg.requests,
        ls_distinct: hllCount(lsAgg.sketches.authPath),
        ls_min_sec: lsHist && lsHist.count() > 0 ? lsHist.min : null,
        ls_max_sec: lsHist && lsHist.count() > 0 ? lsHist.max : null,
      });
    }
  }

  const fpSketchMap = (field: string): Map<string, Hll | Uint8Array> | undefined =>
    (rollup.fieldIpSketches?.get(field) as Map<string, Hll | Uint8Array> | undefined)
    ?? rollup.fieldIpSketchBytes?.get(field);
  const ja4Map = fpSketchMap("ja4");
  const ja3Map = fpSketchMap("ja3");
  const cipherMap = fpSketchMap("tls_ciphers_sha");
  const rfdJa4 = rollupGroup(rollup, "ins_ip", "rfd_ja4");
  const rfdJa3 = rollupGroup(rollup, "ins_ip", "rfd_ja3");
  const fp = (rows.fp ?? []).map((row) => {
    if (typeof row.fp === "string" && row.fp) {
      const bIps = ja4Map?.has(row.fp)
        ? hllCount(ja4Map.get(row.fp))
        : hllCount(ja3Map?.get(row.fp));
      const rfdAgg = rfdJa4?.get(row.fp) ?? rfdJa3?.get(row.fp);
      return {
        ...row,
        b_ips: bIps,
        ...(rfdJa4 || rfdJa3 ? {
          rfd_b_ips: hllCount(rfdAgg?.sketches.authPath ?? undefined),
          rfd_b_asns: hllCount(rfdAgg?.sketches.notFoundPath ?? undefined),
        } : {}),
      };
    }
    if (typeof row.cipher === "string" && row.cipher) {
      return { ...row, b_ips: hllCount(cipherMap?.get(row.cipher)) };
    }
    return row;
  });

  const wafCounts = fields("waf_sig_ind");
  const waf = (rows.waf ?? []).map((row) => {
    const signal = typeof row.signal === "string" ? row.signal.trim() : "";
    return { ...row, b_cnt: signal ? (wafCounts.get(signal) ?? 0) : 0 };
  });

  const fastlyErrorCounts = fields("fastly_error");
  const fastlyError = (rows.fastlyError ?? []).map((row) => {
    const code = row.fastly_error == null ? "" : String(row.fastly_error);
    return { ...row, b_cnt: code ? (fastlyErrorCounts.get(code) ?? 0) : 0 };
  });

  const ostCounts = fields("ost");
  const seenOst = new Set<string>();
  const ost: Row[] = (rows.ost ?? []).map((row) => {
    const key = String(row.status ?? "");
    seenOst.add(key);
    return { ...row, b_cnt: ostCounts.get(key) ?? 0 };
  });
  for (const [val, cnt] of ostCounts) {
    if (seenOst.has(val) || val === "") continue;
    const numStatus = Number(val);
    if (Number.isFinite(numStatus)) ost.push({ status: numStatus, w_cnt: 0, b_cnt: cnt });
  }

  const shieldGroup = insightShieldRoutes(rollup, "baseline");
  const shieldP50Ms = (agg: RollupAgg | undefined) => {
    const hist = agg ? (agg.hists.overhead ?? (agg.overheadHist ? Histogram.fromBytes(agg.overheadHist) : null)) : null;
    const q50 = hist && hist.count() > 0 ? hist.quantile(0.5) : null;
    return q50 == null ? null : q50 / 1000;
  };
  const shield = (rows.shield ?? []).map((row) => {
    if (!shieldGroup || !row.edge_pop || !row.shield_pop) return row;
    const agg = shieldGroup.get(JSON.stringify([String(row.edge_pop), String(row.shield_pop)]));
    return { ...row, b_p50: shieldP50Ms(agg) };
  });

  const insAsnMetro = rollupGroup(rollup, "ins_lat", "asn_metro");
  const asnMetro = rows.asnMetro?.map((row) => {
    if (!insAsnMetro || row.asn == null || row.metro == null) return row;
    const agg = insAsnMetro.get(JSON.stringify([Number(row.asn), Number(row.metro)]));
    const hist = agg && agg.elapsedCount > 0
      ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
      : null;
    const q50 = hist?.quantile(0.5) ?? null;
    return {
      ...row,
      b_total: agg?.elapsedCount ?? 0,
      b_med: q50 == null ? 0 : q50 / 1000,
    };
  });

  const insStaleBrowser = rollupGroup(rollup, "ins_ip", "stale_browser");
  const staleBrowser = rows.staleBrowser?.map((row) => {
    if (!insStaleBrowser) return row;
    const label = typeof row.label === "string" ? row.label : "";
    return { ...row, b_reqs: label ? (insStaleBrowser.get(label)?.requests ?? 0) : 0 };
  });

  const hasRefStem = Boolean(rollup.present?.has(`all_fields_ip/${REF_STEM}`));
  const hasBaselineCrawlerBytes = Boolean(rollup.present?.has("crawler_ua/ua"));
  const crawlerDisparity = (() => {
    if (!rows.crawlerDisparity || !hasRefStem) return rows.crawlerDisparity;
    const BOT_STEM_STRIP_RE = /(-searchbot|-assistbot|-externalagent|-externalfetcher|-extended|-user|searchbot|assistbot|externalagent|externalfetcher|extended|crawler|spider|slurp|archiver|scraper|preview|other|bot).*$/;
    const UA_DOM_RE = /http[s]*:\/\/(?:www\.)*([^/.:;\s)]+)/;
    const bCrawlerUa = hasBaselineCrawlerBytes ? rollupGroup(rollup, "crawler_ua", "ua") : null;
    const bUa = fields("ua");
    const bRefSketches = fpSketchMap(REF_STEM) ?? new Map<string, Hll | Uint8Array>();
    const bCrawlsByStem = new Map<string, number>();
    const bBytesByStem = new Map<string, number>();
    if (bCrawlerUa) {
      for (const [uaStr, agg] of bCrawlerUa) {
        if (!uaStr || agg.requests <= 0) continue;
        const m = CRAWLER_UA_RE.exec(uaStr.toLowerCase());
        if (!m) continue;
        const rawTok = m[1];
        const stem = rawTok.replace(BOT_STEM_STRIP_RE, "") || rawTok;
        bCrawlsByStem.set(stem, (bCrawlsByStem.get(stem) ?? 0) + agg.requests);
        if (Number.isFinite(agg.respBytes)) {
          bBytesByStem.set(stem, (bBytesByStem.get(stem) ?? 0) + agg.respBytes);
        }
      }
    } else {
      for (const [uaStr, count] of bUa) {
        if (!uaStr || count <= 0) continue;
        const m = CRAWLER_UA_RE.exec(uaStr.toLowerCase());
        if (!m) continue;
        const rawTok = m[1];
        const stem = rawTok.replace(BOT_STEM_STRIP_RE, "") || rawTok;
        bCrawlsByStem.set(stem, (bCrawlsByStem.get(stem) ?? 0) + count);
      }
    }
    const refStems = [...bRefSketches.keys()].filter(Boolean);
    return rows.crawlerDisparity.map((row) => {
      const sampleUa = typeof row.sample_ua === "string" ? row.sample_ua : String(row.label ?? "");
      const low = sampleUa.toLowerCase();
      const rawTok = CRAWLER_UA_RE.exec(low)?.[1] ?? String(row.label ?? "").toLowerCase();
      const botStem = rawTok.replace(BOT_STEM_STRIP_RE, "") || rawTok;
      const uaDom = UA_DOM_RE.exec(low)?.[1] ?? "";
      const bCrawls = bCrawlsByStem.get(botStem) ?? 0;
      const bBytes = bBytesByStem.get(botStem) ?? 0;
      let bRefUnion: Hll | null = null;
      for (const rs of refStems) {
        if (stemsMatch(botStem, rs) || (uaDom && uaDom === rs)) {
          const sk = toHll(bRefSketches.get(rs));
          if (sk) {
            if (!bRefUnion) bRefUnion = sk.clone();
            else bRefUnion.merge(sk);
          }
        }
      }
      const bRefs = bRefUnion?.count() ?? 0;
      return {
        ...row,
        baseline_crawls_per_referral: bCrawls / Math.max(bRefs, 1),
        ...(hasBaselineCrawlerBytes ? { baseline_bytes_per_referral: bBytes / Math.max(bRefs, 1) } : {}),
      };
    });
  })();

  const deferred = new Set(insightsDeferredDetectors(rollup, "baseline", fingerprint));
  if (lowAndSlowAmbiguous) deferred.add("low_and_slow");
  const notEvaluated = insightsSchemaUnevaluatedDetectors(rollup, fingerprint);
  const skipped = new Set([...deferred, ...notEvaluated]);
  const approximate = new Set(ALWAYS_APPROXIMATE);
  for (const id of [
    "latency_regression", "city_latency_regressions", "pop_latency_regression", "region_latency",
    "origin_latency_spike", "timeout_split",
    "cipher_spread", "botnet_grouping", "shield_path_degradation",
    "metro_delivery_degradation", "asn_metro_performance", "crawler_disparity",
    "low_and_slow", "orphaned_deep_crawl", "connection_abuse",
    "session_harvesting", "residential_fingerprint_dispersion",
  ]) {
    if (!skipped.has(id)) approximate.add(id);
  }
  const lowerBound = new Set<string>();
  for (const [id, group] of Object.entries(BASELINE_FIELDS)) {
    if (skipped.has(id) || !rollup.truncated.has(group) || approximate.has(id)) continue;
    (RATIO_DETECTORS.has(id) ? approximate : lowerBound).add(id);
  }
  return {
    rows: {
      url, ip, fp, waf, ost, oip: rows.oip ?? [], shield, city, dimension, asn,
      ...(geo ? { geo } : {}),
      scalar,
      ...(asnMetro ? { asnMetro } : {}),
      ...(staleBrowser ? { staleBrowser } : {}),
      ...(crawlerDisparity ? { crawlerDisparity } : {}),
      fastlyError,
    },
    baselineRequests,
    source: { approximate, lowerBound, deferred, ...(notEvaluated.size ? { notEvaluated } : {}) },
    meta: {
      data_from: new Date(result.dataFromMs).toISOString(),
      data_through: new Date(result.dataThroughMs).toISOString(),
      approximate: [...approximate],
      lower_bound: [...lowerBound],
    },
  };
}

export type InsightsRollupRequest = InsightsRequest & {
  mask_ips?: boolean;
  edge_only?: boolean;
  earliest_log_at?: string | null;
  /** The service's enabled log field ids, resolved on the main thread (this may run in a worker). */
  enabled_log_fields?: readonly string[];
};

const NEW_PROBE_RE = new RegExp(NEW_PROBE_PATTERN);
const IMG_EXT_RE = /\.(?:jpe?g|png|gif)/i;
const IMG_MODERN_RE = /(?:auto=webp|format=(?:auto|webp|avif))/i;
const STALE_CHROME_RE = /Chrome\/([0-9]+)\./;
const CRAWLER_UA_RE =
  /([a-z0-9_.-]*(?:bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|other|preview)[a-z0-9_.-]*|headless[a-z0-9_.-]*|python-[a-z0-9_.-]+|go-http-client|curl|wget|scrapy|aiohttp|httpx|okhttp|axios)/i;

/**
 * Sound mathematical bounds proving a raw-only detector cannot fire in Tier 1
 * from uncut window/baseline totals, `ins_url`, and `all_fields` counts.
 */
export function rawDetectorsRuledOut(
  window: Rollup,
  baseline: Rollup,
  fpCol: "ja4" | "ja3",
): ReadonlySet<string> {
  const ruled = new Set<string>();
  const windowCovered = (field: string) => window.present?.has(`ins_source/${field}`) === true;
  const baselineCovered = (field: string) => baseline.present?.has(`ins_source/${field}`) === true;
  const windowRequests = sumTotalRequests(window);
  const baselineRequests = sumTotalRequests(baseline);
  if (windowRequests < 500) ruled.add("stale_browser_version");
  if (windowRequests < 50) {
    ruled.add("crawler_disparity");
    ruled.add("orphaned_deep_crawl");
  }
  if (windowRequests < 30) ruled.add("residential_fingerprint_dispersion");
  if (windowRequests < 20) {
    ruled.add("asn_metro_performance");
    ruled.add("metro_delivery_degradation");
    ruled.add("connection_type_mix");
    ruled.add("session_harvesting");
  }
  if (windowRequests < 13) {
    ruled.add("repeated_patterns");
    ruled.add("repeated_patterns_fp");
  }
  if (windowRequests < 10) {
    ruled.add("cache_ttl_mismatch");
  }
  if (windowRequests < 5) ruled.add("origin_retries");
  if (windowRequests < 2) ruled.add("impossible_distance");
  if (baselineRequests < 50) {
    ruled.add("asn_metro_performance");
    ruled.add("metro_delivery_degradation");
  }
  if (baselineRequests === 0) ruled.add("connection_abuse");
  if (windowRequests + baselineRequests < 5) ruled.add("low_and_slow");

  const wInsUrl = rollupGroup(window, "ins_url", "url");
  const bInsUrl = rollupGroup(baseline, "ins_url", "url");
  if (windowCovered("url") && wInsUrl && !window.truncated.has("ins_url/url") && wInsUrl.size > 0) {
    let anyNewProbe = false;
    let anyUnoptImg = false;
    let deepDistinct = 0;
    let deepReqs = 0;
    let wProbeDistinct = 0;
    let wProbeReqs = 0;
    const seenProbeUrls = new Set<string>();
    const bUrlUncut = Boolean(baselineCovered("url") && bInsUrl && !baseline.truncated.has("ins_url/url"));
    for (const [u, agg] of wInsUrl) {
      const reqs = agg.requests;
      if (reqs <= 0) continue;
      if (NEW_PROBE_RE.test(u)) {
        seenProbeUrls.add(u);
        wProbeDistinct += 1;
        wProbeReqs += reqs;
        if (!bUrlUncut || (bInsUrl!.get(u)?.requests ?? 0) === 0) {
          anyNewProbe = true;
        }
      }
      if (IMG_EXT_RE.test(u) && !IMG_MODERN_RE.test(u)) {
        anyUnoptImg = true;
      }
      if (/^\/[^/]*\/[^/]*\//.test(u) && !u.includes(".")) {
        deepDistinct += 1;
        deepReqs += reqs;
      }
    }
    if (!anyNewProbe) ruled.add("new_probe_urls");
    if (!anyUnoptImg) ruled.add("image_optimization_opportunities");
    if (deepDistinct < 10 || deepReqs < 50) ruled.add("orphaned_deep_crawl");
    if (bUrlUncut) {
      for (const [u, agg] of bInsUrl!) {
        if (agg.requests > 0 && NEW_PROBE_RE.test(u)) {
          if (!seenProbeUrls.has(u)) wProbeDistinct += 1;
          wProbeReqs += agg.requests;
        }
      }
      if (wProbeDistinct < 3 || wProbeReqs < 5) ruled.add("low_and_slow");
    }
  }

  const maxCount = (field: string): number | null => {
    const map = window.fields.get(field);
    if (!windowCovered(field) || !map || !map.size || window.truncated.has(`all_fields/${field}`)) return null;
    let max = 0;
    let counted = 0;
    for (const [k, v] of map) {
      if (!k) continue;
      if (field === fpCol && !k.trim()) return null;
      counted += v;
      if (v > max) max = v;
    }
    const captured = window.groups?.get("ins_ip")?.get("fp_cov")?.get(field)?.requests;
    if (captured != null && captured !== counted) return null;
    return max;
  };

  const maxIp = maxCount("ip");
  if (maxIp !== null) {
    if (maxIp < 5) ruled.add("connection_abuse");
    if (maxIp < 13) ruled.add("repeated_patterns");
    if (maxIp < 20) ruled.add("session_harvesting");
    if (maxIp < 50) ruled.add("orphaned_deep_crawl");
  }
  const maxFp = maxCount(fpCol);
  if (maxFp !== null) {
    if (maxFp < 2) ruled.add("impossible_distance");
    if (maxFp < BOTNET_MIN_WINDOW_IPS) ruled.add("botnet_grouping");
    if (maxFp < 13) ruled.add("repeated_patterns_fp");
  }
  if (maxFp !== null && maxFp < 30) {
    ruled.add("residential_fingerprint_dispersion");
  }
  const wAsn = window.fields.get("asn");
  if (windowCovered("asn") && wAsn && wAsn.size > 0 && !window.truncated.has("all_fields/asn")) {
    let nonEmptyAsns = 0;
    let maxAsn = 0;
    for (const [k, v] of wAsn) {
      if (k && v > 0) {
        nonEmptyAsns += 1;
        if (v > maxAsn) maxAsn = v;
      }
    }
    if (nonEmptyAsns < 5) ruled.add("residential_fingerprint_dispersion");
    if (maxAsn < 20) ruled.add("asn_metro_performance");
  }
  const wCountry = window.fields.get("country");
  if (windowCovered("country") && wCountry && wCountry.size > 0 && !window.truncated.has("all_fields/country")) {
    if ((wCountry.get("US") ?? 0) < 20) ruled.add("asn_metro_performance");
  }
  const maxMetro = maxCount("metro");
  if (maxMetro !== null && maxMetro < 20) {
    ruled.add("asn_metro_performance");
    ruled.add("metro_delivery_degradation");
  }
  const bMetro = baseline.fields.get("metro");
  if (baselineCovered("metro") && bMetro && bMetro.size > 0 && !baseline.truncated.has("all_fields/metro")) {
    let maxBMetro = 0;
    for (const [k, v] of bMetro) {
      if (k && v > maxBMetro) maxBMetro = v;
    }
    if (maxBMetro < 50) {
      ruled.add("asn_metro_performance");
      ruled.add("metro_delivery_degradation");
    }
  }
  const maxCType = maxCount("c_type");
  if (maxCType !== null && maxCType < 20) {
    ruled.add("connection_type_mix");
  }
  const wUa = window.fields.get("ua");
  if (windowCovered("ua") && wUa && wUa.size > 0 && !window.truncated.has("all_fields/ua")) {
    const staleByMajor = new Map<string, number>();
    let crawlerTotal = 0;
    for (const [ua, count] of wUa) {
      if (!ua || count <= 0) continue;
      const low = ua.toLowerCase();
      if (low.includes("chrome") && !low.includes("bot") && !low.includes("crawler") && !low.includes("spider")) {
        const m = STALE_CHROME_RE.exec(ua);
        if (m && Number(m[1]) < 131) {
          staleByMajor.set(m[1], (staleByMajor.get(m[1]) ?? 0) + count);
        }
      }
      if (CRAWLER_UA_RE.test(low)) crawlerTotal += count;
    }
    let maxStale = 0;
    for (const v of staleByMajor.values()) if (v > maxStale) maxStale = v;
    if (maxStale < 500) ruled.add("stale_browser_version");
    if (crawlerTotal < 50) ruled.add("crawler_disparity");
  }
  return ruled;
}

const ROLLUP_INSIGHT_COLUMNS = new Set([
  ...INSIGHT_DEFINITIONS.filter((d) => CLOUD_INSIGHT_DETECTORS.has(d.id))
    .flatMap((d) => [...d.required_fields, ...d.required_any_fields ?? []]),
]);

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const UNCOVERED_COALESCE_MAX_SPAN_MS = DAY_MS;
const UNCOVERED_COALESCE_MAX_GAP_MS = 12 * HOUR_MS;
const UNCOVERED_COALESCE_MAX_ADJACENT_GAP_MS = 2 * HOUR_MS;

export type CoalescedUncoveredGroup = {
  startMs: number;
  endMs: number;
  intervals: TimeInterval[];
};

/**
 * Coalesces nearby uncovered intervals into bounded `[minStart, maxEnd]` spans
 * (at most `maxSpanMs`, default 24h, and `maxGapMs`, default unbounded, 12h in
 * `fetchUncoveredRawFiles`; near-adjacent spans crossing `maxSpanMs` still merge
 * when total bridged gap stays within `maxAdjacentBridgedMs`). When
 * `coveredIntervals` is given, gaps overlapping any covered bundle are never bridged.
 */
export function coalesceUncoveredIntervals(
  intervals: readonly TimeInterval[],
  maxSpanMs = UNCOVERED_COALESCE_MAX_SPAN_MS,
  maxGapMs = Number.POSITIVE_INFINITY,
  maxAdjacentBridgedMs = 0,
  coveredIntervals?: readonly TimeInterval[],
): CoalescedUncoveredGroup[] {
  const merged = mergeTimeIntervals(intervals);
  const mergedCovered = coveredIntervals?.length ? mergeTimeIntervals(coveredIntervals) : [];
  let ci = 0;
  const gapHitsCovered = (gapStart: number, gapEnd: number): boolean => {
    if (gapEnd <= gapStart || !mergedCovered.length) return false;
    while (ci < mergedCovered.length && mergedCovered[ci].endMs <= gapStart) ci++;
    return ci < mergedCovered.length && mergedCovered[ci].startMs < gapEnd;
  };
  const groups: CoalescedUncoveredGroup[] = [];
  let bridgedMs = 0;
  for (const iv of merged) {
    const prev = groups[groups.length - 1];
    const gapMs = prev ? iv.startMs - prev.endMs : 0;
    if (
      prev &&
      gapMs <= maxGapMs &&
      (iv.endMs - prev.startMs <= maxSpanMs || bridgedMs + gapMs <= maxAdjacentBridgedMs) &&
      !gapHitsCovered(prev.endMs, iv.startMs)
    ) {
      prev.endMs = Math.max(prev.endMs, iv.endMs);
      prev.intervals.push(iv);
      bridgedMs += gapMs;
    } else {
      groups.push({ startMs: iv.startMs, endMs: iv.endMs, intervals: [iv] });
      bridgedMs = 0;
    }
  }
  return groups;
}

/**
 * Answers an unfiltered /insights request (without explicit `detectors`) from
 * v3 summaries for both window and baseline, deferring un-ruled-out detectors in
 * `INS_IP_DETECTORS`, `SUMMARY_WINDOW_DEFERRED`, and `insightsDeferredDetectors`
 * (`INSIGHTS_DEFERRED` / missing rollup groups). Returns null when summaries and
 * uncovered raw intervals cannot cover both ranges so the caller falls back to the raw scan.
 */
export async function insightsFromRollup(
  body: InsightsRollupRequest,
  filters: readonly DashboardFilter[],
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  spec: SummarySpec | null = INSIGHTS_SUMMARY_SPEC,
  options?: { onRawManifest?: RawManifestCallback },
) {
  if (filters.length || Array.isArray(body.detectors)) return null;
  const { end, windowStart, start, windowHours, baselineHours } = resolveInsightWindow(body);
  const earliestLogMs = body.earliest_log_at ? Date.parse(body.earliest_log_at) : Number.NaN;
  const earliestHourMs = Number.isFinite(earliestLogMs)
    ? Math.floor(earliestLogMs / HOUR_MS) * HOUR_MS
    : Number.NaN;
  const clipPreHistory = (intervals: readonly TimeInterval[]): TimeInterval[] => {
    if (!Number.isFinite(earliestHourMs)) return [...intervals];
    const clipped: TimeInterval[] = [];
    for (const iv of intervals) {
      if (iv.endMs <= earliestHourMs) continue;
      clipped.push({ startMs: Math.max(iv.startMs, earliestHourMs), endMs: iv.endMs });
    }
    return clipped;
  };
  const edgeOnly = body.edge_only === true;
  const residual = edgeOnly ? INSIGHTS_EDGE_ONLY_ROLLUP_RESIDUAL : INSIGHTS_ROLLUP_RESIDUAL;
  const baselineResidual = edgeOnly
    ? INSIGHTS_BASELINE_EDGE_ONLY_ROLLUP_RESIDUAL
    : INSIGHTS_BASELINE_ROLLUP_RESIDUAL;
  const rawListing: RawListingMemo = { files: new Map(), fetchedIntervals: [] };
  const fetchPair = async (
    fromStart: number,
    fromWindow: number,
    toEnd: number,
  ): Promise<{
    wRes: RollupResult | null;
    bRes: RollupResult | null;
    windowRecovery: { recoveredIntervals: TimeInterval[]; excludedSummaryKeys: string[] };
    baselineRecovery: { recoveredIntervals: TimeInterval[]; excludedSummaryKeys: string[] };
  }> => {
    const effectiveFromStart = Number.isFinite(earliestHourMs)
      ? Math.max(fromStart, earliestHourMs)
      : fromStart;
    const isDayBundleFile = (file: ManifestFile) =>
      file.kind === "day" || file.key.includes("/day_bundle=");
    const findStraddlingDayBundle = (files: readonly ManifestFile[], boundaryMs: number) =>
      files.find((file) => {
        if (!isDayBundleFile(file)) return false;
        const s = Date.parse(file.start);
        const e = Date.parse(file.end);
        return s < boundaryMs && e > boundaryMs;
      });
    const splitDayBundleRanges = (
      dayStartMs: number,
      dayEndMs: number,
      splitPoints: readonly number[],
      activeFromMs: number,
      activeToMs: number,
      alreadyFetchedRange?: [string, string],
    ): [string, string][] => {
      const activeStart = Math.max(dayStartMs, activeFromMs);
      const activeEnd = Math.min(dayEndMs, activeToMs);
      if (activeStart >= activeEnd) return [];
      const rangeFrom = isoFloor(activeStart);
      const rangeTo = isoCeil(activeEnd);
      const rangeFromMs = Date.parse(rangeFrom);
      const rangeToMs = Date.parse(rangeTo);
      const matchesAlreadyFetched =
        alreadyFetchedRange && rangeFrom === alreadyFetchedRange[0] && rangeTo === alreadyFetchedRange[1];
      if (!matchesAlreadyFetched && (rangeFromMs > dayStartMs || rangeToMs < dayEndMs)) {
        return [[rangeFrom, rangeTo]];
      }
      const cleanSplit = splitPoints.find((splitMs) =>
        Date.parse(isoCeil(splitMs)) < rangeToMs && Date.parse(isoFloor(splitMs)) > rangeFromMs);
      const splitMs = cleanSplit ?? (rangeFromMs + Math.floor((rangeToMs - rangeFromMs) / 2));
      return [
        [rangeFrom, isoCeil(splitMs)],
        [isoFloor(splitMs), rangeTo],
      ];
    };
    const replaceStraddlingDays = async (
      baseFiles: readonly ManifestFile[],
      boundaries: readonly number[],
      activeFromMs: number,
      activeToMs: number,
      alreadyFetchedRange?: [string, string],
    ): Promise<ManifestFile[] | null> => {
      const straddlers = new Map<string, { file: ManifestFile; splitPoints: number[] }>();
      for (const boundaryMs of boundaries) {
        const straddler = findStraddlingDayBundle(baseFiles, boundaryMs);
        if (!straddler) continue;
        const entry = straddlers.get(straddler.key);
        if (entry) entry.splitPoints.push(boundaryMs);
        else straddlers.set(straddler.key, { file: straddler, splitPoints: [boundaryMs] });
      }
      const fetches: Promise<Manifest>[] = [];
      for (const { file, splitPoints } of straddlers.values()) {
        for (const [sliceFrom, sliceTo] of splitDayBundleRanges(
          Date.parse(file.start),
          Date.parse(file.end),
          splitPoints,
          activeFromMs,
          activeToMs,
          alreadyFetchedRange,
        )) {
          fetches.push(fetchManifest(source.fetchJson, sliceFrom, sliceTo, signal, undefined, "summary"));
        }
      }
      if (!fetches.length) return [...baseFiles];
      const results = await Promise.all(fetches);
      if (results.some((res) => !res.complete)) return null;
      const merged = new Map<string, ManifestFile>();
      for (const f of baseFiles) {
        if (!straddlers.has(f.key)) merged.set(f.key, f);
      }
      for (const res of results) {
        for (const f of res.files) merged.set(f.key, f);
      }
      return [...merged.values()];
    };

    const emptyRecovery = { recoveredIntervals: [] as TimeInterval[], excludedSummaryKeys: [] as string[] };
    const emptyPair = { wRes: null, bRes: null, windowRecovery: emptyRecovery, baselineRecovery: emptyRecovery };

    // Fetch view=summary first so multi-day (8d) ranges do not paginate or truncate
    // raw file listings for days already covered by day_bundle/hour_bundle summaries.
    let allSummaries: ManifestFile[];
    let windowSummaries: ManifestFile[];
    let baselineSummaries: ManifestFile[];
    try {
      if (effectiveFromStart >= fromWindow) {
        const [wSum] = await Promise.all([
          fetchManifest(source.fetchJson, isoFloor(fromWindow), isoCeil(toEnd), signal, undefined, "summary"),
          loadAsnNames(),
        ]);
        if (!wSum.complete) return emptyPair;
        allSummaries = wSum.files;
        windowSummaries = wSum.files;
        baselineSummaries = [];
      } else {
        const supersetFrom = isoFloor(effectiveFromStart);
        const supersetTo = isoCeil(toEnd);
        const [supersetSummaries] = await Promise.all([
          fetchManifest(source.fetchJson, supersetFrom, supersetTo, signal, undefined, "summary"),
          loadAsnNames(),
        ]);
        if (!supersetSummaries.complete) return emptyPair;
        const resolved = await replaceStraddlingDays(
          supersetSummaries.files,
          [fromWindow, effectiveFromStart, toEnd],
          effectiveFromStart,
          toEnd,
          [supersetFrom, supersetTo],
        );
        if (!resolved) return emptyPair;
        allSummaries = resolved;
        windowSummaries = filesOverlapping(allSummaries, fromWindow, toEnd);
        baselineSummaries = filesOverlapping(allSummaries, effectiveFromStart, fromWindow);
      }
    } catch (error) {
      if (error instanceof IncompleteManifestError) return emptyPair;
      throw error;
    }

    const baselineSpec = spec === INSIGHTS_SUMMARY_SPEC ? INSIGHTS_BASELINE_SUMMARY_SPEC : spec;
    const wCoverage = planBundleCoverage(windowSummaries, fromWindow, toEnd);
    const bCoverage = planBundleCoverage(baselineSummaries, fromStart, fromWindow);
    const wUncovered = clipPreHistory(wCoverage.uncovered);
    const bUncovered = clipPreHistory(bCoverage.uncovered);
    const bInMemKey = baselineCacheKey(source.cacheScope, fromStart, fromWindow, baselineSpec, baselineResidual.id);
    const coveredBaselineManifest: PrefetchedRollupManifest | null =
      effectiveFromStart < fromWindow && bUncovered.length === 0
        ? {
            raw: { files: [], complete: true },
            summaries: { files: baselineSummaries, complete: true },
            summaryFirst: true,
          }
        : null;
    const coveredRevision = coveredBaselineManifest
      ? baselineManifestRevision(fromStart, fromWindow, coveredBaselineManifest)
      : undefined;
    const uncovered = [...bUncovered, ...wUncovered];
    if (uncovered.length && wCoverage.bundles.length) {
      prefetchSummaryRollups(source, wCoverage.bundles, spec ?? undefined, signal);
    }
    const missingUncovered = subtractTimeIntervals(uncovered, rawListing.fetchedIntervals);
    const loadCoveredBaseline = async () => {
      if (!coveredBaselineManifest) return { result: null as RollupResult | null, fromDerived: false };
      const memHit = (await getVerifiedCachedBaselineRollup(
        source,
        bInMemKey,
        fromStart,
        fromWindow,
        coveredBaselineManifest,
        signal,
      ))?.result ?? null;
      if (memHit) return { result: memHit, fromDerived: false };
      const derivedHit = await readDerivedBaselineRollup(
        source,
        fromStart,
        fromWindow,
        baselineSpec,
        coveredBaselineManifest,
        signal,
        baselineResidual.id,
      );
      if (derivedHit) {
        setCachedBaselineRollup(bInMemKey, derivedHit.result, coveredRevision!, derivedHit.recovery);
        return { result: derivedHit.result, fromDerived: true };
      }
      return { result: null as RollupResult | null, fromDerived: false };
    };
    const fetchMissingRaw = () =>
      missingUncovered.length
        ? fetchUncoveredRawFiles(
            source,
            missingUncovered,
            signal,
            bundleIntervals([...bCoverage.bundles, ...wCoverage.bundles]),
            options?.onRawManifest,
          )
        : Promise.resolve<ManifestFile[] | null>([]);
    const [baselineCacheOutcome, fetchedRaw] = await Promise.all([
      loadCoveredBaseline(),
      fetchMissingRaw(),
    ]);
    let cachedBaseline = baselineCacheOutcome.result;
    let cachedBaselineFromDerived = baselineCacheOutcome.fromDerived;
    if (uncovered.length && !cachedBaseline && bCoverage.bundles.length) {
      prefetchSummaryRollups(source, bCoverage.bundles, baselineSpec ?? undefined, signal);
    }
    if (missingUncovered.length) {
      if (!fetchedRaw) return emptyPair;
      for (const f of fetchedRaw) rawListing.files.set(f.key, f);
      rawListing.fetchedIntervals = mergeTimeIntervals([...rawListing.fetchedIntervals, ...missingUncovered]);
    }
    const allRaw = [...rawListing.files.values()];

    const windowManifest: PrefetchedRollupManifest = {
      raw: { files: wUncovered.length ? filesOverlapping(allRaw, fromWindow, toEnd) : [], complete: true },
      summaries: { files: windowSummaries, complete: true },
      summaryFirst: true,
    };
    const baselineManifest: PrefetchedRollupManifest = {
      raw: { files: bUncovered.length ? filesOverlapping(allRaw, fromStart, fromWindow) : [], complete: true },
      summaries: { files: baselineSummaries, complete: true },
      summaryFirst: true,
    };
    const baselineRevision = coveredRevision ?? baselineManifestRevision(fromStart, fromWindow, baselineManifest);
    if (!cachedBaseline && !coveredBaselineManifest) {
      cachedBaseline = (await getVerifiedCachedBaselineRollup(
        source,
        bInMemKey,
        fromStart,
        fromWindow,
        baselineManifest,
        signal,
      ))?.result ?? null;
    }

    let persistedBaseline: RollupResult | null = null;
    if (effectiveFromStart < fromWindow) {
      if (cachedBaseline) {
        persistedBaseline = cachedBaseline;
      } else {
        const derivedHit = await readDerivedBaselineRollup(
          source,
          fromStart,
          fromWindow,
          baselineSpec,
          baselineManifest,
          signal,
          baselineResidual.id,
        );
        if (derivedHit) {
          persistedBaseline = derivedHit.result;
          cachedBaselineFromDerived = true;
          setCachedBaselineRollup(bInMemKey, derivedHit.result, baselineRevision, derivedHit.recovery);
        }
      }
    }
    const emptyBaseline =
      !persistedBaseline &&
      baselineManifest.raw.complete &&
      baselineManifest.summaries.complete &&
      baselineManifest.raw.files.length === 0 &&
      baselineManifest.summaries.files.length === 0;
    const queryWithCertification = async (
      qFrom: number,
      qTo: number,
      qSpec: SummarySpec | null,
      qManifest: PrefetchedRollupManifest,
      initialFetched: readonly TimeInterval[],
      qResidual: RollupResidual,
    ): Promise<{
      result: RollupResult | null;
      manifest: PrefetchedRollupManifest;
      recoveredIntervals: TimeInterval[];
      excludedSummaryKeys: string[];
    }> => {
      const initial = await querySummaryFirstWithRecovery(source, qFrom, qTo, qSpec, qManifest, signal, {
        clipIntervals: clipPreHistory,
        initialFetchedIntervals: initialFetched,
        rawListing,
        onRawManifest: options?.onRawManifest,
        residual: qResidual,
      });
      if (!initial.result || hasTrustedSampling(initial.result.rollup)) {
        return initial;
      }
      const hasMissingUnsampled = initial.result.missingRanges?.has(UNSAMPLED_INSIGHT_COVERAGE) === true;
      const canHaveMixedExact =
        initial.result.rollup.weightsExact === false &&
        initial.manifest.summaries.files.length > 0;
      if (!hasMissingUnsampled && !canHaveMixedExact) {
        return initial;
      }
      const certified = await querySummaryFirstWithRecovery(source, qFrom, qTo, qSpec, initial.manifest, signal, {
        clipIntervals: clipPreHistory,
        acceptPart: (part) => hasTrustedSampling(part),
        acceptPartId: "ins-trusted-sampling-v1",
        describeRejection: (part) => (hasTrustedSampling(part) ? null : "sampling_untrusted"),
        initialFetchedIntervals: mergeTimeIntervals([...initialFetched, ...initial.recoveredIntervals]),
        rawListing,
        onRawManifest: options?.onRawManifest,
        abortIfNoRemainingSummaries: true,
        residual: qResidual,
      });
      if (!certified.result) return initial;
      return {
        result: certified.result,
        manifest: certified.manifest,
        recoveredIntervals: mergeTimeIntervals([...initial.recoveredIntervals, ...certified.recoveredIntervals]),
        excludedSummaryKeys: [...new Set([...initial.excludedSummaryKeys, ...certified.excludedSummaryKeys])],
      };
    };
    const bRawKeys = new Set(baselineManifest.raw.files.map((f) => f.key));
    const sharedRawFiles = !persistedBaseline && !emptyBaseline
      ? windowManifest.raw.files.filter((f) => bRawKeys.has(f.key))
      : [];
    const runWindow = () => queryWithCertification(fromWindow, toEnd, spec, windowManifest, wUncovered, residual);
    const runBaseline = () =>
      persistedBaseline
        ? Promise.resolve({
            result: persistedBaseline,
            manifest: baselineManifest,
            recoveredIntervals: [] as TimeInterval[],
            excludedSummaryKeys: [] as string[],
          })
        : emptyBaseline
          ? Promise.resolve({
              result: {
                rollup: {
                  seriesStepMs: 300_000,
                  dims: new Map(),
                  series: new Map(),
                  fields: new Map(),
                  truncated: new Set(),
                  present: new Set(),
                },
                dataFromMs: fromStart,
                dataThroughMs: fromStart,
              } as RollupResult,
              manifest: baselineManifest,
              recoveredIntervals: [] as TimeInterval[],
              excludedSummaryKeys: [] as string[],
            })
          : queryWithCertification(fromStart, fromWindow, baselineSpec, baselineManifest, bUncovered, baselineResidual);
    type Outcome = {
      result: RollupResult | null;
      manifest: PrefetchedRollupManifest;
      recoveredIntervals: TimeInterval[];
      excludedSummaryKeys: string[];
    };
    let wOutcome: Outcome;
    let bOutcome: Outcome;
    if (sharedRawFiles.length > 0) {
      // Serialize straddling residual reads, starting with the side covering more of the shared files,
      // so it caches whole files before the other side would race footer probes on the same compacts.
      const overlapRatio = (spanFrom: number, spanTo: number): number => {
        let total = 0;
        for (const file of sharedRawFiles) {
          const s = Date.parse(file.start);
          const e = Date.parse(file.end);
          if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
          const overlap = Math.min(e, spanTo) - Math.max(s, spanFrom);
          if (overlap > 0) total += overlap / (e - s);
        }
        return total;
      };
      const emptyOutcome = (manifest: PrefetchedRollupManifest): Outcome => ({
        result: null,
        manifest,
        recoveredIntervals: [],
        excludedSummaryKeys: [],
      });
      if (overlapRatio(fromWindow, toEnd) > overlapRatio(fromStart, fromWindow)) {
        wOutcome = await runWindow();
        bOutcome = wOutcome.result ? await runBaseline() : emptyOutcome(baselineManifest);
      } else {
        bOutcome = await runBaseline();
        wOutcome = bOutcome.result ? await runWindow() : emptyOutcome(windowManifest);
      }
    } else {
      [wOutcome, bOutcome] = await Promise.all([runWindow(), runBaseline()]);
    }
    const wRes = wOutcome.result;
    const computedBaseline = bOutcome.result;
    const usedBaselineManifest = bOutcome.manifest;
    if (!persistedBaseline && !emptyBaseline) {
      writeWhenIdle(() =>
        writeDerivedBaselineRollup(
          source,
          fromStart,
          fromWindow,
          baselineSpec,
          baselineManifest,
          computedBaseline,
          {
            recoveredIntervals: bOutcome.recoveredIntervals,
            excludedSummaryKeys: bOutcome.excludedSummaryKeys,
            resolvedRawFiles: usedBaselineManifest.raw.files,
          },
          baselineResidual.id,
        ));
    }
    if (!emptyBaseline && !cachedBaselineFromDerived && !persistedBaseline) {
      const recoveryCacheMeta = bOutcome.recoveredIntervals.length > 0
        ? buildRecoveryCacheMeta(
            fromStart,
            fromWindow,
            baselineManifest,
            bOutcome.recoveredIntervals,
            bOutcome.excludedSummaryKeys,
            baselineRawDigests(filesOverlapping([...usedBaselineManifest.raw.files], fromStart, fromWindow)),
          )
        : undefined;
      setCachedBaselineRollup(bInMemKey, computedBaseline, baselineRevision, recoveryCacheMeta);
    }
    return {
      wRes,
      bRes: computedBaseline,
      windowRecovery: {
        recoveredIntervals: wOutcome.recoveredIntervals,
        excludedSummaryKeys: wOutcome.excludedSummaryKeys,
      },
      baselineRecovery: {
        recoveredIntervals: bOutcome.recoveredIntervals,
        excludedSummaryKeys: bOutcome.excludedSummaryKeys,
      },
    };
  };

  const { wRes: windowResult, bRes: baselineResult, windowRecovery, baselineRecovery } = await fetchPair(start, windowStart, end);
  if (!windowResult || !baselineResult) return null;

  const wRollup = windowResult.rollup;
  const bRollup = baselineResult.rollup;
  const windowRequests = sumTotalRequests(wRollup);
  const baselineRequests = sumTotalRequests(bRollup);
  const windowUnsampled = wRollup.present?.has(UNSAMPLED_INSIGHT_COVERAGE) === true;
  const windowExactWeighted = !windowUnsampled && isExactWeightedRollup(wRollup);
  const windowSamplingUnknown = !windowUnsampled && !windowExactWeighted;
  const baselineUnsampled = bRollup.present?.has(UNSAMPLED_INSIGHT_COVERAGE) === true;
  const baselineExactWeighted = baselineRequests > 0 && !baselineUnsampled && isExactWeightedRollup(bRollup);
  const baselineSamplingUnknown = baselineRequests > 0 && !baselineUnsampled && !baselineExactWeighted;
  const windowMin = windowExactWeighted ? wRollup.minSampleProb! : 1;
  const baselineMin = baselineExactWeighted ? bRollup.minSampleProb! : 1;
  const sampled = !windowSamplingUnknown && (
    windowMin < 1 || (!baselineSamplingUnknown && baselineMin < 1)
  );
  const samplingMin = Math.min(windowMin, baselineSamplingUnknown ? 1 : baselineMin);

  const histOf = (agg: RollupAgg | undefined) =>
    agg && agg.elapsedCount > 0
      ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
      : null;
  const p95Us = (agg: RollupAgg | undefined) => histOf(agg)?.quantile(0.95) ?? null;
  const p95Ms = (agg: RollupAgg | undefined) => {
    const q95 = p95Us(agg);
    return q95 == null ? null : q95 / 1000;
  };

  const wCities = wRollup.dims.get("city");
  const bCities = bRollup.dims.get("city");
  const city: Row[] = [];
  for (const [key, wAgg] of wCities ?? []) {
    if (wAgg.requests < 5) continue;
    const [country, name] = JSON.parse(key) as [string, string];
    if (name === "Unknown") continue;
    const bAgg = bCities?.get(key);
    city.push({
      city: name,
      region: null,
      country: country === "Unknown" ? null : country,
      w_cnt: wAgg.requests,
      b_cnt: bAgg?.requests ?? 0,
      w_errors_4xx: wAgg.errors,
      b_errors_4xx: bAgg?.errors ?? 0,
    });
  }
  const wInsLatCity = rollupGroup(wRollup, "ins_lat", "city");
  const bInsLatCity = rollupGroup(bRollup, "ins_lat", "city");
  if (wInsLatCity && bInsLatCity) {
    for (const [key, wAgg] of wInsLatCity) {
      if (wAgg.elapsedCount < 10) continue;
      const [name, region, country] = JSON.parse(key) as [string, string | null, string | null];
      const bAgg = bInsLatCity.get(key);
      city.push({
        city: name,
        region,
        country,
        w_cnt: 0,
        b_cnt: 0,
        w_errors_4xx: 0,
        b_errors_4xx: 0,
        w_lat_total: wAgg.elapsedCount,
        b_lat_total: bAgg?.elapsedCount ?? 0,
        w_p95: p95Ms(wAgg),
        b_p95: p95Ms(bAgg),
      });
    }
  }

  const dimension: Row[] = [];
  for (const key of DIMENSIONS) {
    const wCounts = wRollup.fields.get(key) ?? new Map<string, number>();
    const bCounts = bRollup.fields.get(key) ?? new Map<string, number>();
    let wNamed = 0;
    let bNamed = 0;
    for (const [value, n] of wCounts) {
      wNamed += n;
      dimension.push({ dimension: key, [key]: value, w_cnt: n, b_cnt: bCounts.get(value) ?? 0 });
    }
    for (const [value, n] of bCounts) {
      bNamed += n;
      if (!wCounts.has(value)) dimension.push({ dimension: key, [key]: value, w_cnt: 0, b_cnt: n });
    }
    dimension.push({
      dimension: key,
      [key]: null,
      w_cnt: Math.max(0, windowRequests - wNamed),
      b_cnt: Math.max(0, baselineRequests - bNamed),
    });
  }

  const wInsAsnCTypeMix = rollupGroup(wRollup, "ins_asn", "c_type_mix");
  const bInsAsnCTypeMix = rollupGroup(bRollup, "ins_asn", "c_type_mix");
  if (wInsAsnCTypeMix && bInsAsnCTypeMix) {
    for (const key of new Set([...wInsAsnCTypeMix.keys(), ...bInsAsnCTypeMix.keys()])) {
      try {
        const [c_type, c_speed] = JSON.parse(key) as [string, string | null];
        dimension.push({
          dimension: "connection_type",
          c_type,
          c_speed,
          w_cnt: wInsAsnCTypeMix.get(key)?.requests ?? 0,
          b_cnt: bInsAsnCTypeMix.get(key)?.requests ?? 0,
        });
      } catch {  }
    }
  }

  const wAsn = wRollup.fields.get("asn") ?? new Map<string, number>();
  const bAsn = bRollup.fields.get("asn") ?? new Map<string, number>();
  const wInsAsn = rollupGroup(wRollup, "ins_asn", "asn");
  const bInsAsn = rollupGroup(bRollup, "ins_asn", "asn");
  const wInsAsnHealth = rollupGroup(wRollup, "ins_asn", "health");
  const bInsAsnHealth = rollupGroup(bRollup, "ins_asn", "health");
  const asn: Row[] = [];
  for (const [key, wCnt] of wAsn) {
    const wH = wInsAsn?.get(key);
    const bH = bInsAsn?.get(key);
    const wHealth = wInsAsnHealth?.get(key);
    const bHealth = bInsAsnHealth?.get(key);
    asn.push({
      asn: /^\d+$/.test(key) ? Number(key) : key,
      w_cnt: wCnt,
      b_cnt: bAsn.get(key) ?? 0,
      ...(wInsAsn && bInsAsn ? {
        w_proxy_total: wH?.requests ?? 0,
        w_hosting: wH?.count ?? 0,
        b_proxy_total: bH?.requests ?? 0,
        b_hosting: bH?.count ?? 0,
      } : {}),
      ...(wInsAsnHealth && bInsAsnHealth ? {
        w_ploss_sum: wHealth?.plossSum ?? 0,
        w_ploss_count: wHealth?.plossCount ?? 0,
        b_ploss_sum: bHealth?.plossSum ?? 0,
        b_ploss_count: bHealth?.plossCount ?? 0,
        w_rttvar_sum: wHealth?.rttvarSum ?? 0,
        w_rttvar_count: wHealth?.rttvarCount ?? 0,
        b_rttvar_sum: bHealth?.rttvarSum ?? 0,
        b_rttvar_count: bHealth?.rttvarCount ?? 0,
        w_retrans_sum: wHealth?.retransSum ?? 0,
        w_retrans_count: wHealth?.retrans ?? 0,
        b_retrans_sum: bHealth?.retransSum ?? 0,
        b_retrans_count: bHealth?.retrans ?? 0,
      } : {}),
    });
  }

  const wInsLatPop = rollupGroup(wRollup, "ins_lat", "pop");
  const bInsLatPop = rollupGroup(bRollup, "ins_lat", "pop");
  const wInsLatServerRegion = rollupGroup(wRollup, "ins_lat", "server_region");
  const bInsLatServerRegion = rollupGroup(bRollup, "ins_lat", "server_region");
  const wInsLatMetroDr = rollupGroup(wRollup, "ins_lat", "metro_dr");
  const bInsLatMetroDr = rollupGroup(bRollup, "ins_lat", "metro_dr");
  const geo: Row[] = [];
  if (wInsLatPop && bInsLatPop) {
    for (const [pop, wAgg] of wInsLatPop) {
      const bAgg = bInsLatPop.get(pop);
      geo.push({
        pop,
        w_lat_total: wAgg.elapsedCount,
        b_lat_total: bAgg?.elapsedCount ?? 0,
        w_p95: p95Ms(wAgg),
        b_p95: p95Ms(bAgg),
      });
    }
  }
  if (wInsLatServerRegion && bInsLatServerRegion) {
    for (const [server_region, wAgg] of wInsLatServerRegion) {
      const bAgg = bInsLatServerRegion.get(server_region);
      geo.push({
        pop: null,
        server_region,
        metro: null,
        w_lat_total: wAgg.elapsedCount,
        b_lat_total: bAgg?.elapsedCount ?? 0,
        w_p95: p95Ms(wAgg),
        b_p95: p95Ms(bAgg),
      });
    }
  }
  if (wInsLatMetroDr && bInsLatMetroDr) {
    const medDr = (agg: RollupAgg | undefined) => {
      const hist = agg && agg.elapsedCount > 0
        ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
        : null;
      return hist?.quantile(0.5) ?? 0;
    };
    for (const [metroStr, wAgg] of wInsLatMetroDr) {
      const bAgg = bInsLatMetroDr.get(metroStr);
      const metro = Number(metroStr);
      if (!Number.isFinite(metro)) continue;
      geo.push({
        pop: null,
        server_region: null,
        metro,
        w_dr_total: wAgg.elapsedCount,
        b_dr_total: bAgg?.elapsedCount ?? 0,
        w_med_dr: medDr(wAgg),
        b_med_dr: medDr(bAgg),
      });
    }
  }

  const wInsLatAsnMetro = rollupGroup(wRollup, "ins_lat", "asn_metro");
  const bInsLatAsnMetro = rollupGroup(bRollup, "ins_lat", "asn_metro");
  const asnMetroRows: Row[] = [];
  if (wInsLatAsnMetro && bInsLatAsnMetro) {
    const medMs = (agg: RollupAgg | undefined) => {
      const hist = agg && agg.elapsedCount > 0
        ? (agg.hists.elapsed ?? (agg.elapsedHist ? Histogram.fromBytes(agg.elapsedHist) : null))
        : null;
      const q = hist?.quantile(0.5) ?? null;
      return q == null ? 0 : q / 1000;
    };
    for (const [key, wAgg] of wInsLatAsnMetro) {
      try {
        const [asnVal, metro] = JSON.parse(key) as [number, number];
        const bAgg = bInsLatAsnMetro.get(key);
        asnMetroRows.push({
          asn: asnVal,
          metro,
          w_total: wAgg.elapsedCount,
          b_total: bAgg?.elapsedCount ?? 0,
          w_med: medMs(wAgg),
          b_med: medMs(bAgg),
        });
      } catch {  }
    }
  }

  const sum = (counts: Map<string, number>, pred: (value: string) => boolean) =>
    [...counts].reduce((total, [value, n]) => total + (pred(value) ? n : 0), 0);
  const wCache = wRollup.fields.get("cache") ?? new Map<string, number>();
  const bCache = bRollup.fields.get("cache") ?? new Map<string, number>();
  const wTransport = wRollup.fields.get("transport") ?? new Map<string, number>();
  const bTransport = bRollup.fields.get("transport") ?? new Map<string, number>();
  const wInsLatOttfb = rollupGroup(wRollup, "ins_lat", "ottfb");
  const bInsLatOttfb = rollupGroup(bRollup, "ins_lat", "ottfb");
  const wInsLatTimeoutSplit = rollupGroup(wRollup, "ins_lat", "timeout_split");
  const bInsLatTimeoutSplit = rollupGroup(bRollup, "ins_lat", "timeout_split");
  const wOttfb = wInsLatOttfb?.get("all");
  const bOttfb = bInsLatOttfb?.get("all");
  const wTsConnect = wInsLatTimeoutSplit?.get("connect");
  const bTsConnect = bInsLatTimeoutSplit?.get("connect");
  const wTsRead = wInsLatTimeoutSplit?.get("read");
  const bTsRead = bInsLatTimeoutSplit?.get("read");
  const scalar: Row[] = [{
    w_quic: sum(wTransport, (v) => v.toLowerCase() === "quic"),
    w_tr_total: sum(wTransport, (v) => v !== ""),
    b_quic: sum(bTransport, (v) => v.toLowerCase() === "quic"),
    b_tr_total: sum(bTransport, (v) => v !== ""),
    w_hits: sum(wCache, (v) => cacheOutcome(v) === "hit"),
    w_miss: sum(wCache, (v) => cacheOutcome(v) === "miss"),
    b_hits: sum(bCache, (v) => cacheOutcome(v) === "hit"),
    b_miss: sum(bCache, (v) => cacheOutcome(v) === "miss"),
    ottfb_w_cnt: wOttfb?.elapsedCount ?? 0,
    ottfb_b_cnt: bOttfb?.elapsedCount ?? 0,
    ottfb_w_p95: p95Us(wOttfb),
    ottfb_b_p95: p95Us(bOttfb),
    oconnect_w_cnt: wTsRead?.elapsedCount ?? 0,
    oconnect_b_cnt: bTsRead?.elapsedCount ?? 0,
    oconnect_ms_w_p95: p95Us(wTsConnect),
    oconnect_ms_b_p95: p95Us(bTsConnect),
    read_ms_w_p95: p95Us(wTsRead),
    read_ms_b_p95: p95Us(bTsRead),
  }];

  const wInsUrl = rollupGroup(wRollup, "ins_url", "url");
  const bInsUrl = rollupGroup(bRollup, "ins_url", "url");
  const wInsUrlPcr = rollupGroup(wRollup, "ins_url", "pcr");
  const bInsUrlPcr = rollupGroup(bRollup, "ins_url", "pcr");
  const hasUrlPcr = Boolean(wInsUrlPcr && bInsUrlPcr);
  const wUrls = rollupGroup(wRollup, "urls", "url");
  const bUrls = rollupGroup(bRollup, "urls", "url");
  const insUrlTruncated = bRollup.truncated.has("ins_url/url");
  const canNewProbeUrls = Boolean(
    wInsUrl && bInsUrl && !wRollup.truncated.has("ins_url/url") && !bRollup.truncated.has("ins_url/url"),
  );
  const url: Row[] = [];
  if ((wInsUrl && wUrls) || hasUrlPcr) {
    for (const key of new Set([...(wInsUrl?.keys() ?? []), ...(wUrls?.keys() ?? []), ...(hasUrlPcr ? wInsUrlPcr!.keys() : [])])) {
      const wIns = wInsUrl?.get(key);
      const bIns = bInsUrl?.get(key);
      const wPcr = hasUrlPcr ? wInsUrlPcr!.get(key) : undefined;
      const bPcr = hasUrlPcr ? bInsUrlPcr!.get(key) : undefined;
      const wPcrReqs = wPcr?.requests ?? 0;
      const wU = wUrls?.get(key);
      const bU = bUrls?.get(key);
      const isProbe = NEW_PROBE_RE.test(key);
      const wTotal = wIns?.requests ?? 0;
      const bTotal = bIns?.requests ?? 0;
      if (wTotal < 3 && (wU?.elapsedCount ?? 0) < 5 && !(canNewProbeUrls && isProbe && wTotal > 0 && bTotal === 0) && wPcrReqs < 10) {
        continue;
      }
      const wHist = histOf(wU);
      const wQ99 = wHist && wU && wU.elapsedCount > 0 ? wHist.quantile(0.99) : null;
      const wQ50 = wHist && wU && wU.elapsedCount > 0 ? wHist.quantile(0.5) : null;
      url.push({
        url: key,
        w_total: wTotal,
        b_total: bTotal,
        w_5xx: wIns?.status5xx ?? 0,
        b_5xx: bIns?.status5xx ?? 0,
        w_4xx: wIns?.errors ?? 0,
        is_probe: isProbe,
        w_hits: wIns?.hitRequests ?? 0,
        b_hits: bIns?.hitRequests ?? 0,
        w_miss: wIns?.missRequests ?? 0,
        b_miss: bIns?.missRequests ?? 0,
        w_pass: wIns?.passRequests ?? 0,
        b_pass: bIns?.passRequests ?? 0,
        ...(hasUrlPcr ? {
          pcr_w_total: wPcrReqs,
          pcr_w_uncomp: wPcr?.count ?? 0,
          pcr_b_total: bPcr?.requests ?? 0,
          pcr_b_uncomp: bPcr?.count ?? 0,
        } : {}),
        w_lat_total: wU?.elapsedCount ?? 0,
        b_lat_total: bU?.elapsedCount ?? 0,
        w_p95: p95Ms(wU),
        b_p95: p95Ms(bU),
        w_p99: wQ99 == null ? null : Math.round(wQ99 / 1000),
        w_p50: wQ50 == null ? null : Math.round(wQ50 / 1000),
        w_tail_ratio: wQ99 != null && wQ50 != null && wQ50 > 0 ? Math.round((wQ99 / wQ50) * 10) / 10 : null,
        ...(insUrlTruncated && !bIns ? { b_ins_url_absent: true } : {}),
      });
    }
  }

  const wInsIpWin = rollupGroup(wRollup, "ins_ip", "ip_win");
  const bInsIp = rollupGroup(bRollup, "ins_ip", "ip");
  const wIpRsa = rollupGroup(wRollup, "ins_ip", "ip_rsa");
  const bIpRsa = rollupGroup(bRollup, "ins_ip", "ip_rsa");
  const wIpLs = rollupGroup(wRollup, "ins_ip", "ip_ls");
  const bIpLs = rollupGroup(bRollup, "ins_ip", "ip_ls");
  const wIpOdc = rollupGroup(wRollup, "ins_ip", "ip_odc");
  const bIpOdc = rollupGroup(bRollup, "ins_ip", "ip_odc");
  const wIpCa = rollupGroup(wRollup, "ins_ip", "ip_ca");
  const bIpCa = rollupGroup(bRollup, "ins_ip", "ip_ca");
  const wIpSh = rollupGroup(wRollup, "ins_ip", "ip_sh");
  const bIpSh = rollupGroup(bRollup, "ins_ip", "ip_sh");
  const hasTier1IpWin = wInsIpWin !== null && bInsIp !== null
    && hasSummaryCoverage(wRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.credential_enumeration, "window")
    && hasSummaryCoverage(bRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.credential_enumeration, "baseline");
  const hasRsa = Boolean(wIpRsa && bIpRsa);
  const hasLs = Boolean(wIpLs && bIpLs);
  const hasOdc = Boolean(wIpOdc && bIpOdc);
  const hasCa = Boolean(wIpCa && bIpCa);
  const hasSh = Boolean(wIpSh && bIpSh && !bRollup.truncated.has("ins_ip/ip_sh"));
  const ipKeys = new Set<string>([
    ...(hasTier1IpWin ? wInsIpWin.keys() : []),
    ...(hasRsa ? wIpRsa!.keys() : []),
    ...(hasLs ? [...wIpLs!.keys(), ...bIpLs!.keys()] : []),
    ...(hasOdc ? wIpOdc!.keys() : []),
    ...(hasCa ? wIpCa!.keys() : []),
    ...(hasSh ? wIpSh!.keys() : []),
  ]);
  const ipSecurityRows: Row[] = [];
  for (const ipAddr of ipKeys) {
    const wAgg = hasTier1IpWin ? wInsIpWin.get(ipAddr) : undefined;
    const bAgg = hasTier1IpWin ? bInsIp.get(ipAddr) : undefined;
    const wRsa = hasRsa ? wIpRsa!.get(ipAddr) : undefined;
    const bRsa = hasRsa ? bIpRsa!.get(ipAddr) : undefined;
    const wLs = hasLs ? wIpLs!.get(ipAddr) : undefined;
    const bLs = hasLs ? bIpLs!.get(ipAddr) : undefined;
    const lsHll = wLs?.sketches.authPath?.clone() ?? bLs?.sketches.authPath?.clone() ?? null;
    if (lsHll && wLs?.sketches.authPath && bLs?.sketches.authPath) lsHll.merge(bLs.sketches.authPath);
    const wLsHist = wLs?.hists.elapsed ?? (wLs?.elapsedHist ? Histogram.fromBytes(wLs.elapsedHist) : null);
    const bLsHist = bLs?.hists.elapsed ?? (bLs?.elapsedHist ? Histogram.fromBytes(bLs.elapsedHist) : null);
    const lsMinSec = Math.min(wLsHist?.min ?? Infinity, bLsHist?.min ?? Infinity);
    const lsMaxSec = Math.max(wLsHist?.max ?? -Infinity, bLsHist?.max ?? -Infinity);
    const wOdc = hasOdc ? wIpOdc!.get(ipAddr) : undefined;
    const bOdc = hasOdc ? bIpOdc!.get(ipAddr) : undefined;
    const wCa = hasCa ? wIpCa!.get(ipAddr) : undefined;
    const bCa = hasCa ? bIpCa!.get(ipAddr) : undefined;
    const wCaHist = wCa?.hists.elapsed ?? (wCa?.elapsedHist ? Histogram.fromBytes(wCa.elapsedHist) : null);
    const bCaHist = bCa?.hists.elapsed ?? (bCa?.elapsedHist ? Histogram.fromBytes(bCa.elapsedHist) : null);
    const wSh = hasSh ? wIpSh!.get(ipAddr) : undefined;
    const bSh = hasSh ? bIpSh!.get(ipAddr) : undefined;
    const allIpTotal = wRollup.fields.get("ip")?.get(ipAddr) ?? 0;
    ipSecurityRows.push({
      ip: ipAddr,
      ...(hasTier1IpWin ? {
        ce_w_denied: wAgg?.errors ?? 0,
        ce_b_denied: bAgg?.errors ?? 0,
        ce_w_attempts: wAgg?.authAttempts ?? 0,
        ce_w_paths: wAgg?.sketches.authPath?.count() ?? 0,
        w_total: Math.max(allIpTotal, wAgg?.ipTotalReqs ?? 0),
        cd_w_404: wAgg?.count ?? 0,
        cd_b_404: bAgg?.count ?? 0,
        cd_distinct_404: wAgg?.sketches.notFoundPath?.count() ?? 0,
      } : {}),
      ...(hasRsa ? {
        w_total: Math.max(allIpTotal, wAgg?.ipTotalReqs ?? 0, wRsa?.requests ?? 0),
        b_total: bRsa?.requests ?? 0,
        rsa_w_avg: wRsa && wRsa.count > 0 ? wRsa.elapsedSum / wRsa.count : 0,
        rsa_b_avg: bRsa && bRsa.count > 0 ? bRsa.elapsedSum / bRsa.count : 0,
      } : {}),
      ...(hasLs ? {
        ls_hits: (wLs?.requests ?? 0) + (bLs?.requests ?? 0),
        ls_distinct: lsHll?.count() ?? 0,
        ls_min_sec: Number.isFinite(lsMinSec) ? lsMinSec : 0,
        ls_max_sec: Number.isFinite(lsMaxSec) ? lsMaxSec : 0,
      } : {}),
      ...(hasOdc ? {
        odc_w_reqs: wOdc?.requests ?? 0,
        odc_w_urls: wOdc?.sketches.authPath?.count() ?? 0,
        odc_b_reqs: bOdc?.requests ?? 0,
      } : {}),
      ...(hasCa ? {
        ca_w_cnt: wCa?.requests ?? 0,
        ca_w_max: wCaHist?.max ?? 0,
        ca_w_avg: wCa && wCa.requests > 0 ? wCa.elapsedSum / wCa.requests : 0,
        ca_b_p95: bCaHist && bCaHist.count() > 0 ? bCaHist.quantile(0.95) : null,
      } : {}),
      ...(hasSh ? {
        sh_w_sessions: wSh?.sketches.authPath?.count() ?? 0,
        sh_w_reqs: wSh?.requests ?? 0,
        sh_b_sessions: bSh?.sketches.authPath?.count() ?? 0,
      } : {}),
    });
  }

  const enabled = new Set(body.enabled_log_fields ?? []);
  const fpCol = enabled.has("ja4") ? "ja4" : "ja3";
  const wFpCov = rollupGroup(wRollup, "ins_ip", "fp_cov");
  const bFpCov = rollupGroup(bRollup, "ins_ip", "fp_cov");
  const hasWindowFpCov = Boolean(
    (wFpCov?.get(fpCol)?.requests ?? 0) > 0
    && wRollup.present?.has(`ins_source/${fpCol}`)
    && !wRollup.truncated.has("ins_ip/fp_cov"),
  );
  const hasTier1FpCov = Boolean(
    hasWindowFpCov
    && (bFpCov?.get(fpCol)?.requests ?? 0) > 0
    && bRollup.present?.has(`ins_source/${fpCol}`)
    && !bRollup.truncated.has("ins_ip/fp_cov"),
  );
  const canBotnet = hasTier1FpCov
    && hasSummaryCoverage(wRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.botnet_grouping, "window", fpCol)
    && hasSummaryCoverage(bRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.botnet_grouping, "baseline", fpCol)
    && !wRollup.truncated.has(`all_fields_ip/${fpCol}`)
    && !bRollup.truncated.has(`all_fields_ip/${fpCol}`)
    && !wRollup.truncated.has(`all_fields/${fpCol}`)
    && !bRollup.truncated.has(`all_fields/${fpCol}`);
  const rfdField = fpCol === "ja4" ? "rfd_ja4" : "rfd_ja3";
  const wRfd = rollupGroup(wRollup, "ins_ip", rfdField);
  const bRfd = rollupGroup(bRollup, "ins_ip", rfdField);
  const canRfd = Boolean(
    hasTier1FpCov
    && wRfd && bRfd
    && hasSummaryCoverage(wRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.residential_fingerprint_dispersion, "window", fpCol)
    && hasSummaryCoverage(bRollup, GENERATED_INSIGHT_SUMMARY_CONTRACT.residential_fingerprint_dispersion, "baseline", fpCol)
    && !wRollup.truncated.has(`ins_ip/${rfdField}`)
    && !bRollup.truncated.has(`ins_ip/${rfdField}`),
  );
  const wFpSketches = wRollup.fieldIpSketches?.get(fpCol);
  const bFpSketches = bRollup.fieldIpSketches?.get(fpCol);
  const wFpCounts = wRollup.fields.get(fpCol) ?? new Map<string, number>();
  const fpAggregateRows: Row[] = [];
  const fpValues = new Set<string>([
    ...(canBotnet && wFpSketches ? wFpSketches.keys() : []),
    ...(canRfd ? wRfd!.keys() : []),
  ]);
  for (const fp of fpValues) {
    if (!fp) continue;
    const wHll = canBotnet ? wFpSketches?.get(fp) : undefined;
    const rfdW = canRfd ? wRfd!.get(fp) : undefined;
    const rfdB = canRfd ? bRfd!.get(fp) : undefined;
    fpAggregateRows.push({
      fp,
      cipher: null,
      ...(wHll ? {
        w_ips: wHll.count(),
        w_reqs: wFpCounts.get(fp) ?? 0,
        b_ips: bFpSketches?.get(fp)?.count() ?? 0,
      } : {}),
      ...(canRfd ? {
        rfd_w_ips: rfdW?.sketches.authPath?.count() ?? 0,
        rfd_w_asns: rfdW?.sketches.notFoundPath?.count() ?? 0,
        rfd_w_reqs: rfdW?.requests ?? 0,
        rfd_b_ips: rfdB?.sketches.authPath?.count() ?? 0,
        rfd_b_asns: rfdB?.sketches.notFoundPath?.count() ?? 0,
      } : {}),
    });
  }
  const wCipherSketches = wRollup.fieldIpSketches?.get("tls_ciphers_sha");
  const bCipherSketches = bRollup.fieldIpSketches?.get("tls_ciphers_sha");
  const wCipherCounts = wRollup.fields.get("tls_ciphers_sha") ?? new Map<string, number>();
  if (wCipherSketches) {
    for (const [cipher, wHll] of wCipherSketches) {
      if (!cipher) continue;
      fpAggregateRows.push({
        fp: null,
        cipher,
        w_ips: wHll.count(),
        w_reqs: wCipherCounts.get(cipher) ?? 0,
        b_ips: bCipherSketches?.get(cipher)?.count() ?? 0,
      });
    }
  }

  const wStaleBrowser = rollupGroup(wRollup, "ins_ip", "stale_browser");
  const bStaleBrowser = rollupGroup(bRollup, "ins_ip", "stale_browser");
  const staleBrowserRows: Row[] = [];
  if (wStaleBrowser && bStaleBrowser) {
    for (const [label, wAgg] of wStaleBrowser) {
      staleBrowserRows.push({
        label,
        w_reqs: wAgg.requests,
        w_ips: wAgg.sketches.authPath?.count() ?? 0,
        b_reqs: bStaleBrowser.get(label)?.requests ?? 0,
      });
    }
  }

  const canCrawler = Boolean(
    wRollup.present?.has(`all_fields_ip/${REF_STEM}`) && bRollup.present?.has(`all_fields_ip/${REF_STEM}`),
  );
  const hasJointCrawlerBytes = Boolean(
    wRollup.present?.has("crawler_ua/ua") && bRollup.present?.has("crawler_ua/ua"),
  );
  const crawlerDisparityRows: Row[] = [];
  if (canCrawler) {
    const BOT_STEM_STRIP_RE = /(-searchbot|-assistbot|-externalagent|-extended|-user|searchbot|assistbot|externalagent|extended|crawler|spider|slurp|archiver|scraper|preview|other|bot).*$/;
    const UA_DOM_RE = /http[s]*:\/\/(?:www\.)*([^/.:;\s)]+)/;
    const wCrawlerUa = hasJointCrawlerBytes ? rollupGroup(wRollup, "crawler_ua", "ua") : null;
    const bCrawlerUa = hasJointCrawlerBytes ? rollupGroup(bRollup, "crawler_ua", "ua") : null;
    const wUa = wRollup.fields.get("ua") ?? new Map<string, number>();
    const bUa = bRollup.fields.get("ua") ?? new Map<string, number>();
    const wRefSketches = wRollup.fieldIpSketches?.get(REF_STEM) ?? new Map<string, Hll>();
    const bRefSketches = bRollup.fieldIpSketches?.get(REF_STEM) ?? new Map<string, Hll>();
    const totalSiteBytes = hasJointCrawlerBytes ? Math.max(sumTotalBytes(wRollup), 1) : 1;
    const crawlers = new Map<string, {
      rawTok: string;
      sampleUa: string;
      uaDom: string;
      wCrawls: number;
      wBytes: number;
      bCrawls: number;
      bBytes: number;
    }>();
    const uaKeys = hasJointCrawlerBytes
      ? new Set([...(wCrawlerUa?.keys() ?? []), ...(bCrawlerUa?.keys() ?? [])])
      : new Set([...wUa.keys(), ...bUa.keys()]);
    for (const uaStr of uaKeys) {
      if (!uaStr) continue;
      const low = uaStr.toLowerCase();
      const m = CRAWLER_UA_RE.exec(low);
      if (!m) continue;
      const rawTok = m[1];
      const botStem = rawTok.replace(BOT_STEM_STRIP_RE, "") || rawTok;
      const uaDom = UA_DOM_RE.exec(low)?.[1] ?? "";
      const wAgg = wCrawlerUa?.get(uaStr);
      const bAgg = bCrawlerUa?.get(uaStr);
      const wCnt = hasJointCrawlerBytes ? (wAgg?.requests ?? 0) : (wUa.get(uaStr) ?? 0);
      const bCnt = hasJointCrawlerBytes ? (bAgg?.requests ?? 0) : (bUa.get(uaStr) ?? 0);
      const wBytes = hasJointCrawlerBytes && wAgg && Number.isFinite(wAgg.respBytes) ? wAgg.respBytes : 0;
      const bBytes = hasJointCrawlerBytes && bAgg && Number.isFinite(bAgg.respBytes) ? bAgg.respBytes : 0;
      const prev = crawlers.get(botStem);
      if (!prev) {
        crawlers.set(botStem, {
          rawTok: wCnt > 0 ? rawTok : "",
          sampleUa: wCnt > 0 ? uaStr : "",
          uaDom: wCnt > 0 ? uaDom : "",
          wCrawls: wCnt,
          wBytes,
          bCrawls: bCnt,
          bBytes,
        });
      } else {
        prev.wCrawls += wCnt;
        prev.wBytes += wBytes;
        prev.bCrawls += bCnt;
        prev.bBytes += bBytes;
        if (wCnt > 0) {
          if (!prev.rawTok || rawTok < prev.rawTok) prev.rawTok = rawTok;
          if (!prev.sampleUa) prev.sampleUa = uaStr;
          if (uaDom > prev.uaDom) prev.uaDom = uaDom;
        }
      }
    }
    const refStems = new Set([...wRefSketches.keys(), ...bRefSketches.keys()]);
    for (const [botStem, c] of crawlers) {
      if (c.wCrawls < 50) continue;
      let wRefUnion: Hll | null = null;
      let bRefUnion: Hll | null = null;
      for (const rs of refStems) {
        if (!rs) continue;
        if (stemsMatch(botStem, rs) || (c.uaDom && c.uaDom === rs)) {
          const wSk = wRefSketches.get(rs);
          if (wSk) {
            if (!wRefUnion) wRefUnion = wSk.clone();
            else wRefUnion.merge(wSk);
          }
          const bSk = bRefSketches.get(rs);
          if (bSk) {
            if (!bRefUnion) bRefUnion = bSk.clone();
            else bRefUnion.merge(bSk);
          }
        }
      }
      const wRefs = wRefUnion?.count() ?? 0;
      const bRefs = bRefUnion?.count() ?? 0;
      const cPerR = c.wCrawls / Math.max(wRefs, 1);
      const bCPerR = c.bCrawls / Math.max(bRefs, 1);
      const bytesPerR = hasJointCrawlerBytes ? c.wBytes / Math.max(wRefs, 1) : 0;
      const bBytesPerR = hasJointCrawlerBytes ? c.bBytes / Math.max(bRefs, 1) : 0;
      const bwSharePct = hasJointCrawlerBytes
        ? Math.round((c.wBytes * 100 / totalSiteBytes) * 100) / 100
        : 0;
      if (wRefs === 0 || cPerR >= 100 || (hasJointCrawlerBytes && bytesPerR >= 1048576)) {
        crawlerDisparityRows.push({
          label: c.rawTok,
          sample_ua: c.sampleUa,
          w_crawls: c.wCrawls,
          w_referrals: wRefs,
          w_bytes: hasJointCrawlerBytes ? c.wBytes : 0,
          crawls_per_referral: cPerR,
          baseline_crawls_per_referral: bCPerR,
          bytes_per_referral: bytesPerR,
          baseline_bytes_per_referral: bBytesPerR,
          bandwidth_share_pct: bwSharePct,
        });
      }
    }
    crawlerDisparityRows.sort(
      (a, b) => Number(b.crawls_per_referral) - Number(a.crawls_per_referral)
        || Number(b.w_bytes) - Number(a.w_bytes),
    );
    crawlerDisparityRows.splice(10);
  }

  const wWaf = wRollup.fields.get("waf_sig_ind") ?? new Map<string, number>();
  const bWaf = bRollup.fields.get("waf_sig_ind") ?? new Map<string, number>();
  const wafSignalRows: Row[] = [];
  for (const [sig, wc] of wWaf) {
    if (isExcludedWafSignal(sig)) continue;
    wafSignalRows.push({ signal: sig, w_cnt: wc, b_cnt: bWaf.get(sig) ?? 0 });
  }

  const wFastlyError = wRollup.fields.get("fastly_error") ?? new Map<string, number>();
  const bFastlyError = bRollup.fields.get("fastly_error") ?? new Map<string, number>();
  const fastlyErrorRows: Row[] = [];
  for (const [code, wc] of wFastlyError) {
    if (!code || wc < 5) continue;
    fastlyErrorRows.push({ fastly_error: code, w_cnt: wc, b_cnt: bFastlyError.get(code) ?? 0 });
  }
  fastlyErrorRows.sort((a, b) => Number(b.w_cnt) - Number(a.w_cnt));
  fastlyErrorRows.splice(15);

  const wOst = wRollup.fields.get("ost") ?? new Map<string, number>();
  const bOst = bRollup.fields.get("ost") ?? new Map<string, number>();
  const originStatusRows: Row[] = [];
  for (const st of new Set([...wOst.keys(), ...bOst.keys()])) {
    if (!st) continue;
    const status = Number(st);
    if (!Number.isFinite(status)) continue;
    originStatusRows.push({ status, w_cnt: wOst.get(st) ?? 0, b_cnt: bOst.get(st) ?? 0 });
  }

  const wOip = wRollup.dims.get("oip");
  const originIpRows: Row[] = [];
  for (const [oip, agg] of wOip ?? []) {
    if (!oip || oip === "-") continue;
    originIpRows.push({ oip, requests: agg.ostTotal, ost_5xx: agg.ost5xx });
  }

  const wShield = edgeOnly ? null : insightShieldRoutes(wRollup, "window");
  const bShield = edgeOnly ? null : insightShieldRoutes(bRollup, "baseline");
  const shieldP50Ms = (agg: RollupAgg | undefined) => {
    const h = agg?.hists.overhead;
    const q50 = h && h.count() > 0 ? h.quantile(0.5) : null;
    return q50 == null ? null : q50 / 1000;
  };
  const shieldRouteRows: Row[] = [];
  if (wShield && bShield) {
    for (const [key, wAgg] of wShield) {
      if (wAgg.requests < 5) continue;
      const [edge_pop, shield_pop] = JSON.parse(key) as [string, string];
      const bAgg = bShield.get(key);
      shieldRouteRows.push({
        edge_pop,
        shield_pop,
        w_cnt: wAgg.requests,
        w_p50: shieldP50Ms(wAgg),
        b_p50: shieldP50Ms(bAgg),
      });
    }
  }

  const ipRuledOut = hasTier1IpWin
    ? new Set<string>(INS_IP_DETECTORS)
    : ipDetectorsRuledOut(wRollup, bRollup, windowHours, baselineHours);
  const rawRuledOut = rawDetectorsRuledOut(wRollup, bRollup, fpCol);
  const hasShieldRoutes = Boolean(wShield && bShield);
  const notEvaluated = new Set<string>([
    ...(!hasShieldRoutes && !edgeOnly ? ["shield_path_degradation"] : []),
  ]);
  const windowDeferred = insightsDeferredDetectors(wRollup, "window", fpCol);
  const baselineDeferred = insightsDeferredDetectors(bRollup, "baseline", fpCol);
  const ddosEventsPresent = !windowDeferred.has("ddos_detection_events") && hasDdosEvents(wRollup);
  const deferredReasons = new Map<string, string>();
  const deferred = new Set<string>([
    ...INS_IP_DETECTORS,
    ...SUMMARY_WINDOW_DEFERRED,
    ...windowDeferred,
    ...baselineDeferred,
  ].filter((id) => {
    const requirement = GENERATED_INSIGHT_SUMMARY_CONTRACT[id];
    const missingCoverage = requirement?.retain_if_missing === "coverage"
      && (windowDeferred.has(id) || baselineDeferred.has(id));
    const missingFields = requirement?.retain_if_missing === "required_fields"
      && [wRollup, ...(requirement.window_only ? [] : [bRollup])].some((rollup) =>
        requirement.required_fields.some((field) => !rollup.present?.has(`ins_source/${field}`)));
    return missingCoverage || missingFields || (!ipRuledOut.has(id) && !rawRuledOut.has(id));
  }));
  if (ddosEventsPresent) {
    deferred.add("ddos_detection_events");
    deferredReasons.set("ddos_detection_events", "ddos_events_present");
  }
  // Fingerprint summaries only run in Tier 1 when ins_ip/fp_cov proves non-empty, untruncated coverage.
  for (const definition of INSIGHT_DEFINITIONS) {
    if (!fingerprintInputForInsight(definition, fpCol)) continue;
    if (definition.id === "botnet_grouping" && canBotnet) continue;
    if (definition.id === "residential_fingerprint_dispersion" && canRfd) {
      deferred.delete(definition.id);
      continue;
    }
    const requirement = GENERATED_INSIGHT_SUMMARY_CONTRACT[definition.id];
    if (rawRuledOut.has(definition.id) && hasWindowFpCov
      && hasRequiredSourceFields(wRollup, definition.id, fpCol)
      && (requirement.window_only || (hasTier1FpCov && hasRequiredSourceFields(bRollup, definition.id, fpCol)))) continue;
    deferred.add(definition.id);
    deferredReasons.set(definition.id, "fp_cov");
  }
  for (const [id, requirement] of Object.entries(GENERATED_INSIGHT_SUMMARY_CONTRACT)) {
    if (requirement.required_fields.includes("status")
      && (!wRollup.present?.has(POSITIVE_STATUS_COVERAGE)
        || ((!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")
          && baselineRequests > 0
          && !bRollup.present?.has(POSITIVE_STATUS_COVERAGE)))) {
      deferred.add(id);
      deferredReasons.set(id, "status_coverage");
      notEvaluated.delete(id);
    }
  }
  const samplingDeferred = new Set(
    INSIGHT_DEFINITIONS.filter(({ id }) =>
      windowSamplingUnknown || (baselineSamplingUnknown
        && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")),
    ).map(({ id }) => id),
  );
  for (const id of samplingDeferred) {
    deferred.add(id);
    deferredReasons.set(id, "sampling_unknown");
    notEvaluated.delete(id);
  }
  for (const id of deferred) {
    if (deferredReasons.has(id)) continue;
    const requirement = GENERATED_INSIGHT_SUMMARY_CONTRACT[id];
    const reason = (requirement ? deferredCoverageReason(wRollup, id, requirement, "window", fpCol) : null)
      ?? (requirement ? deferredCoverageReason(bRollup, id, requirement, "baseline", fpCol) : null)
      ?? ((INS_IP_DETECTORS as readonly string[]).includes(id) ? "ip_candidate"
        : SUMMARY_WINDOW_DEFERRED.has(id) ? "window_deferred"
          : INSIGHTS_DEFERRED.has(id) ? "initially_deferred" : "deferred");
    deferredReasons.set(id, reason);
  }
  const approximate = new Set(ALWAYS_APPROXIMATE);
  for (const id of [
    "latency_regression", "tail_latency", "city_latency_regressions", "pop_latency_regression", "region_latency",
    "origin_latency_spike", "timeout_split", "cipher_spread",
    "crawler_disparity", "metro_delivery_degradation", "asn_metro_performance", "stale_browser_version",
    "low_and_slow", "orphaned_deep_crawl", "connection_abuse", "session_harvesting", "residential_fingerprint_dispersion",
  ]) {
    if (!deferred.has(id) && !notEvaluated.has(id)) approximate.add(id);
  }
  if (canBotnet) approximate.add("botnet_grouping");
  if (hasTier1IpWin) {
    for (const id of INS_IP_DETECTORS) {
      if (!deferred.has(id) && !notEvaluated.has(id)) approximate.add(id);
    }
  }
  if (hasShieldRoutes) approximate.add("shield_path_degradation");
  const lowerBound = new Set<string>();
  for (const [id, group] of Object.entries(BASELINE_FIELDS)) {
    if (deferred.has(id) || notEvaluated.has(id) || (!wRollup.truncated.has(group) && !bRollup.truncated.has(group)) || approximate.has(id)) continue;
    (RATIO_DETECTORS.has(id) ? approximate : lowerBound).add(id);
  }

  const availableColumns = new Set([...ROLLUP_INSIGHT_COLUMNS].filter((field) => enabled.has(field)));
  const availability = handleInsightAvailability(body.service_id, availableColumns, { edgeOnly });
  const effectiveFirstMs = baselineRequests > 0 && Number.isFinite(earliestLogMs)
    ? Math.min(baselineResult.dataFromMs, earliestLogMs)
    : baselineRequests > 0 ? baselineResult.dataFromMs : null;
  const historyHours = effectiveFirstMs == null ? 0 : Math.max(0, (windowStart - effectiveFirstMs) / HOUR_MS);
  const envelope = await handleInsights(body, {
    now: new Date(end),
    maskIps: Boolean(body.mask_ips),
    edgeOnly,
    availableColumns,
    availableHistoryHours: historyHours,
    urlAggregateRows: url,
    ipSecurityRows,
    fpAggregateRows,
    wafSignalRows,
    originStatusRows,
    originIpRows,
    shieldRouteRows,
    cityAggregateRows: city,
    dimensionAggregateRows: dimension,
    asnAggregateRows: asn,
    geoLatencyRows: geo,
    scalarAggregateRows: scalar,
    asnMetroRows,
    staleBrowserRows,
    crawlerDisparityRows,
    impossibleDistanceRows: [],
    repeatedPatternsRows: [],
    repeatedPatternsFpRows: [],
    ddosDetectionEventsRows: [],
    fastlyErrorRows,
    windowTotalRequests: windowRequests,
    baselineTotalRequests: baselineRequests,
    ...(sampled ? { sampling: { weighted: true, min_sample_prob: samplingMin } } : {}),
    baselineSource: {
      approximate,
      lowerBound,
      deferred,
      samplingDeferred,
      ...(notEvaluated.size ? { notEvaluated } : {}),
    },
  });
  const sampledFor = (id: string) => windowMin < 1 || (
    baselineMin < 1 && (!CURRENT_WINDOW_INSIGHT_DETECTORS.has(id) || id === "content_discovery")
  );
  if (sampled) {
    envelope.insights = envelope.insights.map((card) => {
      if (!sampledFor(card.id) || card.not_evaluated || samplingDeferred.has(card.id)) return card;
      if (SAMPLED_UNEVALUATED.has(card.id)) {
        approximate.delete(card.id);
        lowerBound.delete(card.id);
        return {
          ...card,
          severity: "info" as const,
          summary: "Not evaluated: this detector requires statistics that are not weighted for sampled requests.",
          items: [],
          placeholder: false,
          not_evaluated: { reason: "sampling" as const },
        };
      }
      if (!card.placeholder && card.severity === "clean") {
        return {
          ...card,
          severity: "info" as const,
          summary: "Not evaluated: sampled observations cannot rule out this detector.",
          items: [],
          placeholder: false,
          not_evaluated: { reason: "sampling" as const },
        };
      }
      return card;
    });
  }
  const unevaluated = envelope.insights
    .filter((card): card is InsightCard & { not_evaluated: NonNullable<InsightCard["not_evaluated"]> } =>
      card.not_evaluated !== undefined)
    .map((card) => ({ id: card.id, ...card.not_evaluated }));
  const deferredDetectors = envelope.insights.filter((card) => card.placeholder).map((card) => card.id);
  const deferredReasonsObj = Object.fromEntries(
    deferredDetectors.map((id) => [id, deferredReasons.get(id) ?? "deferred"]),
  );
  const wHasPositiveStatus = wRollup.present?.has(POSITIVE_STATUS_COVERAGE) === true;
  const bHasPositiveStatus = bRollup.present?.has(POSITIVE_STATUS_COVERAGE) === true;
  const excludedSummaryKeys = [...windowRecovery.excludedSummaryKeys, ...baselineRecovery.excludedSummaryKeys];
  const recoveredIntervals = [...windowRecovery.recoveredIntervals, ...baselineRecovery.recoveredIntervals];
  if (
    windowSamplingUnknown
    || baselineSamplingUnknown
    || !wHasPositiveStatus
    || (baselineRequests > 0 && !bHasPositiveStatus)
    || excludedSummaryKeys.length > 0
    || recoveredIntervals.length > 0
  ) {
    console.warn(
      `fla: insights diagnostics windowSamplingUnknown=${windowSamplingUnknown}`
      + ` windowUnsampled=${windowUnsampled}`
      + ` windowWeightsExact=${Boolean(wRollup.weightsExact)}`
      + ` windowMinSampleProb=${wRollup.minSampleProb ?? "none"}`
      + ` windowPositiveStatus=${wHasPositiveStatus}`
      + ` windowRequests=${windowRequests}`
      + ` baselineSamplingUnknown=${baselineSamplingUnknown}`
      + ` baselineUnsampled=${baselineUnsampled}`
      + ` baselineWeightsExact=${Boolean(bRollup.weightsExact)}`
      + ` baselineMinSampleProb=${bRollup.minSampleProb ?? "none"}`
      + ` baselinePositiveStatus=${bHasPositiveStatus}`
      + ` baselineRequests=${baselineRequests}`
      + ` deferred_reasons=${formatDeferredReasonsSummary(deferredReasonsObj)}`
      + ` excludedSummaryKeys=${formatDiagnosticList(excludedSummaryKeys)}`
      + ` recoveredIntervals=${formatDiagnosticIntervals(recoveredIntervals)}`
      + ` windowMissingRanges=${formatMissingRanges(windowResult.missingRanges)}`
      + ` baselineMissingRanges=${formatMissingRanges(baselineResult.missingRanges)}`,
    );
  }
  return {
    ...envelope,
    ...(windowSamplingUnknown ? {
      _approx: true,
      _approx_note: "Request counts use unverified summary sampling weights and may be inaccurate.",
    } : {}),
    rollup: {
      data_from: new Date(baselineRequests > 0 ? baselineResult.dataFromMs : windowResult.dataFromMs).toISOString(),
      data_through: new Date(windowResult.dataThroughMs).toISOString(),
      approximate: [...approximate],
      lower_bound: [...lowerBound],
    },
    deferred_detectors: deferredDetectors,
    ...(deferredDetectors.length ? { deferred_reasons: deferredReasonsObj } : {}),
    ...(unevaluated.length ? { unevaluated_detectors: unevaluated } : {}),
    unsupported_detectors: availability.unavailable
      .filter((d) => d.reason === "cloud_detector_unsupported")
      .map(({ id, reason }) => ({ id, reason })),
    unavailable_detectors: availability.unavailable,
  };
}
