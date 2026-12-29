import { abortError } from "./abort";
import { joinSharedWork, type SharedWork } from "./shared-work";
import { parquetMetadata } from "hyparquet";
import { fetchLanes } from "./fetch-lanes";
import type { FileSource } from "./dashboard/engine";
import { MissingCloudFileError } from "./dashboard/file-errors";
import {
  defaultFooterProbeBytes,
  parquetFooterIdentity,
  SMALL_FOOTER_PROBE_BYTES,
} from "./dashboard/parquet-projection";
import { evictCachedFooters, readSharedParquetFooter, wholeFileIdentity } from "./dashboard/projected-read";
import { Hll } from "./dashboard/hll";
import { fetchManifestWithSummaries, type ManifestFile } from "./dashboard/manifest";
import {
  bucketMs,
  mergeTimeIntervals,
  planSummaryFirstRollup,
  type PrefetchedRollupManifest,
  type RollupBundleKind,
  type RollupRejectedReason,
  type RollupTelemetry,
  type TimeInterval,
} from "./dashboard/rollup-query";
import {
  SUPPORTED_SUMMARY_VERSIONS,
  countsEqual,
  parseSummaryMinSampleProb,
  samplingMeta,
} from "./dashboard/summaries";
import {
  defineSummarySpec,
  readSummaryColumns,
  readSummaryProjection,
  summaryLayout,
  summaryProjectionLimits,
  type SummaryProjectionSource,
  type SummarySpec,
} from "./dashboard/summary-projection";
import { parseEpochMs, roundTo } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import {
  BOT_UA_CLASSIFY_LIMIT,
  classifyUserAgentCountsSync,
  loadWellKnownBots,
  matchWellKnownBots,
  type WellKnownBot,
} from "./bots/classify";
import { summarizeBotEfficiencyRows, summarizeWellKnownBotRows } from "./bots/summarize";
import { hasFilterValues, SECURITY_ROLLUP_SECTIONS, singleLowCardFilter } from "./rollup-sections";
import { loadAsnNames } from "./asn-names";
import {
  clearSecurityResidualCache,
  readBreakdownFieldsForEntries,
  readFilteredSecurityEntries,
  readSecurityResidual,
  readTlsPopulatedForIntervals,
  SECURITY_RESIDUAL_MAX_BYTES,
  type RawBreakdownRecovery,
} from "./security-residual";
import { GENERATED_CLOUD_IP_SKETCH_FIELDS } from "../generated/catalogMeta.generated";
import { dimensionBreakdownFromRollup, type CloudDimensionBreakdownSpec } from "./breakdowns";
import {
  bucketOf,
  decodeProxyType,
  expandSecuritySections,
  maskIpValue,
  SECURITY_CONN_REUSE_BUCKETS,
  SECURITY_CONN_REUSE_LAST,
  SECURITY_DIMENSION_BREAKDOWNS,
  SECURITY_REQ_HEADER_BUCKETS,
  SECURITY_REQ_HEADER_LAST,
  type SecurityAggregatesResponse,
  type SecurityBucketItem,
  type SecuritySectionName,
  shapeSecurityProxiesFromRawRows,
  shapeSecurityThreatIntelRows,
  type ThreatIntelListResponse,
} from "./security";

export type SecurityRollupBody = {
  start_time?: string | number | null;
  end_time?: string | number | null;
  filters?: unknown;
  custom_filters?: unknown;
  bucket_seconds?: unknown;
  sections?: readonly string[] | null;
  mask_ips?: unknown;
};

type Source = Pick<FileSource, "fetchJson"> & SummaryProjectionSource & {
  onRollupTelemetry?: (telemetry: RollupTelemetry) => void;
};

const FIVE_MINUTES_MS = 300_000;
const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const BREAKDOWN_SPECS = Object.values(SECURITY_DIMENSION_BREAKDOWNS);
const TLS = SECURITY_DIMENSION_BREAKDOWNS.tls_fingerprints.field;
const REF_STEM = "_ref_stem";
/** The `all_fields` values the sections read; others are skipped while decoding. */
const FIELDS = new Set([
  ...BREAKDOWN_SPECS.map((spec) => spec.field),
  "conn_requests",
  "p_type",
  "is_ipv6",
  "ua",
  REF_STEM,
]);
const STATUS_PIVOT_SECTIONS = new Set<SecuritySectionName>([
  "ngwaf_verified_bots",
  "ngwaf_verified_bots_ts",
  "tls_fingerprints",
  "tls_ciphers",
  "fingerprint_coverage",
  "req_size_dist",
  "conn_reuse_dist",
  "top_ips_header",
  "wellknown_bots",
  "bot_efficiency",
  "proxy_dist",
  "top_bots",
  "ipv6_adoption",
]);
const SLICE_FIELDS = new Set([TLS, "tls_cipher", "p_type", "ua", "is_ipv6"]);
const SLICE_FIELD_BY_SECTION: Partial<Record<SecuritySectionName, string>> = {
  tls_fingerprints: TLS,
  tls_ciphers: "tls_cipher",
  fingerprint_coverage: TLS,
  proxy_dist: "p_type",
  top_bots: "ua",
  ipv6_adoption: "is_ipv6",
};
const FILTERED_SEC_FIELDS_BY_SECTION: Partial<Record<SecuritySectionName, readonly string[]>> = {
  tls_fingerprints: ["status:overview_bw", "status:tls_ciphers_sha_ip"],
  tls_ciphers: ["status:overview_bw", "status:tls_cipher_ip"],
  req_size_dist: ["status:overview_bw", "status:req_header_size"],
  conn_reuse_dist: ["status:overview_bw", "status:conn_reuse"],
  top_ips_header: ["status:overview_bw", "status:header_ip"],
  wellknown_bots: ["status:overview_bw", "status:bot_ua"],
  bot_efficiency: ["status:overview_bw", "status:bot_ua", "status:ref_stem_ip"],
};
const FILTERED_SEC_NO_OVERFLOW = new Set([
  "status:overview_bw",
  "status:req_header_size",
  "status:conn_reuse",
  "status:tls_ciphers_sha_ip",
  "status:tls_cipher_ip",
]);
const FILTERED_SEC_IP_FIELD: Record<string, string> = {
  "status:tls_ciphers_sha_ip": TLS,
  "status:tls_cipher_ip": "tls_cipher",
  "status:ref_stem_ip": REF_STEM,
};
const SKETCH_FIELDS = new Set([
  ...GENERATED_CLOUD_IP_SKETCH_FIELDS,
  ...BREAKDOWN_SPECS.filter((spec) => spec.includeUniqIp).map((spec) => spec.field),
  REF_STEM,
]);
const WELLKNOWN_UA_CANDIDATES = 5000;
const WELLKNOWN_UA_MATCHES = 500;
const BOT_EFFICIENCY_UA_LIMIT = 2000;
const PROXY_ROW_LIMIT = 5000;
const THREAT_INTEL_LIMIT = 50;
const IPV6_TRUE = new Set(["1", "true", "t", "yes"]);
const IPV6_FALSE = new Set(["0", "false", "f", "no"]);

const GROUPS = ["overview", "time_series", "bins", "dim_totals", "field_totals", "all_fields"];
const PROXY_COLUMNS = ["ip", "asn", "rtt_min", "tcp_rtt", "lat_sum", "lon_sum", "pop"];
const ONLY: Record<string, readonly string[]> = {
  count: ["all_fields", "field_totals", "field_ip_totals", "bot_ua", "pivot_totals", "slice_totals", "slice_fields", "filtered_sec"],
  requests: ["overview", "time_series", "bins", "bot_ua", "proxy", "slice_overview", "slice_ts", "filtered_sec"],
  pivot: ["pivot_totals", "slice_overview", "slice_ts", "slice_totals", "slice_fields"],
  pivot_value: ["slice_overview", "slice_ts", "slice_totals", "slice_fields"],
  ip_sketch: ["all_fields_ip", "filtered_sec"],
  value_max: ["header_ip", "filtered_sec"],
  resp_bytes_sum: ["bot_ua", "filtered_sec"],
  total_bandwidth_bytes: ["overview", "filtered_sec"],
  ip: ["proxy"],
  asn: ["proxy"],
  rtt_min: ["proxy"],
  tcp_rtt: ["proxy"],
  lat_sum: ["proxy"],
  lon_sum: ["proxy"],
  pop: ["proxy"],
};

function onlyFor(groups: ReadonlySet<string>, columns: ReadonlySet<string>): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const [column, allowed] of Object.entries(ONLY)) {
    if (!columns.has(column)) continue;
    const filtered = allowed.filter((group) => groups.has(group));
    if (filtered.length > 0) out[column] = filtered;
  }
  return out;
}

/** The summary groups and columns /security reads without the TLS fingerprints or the row sections. */
export const SECURITY_SUMMARY_SPEC = defineSummarySpec({
  groups: GROUPS,
  columns: ["count", "requests"],
  only: {
    count: ["all_fields", "field_totals"],
    requests: ["overview", "time_series", "bins"],
  },
});
/** And with the TLS fingerprints and breakdowns, whose IP counts merge the `all_fields_ip` sketches. */
export const SECURITY_TLS_SUMMARY_SPEC = defineSummarySpec({
  groups: [...GROUPS, "all_fields_ip", "field_ip_totals"],
  columns: ["count", "requests", "ip_sketch"],
  only: {
    count: ["all_fields", "field_totals", "field_ip_totals"],
    requests: ["overview", "time_series", "bins"],
    ip_sketch: ["all_fields_ip"],
  },
});

type SectionReadDef = {
  groups: readonly string[];
  columns: readonly string[];
  allFields?: readonly string[];
  allFieldsIp?: readonly string[];
};

const BREAKDOWN_SECTION_READS = Object.fromEntries(
  BREAKDOWN_SPECS.map((spec): [(typeof BREAKDOWN_SPECS)[number]["section"], SectionReadDef] => [
    spec.section,
    spec.includeUniqIp
      ? {
          groups: ["all_fields", "all_fields_ip", "field_totals", "field_ip_totals"],
          columns: ["count", "ip_sketch"],
          allFields: [spec.field],
          allFieldsIp: [spec.field],
        }
      : { groups: ["all_fields", "field_totals"], columns: ["count"], allFields: [spec.field] },
  ]),
) as Record<(typeof BREAKDOWN_SPECS)[number]["section"], SectionReadDef>;

const SECTION_READS: Record<SecuritySectionName, SectionReadDef> = {
  ...BREAKDOWN_SECTION_READS,
  fingerprint_coverage: { groups: ["overview", "all_fields", "field_totals"], columns: ["requests", "count"], allFields: [TLS] },
  req_size_dist: { groups: ["bins", "dim_totals"], columns: ["requests"] },
  conn_reuse_dist: {
    groups: ["bins", "all_fields", "field_totals", "dim_totals"],
    columns: ["requests", "count"],
    allFields: ["conn_requests"],
  },
  ipv6_adoption: { groups: ["overview", "time_series", "all_fields", "field_totals"], columns: ["requests", "count"], allFields: ["is_ipv6"] },
  proxy_dist: { groups: ["all_fields", "field_totals"], columns: ["count"], allFields: ["p_type"] },
  verified_bots_ts: { groups: ["bins", "dim_totals"], columns: ["requests"] },
  ngwaf_verified_bots: { groups: ["dim_totals"], columns: [] },
  ngwaf_verified_bots_ts: { groups: ["dim_totals"], columns: [] },
  top_ips_header: { groups: ["header_ip", "dim_totals", "field_totals"], columns: ["value_max", "count"] },
  wellknown_bots: { groups: ["bot_ua", "dim_totals", "field_totals"], columns: ["requests", "count"] },
  bot_efficiency: {
    groups: ["overview", "bot_ua", "all_fields_ip", "dim_totals", "field_totals"],
    columns: ["requests", "count", "resp_bytes_sum", "total_bandwidth_bytes", "ip_sketch"],
    allFieldsIp: [REF_STEM],
  },
  top_bots: { groups: ["all_fields", "field_totals"], columns: ["count"], allFields: ["ua"] },
  proxies: { groups: ["proxy", "dim_totals", "field_totals"], columns: [...PROXY_COLUMNS, "requests"] },
};

/** The summary groups and columns an aggregates read of `sections` uses. */
export function securitySummarySpec(sections: readonly string[] | null | undefined): SummarySpec {
  const groups = new Set<string>();
  const columns = new Set<string>();
  const allFields = new Set<string>();
  const allFieldsIp = new Set<string>();
  let fieldsComplete = true;
  const expanded = expandSecuritySections(sections);
  if (expanded.size === 0) fieldsComplete = false;
  for (const section of expanded) {
    const reads = SECTION_READS[section];
    if (!reads) {
      fieldsComplete = false;
      continue;
    }
    reads.groups.forEach((group) => groups.add(group));
    reads.columns.forEach((column) => columns.add(column));
    reads.allFields?.forEach((field) => allFields.add(field));
    reads.allFieldsIp?.forEach((field) => allFieldsIp.add(field));
  }
  const fields: Record<string, string[]> = {};
  if (fieldsComplete) {
    if (groups.has("all_fields")) fields.all_fields = [...allFields];
    if (groups.has("all_fields_ip")) fields.all_fields_ip = [...allFieldsIp];
  }
  return defineSummarySpec({
    groups: [...groups],
    columns: [...columns],
    only: onlyFor(groups, columns),
    ...(fieldsComplete ? { fields } : {}),
    wholeBelowBytes: 512 * 1024,
  });
}

function statusPivotFilter(body: SecurityRollupBody): string | null {
  const filter = singleLowCardFilter(body.filters, body.custom_filters);
  if (filter?.field !== "status") return null;
  return /^(?:0|[1-9]\d*)$/.test(filter.value) ? filter.value : null;
}

function statusSliceSummarySpec(sections: readonly string[] | null | undefined): SummarySpec {
  const groups = new Set<string>();
  const columns = new Set<string>();
  const sliceFields = new Set<string>();
  const expanded = expandSecuritySections(sections);
  let needSlice = false;
  let needFilteredSec = false;
  let needFieldTotals = false;
  for (const section of expanded) {
    const field = SLICE_FIELD_BY_SECTION[section];
    if (field) {
      needSlice = true;
      sliceFields.add(field);
    }
    if (FILTERED_SEC_FIELDS_BY_SECTION[section]) {
      needFilteredSec = true;
    }
    if (
      section === "proxy_dist" ||
      section === "tls_fingerprints" ||
      section === "tls_ciphers" ||
      section === "top_ips_header" ||
      section === "wellknown_bots" ||
      section === "bot_efficiency"
    ) {
      needFieldTotals = true;
    }
  }
  if (needSlice) {
    groups.add("pivot_totals");
    groups.add("slice_totals");
    groups.add("slice_fields");
    columns.add("pivot");
    columns.add("pivot_value");
    columns.add("requests");
    columns.add("count");
    if (expanded.has("fingerprint_coverage") || expanded.has("ipv6_adoption")) {
      groups.add("slice_overview");
    }
    if (expanded.has("ipv6_adoption")) groups.add("slice_ts");
  }
  if (needFilteredSec) {
    groups.add("filtered_sec");
    groups.add("dim_totals");
    columns.add("requests");
    if (expanded.has("top_ips_header")) columns.add("value_max");
    if (expanded.has("wellknown_bots") || expanded.has("bot_efficiency")) {
      columns.add("resp_bytes_sum");
      columns.add("count");
    }
    if (expanded.has("bot_efficiency")) {
      columns.add("total_bandwidth_bytes");
      columns.add("ip_sketch");
    }
    if (expanded.has("tls_fingerprints") || expanded.has("tls_ciphers")) {
      columns.add("count");
      columns.add("ip_sketch");
    }
  }
  if (needFieldTotals) {
    groups.add("field_totals");
    columns.add("count");
  }
  if (groups.size === 0) {
    groups.add("dim_totals");
  }
  return defineSummarySpec({
    groups: [...groups],
    columns: [...columns],
    only: onlyFor(groups, columns),
    ...(sliceFields.size > 0
      ? { fields: { slice_totals: [...sliceFields], slice_fields: [...sliceFields] } }
      : {}),
    ...(needFilteredSec ? { requiredGroups: ["filtered_sec"] } : {}),
    wholeBelowBytes: 512 * 1024,
  });
}

/** The summary groups and columns a threat-intel read uses: `field_totals` names the WAF and bot columns it can't answer. */
export const SECURITY_THREAT_INTEL_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "tls_fp", "dim_totals", "field_totals"],
  columns: ["count", "requests"],
  only: {
    count: ["tls_fp", "field_totals"],
    requests: ["overview", "tls_fp"],
  },
  wholeBelowBytes: 512 * 1024,
});

export type SecurityPivotSlice = {
  requests: number;
  minutes: number[];
  fields: Map<string, Map<string, number>>;
  totals: Map<string, { count: number; truncated: boolean }>;
};

export type SecurityPivotSlices = {
  truncated: boolean;
  values: Map<string, SecurityPivotSlice>;
};

export type SecurityFilteredSec = {
  overview: Map<string, { requests: number; bandwidth: number }>;
  reqHeaderBins: Map<string, Map<string, number>>;
  connReuseBins: Map<string, Map<string, number>>;
  headerIp: Map<string, Map<string, number>>;
  botUa: Map<string, Map<string, { bytes: number; requests: number; withIp: number }>>;
  ipSketches: Map<string, Map<string, Map<string, Hll>>>;
};

/** The security rows of one v3 or v4 window summary or bundle. */
export type SecuritySummary = {
  /** Lowest valid request sampling probability from `flp_summary_min_sample_prob` (`0 < p < 1`). */
  minSampleProb?: number;
  /** `overview` requests: rows with a timestamp. */
  requests: number;
  /** `time_series` minute buckets (ms) holding at least one request. */
  minutes: number[];
  bins: Map<string, Map<string, Map<number, number>>>;
  binsCut: Set<string>;
  fields: Map<string, Map<string, number>>;
  /** `field_totals`: non-null rows per field (every field present, custom ones included). */
  totals: Map<string, { count: number; truncated: boolean }>;
  /** `pivot_totals` / `slice_*`: per-pivot-value subsets for servable `PIVOT_FIELDS` sections. */
  slices?: Map<string, SecurityPivotSlices>;
  /** `filtered_sec`: per-status security breakdowns for `STATUS_PIVOT_SECTIONS`. */
  filteredSec?: SecurityFilteredSec;
  /** Distinct-IP HLL sketches keyed by summary field name -> field value. */
  ipSketches: Map<string, Map<string, Hll>>;
  /** True when the summary carries `field_ip_totals` provenance rows. */
  hasFieldIpTotals: boolean;
  /** `field_ip_totals`: IP-attributed row count per sketched field. */
  ipTotals: Map<string, number>;
  /** Explicitly complete per-value IP coverage, independent of missing-IP rows. */
  ipCoverage: Map<string, boolean>;
  /** `${group}/${field}` of every `dim_totals` row, and of those cut to their top K. */
  groups: Set<string>;
  groupsCut: Set<string>;
  /** `overview` response bytes. */
  bandwidth: number;
  /** `header_ip`: the largest request header per IP. */
  headerIp: Map<string, number>;
  /** `bot_ua`: bytes, requests and requests with an IP per user agent. */
  botUa: Map<string, { bytes: number; requests: number; withIp: number }>;
  /** `tls_fp` `fp`: requests and proxied requests per fingerprint. */
  fp: Map<string, { requests: number; proxied: number; proxyUnknown?: boolean }>;
  /** `tls_fp` `fp_country`: requests per JSON `[fp, country]`. */
  fpCountry: Map<string, number>;
  /** `proxy` `sample`: rows by sample key, shaped as `buildSecurityProxiesSql` reads them. */
  proxy: Map<string, Record<string, unknown>>;
  /** Total RTT-bearing rows represented by `proxy` before sample truncation. */
  proxyTotalRows?: number;
};

const num = (value: unknown) =>
  typeof value === "bigint" ? Number(value) : typeof value === "number" ? value : 0;

const IP_SKETCH_BINARY_COLS = new Set(["ip_sketch"]);

function parseStatusPair(raw: unknown): [string, string] | null {
  if (typeof raw !== "string") return null;
  const len = raw.length;
  if (len >= 7 && raw.charCodeAt(0) === 91 && raw.charCodeAt(1) === 34 && raw.charCodeAt(len - 2) === 34 && raw.charCodeAt(len - 1) === 93) {
    const sep = raw.indexOf('","', 2);
    if (sep !== -1 && raw.indexOf("\\", 2) === -1 && raw.indexOf('"', 2) === sep && raw.indexOf('"', sep + 3) === len - 2) {
      return [raw.slice(2, sep), raw.slice(sep + 3, len - 2)];
    }
  }
  try {
    const parsed = JSON.parse(raw);
    if (
      Array.isArray(parsed) &&
      parsed.length === 2 &&
      typeof parsed[0] === "string" &&
      typeof parsed[1] === "string"
    ) {
      return [parsed[0], parsed[1]];
    }
  } catch {
    return null;
  }
  return null;
}

function getOrCreateMap<K, V>(parent: Map<K, V>, key: K, create: () => V): V {
  let entry = parent.get(key);
  if (!entry) {
    entry = create();
    parent.set(key, entry);
  }
  return entry;
}

function ensureFilteredSec(out: SecuritySummary): SecurityFilteredSec {
  return (out.filteredSec ??= {
    overview: new Map(),
    reqHeaderBins: new Map(),
    connReuseBins: new Map(),
    headerIp: new Map(),
    botUa: new Map(),
    ipSketches: new Map(),
  });
}

/**
 * Decodes the rows /security reads from a v3 summary (whole, or the parts of
 * a projection; with `spec`, only its groups and columns), or null for another
 * format version.
 */
export async function decodeSecuritySummary(
  data: ArrayBuffer | readonly ArrayBuffer[],
  spec?: SummarySpec,
): Promise<SecuritySummary | null> {
  const parts: readonly ArrayBuffer[] = Array.isArray(data) ? data : [data as ArrayBuffer];
  if (parts.length === 0) return null;
  const metadatas = parts.map((part) => parquetMetadata(part));
  const kvMetadata = metadatas[0].key_value_metadata;
  const version = kvMetadata?.find((kv) => kv.key === "flp_summary")?.value;
  if (!SUPPORTED_SUMMARY_VERSIONS.has(version ?? "")) return null;
  const minSampleProb = parseSummaryMinSampleProb(kvMetadata);
  const reads = (column: string) => !spec || spec.columns.has(column);
  const readsSketch = reads("ip_sketch");
  const wantedCols = [
    "bundle", "bucket", "field", "value", "truncated", "count", "requests", "value_max", "resp_bytes_sum",
    "total_bandwidth_bytes", "ip", "asn", "rtt_min", "tcp_rtt", "lat_sum", "lon_sum", "pop",
    "pivot", "pivot_value", "ip_sketch",
  ].filter(reads);
  const { rows, columns } = await readSummaryColumns(
    parts,
    wantedCols,
    true,
    undefined,
    metadatas,
    readsSketch ? IP_SKETCH_BINARY_COLS : undefined,
  );
  const emptyCol: readonly unknown[] = [];
  const col = (name: string) => columns.get(name) ?? emptyCol;
  const group = col("bundle");
  const bucket = col("bucket");
  const field = col("field");
  const value = col("value");
  const truncated = col("truncated");
  const count = col("count");
  const requests = col("requests");
  const totalBwCol = col("total_bandwidth_bytes");
  const valueMaxCol = col("value_max");
  const respBytesCol = col("resp_bytes_sum");
  const ipCol = col("ip");
  const asnCol = col("asn");
  const rttMinCol = col("rtt_min");
  const tcpRttCol = col("tcp_rtt");
  const latSumCol = col("lat_sum");
  const lonSumCol = col("lon_sum");
  const popCol = col("pop");
  const pivotCol = col("pivot");
  const pivotValCol = col("pivot_value");
  const sketches = readsSketch ? col("ip_sketch") : emptyCol;
  const out: SecuritySummary = {
    ...(minSampleProb !== undefined ? { minSampleProb } : {}),
    requests: 0, minutes: [], bins: new Map(), binsCut: new Set(), fields: new Map(), totals: new Map(),
    ipSketches: new Map(), hasFieldIpTotals: false, ipTotals: new Map(), ipCoverage: new Map(), groups: new Set(), groupsCut: new Set(),
    bandwidth: 0, headerIp: new Map(), botUa: new Map(), fp: new Map(), fpCountry: new Map(), proxy: new Map(),
  };
  const ensurePivot = (pivotRaw: unknown): SecurityPivotSlices | null => {
    if (typeof pivotRaw !== "string") return null;
    const slices = (out.slices ??= new Map());
    let entry = slices.get(pivotRaw);
    if (!entry) {
      entry = { truncated: false, values: new Map() };
      slices.set(pivotRaw, entry);
    }
    return entry;
  };
  const ensureSlice = (pivotRaw: unknown, pivotValRaw: unknown): SecurityPivotSlice | null => {
    const entry = ensurePivot(pivotRaw);
    if (!entry || typeof pivotValRaw !== "string") return null;
    let slice = entry.values.get(pivotValRaw);
    if (!slice) {
      slice = { requests: 0, minutes: [], fields: new Map(), totals: new Map() };
      entry.values.set(pivotValRaw, slice);
    }
    return slice;
  };
  const opt = (column: ArrayLike<unknown>, i: number) => (column[i] == null ? null : column[i]);
  let sawAllFieldsIp = false;
  for (let i = 0; i < rows; i++) {
    if (spec && !spec.groups.has(group[i] as string)) continue;
    const name = String(field[i] ?? "");
    switch (group[i]) {
      case "overview":
        out.requests += num(requests[i]);
        out.bandwidth += num(totalBwCol[i]);
        break;
      case "header_ip": {
        const key = String(value[i] ?? "");
        out.headerIp.set(key, Math.max(out.headerIp.get(key) ?? -Infinity, num(valueMaxCol[i])));
        break;
      }
      case "bot_ua": {
        const key = String(value[i] ?? "");
        const into = out.botUa.get(key) ?? { bytes: 0, requests: 0, withIp: 0 };
        into.bytes += num(respBytesCol[i]);
        into.requests += num(requests[i]);
        into.withIp += num(count[i]);
        out.botUa.set(key, into);
        break;
      }
      case "tls_fp": {
        const key = String(value[i] ?? "");
        if (name === "fp") {
          const into = out.fp.get(key) ?? { requests: 0, proxied: 0 };
          into.requests += num(requests[i]);
          if (count[i] == null) into.proxyUnknown = true;
          else into.proxied += num(count[i]);
          out.fp.set(key, into);
        } else if (name === "fp_country") {
          out.fpCountry.set(key, (out.fpCountry.get(key) ?? 0) + num(requests[i]));
        }
        break;
      }
      case "proxy":
        if (name === "sample") {
          out.proxy.set(String(value[i] ?? ""), {
            ip: opt(ipCol, i),
            asn: opt(asnCol, i),
            rtt_min: opt(rttMinCol, i),
            tcp_rtt: opt(tcpRttCol, i),
            lat: opt(latSumCol, i),
            lon: opt(lonSumCol, i),
            pop: opt(popCol, i),
          });
        }
        break;
      case "time_series": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        if (num(requests[i]) > 0) out.minutes.push(t);
        break;
      }
      case "bins": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        const values = out.bins.get(name) ?? new Map<string, Map<number, number>>();
        out.bins.set(name, values);
        const key = String(value[i] ?? "");
        const byBucket = values.get(key) ?? new Map<number, number>();
        values.set(key, byBucket);
        byBucket.set(t, (byBucket.get(t) ?? 0) + num(requests[i]));
        break;
      }
      case "dim_totals":
        if (value[i] === "bins" && truncated[i] === true) out.binsCut.add(name);
        out.groups.add(`${value[i]}/${name}`);
        if (truncated[i] === true) out.groupsCut.add(`${value[i]}/${name}`);
        if (value[i] === "proxy" && name === "sample") {
          out.proxyTotalRows = (out.proxyTotalRows ?? 0) + num(requests[i]);
        }
        break;
      case "field_totals": {
        const total = out.totals.get(name) ?? { count: 0, truncated: false };
        total.count += num(count[i]);
        total.truncated ||= truncated[i] === true;
        out.totals.set(name, total);
        break;
      }
      case "field_ip_totals":
        out.hasFieldIpTotals = true;
        out.ipTotals.set(name, (out.ipTotals.get(name) ?? 0) + num(count[i]));
        out.ipCoverage.set(name, (out.ipCoverage.get(name) ?? true) && truncated[i] === false);
        break;
      case "all_fields": {
        if (!FIELDS.has(name)) break;
        const values = out.fields.get(name) ?? new Map<string, number>();
        out.fields.set(name, values);
        const key = String(value[i] ?? "");
        values.set(key, (values.get(key) ?? 0) + num(count[i]));
        break;
      }
      case "pivot_totals": {
        const entry = ensurePivot(pivotCol[i]);
        if (!entry) break;
        if (truncated[i] === true) entry.truncated = true;
        break;
      }
      case "slice_overview": {
        const slice = ensureSlice(pivotCol[i], pivotValCol[i]);
        if (!slice) break;
        slice.requests += num(requests[i]);
        break;
      }
      case "slice_ts": {
        const slice = ensureSlice(pivotCol[i], pivotValCol[i]);
        if (!slice) break;
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        if (num(requests[i]) > 0) slice.minutes.push(t);
        break;
      }
      case "slice_totals": {
        if (!SLICE_FIELDS.has(name)) break;
        const slice = ensureSlice(pivotCol[i], pivotValCol[i]);
        if (!slice) break;
        const total = slice.totals.get(name) ?? { count: 0, truncated: false };
        total.count += num(count[i]);
        total.truncated ||= truncated[i] === true;
        slice.totals.set(name, total);
        break;
      }
      case "slice_fields": {
        if (!SLICE_FIELDS.has(name)) break;
        const slice = ensureSlice(pivotCol[i], pivotValCol[i]);
        if (!slice) break;
        const values = slice.fields.get(name) ?? new Map<string, number>();
        slice.fields.set(name, values);
        const key = String(value[i] ?? "");
        values.set(key, (values.get(key) ?? 0) + num(count[i]));
        break;
      }
      case "filtered_sec": {
        const pair = parseStatusPair(value[i]);
        if (!pair) break;
        const [statusKey, dimKey] = pair;
        const fs = ensureFilteredSec(out);
        switch (name) {
          case "status:overview_bw": {
            const into = fs.overview.get(statusKey) ?? { requests: 0, bandwidth: 0 };
            into.requests += num(requests[i]);
            into.bandwidth += num(totalBwCol[i]);
            fs.overview.set(statusKey, into);
            break;
          }
          case "status:req_header_size": {
            const bins = getOrCreateMap(fs.reqHeaderBins, statusKey, () => new Map<string, number>());
            bins.set(dimKey, (bins.get(dimKey) ?? 0) + num(requests[i]));
            break;
          }
          case "status:conn_reuse": {
            const bins = getOrCreateMap(fs.connReuseBins, statusKey, () => new Map<string, number>());
            bins.set(dimKey, (bins.get(dimKey) ?? 0) + num(requests[i]));
            break;
          }
          case "status:header_ip": {
            const ips = getOrCreateMap(fs.headerIp, statusKey, () => new Map<string, number>());
            ips.set(dimKey, Math.max(ips.get(dimKey) ?? -Infinity, num(valueMaxCol[i])));
            break;
          }
          case "status:bot_ua": {
            const uas = getOrCreateMap(
              fs.botUa,
              statusKey,
              () => new Map<string, { bytes: number; requests: number; withIp: number }>(),
            );
            const into = uas.get(dimKey) ?? { bytes: 0, requests: 0, withIp: 0 };
            into.bytes += num(respBytesCol[i]);
            into.requests += num(requests[i]);
            into.withIp += num(count[i]);
            uas.set(dimKey, into);
            break;
          }
          default: {
            const ipField = FILTERED_SEC_IP_FIELD[name];
            const blob = sketches[i];
            if (!ipField || !(blob instanceof Uint8Array)) break;
            const hll = Hll.fromBytes(blob);
            if (!hll) return null;
            const byStatus = getOrCreateMap(
              fs.ipSketches,
              ipField,
              () => new Map<string, Map<string, Hll>>(),
            );
            const byVal = getOrCreateMap(byStatus, statusKey, () => new Map<string, Hll>());
            const held = byVal.get(dimKey);
            if (held) held.merge(hll);
            else byVal.set(dimKey, hll);
            break;
          }
        }
        break;
      }
      case "all_fields_ip": {
        const blob = sketches[i];
        if (!SKETCH_FIELDS.has(name) || !(blob instanceof Uint8Array)) break;
        const hll = Hll.fromBytes(blob);
        if (!hll) return null;
        sawAllFieldsIp = true;
        const key = String(value[i] ?? "");
        let into = out.ipSketches.get(name);
        if (!into) {
          into = new Map<string, Hll>();
          out.ipSketches.set(name, into);
        }
        const held = into.get(key);
        if (held) held.merge(hll);
        else into.set(key, hll);
        break;
      }
    }
  }
  if ((!spec || spec.groups.has("field_ip_totals")) && sawAllFieldsIp && !out.hasFieldIpTotals) {
    return null;
  }
  return out;
}

const DECODED_LIMIT = 2048;
const RAW_SUMMARY_LIMIT = 256;
let securityRollupEpoch = 0;
const activeSecurityRollupControllers = new Set<AbortController>();
const decoded = new Map<string, SecuritySummary | null>();
const rawSummaryFiles = new Map<string, ArrayBuffer>();

type SecurityManifestResult = Awaited<ReturnType<typeof fetchManifestWithSummaries>>;
type InflightSecurityQuery = SharedWork<SecurityRollup | null> & {
  callEpoch: number;
  spec: SummarySpec | null;
};
type PendingSecurityBatch = {
  callEpoch: number;
  source: Source;
  fromMs: number;
  toMs: number;
  manifest?: PrefetchedRollupManifest;
  waiters: Array<{
    spec: SummarySpec | null;
    cancelled: boolean;
    signal?: AbortSignal;
    resolve: (value: SecurityRollup | null) => void;
    reject: (error: unknown) => void;
    cleanupAbort?: () => void;
  }>;
};
const inflightSecurityManifests = new Map<string, SharedWork<SecurityManifestResult>>();
const inflightRawSummaryFiles = new Map<string, SharedWork<ArrayBuffer>>();
const inflightDecoded = new Map<string, SharedWork<SecuritySummary | null>>();
const pendingSecurityBatches = new Map<string, PendingSecurityBatch>();
const inflightSecurityQueries = new Map<string, InflightSecurityQuery[]>();

function mergeSummarySpecs(specs: readonly (SummarySpec | null | undefined)[]): SummarySpec | null {
  if (specs.some((spec) => !spec)) return null;
  const present = specs as SummarySpec[];
  if (present.length === 1 || present.every((spec) => spec.id === present[0].id)) return present[0];
  const groups = new Set<string>();
  const columns = new Set<string>();
  const allFieldsMap = new Map<string, Set<string>>();
  let hasAllFields = present.every((spec) => spec.fields !== undefined);
  let requiredGroups: Set<string> | undefined;
  let wholeBelowBytes: number | undefined;
  for (const spec of present) {
    spec.groups.forEach((group) => groups.add(group));
    spec.columns.forEach((column) => columns.add(column));
    if (!spec.requiredGroups || spec.requiredGroups.size === 0) {
      requiredGroups = new Set();
    } else if (requiredGroups === undefined) {
      requiredGroups = new Set(spec.requiredGroups);
    } else {
      for (const group of requiredGroups) {
        if (!spec.requiredGroups.has(group)) requiredGroups.delete(group);
      }
    }
    if (spec.wholeBelowBytes !== undefined) {
      wholeBelowBytes = wholeBelowBytes === undefined ? spec.wholeBelowBytes : Math.min(wholeBelowBytes, spec.wholeBelowBytes);
    }
    if (hasAllFields && spec.fields) {
      for (const [group, names] of spec.fields) {
        const into = allFieldsMap.get(group) ?? new Set<string>();
        names.forEach((name) => into.add(name));
        allFieldsMap.set(group, into);
      }
    } else if (
      hasAllFields &&
      (spec.groups.has("all_fields") || spec.groups.has("all_fields_ip") || spec.groups.has("slice_fields") || spec.groups.has("slice_totals"))
    ) {
      hasAllFields = false;
    }
  }
  const only: Record<string, string[]> = {};
  for (const column of columns) {
    let unrestricted = false;
    const allowed = new Set<string>();
    for (const spec of present) {
      if (!spec.columns.has(column)) continue;
      const specOnly = spec.only.get(column);
      if (!specOnly) {
        unrestricted = true;
        break;
      }
      specOnly.forEach((group) => allowed.add(group));
    }
    if (!unrestricted && allowed.size > 0) {
      only[column] = [...allowed];
    }
  }
  const fields = hasAllFields
    ? Object.fromEntries([...allFieldsMap].map(([group, names]) => [group, [...names]]))
    : undefined;
  return defineSummarySpec({
    groups: [...groups],
    columns: [...columns],
    only,
    ...(fields ? { fields } : {}),
    ...(requiredGroups && requiredGroups.size > 0 ? { requiredGroups: [...requiredGroups] } : {}),
    ...(wholeBelowBytes !== undefined ? { wholeBelowBytes } : {}),
  });
}

function specCovers(superset: SummarySpec | null, subset: SummarySpec | null): boolean {
  if (superset === null) return true;
  if (subset === null) return false;
  if (superset.id === subset.id) return true;
  if (superset.requiredGroups?.size) {
    if (!subset.requiredGroups?.size) return false;
    for (const group of superset.requiredGroups) {
      if (!subset.requiredGroups.has(group)) return false;
    }
  }
  for (const group of subset.groups) {
    if (!superset.groups.has(group)) return false;
  }
  for (const column of subset.columns) {
    if (!superset.columns.has(column)) return false;
    const superOnly = superset.only.get(column);
    if (superOnly) {
      const subOnly = subset.only.get(column) ?? subset.groups;
      for (const group of subOnly) {
        if (!superOnly.has(group)) return false;
      }
    }
  }
  if (superset.fields) {
    for (const group of ["all_fields", "all_fields_ip", "slice_fields", "slice_totals"] as const) {
      if (!subset.groups.has(group)) continue;
      const subFields = subset.fields?.get(group);
      if (!subFields) return false;
      const superFields = superset.fields.get(group);
      for (const name of subFields) {
        if (!superFields?.has(name)) return false;
      }
    }
  }
  return true;
}

export function clearSecurityRollupCache(): void {
  securityRollupEpoch += 1;
  for (const controller of activeSecurityRollupControllers) {
    controller.abort(abortError());
  }
  activeSecurityRollupControllers.clear();
  for (const shared of inflightSecurityManifests.values()) {
    shared.controller.abort(abortError());
  }
  inflightSecurityManifests.clear();
  for (const shared of inflightRawSummaryFiles.values()) {
    shared.controller.abort(abortError());
  }
  inflightRawSummaryFiles.clear();
  for (const shared of inflightDecoded.values()) {
    shared.controller.abort(abortError());
  }
  inflightDecoded.clear();
  for (const batch of pendingSecurityBatches.values()) {
    for (const waiter of batch.waiters) {
      if (!waiter.cancelled) {
        waiter.cancelled = true;
        waiter.cleanupAbort?.();
        waiter.reject(abortError());
      }
    }
  }
  pendingSecurityBatches.clear();
  for (const list of inflightSecurityQueries.values()) {
    for (const entry of list) {
      entry.controller.abort(abortError());
    }
  }
  inflightSecurityQueries.clear();
  decoded.clear();
  rawSummaryFiles.clear();
  warnedSecurityFallbacks.clear();
  clearSecurityResidualCache();
}

const MAX_WARNED_FALLBACKS = 256;
const warnedSecurityFallbacks = new Set<string>();

function warnSecurityFallback(gate: string, info?: string): void {
  if (warnedSecurityFallbacks.has(gate)) return;
  if (warnedSecurityFallbacks.size >= MAX_WARNED_FALLBACKS) {
    warnedSecurityFallbacks.clear();
  }
  warnedSecurityFallbacks.add(gate);
  console.warn(`fla: /security summary fallback (${gate}${info ? `: ${info}` : ""}); reading raw Parquet`);
}

export function getOrLaunchSharedWork<T>(
  inflightMap: Map<string, SharedWork<T>>,
  key: string,
  signal: AbortSignal,
  start: (sharedSignal: AbortSignal) => Promise<T>,
): Promise<T> {
  let shared = inflightMap.get(key);
  if (!shared || shared.settled || shared.controller.signal.aborted) {
    const controller = new AbortController();
    const created: SharedWork<T> = {
      controller,
      waiters: 0,
      settled: false,
      promise: undefined as unknown as Promise<T>,
    };
    created.promise = start(controller.signal).finally(() => {
      created.settled = true;
      if (inflightMap.get(key) === created) {
        inflightMap.delete(key);
      }
    });
    inflightMap.set(key, created);
    shared = created;
  }
  return joinSharedWork(shared, signal);
}

function setLruEntry<T>(cache: Map<string, T>, key: string, value: T, limit = DECODED_LIMIT): void {
  cache.set(key, value);
  while (cache.size > limit) cache.delete(cache.keys().next().value!);
}

function fetchSecurityManifestShared(
  source: Source,
  from: string,
  to: string,
  signal: AbortSignal,
  callEpoch: number,
): Promise<SecurityManifestResult> {
  signal.throwIfAborted();
  if (callEpoch !== securityRollupEpoch) {
    return Promise.reject(abortError());
  }
  const key = `${callEpoch}\0${source.cacheScope ?? ""}\0${from}\0${to}`;
  return getOrLaunchSharedWork(inflightSecurityManifests, key, signal, (sharedSignal) =>
    fetchManifestWithSummaries(source.fetchJson, from, to, sharedSignal),
  );
}

function fetchWholeSummaryBytes(
  source: Source,
  file: ManifestFile,
  signal: AbortSignal,
  callEpoch: number,
): Promise<ArrayBuffer> {
  signal.throwIfAborted();
  if (callEpoch !== securityRollupEpoch) {
    return Promise.reject(abortError());
  }
  const rawKey = `${source.cacheScope ?? "default"}|${file.key}|${file.etag ?? file.size}`;
  const hit = rawSummaryFiles.get(rawKey);
  if (hit) {
    rawSummaryFiles.delete(rawKey);
    rawSummaryFiles.set(rawKey, hit);
    return Promise.resolve(hit);
  }
  const identity = wholeFileIdentity(source.cacheScope, file);
  const fetchMode = {
    priority: "high" as const,
    identity,
    expectedEtag: file.etag,
  };
  return getOrLaunchSharedWork(inflightRawSummaryFiles, rawKey, signal, async (sharedSignal) => {
    const hasWhole = source.hasFile
      ? await source.hasFile(file.key, { identity, expectedEtag: file.etag })
      : false;
    sharedSignal.throwIfAborted();
    if (callEpoch !== securityRollupEpoch) throw abortError();
    const { bytes } = hasWhole
      ? await source.fetchFile(file.key, sharedSignal, fetchMode)
      : await fetchLanes.run("summary", () => source.fetchFile(file.key, sharedSignal, fetchMode), sharedSignal);
    sharedSignal.throwIfAborted();
    if (callEpoch !== securityRollupEpoch) throw abortError();
    setLruEntry(rawSummaryFiles, rawKey, bytes, RAW_SUMMARY_LIMIT);
    return bytes;
  });
}

const secPerfNow = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
const roundSecMs = (ms: number) => Math.max(0, Math.round(ms * 10) / 10);

function securityBundleKind(key: string): RollupBundleKind {
  if (isDayBundle(key)) return "day";
  if (key.includes("/open_bundle=")) return "open";
  if (isHourBundle(key)) return "hour";
  return "summary";
}

function decodedSummaryCacheKey(source: Source, file: ManifestFile, spec: SummarySpec | null): string {
  return `${source.cacheScope ?? "default"}|${file.key}|${file.etag ?? file.size}|${spec?.id ?? "whole"}`;
}

function summaryWholeThreshold(spec: SummarySpec | null): number {
  return spec?.wholeBelowBytes !== undefined
    ? Math.min(summaryProjectionLimits.wholeBelowBytes, spec.wholeBelowBytes)
    : summaryProjectionLimits.wholeBelowBytes;
}

const recordSecInterval = (list: TimeInterval[], startMs: number, endMs: number) => {
  if (endMs > startMs) list.push({ startMs, endMs });
};
const sumSecIntervalsMs = (intervals: readonly TimeInterval[]) => {
  if (!intervals.length) return 0;
  let total = 0;
  for (const iv of mergeTimeIntervals(intervals)) total += iv.endMs - iv.startMs;
  return total;
};

type SecurityTelemetryState = {
  planMs: number;
  cacheIntervals: TimeInterval[];
  fetchIntervals: TimeInterval[];
  decodeMs: number;
  replanCount: number;
  rejectedCount: number;
  rejectedReason: RollupRejectedReason | null;
  rejectedCounts: Partial<Record<RollupRejectedReason, number>>;
  rejectedKinds: Partial<Record<RollupBundleKind, number>>;
};

function createSecurityTelemetryState(): SecurityTelemetryState {
  return {
    planMs: 0,
    cacheIntervals: [],
    fetchIntervals: [],
    decodeMs: 0,
    replanCount: 0,
    rejectedCount: 0,
    rejectedReason: null,
    rejectedCounts: {},
    rejectedKinds: {},
  };
}

function noteSecurityRejection(
  telemetry: SecurityTelemetryState | undefined,
  reason: RollupRejectedReason,
  keys: readonly string[],
): void {
  if (!telemetry || keys.length === 0) return;
  telemetry.rejectedCount += keys.length;
  telemetry.rejectedReason ??= reason;
  telemetry.rejectedCounts[reason] = (telemetry.rejectedCounts[reason] ?? 0) + keys.length;
  for (const key of keys) {
    const kind = securityBundleKind(key);
    telemetry.rejectedKinds[kind] = (telemetry.rejectedKinds[kind] ?? 0) + 1;
  }
}

function noteSecurityFallback(
  telemetry: SecurityTelemetryState | undefined,
  keys?: readonly string[],
  reason: RollupRejectedReason = "missing_parts",
): void {
  if (!telemetry) return;
  if (keys && keys.length > 0) {
    noteSecurityRejection(telemetry, reason, keys);
    return;
  }
  telemetry.rejectedCount += 1;
  telemetry.rejectedReason ??= reason;
  telemetry.rejectedCounts[reason] = (telemetry.rejectedCounts[reason] ?? 0) + 1;
}
function emitSecurityTelemetry(
  source: Source,
  telemetry: SecurityTelemetryState,
  mergeMs = 0,
): void {
  if (!source.onRollupTelemetry) return;
  const hasCounts = Object.keys(telemetry.rejectedCounts).length > 0;
  const hasKinds = Object.keys(telemetry.rejectedKinds).length > 0;
  source.onRollupTelemetry({
    planMs: roundSecMs(telemetry.planMs),
    cacheLookupMs: roundSecMs(sumSecIntervalsMs(telemetry.cacheIntervals)),
    fetchWaitMs: roundSecMs(sumSecIntervalsMs(telemetry.fetchIntervals)),
    decodeMs: roundSecMs(telemetry.decodeMs),
    mergeMs: roundSecMs(mergeMs),
    replanCount: telemetry.replanCount,
    rejectedCount: telemetry.rejectedCount,
    rejectedReason: telemetry.rejectedReason,
    ...(hasCounts ? { rejectedCounts: { ...telemetry.rejectedCounts } } : {}),
    ...(hasKinds ? { rejectedKinds: { ...telemetry.rejectedKinds } } : {}),
  });
}

async function preflightRequiredGroups(
  source: Source,
  files: readonly { file: ManifestFile }[],
  spec: SummarySpec,
  signal: AbortSignal,
  callEpoch: number,
  telemetry?: SecurityTelemetryState,
): Promise<string[]> {
  const required = spec.requiredGroups;
  const { fetchRange, readDerivedFile, writeDerivedFile } = source;
  if (!required?.size || !fetchRange || !readDerivedFile || !writeDerivedFile) return [];
  const wholeThreshold = summaryWholeThreshold(spec);
  const missingKeys: string[] = [];
  await Promise.all(
    files.map(async ({ file }) => {
      signal.throwIfAborted();
      if (callEpoch !== securityRollupEpoch) throw abortError();
      const cacheKey = decodedSummaryCacheKey(source, file, spec);
      if (decoded.has(cacheKey)) {
        if (decoded.get(cacheKey) === null) missingKeys.push(file.key);
        return;
      }
      if (!(file.size > wholeThreshold)) return;
      const cacheT0 = telemetry ? secPerfNow() : 0;
      const hasWhole = source.hasFile
        ? await source.hasFile(file.key, {
            identity: wholeFileIdentity(source.cacheScope, file),
            expectedEtag: file.etag,
          })
        : false;
      if (telemetry) recordSecInterval(telemetry.cacheIntervals, cacheT0, secPerfNow());
      if (hasWhole) return;
      signal.throwIfAborted();
      if (callEpoch !== securityRollupEpoch) throw abortError();
      const footerId = parquetFooterIdentity(source.cacheScope, file);
      const isLooseSummary = file.key.includes("/summary=") || file.key.startsWith("summary=");
      const probeBytes =
        isLooseSummary && file.size < 1024 * 1024
          ? SMALL_FOOTER_PROBE_BYTES
          : defaultFooterProbeBytes(file.size);
      const probeT0 = telemetry ? secPerfNow() : 0;
      try {
        const { footer, fromCache } = await readSharedParquetFooter({
          fileKey: file.key,
          size: file.size,
          footerKey: footerId,
          readDerivedFile,
          writeDerivedFile,
          fetchRange: (start, end, sharedSignal) =>
            fetchLanes.run(
              "summary",
              async () => {
                if (callEpoch !== securityRollupEpoch) throw abortError();
                sharedSignal.throwIfAborted();
                try {
                  return await fetchRange(file, start, end, sharedSignal, "high");
                } catch (error) {
                  if (file.etag && !sharedSignal.aborted && callEpoch === securityRollupEpoch) {
                    evictCachedFooters(file.key);
                  }
                  throw error;
                }
              },
              sharedSignal,
            ),
          signal,
          canPersist: () => !signal.aborted && callEpoch === securityRollupEpoch,
          cacheInMemory: Boolean(file.etag),
          probeBytes,
        });
        if (telemetry) {
          recordSecInterval(fromCache ? telemetry.cacheIntervals : telemetry.fetchIntervals, probeT0, secPerfNow());
        }
        const layout = summaryLayout(footer.metadata);
        if (layout !== null) {
          for (const group of required) {
            if (!layout.some((rg) => rg.has(group))) {
              setLruEntry(decoded, cacheKey, null);
              missingKeys.push(file.key);
              return;
            }
          }
        }
      } catch (error) {
        signal.throwIfAborted();
        if (callEpoch !== securityRollupEpoch) throw abortError();
        if (error instanceof MissingCloudFileError) {
          missingKeys.push(file.key);
          return;
        }
        throw error;
      }
    }),
  );
  return missingKeys;
}

function decodeCached(
  source: Source,
  file: ManifestFile,
  spec: SummarySpec | null,
  signal: AbortSignal,
  callEpoch: number,
  telemetry?: SecurityTelemetryState,
): Promise<SecuritySummary | null> {
  signal.throwIfAborted();
  if (callEpoch !== securityRollupEpoch) {
    return Promise.reject(abortError());
  }
  const wholeThreshold = summaryWholeThreshold(spec);
  const canProject =
    Boolean(spec) &&
    Boolean(source.fetchRange) &&
    Boolean(source.readDerivedFile) &&
    Boolean(source.writeDerivedFile) &&
    file.size > wholeThreshold;
  const key = decodedSummaryCacheKey(source, file, spec);
  if (decoded.has(key)) {
    const hit = decoded.get(key)!;
    decoded.delete(key);
    decoded.set(key, hit);
    return Promise.resolve(hit);
  }
  return getOrLaunchSharedWork(inflightDecoded, key, signal, (sharedSignal) =>
    (canProject && spec
      ? (() => {
          const fetchT0 = telemetry ? secPerfNow() : 0;
          return readSummaryProjection(source, file, spec, sharedSignal).then(({ parts, cached }) => {
            if (telemetry) {
              recordSecInterval(cached ? telemetry.cacheIntervals : telemetry.fetchIntervals, fetchT0, secPerfNow());
            }
            sharedSignal.throwIfAborted();
            if (callEpoch !== securityRollupEpoch) throw abortError();
            const decodeT0 = telemetry ? secPerfNow() : 0;
            return decodeSecuritySummary(parts, spec).then((summary) => {
              if (telemetry) telemetry.decodeMs += secPerfNow() - decodeT0;
              return summary;
            });
          });
        })()
      : (() => {
          const fetchT0 = telemetry ? secPerfNow() : 0;
          return fetchWholeSummaryBytes(source, file, sharedSignal, callEpoch).then((bytes) => {
            if (telemetry) recordSecInterval(telemetry.fetchIntervals, fetchT0, secPerfNow());
            sharedSignal.throwIfAborted();
            if (callEpoch !== securityRollupEpoch) throw abortError();
            const decodeT0 = telemetry ? secPerfNow() : 0;
            return decodeSecuritySummary(bytes, spec ?? undefined).then((summary) => {
              if (telemetry) telemetry.decodeMs += secPerfNow() - decodeT0;
              return summary;
            });
          });
        })()
    ).then((summary) => {
      sharedSignal.throwIfAborted();
      if (callEpoch !== securityRollupEpoch) throw abortError();
      setLruEntry(decoded, key, summary);
      return summary;
    }),
  );
}

export type SecurityRollup = {
  files: { key: string; summary: SecuritySummary; covers?: readonly ManifestFile[] }[];
  dataFromMs: number;
  dataThroughMs: number;
  rawFiles?: readonly ManifestFile[];
};

const isDayBundle = (key: string) => key.includes("/day_bundle=");
const isHourBundle = (key: string) => key.includes("/hour_bundle=") && !key.includes("/open_bundle=");

/**
 * The v3 summaries that answer [fromMs, toMs) (see `planRollup`), decoded for
 * /security, or null when raw Parquet must answer.
 */
async function executeSecurityRollupQuery(
  source: Source,
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  controller: AbortController,
  callEpoch: number,
  manifest?: PrefetchedRollupManifest,
): Promise<SecurityRollup | null> {
  activeSecurityRollupControllers.add(controller);
  const telemetry = source.onRollupTelemetry ? createSecurityTelemetryState() : undefined;
  try {
    const from = new Date(fromMs).toISOString();
    const to = new Date(toMs).toISOString();
    const manifestT0 = telemetry ? secPerfNow() : 0;
    const { raw, summaries } = manifest
      ? { raw: manifest.raw, summaries: manifest.summaries }
      : await fetchSecurityManifestShared(
          source,
          from,
          to,
          controller.signal,
          callEpoch,
        );
    if (telemetry && !manifest) telemetry.planMs += secPerfNow() - manifestT0;
    controller.signal.throwIfAborted();
    if (callEpoch !== securityRollupEpoch) throw abortError();
    if (!raw.complete || !summaries.complete) {
      warnSecurityFallback("manifest_incomplete", `raw=${raw.complete},summaries=${summaries.complete}`);
      if (telemetry && telemetry.rejectedCount === 0) noteSecurityFallback(telemetry);
      return null;
    }
    const assertActive = () => {
      controller.signal.throwIfAborted();
      if (callEpoch !== securityRollupEpoch) throw abortError();
    };
    const missing = new Set<string>();
    for (;;) {
      const usable = summaries.files.filter((file) => !missing.has(file.key));
      const planT0 = telemetry ? secPerfNow() : 0;
      const plan = planSummaryFirstRollup([...raw.files], usable, fromMs, toMs, { residualBytes: SECURITY_RESIDUAL_MAX_BYTES });
      if (telemetry) telemetry.planMs += secPerfNow() - planT0;
      if (!plan) {
        const unbounded = planSummaryFirstRollup([...raw.files], usable, fromMs, toMs, {
          residualBytes: Number.MAX_SAFE_INTEGER,
        });
        const unboundedBytes = unbounded?.residual?.reduce((sum, file) => sum + (file.size >= 0 ? file.size : Infinity), 0) ?? 0;
        if (unbounded && unboundedBytes > SECURITY_RESIDUAL_MAX_BYTES) {
          warnSecurityFallback("residual_budget", `${unboundedBytes}>${SECURITY_RESIDUAL_MAX_BYTES}`);
        } else {
          warnSecurityFallback("plan_null");
        }
        if (telemetry && telemetry.rejectedCount === 0) noteSecurityFallback(telemetry);
        return null;
      }
      if (plan.files.length === 0) {
        warnSecurityFallback("plan_empty");
        if (telemetry && telemetry.rejectedCount === 0) noteSecurityFallback(telemetry);
        return null;
      }
      const unbundledCount = plan.files.filter(
        (use) => !isDayBundle(use.file.key) && !isHourBundle(use.file.key),
      ).length;
      const effectiveSpec =
        spec && spec.wholeBelowBytes === undefined && unbundledCount > 8
          ? { ...spec, wholeBelowBytes: 512 * 1024 }
          : spec;
      if (effectiveSpec?.requiredGroups?.size) {
        const preflightMissing = await preflightRequiredGroups(
          source,
          plan.files,
          effectiveSpec,
          controller.signal,
          callEpoch,
          telemetry,
        );
        assertActive();
        if (preflightMissing.length > 0) {
          warnSecurityFallback("decode_null", `${preflightMissing.length}/${plan.files.length}`);
          noteSecurityRejection(telemetry, "missing_parts", preflightMissing);
          if (telemetry) telemetry.replanCount += 1;
          for (const key of preflightMissing) missing.add(key);
          continue;
        }
      }
      let parts: (SecuritySummary | null)[];
      let residualParts: { key: string; summary: SecuritySummary }[];
      try {
        [parts, residualParts] = await Promise.all([
          Promise.all(
            plan.files.map((use) => decodeCached(source, use.file, effectiveSpec, controller.signal, callEpoch, telemetry)),
          ),
          readSecurityResidual(
            source,
            plan.residual ?? [],
            fromMs,
            toMs,
            spec,
            controller.signal,
            assertActive,
            plan.residualWindows,
          ),
        ]);
      } catch (error) {
        assertActive();
        if (!(error instanceof MissingCloudFileError) || missing.has(error.key)
          || !plan.files.some((use) => use.file.key === error.key)) throw error;
        console.warn(`fla: summary ${error.key} is listed but missing; planning without it`);
        noteSecurityRejection(telemetry, "missing_parts", [error.key]);
        if (telemetry) telemetry.replanCount += 1;
        missing.add(error.key);
        continue;
      }
      assertActive();
      const nullKeys = plan.files.filter((_, i) => parts[i] === null).map((use) => use.file.key);
      if (nullKeys.length > 0) {
        warnSecurityFallback("decode_null", `${nullKeys.length}/${parts.length}`);
        noteSecurityRejection(telemetry, "missing_parts", nullKeys);
        if (telemetry) telemetry.replanCount += 1;
        for (const key of nullKeys) missing.add(key);
        continue;
      }
      return {
        files: [
          ...plan.files.map((use, i) => ({ key: use.file.key, summary: parts[i]!, covers: use.covers })),
          ...residualParts,
        ],
        dataFromMs: plan.dataFromMs,
        dataThroughMs: plan.dataThroughMs,
        rawFiles: raw.files,
      };
    }
  } finally {
    if (telemetry && !controller.signal.aborted) {
      emitSecurityTelemetry(source, telemetry);
    }
    activeSecurityRollupControllers.delete(controller);
  }
}

function findInflightQuery(key: string, callEpoch: number, spec: SummarySpec | null): InflightSecurityQuery | undefined {
  const list = inflightSecurityQueries.get(key);
  if (!list) return undefined;
  return list.find(
    (entry) => entry.callEpoch === callEpoch && !entry.settled && !entry.controller.signal.aborted && specCovers(entry.spec, spec),
  );
}

function launchSharedQuery(
  key: string,
  source: Source,
  fromMs: number,
  toMs: number,
  spec: SummarySpec | null,
  callEpoch: number,
  manifest?: PrefetchedRollupManifest,
): InflightSecurityQuery {
  const controller = new AbortController();
  const created: InflightSecurityQuery = {
    callEpoch,
    spec,
    controller,
    waiters: 0,
    settled: false,
    promise: undefined as unknown as Promise<SecurityRollup | null>,
  };
  created.promise = executeSecurityRollupQuery(source, fromMs, toMs, spec, controller, callEpoch, manifest).finally(() => {
    created.settled = true;
    const list = inflightSecurityQueries.get(key);
    if (!list) return;
    const next = list.filter((entry) => entry !== created);
    if (next.length === 0) inflightSecurityQueries.delete(key);
    else inflightSecurityQueries.set(key, next);
  });
  const list = inflightSecurityQueries.get(key) ?? [];
  list.push(created);
  inflightSecurityQueries.set(key, list);
  return created;
}

function flushPendingSecurityBatch(key: string, batch: PendingSecurityBatch): void {
  if (pendingSecurityBatches.get(key) !== batch) return;
  pendingSecurityBatches.delete(key);
  const active = batch.waiters.filter((waiter) => {
    waiter.cleanupAbort?.();
    return !waiter.cancelled && !waiter.signal?.aborted;
  });
  if (active.length === 0) return;
  if (batch.callEpoch !== securityRollupEpoch) {
    const err = abortError();
    active.forEach((waiter) => waiter.reject(err));
    return;
  }
  const mergedSpec = mergeSummarySpecs(active.map((waiter) => waiter.spec));
  const shared =
    findInflightQuery(key, batch.callEpoch, mergedSpec) ??
    launchSharedQuery(key, batch.source, batch.fromMs, batch.toMs, mergedSpec, batch.callEpoch, batch.manifest);
  for (const waiter of active) {
    joinSharedWork(shared, waiter.signal).then(waiter.resolve, waiter.reject);
  }
}

export async function querySecurityRollup(
  source: Source,
  range: { fromMs: number; toMs: number; signal?: AbortSignal; spec?: SummarySpec | null; manifest?: PrefetchedRollupManifest },
): Promise<SecurityRollup | null> {
  const { fromMs, toMs, signal, spec = securitySummarySpec(SECURITY_ROLLUP_SECTIONS), manifest } = range;
  signal?.throwIfAborted();
  const callEpoch = securityRollupEpoch;
  const key = `${callEpoch}\0${source.cacheScope ?? ""}\0${fromMs}\0${toMs}`;
  const existing = findInflightQuery(key, callEpoch, spec);
  if (existing) {
    const waitStart = source.onRollupTelemetry ? secPerfNow() : 0;
    const joined = joinSharedWork(existing, signal);
    if (!source.onRollupTelemetry) return joined;
    return joined.then((result) => {
      if (!signal?.aborted) {
        source.onRollupTelemetry?.({
          planMs: 0,
          cacheLookupMs: 0,
          fetchWaitMs: roundSecMs(secPerfNow() - waitStart),
          decodeMs: 0,
          mergeMs: 0,
          replanCount: 0,
          rejectedCount: 0,
          rejectedReason: null,
        });
      }
      return result;
    });
  }
  let batch = pendingSecurityBatches.get(key);
  if (!batch) {
    batch = { callEpoch, source, fromMs, toMs, ...(manifest ? { manifest } : {}), waiters: [] };
    pendingSecurityBatches.set(key, batch);
    queueMicrotask(() => flushPendingSecurityBatch(key, batch!));
  } else if (manifest && !batch.manifest) {
    batch.manifest = manifest;
  }
  return new Promise((resolve, reject) => {
    const waiter: PendingSecurityBatch["waiters"][number] = {
      spec,
      cancelled: false,
      signal,
      resolve,
      reject,
    };
    if (signal) {
      const onAbort = () => {
        if (waiter.cancelled) return;
        waiter.cancelled = true;
        reject(signal.reason ?? abortError());
      };
      signal.addEventListener("abort", onAbort, { once: true });
      waiter.cleanupAbort = () => signal.removeEventListener("abort", onAbort);
    }
    batch!.waiters.push(waiter);
  });
}

const byCountThenValue = ([a, x]: [string, number], [b, y]: [string, number]) =>
  y - x || (a < b ? -1 : a > b ? 1 : 0);

function sumFields(rollup: SecurityRollup, field: string): Map<string, number> {
  const out = new Map<string, number>();
  for (const { summary } of rollup.files) {
    for (const [value, count] of summary.fields.get(field) ?? []) out.set(value, (out.get(value) ?? 0) + count);
  }
  return out;
}

const fieldCut = (rollup: SecurityRollup, field: string) =>
  rollup.files.some(({ summary }) => summary.totals.get(field)?.truncated === true);

/** Buckets in the raw `ORDER BY MIN(value)` order, keeping the non-empty ones. */
function orderedBuckets(
  totals: Map<string, number>,
  bounds: ReadonlyArray<readonly [number, string]>,
  last: string,
): SecurityBucketItem[] {
  return [...bounds.map(([, label]) => label), last]
    .filter((label) => totals.has(label))
    .map((label) => ({ bucket: label, count: totals.get(label)! }));
}

function binTotals(rollup: SecurityRollup, field: string): Map<string, number> {
  const out = new Map<string, number>();
  for (const { summary } of rollup.files) {
    for (const [value, byBucket] of summary.bins.get(field) ?? []) {
      for (const n of byBucket.values()) out.set(value, (out.get(value) ?? 0) + n);
    }
  }
  return out;
}

/**
 * `buildSecurityConnReuseDistSql` over the `bins/conn_reuse` buckets (or, for
 * legacy summaries written before `conn_reuse` bins existed, `all_fields`
 * `conn_requests`: `TRY_CAST(... AS BIGINT) > 0`). Null for a legacy value
 * other than a plain integer or '', whose cast is left to DuckDB.
 */
function connReuseDist(rollup: SecurityRollup): { items: SecurityBucketItem[]; lowerBound: boolean } | null {
  const totals = new Map<string, number>();
  let lowerBound = false;
  for (const { summary } of rollup.files) {
    if (summary.groups.has("bins/conn_reuse")) {
      for (const [label, byBucket] of summary.bins.get("conn_reuse") ?? []) {
        for (const n of byBucket.values()) totals.set(label, (totals.get(label) ?? 0) + n);
      }
      if (summary.binsCut.has("conn_reuse")) lowerBound = true;
      continue;
    }
    for (const [value, count] of summary.fields.get("conn_requests") ?? []) {
      if (value === "") continue;
      if (!/^-?\d{1,15}$/.test(value)) return null;
      const c = Number(value);
      if (c <= 0) continue;
      const label = bucketOf(c, SECURITY_CONN_REUSE_BUCKETS, SECURITY_CONN_REUSE_LAST);
      totals.set(label, (totals.get(label) ?? 0) + count);
    }
    if (summary.totals.get("conn_requests")?.truncated === true) lowerBound = true;
  }
  return {
    items: orderedBuckets(totals, SECURITY_CONN_REUSE_BUCKETS, SECURITY_CONN_REUSE_LAST),
    lowerBound,
  };
}

/**
 * `buildSecurityIpv6AdoptionSql` per UTC hour, or per UTC day once a day bundle
 * answers part of the range, since it counts IPv6 requests for its whole day.
 * Null when a summary's requests span more than one such step (rows routed to a
 * window of another hour), since its `all_fields` can't be split.
 */
function ipv6Adoption(rollup: SecurityRollup): { time: string; pct: number }[] | null {
  const stepMs = rollup.files.some(({ key }) => isDayBundle(key)) ? DAY_MS : HOUR_MS;
  const steps = new Map<number, { v6: number; total: number }>();
  for (const { summary } of rollup.files) {
    if (summary.requests === 0) continue;
    if (summary.totals.get("is_ipv6")?.truncated) return null;
    const step = summary.minutes.length ? Math.floor(summary.minutes[0] / stepMs) * stepMs : null;
    if (step === null || summary.minutes.some((m) => Math.floor(m / stepMs) * stepMs !== step)) return null;
    const into = steps.get(step) ?? { v6: 0, total: 0 };
    for (const [value, count] of summary.fields.get("is_ipv6") ?? []) {
      const flag = value.toLowerCase();
      if (IPV6_TRUE.has(flag)) into.v6 += count;
      else if (!IPV6_FALSE.has(flag)) continue;
      into.total += count;
    }
    if (into.total > 0) steps.set(step, into);
  }
  return [...steps]
    .sort(([a], [b]) => a - b)
    .map(([step, { v6, total }]) => ({ time: new Date(step).toISOString(), pct: roundTo((v6 * 100) / total, 2) }));
}

/**
 * `buildSecurityVerifiedBotsTsSql` from the `verified_bot` bins, or null when
 * the bucket isn't a whole number of the summaries' steps or doesn't tile a
 * day (DuckDB's `time_bucket` counts from 2000-01-03, a day boundary).
 */
function verifiedBotsTs(rollup: SecurityRollup, bucketSeconds: unknown) {
  const requested = bucketSeconds == null ? 300 : Number(bucketSeconds);
  const seconds = Math.max(60, Math.trunc(Number.isFinite(requested) ? requested : 300));
  const stepMs = rollup.files.some(({ key }) => isDayBundle(key)) ? HOUR_MS : FIVE_MINUTES_MS;
  const width = seconds * 1000;
  if (width % stepMs !== 0 || 86_400 % seconds !== 0) return null;
  const counts = new Map<string, number>();
  for (const { summary } of rollup.files) {
    for (const [bot, byBucket] of summary.bins.get("verified_bot") ?? []) {
      for (const [t, n] of byBucket) {
        const key = JSON.stringify([Math.floor(t / width) * width, bot]);
        counts.set(key, (counts.get(key) ?? 0) + n);
      }
    }
  }
  return [...counts]
    .map(([key, count]) => {
      const [t, bot] = JSON.parse(key) as [number, string];
      return { t, bot_type: bot, count };
    })
    .sort((a, b) => a.t - b.t || (a.bot_type < b.bot_type ? -1 : a.bot_type > b.bot_type ? 1 : 0))
    .map(({ t, bot_type, count }) => ({ time: new Date(t).toISOString(), bot_type, count }));
}

const byValue = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
const everyGroup = (rollup: SecurityRollup, group: string) =>
  rollup.files.every(({ summary }) => summary.groups.has(group));
const groupCut = (rollup: SecurityRollup, group: string) =>
  rollup.files.some(({ summary }) => summary.groupsCut.has(group));

function securityMinSampleProb(rollup: SecurityRollup): number | undefined {
  let min: number | undefined;
  for (const { summary } of rollup.files) {
    const p = summary.minSampleProb;
    if (p !== undefined && Number.isFinite(p) && p > 0 && p < 1) {
      min = min === undefined ? p : Math.min(min, p);
    }
  }
  return min;
}

function mergedBotUa(rollup: SecurityRollup) {
  const out = new Map<string, { bytes: number; requests: number; withIp: number }>();
  for (const { summary } of rollup.files) {
    for (const [ua, t] of summary.botUa) {
      const into = out.get(ua) ?? { bytes: 0, requests: 0, withIp: 0 };
      into.bytes += t.bytes;
      into.requests += t.requests;
      into.withIp += t.withIp;
      out.set(ua, into);
    }
  }
  return out;
}

function topIpsHeader(rollup: SecurityRollup, maskIps: boolean) {
  const max = new Map<string, number>();
  for (const { summary } of rollup.files) {
    for (const [ip, h] of summary.headerIp) max.set(ip, Math.max(max.get(ip) ?? -Infinity, h));
  }
  return [...max]
    .sort(([a, x], [b, y]) => y - x || byValue(a, b))
    .slice(0, 10)
    .map(([ip, max_header]) => ({ ip: maskIpValue(ip, maskIps), max_header }));
}

// DEBT(P4-1): Cloud summary wellknown_bots leaves rDNS verified and impersonator counts at 0 without a browser rDNS cache.
async function wellknownBots(botUa: ReturnType<typeof mergedBotUa>, preloadedBots?: readonly WellKnownBot[]) {
  const all = preloadedBots ?? (await loadWellKnownBots());
  const matched = [...botUa]
    .sort(([a, x], [b, y]) => y.requests - x.requests || byValue(a, b))
    .slice(0, WELLKNOWN_UA_CANDIDATES)
    .filter(([ua]) => matchWellKnownBots(all, ua).length > 0)
    .slice(0, WELLKNOWN_UA_MATCHES);
  return summarizeWellKnownBotRows(
    matched.filter(([, t]) => t.withIp > 0).map(([ua, t]) => [ua, "ip", t.withIp] as const),
    all,
  );
}

/**
 * `buildSecurityBotEfficiencySql`: the top user agents by bytes with the site's
 * bytes, and each referral stem's distinct referring IPs from the merged
 * `_ref_stem` sketches (stems kept without one are left out).
 */
function botEfficiency(
  rollup: SecurityRollup,
  botUa: ReturnType<typeof mergedBotUa>,
  preloadedBots?: readonly WellKnownBot[],
) {
  const tagged: [string, string, number, number][] = [];
  const uas = [...botUa]
    .sort(([a, x], [b, y]) => y.bytes - x.bytes || y.requests - x.requests || byValue(a, b))
    .slice(0, BOT_EFFICIENCY_UA_LIMIT);
  if (uas.length) {
    const site = rollup.files.reduce(
      (acc, { summary }) => [acc[0] + summary.requests, acc[1] + summary.bandwidth],
      [0, 0],
    );
    tagged.push(["site", "", site[0], site[1]]);
  }
  for (const [ua, t] of uas) tagged.push(["ua", ua, t.requests, t.bytes]);
  const stems = new Map<string, Hll>();
  for (const { summary } of rollup.files) {
    for (const [stem, sketch] of summary.ipSketches.get(REF_STEM) ?? []) {
      if (stem === "") continue;
      const into = stems.get(stem) ?? new Hll();
      into.merge(sketch);
      stems.set(stem, into);
    }
  }
  const refs = [...stems].map(([stem, sketch]) => [stem, sketch.count()] as const).filter(([, n]) => n > 0);
  refs.sort(([a, x], [b, y]) => y - x || byValue(a, b));
  for (const [stem, n] of refs) tagged.push(["ref", stem, n, 0]);
  return summarizeBotEfficiencyRows(tagged, preloadedBots);
}

/** The union of the files' `proxy` samples in sample-key order, and whether it holds every RTT row. */
function proxySample(rollup: SecurityRollup) {
  const rows = new Map<string, Record<string, unknown>>();
  for (const { summary } of rollup.files) for (const [key, row] of summary.proxy) rows.set(key, row);
  const keys = [...rows.keys()].sort(byValue);
  const exact = !groupCut(rollup, "proxy/sample") && keys.length <= PROXY_ROW_LIMIT;
  return { rows: keys.slice(0, PROXY_ROW_LIMIT).map((key) => rows.get(key)!), exact };
}

type StatusSliceResult = {
  rollup: SecurityRollup;
  failing: Array<{ idx: number; entry: SecurityRollup["files"][number]; reason: string }>;
};

function statusSliceRollup(
  rollup: SecurityRollup,
  statusValue: string,
  sections: ReadonlySet<SecuritySectionName>,
): StatusSliceResult {
  let needSlice = false;
  const requiredSecFields = new Set<string>();
  for (const section of sections) {
    if (SLICE_FIELD_BY_SECTION[section]) needSlice = true;
    const secFields = FILTERED_SEC_FIELDS_BY_SECTION[section];
    if (secFields) {
      for (const field of secFields) requiredSecFields.add(field);
    }
  }
  const files: SecurityRollup["files"] = [];
  const failing: StatusSliceResult["failing"] = [];
  for (let idx = 0; idx < rollup.files.length; idx++) {
    const entry = rollup.files[idx];
    const s = entry.summary;
    const pivot = s.slices?.get("status");
    // A truncated pivot cannot prove whether a slice value was dropped in any merged source.
    if (needSlice && (!pivot || pivot.truncated)) {
      failing.push({ idx, entry, reason: pivot ? "status_pivot_truncated" : "status_pivot_missing" });
      files.push(entry);
      continue;
    }
    let badFieldReason: string | null = null;
    for (const field of requiredSecFields) {
      const groupKey = `filtered_sec/${field}`;
      if (!s.groups.has(groupKey)) {
        badFieldReason = "filtered_sec_missing";
        break;
      }
      if (FILTERED_SEC_NO_OVERFLOW.has(field) && s.groupsCut.has(groupKey)) {
        badFieldReason = "filtered_sec_cut";
        break;
      }
    }
    if (badFieldReason) {
      failing.push({ idx, entry, reason: badFieldReason });
      files.push(entry);
      continue;
    }
    const slice = needSlice ? pivot?.values.get(statusValue) : undefined;
    const fs = s.filteredSec;
    const bins = new Map<string, Map<string, Map<number, number>>>();
    const groups = new Set<string>();
    const groupsCut = new Set<string>();
    if (sections.has("req_size_dist")) {
      const reqBins = fs?.reqHeaderBins.get(statusValue);
      if (reqBins && reqBins.size > 0) {
        bins.set(
          "req_header_size",
          new Map([...reqBins].map(([label, n]) => [label, new Map([[0, n]])])),
        );
      }
      groups.add("bins/req_header_size");
    }
    if (sections.has("conn_reuse_dist")) {
      const crBins = fs?.connReuseBins.get(statusValue);
      if (crBins && crBins.size > 0) {
        bins.set(
          "conn_reuse",
          new Map([...crBins].map(([label, n]) => [label, new Map([[0, n]])])),
        );
      }
      groups.add("bins/conn_reuse");
    }
    if (sections.has("top_ips_header")) {
      groups.add("header_ip/ip");
    }
    if (sections.has("wellknown_bots") || sections.has("bot_efficiency")) {
      groups.add("bot_ua/ua");
      if (s.groupsCut.has("filtered_sec/status:bot_ua")) groupsCut.add("bot_ua/ua");
    }
    const ipSketches = new Map<string, Map<string, Hll>>();
    const ipCoverage = new Map<string, boolean>();
    if (sections.has("tls_fingerprints")) {
      ipSketches.set(TLS, fs?.ipSketches.get(TLS)?.get(statusValue) ?? new Map());
      ipCoverage.set(TLS, true);
    }
    if (sections.has("tls_ciphers")) {
      ipSketches.set("tls_cipher", fs?.ipSketches.get("tls_cipher")?.get(statusValue) ?? new Map());
      ipCoverage.set("tls_cipher", true);
    }
    if (sections.has("bot_efficiency")) {
      ipSketches.set(REF_STEM, fs?.ipSketches.get(REF_STEM)?.get(statusValue) ?? new Map());
      groups.add("filtered_sec/status:ref_stem_ip");
    }
    const totals = new Map(slice?.totals ?? []);
    if (sections.has("bot_efficiency") && !totals.has(REF_STEM)) {
      totals.set(REF_STEM, { count: 0, truncated: false });
    }
    const ov = fs?.overview.get(statusValue);
    files.push({
      key: entry.key,
      covers: entry.covers,
      summary: {
        ...s,
        requests: needSlice ? (slice?.requests ?? 0) : (ov?.requests ?? 0),
        minutes: slice?.minutes ?? [],
        bins,
        binsCut: new Set(),
        fields: slice?.fields ?? new Map(),
        totals,
        ipSketches,
        ipCoverage,
        groups,
        groupsCut,
        bandwidth: ov?.bandwidth ?? 0,
        headerIp: fs?.headerIp.get(statusValue) ?? new Map(),
        botUa: fs?.botUa.get(statusValue) ?? new Map(),
      },
    });
  }
  return { rollup: { ...rollup, files }, failing };
}

/**
 * The requested /security sections from decoded summaries, shaped like
 * `executeSecurityAggregates`, or null when one can't be answered exactly
 * (see each section). Counts are exact unless the summaries cut the field to
 * its top K (`lower_bound`); fingerprint IP counts merge HLL sketches
 * (`approximate`).
 */
export async function securityAggregatesFromRollup(
  rollup: SecurityRollup,
  body: SecurityRollupBody,
  rawTlsFallback?: (truncated: SecurityRollup["files"], statusFilter: string | null) => Promise<number | null>,
  rawBreakdownFallback?: (
    requests: readonly { entry: SecurityRollup["files"][number]; fields: readonly string[] }[],
    statusFilter: string | null,
  ) => Promise<Map<number, RawBreakdownRecovery> | null>,
  rawStatusSliceFallback?: (
    entries: SecurityRollup["files"],
    statusValue: string,
    sections: ReadonlySet<SecuritySectionName>,
  ) => Promise<Map<number, SecurityRollup["files"][number]> | null>,
  onFallback?: (gate: string, keys?: readonly string[], recovered?: boolean) => void,
): Promise<(SecurityAggregatesResponse & { rollup: NetworkRollupMeta; sampling?: { weighted: true; min_sample_prob: number } }) | null> {
  const reportFallback = (gate: string, info?: string, keys?: readonly string[], recovered?: boolean) => {
    warnSecurityFallback(gate, info);
    onFallback?.(gate, keys, recovered);
  };
  const sections = expandSecuritySections(body.sections);
  const statusFilter = statusPivotFilter(body);
  if (hasFilterValues(body.filters, body.custom_filters)) {
    if (statusFilter === null) {
      reportFallback("unsupported_filter");
      return null;
    }
    if ([...sections].some((section) => !STATUS_PIVOT_SECTIONS.has(section))) {
      reportFallback("status_pivot_section");
      return null;
    }
  }
  // Raw prefers a custom `client_ip` over `ip` and `proxy_type` over `p_type`; summaries hold only the latter.
  const rowSections = ["top_ips_header", "wellknown_bots", "bot_efficiency", "proxies"] as const;
  const hasCustomFieldIn = (target: SecurityRollup, field: string) =>
    target.files.some(({ summary }) => summary.totals.has(field));
  let dataRollup: SecurityRollup;
  if (statusFilter === null) {
    dataRollup = rollup;
  } else {
    const sliced = statusSliceRollup(rollup, statusFilter, sections);
    if (sliced.failing.length > 0) {
      const failingKeys = sliced.failing.map((f) => f.entry.key);
      const reasons = [...new Set(sliced.failing.map((f) => f.reason))].join(",");
      if (rowSections.some((section) => sections.has(section)) && hasCustomFieldIn(rollup, "client_ip")) {
        reportFallback("custom_field:client_ip", undefined, failingKeys);
        return null;
      }
      if (sections.has("proxy_dist") && hasCustomFieldIn(rollup, "proxy_type")) {
        reportFallback("custom_field:proxy_type", undefined, failingKeys);
        return null;
      }
      if (!rawStatusSliceFallback) {
        reportFallback("status_slice", `${sliced.failing.length}/${rollup.files.length}:${reasons}`, failingKeys);
        return null;
      }
      reportFallback("status_slice", `${sliced.failing.length}/${rollup.files.length}:${reasons}`, failingKeys, true);
      const recovered = await rawStatusSliceFallback(
        sliced.failing.map((f) => f.entry),
        statusFilter,
        sections,
      );
      if (!recovered) return null;
      const patchedFiles = sliced.rollup.files.slice();
      for (let reqIdx = 0; reqIdx < sliced.failing.length; reqIdx++) {
        const patch = recovered.get(reqIdx);
        if (!patch) return null;
        patchedFiles[sliced.failing[reqIdx].idx] = patch;
      }
      dataRollup = { ...sliced.rollup, files: patchedFiles };
    } else {
      dataRollup = sliced.rollup;
    }
  }
  const hasCustomField = (field: string) =>
    hasCustomFieldIn(rollup, field) || hasCustomFieldIn(dataRollup, field);
  const effectiveTlsFallback = rawTlsFallback;
  const effectiveBreakdownFallback = rawBreakdownFallback;
  const out: SecurityAggregatesResponse = {
    rdns_verification_available: false,
  };
  const approximate: string[] = [];
  const lowerBound: string[] = [];
  const requests = dataRollup.files.reduce((n, { summary }) => n + summary.requests, 0);
  const maskIps = Boolean(body.mask_ips);
  if (rowSections.some((section) => sections.has(section)) && hasCustomField("client_ip")) {
    reportFallback("custom_field:client_ip");
    return null;
  }

  const makeBreakdownHelpers = (activeRollup: SecurityRollup, approx: string[], lb: string[]) => ({
    hasCustomField,
    sumField: (field: string) => sumFields(activeRollup, field),
    fieldCut: (field: string) => fieldCut(activeRollup, field),
    approximate: approx,
    lowerBound: lb,
  });

  const breakdownOut = out as Record<string, unknown>;
  const activeBreakdownSpecs = Object.values(SECURITY_DIMENSION_BREAKDOWNS).filter((spec) =>
    sections.has(spec.section),
  );
  const failedSpecs: Array<{
    spec: CloudDimensionBreakdownSpec<SecuritySectionName, unknown>;
    reason: string;
  }> = [];
  for (const spec of activeBreakdownSpecs) {
    const typedSpec = spec as CloudDimensionBreakdownSpec<SecuritySectionName, unknown>;
    const specApprox: string[] = [];
    const specLowerBound: string[] = [];
    const rows = dimensionBreakdownFromRollup(
      typedSpec,
      dataRollup.files,
      makeBreakdownHelpers(dataRollup, specApprox, specLowerBound),
    );
    if (rows === null) {
      if (typedSpec.rejectOnCustomClientIp && hasCustomField("client_ip")) {
        reportFallback(`breakdown:${typedSpec.section}`, "client_ip");
        return null;
      }
      const missingEmpty =
        typedSpec.includeSharePct &&
        dataRollup.files.some(({ summary }) => {
          const total = summary.totals.get(typedSpec.field);
          return Boolean(total && summary.fields.get(typedSpec.field)?.get("") === undefined && total.truncated);
        });
      const reason = missingEmpty ? "empty_truncated" : "ip_coverage";
      if (!effectiveBreakdownFallback) {
        reportFallback(`breakdown:${typedSpec.section}`, reason);
        return null;
      }
      failedSpecs.push({ spec: typedSpec, reason });
      continue;
    }
    approximate.push(...specApprox);
    lowerBound.push(...specLowerBound);
    breakdownOut[typedSpec.section] = rows;
  }

  if (failedSpecs.length > 0) {
    const fieldsByEntryIdx = new Map<number, Set<string>>();
    const markEntryField = (idx: number, field: string) => {
      let set = fieldsByEntryIdx.get(idx);
      if (!set) {
        set = new Set();
        fieldsByEntryIdx.set(idx, set);
      }
      set.add(field);
    };
    for (const { spec } of failedSpecs) {
      for (let i = 0; i < dataRollup.files.length; i++) {
        const { summary } = dataRollup.files[i];
        const total = summary.totals.get(spec.field);
        const missingEmpty =
          spec.includeSharePct &&
          Boolean(total && summary.fields.get(spec.field)?.get("") === undefined && total.truncated);
        const missingIp =
          spec.includeUniqIp &&
          (total?.count ?? 0) > 0 &&
          (summary.fields.get(spec.field)?.size ?? 0) > 0 &&
          summary.ipCoverage?.get(spec.field) !== true;
        if (missingEmpty || missingIp) markEntryField(i, spec.field);
      }
    }
    const currentRollup = dataRollup;
    const recoveryIndices = [...fieldsByEntryIdx.keys()].sort((a, b) => a - b);
    const recoveryKeys = recoveryIndices.map((idx) => currentRollup.files[idx].key);
    const recoveryRequests = recoveryIndices.map((idx) => ({
      entry: currentRollup.files[idx],
      fields: [...fieldsByEntryIdx.get(idx)!],
    }));
    const recovered =
      recoveryRequests.length > 0
        ? await effectiveBreakdownFallback!(recoveryRequests, statusFilter)
        : null;
    if (!recovered) {
      for (const { spec, reason } of failedSpecs) {
        reportFallback(`breakdown:${spec.section}`, reason, recoveryKeys);
      }
      return null;
    }
    const patchedFiles = dataRollup.files.slice();
    for (let reqIdx = 0; reqIdx < recoveryIndices.length; reqIdx++) {
      const entryIdx = recoveryIndices[reqIdx];
      const patch = recovered.get(reqIdx);
      if (!patch) continue;
      const orig = patchedFiles[entryIdx];
      const fields = new Map(orig.summary.fields);
      const totals = new Map(orig.summary.totals);
      const ipSketches = new Map(orig.summary.ipSketches);
      const ipCoverage = new Map(orig.summary.ipCoverage ?? []);
      for (const [field, counts] of patch.fields) fields.set(field, counts);
      for (const [field, total] of patch.totals) totals.set(field, total);
      for (const [field, sketches] of patch.ipSketches) ipSketches.set(field, sketches);
      for (const [field, covered] of patch.ipCoverage) ipCoverage.set(field, covered);
      patchedFiles[entryIdx] = {
        ...orig,
        summary: { ...orig.summary, fields, totals, ipSketches, ipCoverage },
      };
    }
    dataRollup = { ...dataRollup, files: patchedFiles };
    for (const { spec, reason } of failedSpecs) {
      const specApprox: string[] = [];
      const specLowerBound: string[] = [];
      const rows = dimensionBreakdownFromRollup(
        spec,
        dataRollup.files,
        makeBreakdownHelpers(dataRollup, specApprox, specLowerBound),
      );
      if (rows === null) {
        reportFallback(`breakdown:${spec.section}`, reason, recoveryKeys);
        return null;
      }
      approximate.push(...specApprox);
      lowerBound.push(...specLowerBound);
      breakdownOut[spec.section] = rows;
    }
  }

  if (sections.has("fingerprint_coverage")) {
    let populated = 0;
    const truncatedEntries: SecurityRollup["files"] = [];
    for (const entry of dataRollup.files) {
      const total = entry.summary.totals.get(TLS);
      if (!total) continue;
      const empty = entry.summary.fields.get(TLS)?.get("");
      // A cut field may have dropped '' with the other rare values.
      if (empty === undefined && total.truncated) {
        truncatedEntries.push(entry);
        continue;
      }
      populated += total.count - (empty ?? 0);
    }
    if (truncatedEntries.length > 0) {
      const recovered = await effectiveTlsFallback?.(truncatedEntries, statusFilter);
      if (recovered === null || recovered === undefined) {
        reportFallback("tls_populated", undefined, truncatedEntries.map((entry) => entry.key));
        return null;
      }
      populated += recovered;
    }
    out.fingerprint_coverage = { tls_ciphers_sha: requests > 0 ? populated / requests : 0.0 };
  }

  if (sections.has("req_size_dist")) {
    out.req_size_dist = orderedBuckets(binTotals(dataRollup, "req_header_size"), SECURITY_REQ_HEADER_BUCKETS, SECURITY_REQ_HEADER_LAST);
    if (dataRollup.files.some(({ summary }) => summary.binsCut.has("req_header_size"))) lowerBound.push("req_size_dist");
  }

  if (sections.has("conn_reuse_dist")) {
    const dist = connReuseDist(dataRollup);
    if (!dist) {
      reportFallback("conn_reuse");
      return null;
    }
    out.conn_reuse_dist = dist.items;
    if (dist.lowerBound) lowerBound.push("conn_reuse_dist");
  }

  if (sections.has("ipv6_adoption")) {
    const points = ipv6Adoption(dataRollup);
    if (!points) {
      reportFallback("ipv6");
      return null;
    }
    out.ipv6_adoption = points;
  }

  if (sections.has("proxy_dist")) {
    if (hasCustomField("proxy_type")) {
      reportFallback("custom_field:proxy_type");
      return null;
    }
    const merged = new Map<string, number>();
    for (const [rawType, count] of sumFields(dataRollup, "p_type")) {
      if (rawType === "") continue;
      const decoded = decodeProxyType(rawType);
      merged.set(decoded, (merged.get(decoded) ?? 0) + count);
    }
    out.proxy_dist = [...merged.entries()]
      .sort(byCountThenValue)
      .map(([type, count]) => ({ type, count }));
    if (fieldCut(dataRollup, "p_type")) lowerBound.push("proxy_dist");
  }

  if (sections.has("verified_bots_ts")) {
    const points = verifiedBotsTs(dataRollup, body.bucket_seconds);
    if (!points) {
      reportFallback("verified_bots");
      return null;
    }
    out.verified_bots_ts = points;
    if (dataRollup.files.some(({ summary }) => summary.binsCut.has("verified_bot"))) lowerBound.push("verified_bots_ts");
  }

  // The top 10 are exact even when a file kept only its top IPs: an IP in the
  // overall top 10 is in the top of the file holding its largest header.
  if (sections.has("top_ips_header")) {
    if (!everyGroup(dataRollup, "header_ip/ip")) {
      reportFallback("header_ip");
      return null;
    }
    out.top_ips_header = topIpsHeader(dataRollup, maskIps);
  }

  const needsUa = sections.has("wellknown_bots") || sections.has("bot_efficiency");
  if (needsUa && !everyGroup(dataRollup, "bot_ua/ua")) {
    reportFallback("bot_ua");
    return null;
  }
  const botUa = needsUa ? mergedBotUa(dataRollup) : new Map();
  const uaCut = groupCut(dataRollup, "bot_ua/ua");
  let botsPromise: Promise<WellKnownBot[]> | undefined;
  const getBots = () => (botsPromise ??= loadWellKnownBots());

  if (sections.has("wellknown_bots")) {
    out.wellknown_bots = await wellknownBots(botUa, await getBots());
    if (uaCut) lowerBound.push("wellknown_bots");
  }

  if (sections.has("bot_efficiency")) {
    if (!dataRollup.files.every(({ summary }) => summary.totals.has(REF_STEM))) {
      reportFallback("ref_stem");
      return null;
    }
    out.bot_efficiency = await botEfficiency(dataRollup, botUa, await getBots());
    approximate.push("bot_efficiency.referrals");
    if (uaCut) lowerBound.push("bot_efficiency");
  }

  if (sections.has("top_bots")) {
    const top = [...sumFields(dataRollup, "ua")].filter(([ua]) => ua !== "").sort(byCountThenValue)
      .slice(0, BOT_UA_CLASSIFY_LIMIT);
    out.bots = classifyUserAgentCountsSync(top, 10, await getBots()).top;
    out.ngwaf_bots = [];
    if (fieldCut(dataRollup, "ua")) lowerBound.push("top_bots");
  }

  if (sections.has("proxies")) {
    if (!everyGroup(dataRollup, "proxy/sample")) {
      reportFallback("proxy_sample:missing_group");
      return null;
    }
    const { rows, exact } = proxySample(dataRollup);
    if (!exact) {
      if (sections.size === 1) {
        reportFallback("proxy_sample:truncated");
        return null;
      }
      approximate.push("proxies");
    }
    Object.assign(out, shapeSecurityProxiesFromRawRows(rows, maskIps));
  }

  const minSampleProb = securityMinSampleProb(dataRollup);
  return {
    ...out,
    ...(minSampleProb !== undefined ? { _approx: true } : {}),
    ...samplingMeta(minSampleProb),
    rollup: {
      data_from: new Date(parseEpochMs(body.start_time ?? undefined) ?? dataRollup.dataFromMs).toISOString(),
      data_through: new Date(parseEpochMs(body.end_time ?? undefined) ?? dataRollup.dataThroughMs).toISOString(),
      approximate,
      lower_bound: lowerBound,
    },
  };
}

/**
 * `executeSecurityThreatIntel` from the `tls_fp` rows: requests, proxied
 * requests and the busiest country per fingerprint, top 50. Null when the
 * summaries lack the rows or the data has WAF rule or `is_bot` columns, whose
 * counts they don't keep. Requests are lower bounds when a file cut its
 * fingerprints, and the country a guess when it cut its countries.
 */
export function threatIntelFromRollup(
  rollup: SecurityRollup,
): (ThreatIntelListResponse & { rollup: NetworkRollupMeta; _approx?: boolean; sampling?: { weighted: true; min_sample_prob: number } }) | null {
  if (!everyGroup(rollup, "tls_fp/fp") || !everyGroup(rollup, "tls_fp/fp_country")) return null;
  const custom = ["waf_logged_rules", "waf_blocked_rules", "is_bot"];
  if (rollup.files.some(({ summary }) => custom.some((field) => summary.totals.has(field)))) return null;
  const cut = groupCut(rollup, "tls_fp/fp");
  const fps = new Map<string, { requests: number; proxied: number; proxyComplete: boolean }>();
  for (const { summary } of rollup.files) {
    const pTypeTotal = summary.totals.get("p_type");
    const proxyComplete = summary.requests > 0 && pTypeTotal !== undefined && countsEqual(pTypeTotal.count, summary.requests);
    for (const [fp, t] of summary.fp) {
      const into = fps.get(fp) ?? { requests: 0, proxied: 0, proxyComplete: !cut };
      into.requests += t.requests;
      into.proxied += t.proxied;
      into.proxyComplete &&= proxyComplete && !t.proxyUnknown;
      fps.set(fp, into);
    }
  }
  const countries = new Map<string, number>();
  for (const { summary } of rollup.files) {
    for (const [key, n] of summary.fpCountry) countries.set(key, (countries.get(key) ?? 0) + n);
  }
  const top = new Map<string, [country: string, requests: number]>();
  for (const [key, n] of countries) {
    const [fp, country] = JSON.parse(key) as [string, string];
    const best = top.get(fp);
    if (!best || n > best[1] || (n === best[1] && country < best[0])) top.set(fp, [country, n]);
  }
  const rows = [...fps]
    .sort(([a, x], [b, y]) => y.requests - x.requests || byValue(a, b))
    .slice(0, THREAT_INTEL_LIMIT)
    .map(([fp, t]) => ({
      tls_fingerprint: fp,
      requests: t.requests,
      top_country: top.get(fp)?.[0] ?? null,
      matched_waf_rules_count: null,
      bot_percentage: null,
      is_anonymized_proxy: t.proxied > 0 ? true : t.proxyComplete ? false : null,
    }));
  const minSampleProb = securityMinSampleProb(rollup);
  return {
    ...shapeSecurityThreatIntelRows(rows),
    ...(minSampleProb !== undefined ? { _approx: true } : {}),
    ...samplingMeta(minSampleProb),
    rollup: {
      data_from: new Date(rollup.dataFromMs).toISOString(),
      data_through: new Date(rollup.dataThroughMs).toISOString(),
      approximate: groupCut(rollup, "tls_fp/fp_country") ? ["threat_intel.top_country"] : [],
      lower_bound: cut ? ["threat_intel.requests"] : [],
    },
  };
}

const THREAT_INTEL_PATH = /^\/api\/security\/threat-intel\/*$/;

/** Whether summaries may answer this /security read at all, before any range or listing is resolved. */
export function securityRollupEligible(path: string, body: SecurityRollupBody): boolean {
  if (hasFilterValues(body.filters, body.custom_filters)) {
    if (!/^\/api\/security\/(?:aggregates|bundle)\/*$/.test(path)) return false;
    if (statusPivotFilter(body) === null) return false;
    return (
      Array.isArray(body.sections) &&
      body.sections.length > 0 &&
      body.sections.every((section) => STATUS_PIVOT_SECTIONS.has(section as SecuritySectionName))
    );
  }
  if (THREAT_INTEL_PATH.test(path)) return true;
  if (!/^\/api\/security\/(?:aggregates|bundle)\/*$/.test(path)) return false;
  const servable = new Set<string>(SECURITY_ROLLUP_SECTIONS);
  return Array.isArray(body.sections) && body.sections.length > 0 &&
    body.sections.every((section) => servable.has(section));
}

/**
 * Answers an unfiltered Cloud /security aggregates or threat-intel read (or a
 * single exact `+status:<val>` read for the slice-servable sections) from
 * summaries, or returns null when the raw scan must. Reads only the summary
 * columns and groups the read uses (`spec`; null reads whole files).
 */
export async function securityFromRollup(
  path: string,
  body: SecurityRollupBody,
  source: Source,
  signal?: AbortSignal,
  spec: SummarySpec | null = THREAT_INTEL_PATH.test(path)
    ? SECURITY_THREAT_INTEL_SUMMARY_SPEC
    : statusPivotFilter(body) !== null
      ? statusSliceSummarySpec(body.sections)
      : securitySummarySpec(body.sections),
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!securityRollupEligible(path, body)) return null;
  const fromMs = parseEpochMs(body.start_time ?? undefined);
  const toMs = parseEpochMs(body.end_time ?? undefined);
  if (fromMs === null || toMs === null || fromMs >= toMs) {
    warnSecurityFallback("invalid_range");
    if (source.onRollupTelemetry && !signal?.aborted) {
      const telemetry = createSecurityTelemetryState();
      noteSecurityFallback(telemetry);
      emitSecurityTelemetry(source, telemetry);
    }
    return null;
  }
  const threatIntel = THREAT_INTEL_PATH.test(path);
  const expanded = threatIntel ? null : expandSecuritySections(body.sections);
  const [rollup] = await Promise.all([
    querySecurityRollup(source, {
      fromMs,
      toMs,
      signal,
      spec,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    }),
    expanded?.has("proxies") ? loadAsnNames() : Promise.resolve(null),
  ]);
  if (!rollup) return null;
  const mergeT0 = source.onRollupTelemetry ? secPerfNow() : 0;
  const mergeTelemetry = source.onRollupTelemetry ? createSecurityTelemetryState() : undefined;
  try {
    return threatIntel
      ? threatIntelFromRollup(rollup)
      : await securityAggregatesFromRollup(
          rollup,
          body,
          (truncated, statusFilter) =>
            readTlsPopulatedForIntervals(source, truncated, rollup.rawFiles ?? [], fromMs, toMs, TLS, signal, statusFilter),
          (requests, statusFilter) =>
            readBreakdownFieldsForEntries(
              source,
              requests.map(({ entry, fields }) => ({ entry, fields })),
              rollup.rawFiles ?? [],
              fromMs,
              toMs,
              signal,
              statusFilter,
            ),
          (entries, statusValue, sections) =>
            readFilteredSecurityEntries(
              source,
              entries,
              rollup.rawFiles ?? [],
              fromMs,
              toMs,
              statusValue,
              sections,
              signal,
            ),
          (_gate, keys, recovered) => {
            noteSecurityFallback(mergeTelemetry, keys);
            if (recovered && mergeTelemetry) mergeTelemetry.replanCount += 1;
          },
        );
  } finally {
    if (mergeTelemetry && !signal?.aborted) {
      emitSecurityTelemetry(source, mergeTelemetry, secPerfNow() - mergeT0);
    }
  }
}
