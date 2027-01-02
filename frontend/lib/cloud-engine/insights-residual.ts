import { parquetMetadata } from "hyparquet";
import { cacheOutcome } from "./cache-state";
import { Histogram } from "./dashboard/histogram";
import { refStem } from "./bots/ref-stem";
import { Hll } from "./dashboard/hll";
import { readColumns } from "./dashboard/parquet";
import { GENERATED_INSIGHT_SUMMARY_CONTRACT } from "../generated/catalogMeta.generated";
import { sourceFieldsFromMarker, sourceMarkerCompleteProbabilityV2 } from "./source-coverage";
import { emptyAgg, type Rollup, type RollupAgg, type RollupResidual } from "./dashboard/rollup-query";
import {
  addElapsed,
  getOrCreateAgg as aggOf,
  parquetKind,
  toFiniteNumber,
  type ParquetKind,
} from "./residual-primitives";

const SERIES_STEP_MS = 300_000;
const REF_STEM = "_ref_stem";
export const UNSAMPLED_INSIGHT_COVERAGE = "ins_source/!sampling:unsampled_v2";
export const POSITIVE_STATUS_COVERAGE = "ins_source/!status:positive_v1";
const PROBE_URL_ERRORS_COVERAGE = "ins_source/!probe_url:errors_v1";
export const COMPLETE_SOURCE_COVERAGE = "ins_source/!source_coverage:complete_v1";
const CONNECTION_MIX_EXACT_COVERAGE = "ins_source/!c_type_mix:exact_v1";
const STALE_BROWSER_EXACT_COVERAGE = "ins_source/!stale_browser:exact_v1";

/** The `all_fields` counts /insights reads (`insights-rollup.ts`); `ip` bounds content discovery. */
/** Shared byte cap for Insights summary-disagreement patch reads and bounded follow-ups. */
export const INSIGHTS_PATCH_MAX_BYTES = 16 * 1024 * 1024;

export const INSIGHTS_RESIDUAL_FIELDS = [
  "country", "p_type", "method", "referer", "ua", "asn", "cache", "transport", "ip",
  "ost", "waf_sig_ind", "tls_ciphers_sha", "ja4", "ja3", "c_type", "metro", "fastly_error",
  "ddos_detected",
] as const;

export const INSIGHT_DIMENSION_COUNTERS: Readonly<Record<string, string>> = {
  method_drift: "method",
  proxy_surge: "p_type",
  ua_monoculture: "ua",
  referer_monoculture: "referer",
};

const IP_SKETCH_FIELDS = ["tls_ciphers_sha", "ja4", "ja3", REF_STEM] as const;

const SOURCE_FIELDS = new Set(Object.values(GENERATED_INSIGHT_SUMMARY_CONTRACT).flatMap((requirement) => [
  ...requirement.required_fields,
  ...requirement.any?.map(({ field }) => field) ?? [],
]).concat([...INSIGHTS_RESIDUAL_FIELDS]));

const KEYS = new Set([
  "field_totals",
  UNSAMPLED_INSIGHT_COVERAGE,
  POSITIVE_STATUS_COVERAGE,
  PROBE_URL_ERRORS_COVERAGE,
  COMPLETE_SOURCE_COVERAGE,
  CONNECTION_MIX_EXACT_COVERAGE,
  STALE_BROWSER_EXACT_COVERAGE,
  ...[...SOURCE_FIELDS].map((field) => `ins_source/${field}`),
  "dims/city",
  "dims/proto",
  "dims/oip",
  ...INSIGHTS_RESIDUAL_FIELDS.map((field) => `all_fields/${field}`),
  `all_fields/${REF_STEM}`,
  ...IP_SKETCH_FIELDS.map((field) => `all_fields_ip/${field}`),
  "ins_url/url",
  "ins_url/pcr",
  "ins_ip/ip",
  "ins_ip/ip_win",
  "ins_ip/ip_rsa",
  "ins_ip/fp_cov",
  "ins_ip/stale_browser",
  "ins_ip/ip_ls",
  "ins_ip/ip_odc",
  "ins_ip/ip_ca",
  "ins_ip/ip_sh",
  "ins_ip/rfd_ja4",
  "ins_ip/rfd_ja3",
  "ins_lat/city",
  "ins_lat/pop",
  "ins_lat/server_region",
  "ins_lat/ottfb",
  "ins_lat/timeout_split",
  "ins_lat/metro_dr",
  "ins_lat/asn_metro",
  "ins_asn/asn",
  "ins_asn/c_type_mix",
  "ins_asn/health",
  "crawler_ua/ua",
  "urls/url",
  "shield_routes/route",
]);

/** Keys `present` in every v3 summary that has the full `/insights` rollup groups. */
const PRESENT = [
  "dims/city", "dims/proto", "dims/oip",
  "ins_url/url", "ins_url/pcr", "ins_ip/ip", "ins_ip/ip_win", "ins_ip/ip_rsa", "ins_ip/fp_cov",
  "ins_ip/stale_browser", "ins_ip/ip_ls", "ins_ip/ip_odc", "ins_ip/ip_ca", "ins_ip/ip_sh",
  "ins_ip/rfd_ja4", "ins_ip/rfd_ja3",
  "ins_lat/city", "ins_lat/pop", "ins_lat/server_region", "ins_lat/ottfb", "ins_lat/timeout_split", "ins_lat/metro_dr", "ins_lat/asn_metro",
  "ins_asn/asn", "ins_asn/c_type_mix", "ins_asn/health",
  "crawler_ua/ua", "urls/url", "shield_routes/route",
  ...IP_SKETCH_FIELDS.map((field) => `all_fields_ip/${field}`),
];

const COLUMNS = [
  "timestamp", "sample_prob", "status", "cache", "url", "elapsed", "ip", "country", "geo_country", "city", "geo_city",
  "region", "pop", "server_region", "asn", "p_type", "method", "referer", "ua", "transport", "protocol", "proto",
  "oip", "ost", "waf_sig", "tls_ciphers_sha", "ja4", "ja3", "rid", "prid", "edge", "ottfb", "oconnect_ms", "ttfb",
  "c_type", "c_speed", "metro", "conn_requests", "edge_sid", "delivery_rate", "tcpi_delivery_rate", "tcp_rtt",
  "ploss", "rtt_var", "retrans",
  "resp_bytes", "resp_header_content_encoding", "content_encoding", "req_header_bytes",
  "fastly_error", "ddos_detected",
  "_fla_source_fields_v1",
];

/** summary.rs `AUTH_TOKENS`, matched ASCII case-insensitively. */
const AUTH_TOKENS = [
  "login", "signin", "sign-in", "log-in", "auth", "oauth", "openid", "token", "sso", "saml", "session",
  "account", "password", "passwd", "passwrd", "credential", "xmlrpc", "mfa", "otp", "2fa", "verify",
];

/** summary.rs `NEW_PROBE_TOKENS`, matched ASCII case-insensitively. */
const NEW_PROBE_TOKENS = [
  "admin", ".env", ".git", "wp-", "phpmyadmin", "config", "backup", "shell",
  "passwd", "xmlrpc", "actuator", "console", "cgi-bin", ".php", ".asp",
  "../../", "swagger", "api-docs", "graphql", "debug",
];

const asciiLower = (s: string) => s.replace(/[A-Z]+/g, (c) => c.toLowerCase());

// summary.rs `is_crawler_ua` selects whole UAs. The detector groups them by stem later.
const CRAWLER_UA = /bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|other|preview|headless|go-http-client|curl|wget|scrapy|aiohttp|httpx|okhttp|axios|python-[a-z0-9_.-]/i;

const isNewProbeUrl = (url: string) => {
  if (!url) return false;
  const lower = asciiLower(url);
  return NEW_PROBE_TOKENS.some((token) => lower.includes(token));
};

function isDeepUrl(url: string): boolean {
  if (!url.startsWith("/") || url.includes(".")) return false;
  let slashes = 0;
  for (let i = 0; i < url.length; i++) {
    if (url.charCodeAt(i) === 47 && ++slashes >= 3) return true;
  }
  return false;
}

function staleChromeMajor(ua: string): string | null {
  const lower = asciiLower(ua);
  if (!lower.includes("chrome") || lower.includes("bot") || lower.includes("crawler") || lower.includes("spider")) {
    return null;
  }
  const idx = ua.indexOf("Chrome/");
  if (idx < 0) return null;
  const rest = ua.slice(idx + "Chrome/".length);
  const dot = rest.indexOf(".");
  if (dot <= 0) return null;
  const digits = rest.slice(0, dot);
  if (!/^\d+$/.test(digits)) return null;
  const major = Number(digits);
  return Number.isSafeInteger(major) && major < 131 ? digits : null;
}

const PARQUET_KIND_POLICY = { boolean: true, int32: false, float32: false } as const;

const toNumber = (v: unknown): number | null =>
  typeof v === "bigint" ? Number(v) : typeof v === "number" ? v : v instanceof Date ? v.getTime() : null;

/** Rust's `f64` Display: shortest round-trip digits, never in exponent form. */
export function rustF64(v: number): string {
  const s = String(v);
  const exp = /^(-?)(\d)(?:\.(\d+))?e([+-]\d+)$/.exec(s);
  if (!exp) return s;
  const [, sign, lead, rest = "", power] = exp;
  const digits = lead + rest;
  const point = 1 + Number(power);
  if (point <= 0) return `${sign}0.${"0".repeat(-point)}${digits}`;
  return `${sign}${digits.padEnd(point, "0")}`;
}

/** summary.rs `FieldCol::for_each_key(i, false, ..)`'s one key, or null for none. */
function fieldKey(kind: ParquetKind, v: unknown): string | null {
  if (v == null) return null;
  switch (kind) {
    case "s":
      return typeof v === "string" ? v : null;
    case "i":
      return typeof v === "bigint" || typeof v === "number" ? String(v) : null;
    case "b":
      return typeof v === "boolean" ? String(v) : null;
    case "f":
      return typeof v === "number" && Number.isFinite(v) ? rustF64(v === 0 ? 0 : v) : null;
    default:
      return null;
  }
}

const containsAuthToken = (url: string) => {
  const lower = url.replace(/[A-Z]+/g, (c) => c.toLowerCase());
  return AUTH_TOKENS.some((token) => lower.includes(token));
};

/**
 * Rolls up raw rows into what the /insights rollup reads, as summary.rs
 * `write_v3`, `write_insights`, `write_insights_lat_asn` and `write_summary`
 * count them: `dims/city` and `dims/proto` requests and errors, the `all_fields` counts of `INSIGHTS_RESIDUAL_FIELDS`, `ins_url`,
 * `ins_ip`, `ins_lat`, `ins_asn` and `urls/url` requests with their elapsed
 * histograms. Rows are never cut to a top K, so the residual is never truncated.
 */
const isCompressiblePcrUrl = (url: string): boolean => {
  const lower = asciiLower(url);
  return [".js", ".css", ".html", ".json", ".svg", ".xml", ".txt"].some((ext) => lower.includes(ext));
};

const isCompressedEncoding = (enc: string): boolean => {
  const lower = asciiLower(enc);
  return lower.includes("gzip") || lower.includes("br") || lower.includes("zstd") || lower.includes("deflate");
};

function validSampleProb(value: unknown): value is number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0 || value > 1) return false;
  const weight = 1 / value;
  return Number.isFinite(weight) && weight <= Number.MAX_SAFE_INTEGER;
}

export const INSIGHTS_BASE_COLUMNS = ["timestamp", "sample_prob", "_fla_source_fields_v1"] as const;

const INSIGHTS_KEY_COLUMNS_MAP: Record<string, readonly string[]> = {
  field_totals: Object.values(INSIGHT_DIMENSION_COUNTERS),
  [UNSAMPLED_INSIGHT_COVERAGE]: [],
  [POSITIVE_STATUS_COVERAGE]: ["status"],
  [PROBE_URL_ERRORS_COVERAGE]: [],
  [COMPLETE_SOURCE_COVERAGE]: [],
  [CONNECTION_MIX_EXACT_COVERAGE]: [],
  [STALE_BROWSER_EXACT_COVERAGE]: [],
  "dims/city": ["status", "country", "geo_country", "city", "geo_city"],
  "dims/proto": ["status", "protocol", "proto", "resp_bytes"],
  "dims/oip": ["oip", "ost"],
  "all_fields/country": ["country"],
  "all_fields/p_type": ["p_type"],
  "all_fields/method": ["method"],
  "all_fields/referer": ["referer"],
  "all_fields/ua": ["ua"],
  "all_fields/asn": ["asn"],
  "all_fields/cache": ["cache"],
  "all_fields/transport": ["transport"],
  "all_fields/ip": ["ip"],
  "all_fields/ost": ["ost"],
  "all_fields/waf_sig_ind": ["waf_sig"],
  "all_fields/tls_ciphers_sha": ["tls_ciphers_sha"],
  "all_fields/ja4": ["ja4"],
  "all_fields/ja3": ["ja3"],
  "all_fields/c_type": ["c_type"],
  "all_fields/metro": ["metro"],
  "all_fields/fastly_error": ["fastly_error"],
  "all_fields/ddos_detected": ["ddos_detected"],
  [`all_fields/${REF_STEM}`]: ["ip", "ua", "referer"],
  "all_fields_ip/tls_ciphers_sha": ["ip", "tls_ciphers_sha"],
  "all_fields_ip/ja4": ["ip", "ja4"],
  "all_fields_ip/ja3": ["ip", "ja3"],
  [`all_fields_ip/${REF_STEM}`]: ["ip", "ua", "referer"],
  "ins_url/url": ["url", "status", "cache"],
  "ins_url/pcr": ["url", "status", "resp_bytes", "resp_header_content_encoding", "content_encoding"],
  "ins_ip/ip": ["ip", "status", "url"],
  "ins_ip/ip_win": ["ip", "status", "url"],
  "ins_ip/ip_rsa": ["ip", "req_header_bytes"],
  "ins_ip/fp_cov": ["ja4", "ja3"],
  "ins_ip/stale_browser": ["ip", "ua"],
  "ins_ip/ip_ls": ["ip", "url"],
  "ins_ip/ip_odc": ["ip", "url", "referer"],
  "ins_ip/ip_ca": ["ip", "conn_requests"],
  "ins_ip/ip_sh": ["ip", "edge_sid"],
  "ins_ip/rfd_ja4": ["ip", "asn", "p_type", "ja4"],
  "ins_ip/rfd_ja3": ["ip", "asn", "p_type", "ja3"],
  "ins_lat/city": ["city", "region", "country", "elapsed"],
  "ins_lat/pop": ["pop", "elapsed"],
  "ins_lat/server_region": ["server_region", "elapsed"],
  "ins_lat/ottfb": ["ottfb"],
  "ins_lat/timeout_split": ["ottfb", "oconnect_ms"],
  "ins_lat/metro_dr": ["metro", "delivery_rate", "tcpi_delivery_rate"],
  "ins_lat/asn_metro": ["metro", "country", "asn", "tcp_rtt"],
  "ins_asn/asn": ["asn", "p_type"],
  "ins_asn/c_type_mix": ["c_type", "c_speed"],
  "ins_asn/health": ["asn", "ploss", "rtt_var", "retrans"],
  "crawler_ua/ua": ["ua", "resp_bytes"],
  "urls/url": ["url", "elapsed"],
  "shield_routes/route": ["edge", "rid", "prid", "pop", "ottfb", "ttfb"],
};

for (const field of SOURCE_FIELDS) {
  INSIGHTS_KEY_COLUMNS_MAP[`ins_source/${field}`] =
    field === "resp_header_content_encoding"
      ? ["resp_header_content_encoding", "content_encoding"]
      : [];
}

export const INSIGHTS_KEY_COLUMNS: Readonly<Record<string, readonly string[]>> = INSIGHTS_KEY_COLUMNS_MAP;

const SHIELD_COLUMNS = new Set(["rid", "prid", "edge", "ttfb"]);
const BASELINE_DROPPED_COLUMNS = new Set(["oip", "ddos_detected"]);
const BASELINE_DROPPED_KEYS = new Set(["dims/oip", "all_fields/ddos_detected", "ins_ip/ip_win"]);
const DIMENSION_COUNTER_FIELDS = Object.values(INSIGHT_DIMENSION_COUNTERS);

export type InsightsResidualOptions = {
  edgeOnly?: boolean;
  baseline?: boolean;
  keys?: Iterable<string>;
};

function allowedInsightsKeys(options?: { edgeOnly?: boolean; baseline?: boolean }): Set<string> {
  const edgeOnly = Boolean(options?.edgeOnly);
  const baseline = Boolean(options?.baseline);
  return new Set(
    [...KEYS].filter(
      (key) => (!edgeOnly || key !== "shield_routes/route") && (!baseline || !BASELINE_DROPPED_KEYS.has(key)),
    ),
  );
}

function allowedInsightsColumns(options?: { edgeOnly?: boolean; baseline?: boolean }): Set<string> {
  const edgeOnly = Boolean(options?.edgeOnly);
  const baseline = Boolean(options?.baseline);
  return new Set(
    COLUMNS.filter(
      (name) => (!edgeOnly || !SHIELD_COLUMNS.has(name)) && (!baseline || !BASELINE_DROPPED_COLUMNS.has(name)),
    ),
  );
}

export function insightsColumnsForKeys(
  keys: Iterable<string>,
  options?: { edgeOnly?: boolean; baseline?: boolean },
): readonly string[] {
  const allowedKeys = allowedInsightsKeys(options);
  const allowedCols = allowedInsightsColumns(options);
  const needed = new Set<string>(INSIGHTS_BASE_COLUMNS);
  for (const key of keys) {
    if (!allowedKeys.has(key)) continue;
    for (const col of INSIGHTS_KEY_COLUMNS[key] ?? []) {
      if (allowedCols.has(col)) needed.add(col);
    }
  }
  return COLUMNS.filter((name) => needed.has(name));
}

function partialResidualId(keys: ReadonlySet<string>, edgeOnly: boolean, baseline: boolean): string {
  const sorted = [...keys].sort();
  const suffix = `${edgeOnly ? "-edge-only" : ""}${baseline ? "-baseline" : ""}`;
  if (sorted.length <= 6) {
    return `insights-residual-v15-partial${suffix}:${sorted.join(",")}`;
  }
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  const token = sorted.join("\0");
  for (let i = 0; i < token.length; i++) {
    const code = token.charCodeAt(i);
    h1 = Math.imul(h1 ^ code, 0x01000193) >>> 0;
    h2 = Math.imul(h2 ^ (code + i), 0x85ebca6b) >>> 0;
  }
  return `insights-residual-v15-partial${suffix}:${sorted.length}-${h1.toString(16)}-${h2.toString(16)}`;
}

function createInsightsResidual(options: InsightsResidualOptions = {}): RollupResidual {
  const edgeOnly = Boolean(options.edgeOnly);
  const baseline = Boolean(options.baseline);
  const isPartial = options.keys !== undefined;
  const allowedKeys = allowedInsightsKeys({ edgeOnly, baseline });
  const activeKeys = isPartial
    ? new Set([...options.keys!].filter((key) => allowedKeys.has(key)))
    : allowedKeys;
  const columns = isPartial
    ? insightsColumnsForKeys(activeKeys, { edgeOnly, baseline })
    : COLUMNS.filter(
        (name) => (!edgeOnly || !SHIELD_COLUMNS.has(name)) && (!baseline || !BASELINE_DROPPED_COLUMNS.has(name)),
      );
  const presentKeys = PRESENT.filter((key) => activeKeys.has(key));
  const wantDimsCity = activeKeys.has("dims/city");
  const wantDimsProto = activeKeys.has("dims/proto");
  const wantDimsOip = activeKeys.has("dims/oip");
  const wantFieldTotals = activeKeys.has("field_totals");
  const activeResidualFields = INSIGHTS_RESIDUAL_FIELDS.filter((field) => activeKeys.has(`all_fields/${field}`));
  const activePhysicalFields = activeResidualFields.filter((field) => field !== "waf_sig_ind");
  const activeDimTotalOnlyFields = wantFieldTotals
    ? DIMENSION_COUNTER_FIELDS.filter((field) => !activePhysicalFields.includes(field as (typeof activePhysicalFields)[number]))
    : [];
  const wantWafSig = activeKeys.has("all_fields/waf_sig_ind");
  const wantRefStemCount = activeKeys.has(`all_fields/${REF_STEM}`);
  const activeSketchFields = (["tls_ciphers_sha", "ja4", "ja3"] as const).filter((field) =>
    activeKeys.has(`all_fields_ip/${field}`),
  );
  const wantRefStemSketch = activeKeys.has(`all_fields_ip/${REF_STEM}`);
  const wantInsUrl = activeKeys.has("ins_url/url");
  const wantInsUrlPcr = activeKeys.has("ins_url/pcr");
  const wantUrls = activeKeys.has("urls/url");
  const wantCrawlerUa = activeKeys.has("crawler_ua/ua");
  const wantInsIp = activeKeys.has("ins_ip/ip");
  const wantInsIpWin = activeKeys.has("ins_ip/ip_win");
  const wantInsIpRsa = activeKeys.has("ins_ip/ip_rsa");
  const wantFpCov = activeKeys.has("ins_ip/fp_cov");
  const wantStaleBrowser = activeKeys.has("ins_ip/stale_browser");
  const wantIpLs = activeKeys.has("ins_ip/ip_ls");
  const wantIpOdc = activeKeys.has("ins_ip/ip_odc");
  const wantIpCa = activeKeys.has("ins_ip/ip_ca");
  const wantIpSh = activeKeys.has("ins_ip/ip_sh");
  const wantRfdJa4 = activeKeys.has("ins_ip/rfd_ja4");
  const wantRfdJa3 = activeKeys.has("ins_ip/rfd_ja3");
  const wantLatCity = activeKeys.has("ins_lat/city");
  const wantLatPop = activeKeys.has("ins_lat/pop");
  const wantLatServerRegion = activeKeys.has("ins_lat/server_region");
  const wantLatOttfb = activeKeys.has("ins_lat/ottfb");
  const wantLatTimeoutSplit = activeKeys.has("ins_lat/timeout_split");
  const wantLatMetroDr = activeKeys.has("ins_lat/metro_dr");
  const wantLatAsnMetro = activeKeys.has("ins_lat/asn_metro");
  const wantInsAsn = activeKeys.has("ins_asn/asn");
  const wantInsAsnCTypeMix = activeKeys.has("ins_asn/c_type_mix");
  const wantInsAsnHealth = activeKeys.has("ins_asn/health");
  const wantShieldRoutes = activeKeys.has("shield_routes/route");
  const wantEncodingSource = wantInsUrlPcr || activeKeys.has("ins_source/resp_header_content_encoding");
  const wantPositiveStatus = activeKeys.has(POSITIVE_STATUS_COVERAGE);
  const wantConnectionMixExact = activeKeys.has(CONNECTION_MIX_EXACT_COVERAGE) || wantInsAsnCTypeMix;
  const wantAnySourceField = [...activeKeys].some(
    (key) => key.startsWith("ins_source/") && key.slice("ins_source/".length) !== "" && SOURCE_FIELDS.has(key.slice("ins_source/".length)),
  );
  const wantUrlGroup = wantInsUrl || wantInsUrlPcr;
  const wantIpGroup =
    wantInsIp || wantInsIpWin || wantInsIpRsa || wantFpCov || wantStaleBrowser
    || wantIpLs || wantIpOdc || wantIpCa || wantIpSh || wantRfdJa4 || wantRfdJa3;
  const wantLatGroup =
    wantLatCity || wantLatPop || wantLatServerRegion || wantLatOttfb
    || wantLatTimeoutSplit || wantLatMetroDr || wantLatAsnMetro;
  const wantAsnGroup = wantInsAsn || wantInsAsnCTypeMix || wantInsAsnHealth;
  const id = isPartial
    ? partialResidualId(activeKeys, edgeOnly, baseline)
    : `insights-residual-v15${baseline ? "-baseline" : ""}${edgeOnly ? "-edge-only" : ""}`;
  const residual: RollupResidual = {
    id,
    columns,
    maxBytes: 256 * 1024 * 1024,
    patchMaxBytes: INSIGHTS_PATCH_MAX_BYTES,
    preferRanges: true,
    keys: activeKeys,
    forKeys(requested) {
      const matched = [...requested].filter((key) => activeKeys.has(key));
      if (!matched.length) return null;
      if (matched.length === activeKeys.size) return residual;
      return createInsightsPartialResidual(matched, { edgeOnly, baseline });
    },
    accumulate(fromMs, toMs) {
    let sourceFields: Set<string> | undefined;
    let unsampled = true;
    let weightsExact = true;
    let minSampleProb = 1;
    let positiveStatus = true;
    let connectionMixExact = true;
    let completeSourceCoverage = true;
    const cities = new Map<string, RollupAgg>();
    const cityPairs = new Map<string, Map<string, RollupAgg>>();
    const protos = new Map<string, RollupAgg>();
    const oips = new Map<string, RollupAgg>();
    const fields = new Map<string, Map<string, number>>(activeResidualFields.map((field) => [field, new Map()]));
    const extraDimTotals = new Map<string, number>(activeDimTotalOnlyFields.map((field) => [field, 0]));
    const refStemCounts = new Map<string, number>();
    const fieldIpSketches = new Map<string, Map<string, Hll>>([
      ...activeSketchFields.map((field) => [field, new Map<string, Hll>()] as const),
      ...(wantRefStemSketch ? [[REF_STEM, new Map<string, Hll>()] as const] : []),
    ]);
    const insUrl = new Map<string, RollupAgg>();
    const insUrlPcr = new Map<string, RollupAgg>();
    const crawlerUa = new Map<string, RollupAgg>();
    const insIp = new Map<string, RollupAgg>();
    const insIpWin = new Map<string, RollupAgg>();
    const insIpRsa = new Map<string, RollupAgg>();
    const fpCov = new Map<string, RollupAgg>();
    const staleBrowser = new Map<string, RollupAgg>();
    const ipLs = new Map<string, RollupAgg>();
    const ipOdc = new Map<string, RollupAgg>();
    const ipCa = new Map<string, RollupAgg>();
    const ipSh = new Map<string, RollupAgg>();
    const rfdJa4 = new Map<string, RollupAgg>();
    const rfdJa3 = new Map<string, RollupAgg>();
    const latCity = new Map<string, RollupAgg>();
    const latCityTuples = new Map<string, Map<string | null, Map<string | null, RollupAgg>>>();
    const latPop = new Map<string, RollupAgg>();
    const latServerRegion = new Map<string, RollupAgg>();
    const latOttfb = new Map<string, RollupAgg>();
    const latTimeoutSplit = new Map<string, RollupAgg>();
    const latMetroDr = new Map<string, RollupAgg>();
    const latAsnMetro = new Map<string, RollupAgg>();
    const latAsnMetroPairs = new Map<number, Map<number, RollupAgg>>();
    const insAsn = new Map<string, RollupAgg>();
    const insAsnCTypeMix = new Map<string, RollupAgg>();
    const insAsnCTypePairs = new Map<string, Map<string | null, RollupAgg>>();
    const insAsnHealth = new Map<string, RollupAgg>();
    const urls = new Map<string, RollupAgg>();
    const shieldRoutes = new Map<string, RollupAgg>();
    const shieldRoutePairs = new Map<string, Map<string, RollupAgg>>();
    const aggPair = <K1, K2>(outer: Map<K1, Map<K2, RollupAgg>>, k1: K1, k2: K2): RollupAgg => {
      let inner = outer.get(k1);
      if (!inner) {
        inner = new Map();
        outer.set(k1, inner);
      }
      let agg = inner.get(k2);
      if (!agg) {
        agg = emptyAgg();
        inner.set(k2, agg);
      }
      return agg;
    };
    const aggTriple = <K1, K2, K3>(
      outer: Map<K1, Map<K2, Map<K3, RollupAgg>>>,
      k1: K1,
      k2: K2,
      k3: K3,
    ): RollupAgg => {
      let mid = outer.get(k1);
      if (!mid) {
        mid = new Map();
        outer.set(k1, mid);
      }
      return aggPair(mid, k2, k3);
    };
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, PARQUET_KIND_POLICY),
          ]),
        );
        const strings = new Set([
          "ip", "url", "cache", "city", "region", "country", "pop", "server_region", "p_type", "method",
          "c_type", "c_speed", "ua", "referer", "ja3", "ja4", "edge_sid", "rid", "prid", "fastly_error",
          "waf_sig", "transport", "tls_ciphers_sha", "oip", "resp_vary",
        ]);
        const covered = new Set([...SOURCE_FIELDS].filter((field) => {
          const kind = kinds.get(field);
          if (field === "timestamp") return kind === "ts";
          if (field === "edge" || field === "ddos_detected" || field === "is_shield") return kind === "b";
          if (field === "status" || field === "elapsed" || field === "resp_bytes") return kind === "i";
          if (field === "resp_header_content_encoding") return kind === "s" || kinds.get("content_encoding") === "s";
          if (strings.has(field)) return kind === "s";
          if (field === "delivery_rate") return ["i", "f"].includes(kind ?? "") || ["i", "f"].includes(kinds.get("tcpi_delivery_rate") ?? "");
          return kind === "i" || kind === "f";
        }));
        if (kinds.get("timestamp") !== "ts") return;
        const { rows, columns: readCols } = await readColumns(file, columns.filter((name) => kinds.get(name)));
        const empty: ArrayLike<unknown> = { length: rows };
        const column = (name: string, kind: ParquetKind) =>
          kinds.get(name) === kind ? (readCols.get(name) ?? empty) : empty;
        const str = (name: string) => column(name, "s") as ArrayLike<string | null | undefined>;
        const int = (name: string) => column(name, "i");
        const ts = column("timestamp", "ts");
        const sampleProb = column("sample_prob", "f");
        const status = int("status");
        const elapsedCol = int("elapsed");
        const ostCol = int("ost");
        const tcpRttCol = readCols.get("tcp_rtt") ?? empty;
        const ottfbCol = readCols.get("ottfb") ?? empty;
        const oconnectMsCol = readCols.get("oconnect_ms") ?? empty;
        const ttfbCol = readCols.get("ttfb") ?? empty;
        const connReqsCol = readCols.get("conn_requests") ?? empty;
        const deliveryRateCol = readCols.get("delivery_rate") ?? empty;
        const tcpiDeliveryRateCol = readCols.get("tcpi_delivery_rate") ?? empty;
        const plossCol = readCols.get("ploss") ?? empty;
        const rttvarCol = readCols.get("rtt_var") ?? empty;
        const retransCol = readCols.get("retrans") ?? empty;
        const metroCol = readCols.get("metro") ?? empty;
        const respBytesCol = int("resp_bytes");
        const encCol = str("content_encoding");
        const respEncCol = str("resp_header_content_encoding");
        // Rust's Str::new ignores all-null columns, but an empty string is a logged identity response.
        const hasEncodingCol = wantEncodingSource && ["content_encoding", "resp_header_content_encoding"].some((name) =>
          kinds.get(name) === "s" && Array.prototype.some.call(readCols.get(name) ?? [], (value) => value != null));
        if (wantEncodingSource && !hasEncodingCol) covered.delete("resp_header_content_encoding");
        const reqHeaderBytesCol = readCols.get("req_header_bytes") ?? empty;
        const hasReqHeaderBytesCol = kinds.has("req_header_bytes");
        const hasSourceMarkerCol = kinds.get("_fla_source_fields_v1") === "s";
        const validSampleProbType = !kinds.has("sample_prob") || kinds.get("sample_prob") === "f";
        const edgeCol = column("edge", "b");
        const [
          cache, ip, plainCountry, plainCity, region, pop, serverRegion, pType, protocol, protoCol,
          oipCol, wafSigCol, ridCol, pridCol, uaCol, refererCol, ja4Col, ja3Col, edgeSidCol, cTypeCol, cSpeedCol,
        ] = [
          "cache", "ip", "country", "city", "region", "pop", "server_region", "p_type", "protocol", "proto",
          "oip", "waf_sig", "rid", "prid", "ua", "referer", "ja4", "ja3", "edge_sid", "c_type", "c_speed",
        ].map(str);
        const geoCountry = str("geo_country");
        const geoCity = str("geo_city");
        const sourceMarkers = str("_fla_source_fields_v1");
        const seenSourceMarkers = new Set<string | null | undefined>();
        const samplingMarkers = new Map<string | null | undefined, boolean | null>();
        const validConnectionColumns = kinds.get("c_type") === "s" && kinds.get("c_speed") === "s";
        const urlKind = kinds.get("url") ?? null;
        const url = readCols.get("url") ?? empty;
        const asnKind = kinds.get("asn") ?? null;
        const asn = readCols.get("asn") ?? empty;
        const fieldCols = activePhysicalFields.map((field) => ({
          name: field,
          counts: fields.get(field)!,
          kind: kinds.get(field) ?? null,
          values: readCols.get(field) ?? empty,
        }));
        const extraDimTotalCols = activeDimTotalOnlyFields.map((field) => ({
          name: field,
          kind: kinds.get(field) ?? null,
          values: readCols.get(field) ?? empty,
        }));
        const sketchCols = activeSketchFields.map((field) => ({
          sketches: fieldIpSketches.get(field)!,
          kind: kinds.get(field) ?? null,
          values: readCols.get(field) ?? empty,
        }));
        const refStemSketches = wantRefStemSketch ? fieldIpSketches.get(REF_STEM)! : null;
        const addDistinct = Hll.cachedAdder();
        const wafCounts = wantWafSig ? fields.get("waf_sig_ind")! : null;
        const nonEmpty = (v: string | null | undefined) => (v ? v : null);
        const shields = new Map<string, Array<{ pop: string; us: number | null; weight: number }>>();
        const edgeRows: Array<{ rid: string; pop: string; us: number | null; weight: number }> = [];
        const asFloat = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : typeof v === "bigint" ? Number(v) : null);

        for (let i = 0; i < rows; i++) {
          const t = toNumber(ts[i]);
          if (t === null || t < fromMs || t >= toMs) continue;
          if (wantConnectionMixExact && !validConnectionColumns) connectionMixExact = false;
          const prob = sampleProb[i];
          const marker = sourceMarkers[i];
          if (unsampled || weightsExact) {
            if (!samplingMarkers.has(marker)) {
              if (samplingMarkers.size >= 128) {
                unsampled = false;
                weightsExact = false;
              } else {
                samplingMarkers.set(marker, sourceMarkerCompleteProbabilityV2(marker));
              }
            }
            const enabled = samplingMarkers.has(marker) ? samplingMarkers.get(marker)! : null;
            if (!validSampleProbType || enabled == null) {
              unsampled = false;
              weightsExact = false;
            } else if (enabled) {
              if (prob !== 1) unsampled = false;
              if (!validSampleProb(prob)) weightsExact = false;
            } else if (prob != null) {
              unsampled = false;
              weightsExact = false;
            }
          }
          const probValid = validSampleProbType && validSampleProb(prob);
          const weight = probValid ? (prob === 1 ? 1 : 1 / prob) : 1;
          if (probValid && prob < minSampleProb) minSampleProb = prob;
          if (!hasSourceMarkerCol || typeof marker !== "string" || marker === "") {
            completeSourceCoverage = false;
          }
          if (wantAnySourceField && (!sourceFields || sourceFields.size) && !seenSourceMarkers.has(marker)) {
            if (seenSourceMarkers.size < 128) seenSourceMarkers.add(marker);
            const rowFields = sourceFieldsFromMarker(marker, covered);
            sourceFields = sourceFields ? new Set([...sourceFields].filter((field) => rowFields.has(field))) : rowFields;
          }
          const s = toNumber(status[i]);
          if (wantPositiveStatus && (s === null || !Number.isInteger(s) || s <= 0)) positiveStatus = false;
          const elapsed = toNumber(elapsedCol[i]);
          const ost = toNumber(ostCol[i]);
          const c = cache[i] ?? null;

          if (wantDimsCity) {
            const city = aggPair(
              cityPairs,
              geoCountry[i] ?? plainCountry[i] ?? "Unknown",
              geoCity[i] ?? plainCity[i] ?? "Unknown",
            );
            city.requests += weight;
            if (s !== null && (s >= 400 || s === 0)) city.errors += weight;
            if (s !== null && s >= 500 && s <= 599) city.status5xx += weight;
          }

          const respBytes = toNumber(respBytesCol[i]) ?? 0;
          if (wantDimsProto) {
            const proto = aggOf(protos, nonEmpty(protocol[i]) ?? nonEmpty(protoCol[i]) ?? "Other");
            proto.requests += weight;
            proto.respBytes += respBytes * weight;
            if (s !== null && (s >= 400 || s === 0)) proto.errors += weight;
            if (s !== null && s >= 500 && s <= 599) proto.status5xx += weight;
          }

          if (wantDimsOip) {
            const oip = nonEmpty(oipCol[i]);
            if (oip !== null) {
              const o = aggOf(oips, oip);
              o.requests += weight;
              if (ost !== null) {
                o.ostTotal += weight;
                if (ost >= 500 && ost < 600) o.ost5xx += weight;
              }
            }
          }

          for (const { counts, kind, values } of fieldCols) {
            const key = fieldKey(kind, values[i]);
            if (key !== null) counts.set(key, (counts.get(key) ?? 0) + weight);
          }
          for (const { name, kind, values } of extraDimTotalCols) {
            const key = fieldKey(kind, values[i]);
            if (key !== null) extraDimTotals.set(name, (extraDimTotals.get(name) ?? 0) + weight);
          }

          if (wafCounts) {
            const rawWafSig = wafSigCol[i];
            if (typeof rawWafSig === "string") {
              for (const part of rawWafSig.split(",")) {
                const token = part.trim();
                if (token) wafCounts.set(token, (wafCounts.get(token) ?? 0) + weight);
              }
            }
          }

          if (wantInsUrl || wantInsUrlPcr || wantUrls) {
            const urlKey = fieldKey(urlKind, url[i]);
            if (urlKey !== null) {
              if (wantInsUrl) {
                const u = aggOf(insUrl, urlKey);
                u.requests += weight;
                if (s !== null && s >= 400) u.errors += weight;
                if (s !== null && s >= 500) u.status5xx += weight;
                const outcome = cacheOutcome(c);
                if (outcome === "hit") u.hitRequests += weight;
                else if (outcome === "miss") u.missRequests += weight;
                else if (outcome === "pass") u.passRequests += weight;
              }
              if (wantInsUrlPcr && hasEncodingCol && s === 200 && respBytes >= 1024 && isCompressiblePcrUrl(urlKey)) {
                const pcr = aggOf(insUrlPcr, urlKey);
                pcr.requests += weight;
                if (!isCompressedEncoding(encCol[i] || respEncCol[i] || "")) pcr.count += weight;
              }
              if (wantUrls) {
                const timed = aggOf(urls, urlKey);
                timed.requests += weight;
                addElapsed(timed, elapsed, weight);
              }
            }
          }

          const addr = nonEmpty(ip[i]);
          if (wantInsIpRsa && addr !== null && hasReqHeaderBytesCol) {
            const rsa = aggOf(insIpRsa, addr);
            rsa.requests += weight;
            const hdrBytes = toFiniteNumber(reqHeaderBytesCol[i]);
            if (hdrBytes !== null && hdrBytes >= 0) {
              rsa.count += weight;
              rsa.elapsedSum += hdrBytes * weight;
            }
          }
          if (wantFpCov) {
            if (nonEmpty(ja4Col[i]) !== null) {
              aggOf(fpCov, "ja4").requests += weight;
            }
            if (nonEmpty(ja3Col[i]) !== null) {
              aggOf(fpCov, "ja3").requests += weight;
            }
          }
          const uaVal = nonEmpty(uaCol[i]);
          if (uaVal !== null && (wantCrawlerUa || wantStaleBrowser)) {
            if (wantCrawlerUa && CRAWLER_UA.test(uaVal)) {
              const crawler = aggOf(crawlerUa, uaVal);
              crawler.requests += weight;
              crawler.respBytes += respBytes * weight;
            }
            if (wantStaleBrowser) {
              const major = staleChromeMajor(uaVal);
              if (major !== null) {
                const sb = aggOf(staleBrowser, `Chrome ${major}`);
                sb.requests += weight;
                if (addr !== null) addDistinct(sb.sketches.authPath ??= new Hll(), addr);
              }
            }
          }

          const proxy = nonEmpty(pType[i]);
          if ((wantRfdJa4 || wantRfdJa3) && proxy !== "hosting") {
            const asnNum = toFiniteNumber(asn[i]);
            const rfdAsnKey = asnNum !== null && Number.isSafeInteger(asnNum)
              ? String(asnNum)
              : fieldKey(asnKind, asn[i]);
            if (wantRfdJa4) {
              const fpJa4 = nonEmpty(ja4Col[i]);
              if (fpJa4 !== null) {
                const agg = aggOf(rfdJa4, fpJa4);
                agg.requests += weight;
                if (addr !== null) addDistinct(agg.sketches.authPath ??= new Hll(), addr);
                if (rfdAsnKey !== null && rfdAsnKey !== "") addDistinct(agg.sketches.notFoundPath ??= new Hll(), rfdAsnKey);
              }
            }
            if (wantRfdJa3) {
              const fpJa3 = nonEmpty(ja3Col[i]);
              if (fpJa3 !== null) {
                const agg = aggOf(rfdJa3, fpJa3);
                agg.requests += weight;
                if (addr !== null) addDistinct(agg.sketches.authPath ??= new Hll(), addr);
                if (rfdAsnKey !== null && rfdAsnKey !== "") addDistinct(agg.sketches.notFoundPath ??= new Hll(), rfdAsnKey);
              }
            }
          }

          if (addr !== null) {
            for (const { sketches, kind, values } of sketchCols) {
              const key = fieldKey(kind, values[i]);
              if (key !== null && key !== "") {
                let hll = sketches.get(key);
                if (!hll) {
                  hll = new Hll();
                  sketches.set(key, hll);
                }
                addDistinct(hll, addr);
              }
            }
            if (wantRefStemCount || refStemSketches) {
              const stem = refStem(addr, uaVal ?? "", refererCol[i] ?? "", asciiLower);
              if (stem !== null) {
                if (wantRefStemCount) refStemCounts.set(stem, (refStemCounts.get(stem) ?? 0) + weight);
                if (refStemSketches) {
                  let hll = refStemSketches.get(stem);
                  if (!hll) {
                    hll = new Hll();
                    refStemSketches.set(stem, hll);
                  }
                  addDistinct(hll, addr);
                }
              }
            }
            if (wantInsIp || wantInsIpWin || wantIpLs || wantIpOdc) {
              const win = wantInsIpWin ? aggOf(insIpWin, addr) : null;
              if (win) win.ipTotalReqs += weight;
              const target = nonEmpty(typeof url[i] === "string" && urlKind === "s" ? (url[i] as string) : null);
              if ((wantInsIp || wantInsIpWin) && target !== null && containsAuthToken(target)) {
                if (win) {
                  win.authAttempts += weight;
                  (win.sketches.authPath ??= new Hll()).add(target);
                }
                if (s === 401 || s === 403) {
                  if (win) {
                    win.errors += weight;
                    win.requests += weight;
                  }
                  if (wantInsIp) {
                    const x = aggOf(insIp, addr);
                    x.errors += weight;
                    x.requests += weight;
                  }
                }
              }
              if ((wantInsIp || wantInsIpWin) && s === 404) {
                if (win) {
                  win.count += weight;
                  win.requests += weight;
                  if (target !== null) (win.sketches.notFoundPath ??= new Hll()).add(target);
                }
                if (wantInsIp) {
                  const x = aggOf(insIp, addr);
                  x.count += weight;
                  x.requests += weight;
                }
              }
              if (wantIpLs && target !== null && isNewProbeUrl(target)) {
                const ls = aggOf(ipLs, addr);
                ls.requests += weight;
                (ls.sketches.authPath ??= new Hll()).add(target);
                (ls.hists.elapsed ??= new Histogram()).add(Math.floor(t / 1000), weight);
              }
              if (wantIpOdc && target !== null && isDeepUrl(target)) {
                const ref = refererCol[i];
                if (ref == null || ref === "" || ref === "-") {
                  const odc = aggOf(ipOdc, addr);
                  odc.requests += weight;
                  (odc.sketches.authPath ??= new Hll()).add(target);
                }
              }
            }
            if (wantIpCa) {
              const cr = toFiniteNumber(connReqsCol[i]);
              if (cr !== null && cr > 0) {
                const ca = aggOf(ipCa, addr);
                ca.requests += weight;
                ca.elapsedSum += cr * weight;
                (ca.hists.elapsed ??= new Histogram()).add(Math.round(cr), weight);
              }
            }
            if (wantIpSh) {
              const sid = nonEmpty(edgeSidCol[i]);
              if (sid !== null) {
                const sh = aggOf(ipSh, addr);
                sh.requests += weight;
                (sh.sketches.authPath ??= new Hll()).add(sid);
              }
            }
          }

          if (wantLatCity) {
            const latCityName = nonEmpty(plainCity[i]);
            if (latCityName !== null) {
              const x = aggTriple(latCityTuples, latCityName, region[i] ?? null, plainCountry[i] ?? null);
              x.requests += weight;
              addElapsed(x, elapsed, weight);
            }
          }
          if (wantLatPop) {
            const popName = nonEmpty(pop[i]);
            if (popName !== null) {
              const x = aggOf(latPop, popName);
              x.requests += weight;
              addElapsed(x, elapsed, weight);
            }
          }
          if (wantLatServerRegion) {
            const serverRegionName = nonEmpty(serverRegion[i]);
            if (serverRegionName !== null) {
              const x = aggOf(latServerRegion, serverRegionName);
              x.requests += weight;
              addElapsed(x, elapsed, weight);
            }
          }
          if (wantLatMetroDr || wantLatAsnMetro) {
            const metroRaw = toFiniteNumber(metroCol[i]);
            const metroInt = metroRaw !== null ? Math.trunc(metroRaw) : null;
            if (metroInt !== null && metroInt > 0 && metroInt === metroRaw && Number.isSafeInteger(metroInt)) {
              if (wantLatMetroDr) {
                const dr = toFiniteNumber(deliveryRateCol[i]) ?? toFiniteNumber(tcpiDeliveryRateCol[i]);
                if (dr !== null && dr > 0) {
                  const drI = Math.round(dr);
                  if (drI > 0) {
                    const x = aggOf(latMetroDr, String(metroInt));
                    x.requests += weight;
                    addElapsed(x, drI, weight);
                  }
                }
              }
              if (wantLatAsnMetro && plainCountry[i] === "US") {
                const asnNum = toFiniteNumber(asn[i]);
                const rtt = toFiniteNumber(tcpRttCol[i]);
                if (asnNum !== null && Number.isSafeInteger(asnNum) && rtt !== null && rtt > 0) {
                  const x = aggPair(latAsnMetroPairs, asnNum, metroInt);
                  x.requests += weight;
                  addElapsed(x, Math.round(rtt), weight);
                }
              }
            }
          }
          if (wantInsAsn || wantInsAsnHealth) {
            const asnKey = fieldKey(asnKind, asn[i]);
            if (asnKey !== null) {
              if (wantInsAsn && proxy !== null) {
                const x = aggOf(insAsn, asnKey);
                x.requests += weight;
                if (proxy === "hosting") x.count += weight;
              }
              if (wantInsAsnHealth) {
                const h = aggOf(insAsnHealth, asnKey);
                h.requests += weight;
                const ploss = toFiniteNumber(plossCol[i]);
                if (ploss !== null) {
                  h.plossSum += ploss * weight;
                  h.plossCount += weight;
                }
                const rttvar = toFiniteNumber(rttvarCol[i]);
                if (rttvar !== null) {
                  h.rttvarSum += rttvar * weight;
                  h.rttvarCount += weight;
                }
                const retrans = toFiniteNumber(retransCol[i]);
                if (retrans !== null) {
                  h.retransSum += retrans * weight;
                  h.retrans += weight;
                }
              }
            }
          }
          if (wantInsAsnCTypeMix) {
            const cType = nonEmpty(cTypeCol[i]);
            if (cType !== null) {
              const x = aggPair(insAsnCTypePairs, cType, cSpeedCol[i] ?? null);
              x.requests += weight;
            }
          }

          const ottfbUs = (wantLatOttfb || wantLatTimeoutSplit || wantShieldRoutes) ? toNumber(ottfbCol[i]) : null;
          if (wantLatOttfb && ottfbUs !== null) {
            const x = aggOf(latOttfb, "all");
            x.requests += weight;
            addElapsed(x, Math.round(ottfbUs), weight);
          }
          if (wantLatTimeoutSplit) {
            const oconnectMs = toFiniteNumber(oconnectMsCol[i]);
            if (oconnectMs !== null) {
              const xc = aggOf(latTimeoutSplit, "connect");
              xc.requests += weight;
              addElapsed(xc, Math.round(oconnectMs * 1000), weight);
              if (ottfbUs !== null) {
                const xr = aggOf(latTimeoutSplit, "read");
                xr.requests += weight;
                addElapsed(xr, Math.max(0, Math.round(ottfbUs - oconnectMs * 1000)), weight);
              }
            }
          }
          if (wantShieldRoutes) {
            const ttfbVal = asFloat(ttfbCol[i]);
            const us = ottfbUs !== null ? Math.round(ottfbUs) : (ttfbVal !== null ? Math.round(ttfbVal * 1e6) : null);
            const isEdge = edgeCol[i];
            if (isEdge === false) {
              const prid = nonEmpty(pridCol[i]);
              if (prid !== null) {
                const list = shields.get(prid) ?? [];
                list.push({ pop: pop[i] ?? "", us, weight });
                shields.set(prid, list);
              }
            } else if (isEdge === true) {
              const rid = nonEmpty(ridCol[i]);
              if (rid !== null) edgeRows.push({ rid, pop: pop[i] ?? "", us, weight });
            }
          }
        }

        if (wantShieldRoutes) {
          for (const e of edgeRows) {
            const matched = shields.get(e.rid);
            if (!matched) continue;
            for (const sh of matched) {
              const agg = aggPair(shieldRoutePairs, e.pop, sh.pop);
              const weight = e.weight * sh.weight;
              agg.requests += weight;
              if (e.us !== null && sh.us !== null) {
                const delta = e.us - sh.us;
                (agg.hists.overhead ??= new Histogram()).add(delta, weight);
                if (delta < 0) agg.errors += weight;
              }
            }
          }
        }
      },
      finish(): Rollup {
        if (wantDimsCity) {
          for (const [k1, inner] of cityPairs) {
            for (const [k2, agg] of inner) cities.set(JSON.stringify([k1, k2]), agg);
          }
        }
        if (wantLatCity) {
          for (const [k1, mid] of latCityTuples) {
            for (const [k2, inner] of mid) {
              for (const [k3, agg] of inner) latCity.set(JSON.stringify([k1, k2, k3]), agg);
            }
          }
        }
        if (wantLatAsnMetro) {
          for (const [k1, inner] of latAsnMetroPairs) {
            for (const [k2, agg] of inner) latAsnMetro.set(JSON.stringify([k1, k2]), agg);
          }
        }
        if (wantInsAsnCTypeMix) {
          for (const [k1, inner] of insAsnCTypePairs) {
            for (const [k2, agg] of inner) insAsnCTypeMix.set(JSON.stringify([k1, k2]), agg);
          }
        }
        if (wantShieldRoutes) {
          for (const [k1, inner] of shieldRoutePairs) {
            for (const [k2, agg] of inner) shieldRoutes.set(JSON.stringify([k1, k2]), agg);
          }
        }
        if (wantInsIpWin) {
          for (const [ipKey, agg] of insIpWin) {
            if (agg.errors <= 0 && agg.count <= 0) {
              insIpWin.delete(ipKey);
            }
          }
        }
        if (wantRefStemCount && refStemCounts.size > 0) fields.set(REF_STEM, refStemCounts);
        const dims = new Map<string, Map<string, RollupAgg>>();
        if (wantDimsCity) dims.set("city", cities);
        if (wantDimsProto) dims.set("proto", protos);
        if (wantDimsOip && oips.size > 0) dims.set("oip", oips);
        const groups = new Map<string, Map<string, Map<string, RollupAgg>>>();
        if (wantCrawlerUa) groups.set("crawler_ua", new Map([["ua", crawlerUa]]));
        if (wantUrlGroup) {
          const urlFields = new Map<string, Map<string, RollupAgg>>();
          if (!isPartial || wantInsUrl) urlFields.set("url", insUrl);
          if (!isPartial || wantInsUrlPcr) urlFields.set("pcr", insUrlPcr);
          groups.set("ins_url", urlFields);
        }
        if (wantIpGroup) {
          const ipFields = new Map<string, Map<string, RollupAgg>>();
          if (!isPartial || wantInsIp) ipFields.set("ip", insIp);
          if ((!isPartial && !baseline) || wantInsIpWin) ipFields.set("ip_win", insIpWin);
          if (!isPartial || wantInsIpRsa) ipFields.set("ip_rsa", insIpRsa);
          if (!isPartial || wantFpCov) ipFields.set("fp_cov", fpCov);
          if (!isPartial || wantStaleBrowser) ipFields.set("stale_browser", staleBrowser);
          if (!isPartial || wantIpLs) ipFields.set("ip_ls", ipLs);
          if (!isPartial || wantIpOdc) ipFields.set("ip_odc", ipOdc);
          if (!isPartial || wantIpCa) ipFields.set("ip_ca", ipCa);
          if (!isPartial || wantIpSh) ipFields.set("ip_sh", ipSh);
          if (!isPartial || wantRfdJa4) ipFields.set("rfd_ja4", rfdJa4);
          if (!isPartial || wantRfdJa3) ipFields.set("rfd_ja3", rfdJa3);
          groups.set("ins_ip", ipFields);
        }
        if (wantLatGroup) {
          const latFields = new Map<string, Map<string, RollupAgg>>();
          if (!isPartial || wantLatCity) latFields.set("city", latCity);
          if (!isPartial || wantLatPop) latFields.set("pop", latPop);
          if (!isPartial || wantLatServerRegion) latFields.set("server_region", latServerRegion);
          if (!isPartial || wantLatOttfb) latFields.set("ottfb", latOttfb);
          if (!isPartial || wantLatTimeoutSplit) latFields.set("timeout_split", latTimeoutSplit);
          if (!isPartial || wantLatMetroDr) latFields.set("metro_dr", latMetroDr);
          if (!isPartial || wantLatAsnMetro) latFields.set("asn_metro", latAsnMetro);
          groups.set("ins_lat", latFields);
        }
        if (wantAsnGroup) {
          const asnFields = new Map<string, Map<string, RollupAgg>>();
          if (!isPartial || wantInsAsn) asnFields.set("asn", insAsn);
          if (!isPartial || wantInsAsnCTypeMix) asnFields.set("c_type_mix", insAsnCTypeMix);
          if (!isPartial || wantInsAsnHealth) asnFields.set("health", insAsnHealth);
          groups.set("ins_asn", asnFields);
        }
        if (wantUrls) groups.set("urls", new Map([["url", urls]]));
        if (wantShieldRoutes) groups.set("shield_routes", new Map([["route", shieldRoutes]]));
        const fieldTotals = wantFieldTotals
          ? new Map(DIMENSION_COUNTER_FIELDS.map((field) => {
              const map = fields.get(field);
              if (!map) return [field, extraDimTotals.get(field) ?? 0] as const;
              let total = 0;
              for (const count of map.values()) total += count;
              return [field, total] as const;
            }))
          : undefined;
        return {
          weightsExact,
          ...(minSampleProb < 1 || weightsExact ? { minSampleProb } : {}),
          dims,
          series: new Map(),
          seriesStepMs: SERIES_STEP_MS,
          fields,
          ...(fieldTotals ? { fieldTotals } : {}),
          fieldIpSketches,
          truncated: new Set(),
          uncutGroups: new Set([
            ...presentKeys,
            ...activeResidualFields.map((field) => `all_fields/${field}`),
          ]),
          groups,
          present: new Set([
            ...presentKeys,
            ...(activeKeys.has(STALE_BROWSER_EXACT_COVERAGE) || wantStaleBrowser ? [STALE_BROWSER_EXACT_COVERAGE] : []),
            ...(wantAnySourceField
              ? [...sourceFields ?? []]
                  .filter((field) => activeKeys.has(`ins_source/${field}`))
                  .map((field) => `ins_source/${field}`)
              : []),
            ...(unsampled ? [UNSAMPLED_INSIGHT_COVERAGE] : []),
            ...(activeKeys.has(POSITIVE_STATUS_COVERAGE) && positiveStatus ? [POSITIVE_STATUS_COVERAGE] : []),
            ...(activeKeys.has(PROBE_URL_ERRORS_COVERAGE) || wantInsUrl ? [PROBE_URL_ERRORS_COVERAGE] : []),
            ...((activeKeys.has(CONNECTION_MIX_EXACT_COVERAGE) || wantInsAsnCTypeMix) && connectionMixExact
              ? [CONNECTION_MIX_EXACT_COVERAGE]
              : []),
            ...(activeKeys.has(COMPLETE_SOURCE_COVERAGE) && completeSourceCoverage ? [COMPLETE_SOURCE_COVERAGE] : []),
          ]),
        };
      },
    };
  },
  };
  return residual;
}

export function createInsightsPartialResidual(
  keys: Iterable<string>,
  options?: { edgeOnly?: boolean; baseline?: boolean },
): RollupResidual {
  return createInsightsResidual({ ...options, keys });
}

export const INSIGHTS_RESIDUAL: RollupResidual = createInsightsResidual({ edgeOnly: false, baseline: false });
export const INSIGHTS_EDGE_ONLY_RESIDUAL: RollupResidual = createInsightsResidual({ edgeOnly: true, baseline: false });
export const INSIGHTS_BASELINE_RESIDUAL: RollupResidual = createInsightsResidual({ edgeOnly: false, baseline: true });
export const INSIGHTS_BASELINE_EDGE_ONLY_RESIDUAL: RollupResidual = createInsightsResidual({ edgeOnly: true, baseline: true });
