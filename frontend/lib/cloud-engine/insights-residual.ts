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

const SHIELD_COLUMNS = new Set(["rid", "prid", "edge", "ttfb"]);
const EDGE_ONLY_COLUMNS = COLUMNS.filter((name) => !SHIELD_COLUMNS.has(name));
const EDGE_ONLY_KEYS = new Set([...KEYS].filter((key) => key !== "shield_routes/route"));
const EDGE_ONLY_PRESENT = PRESENT.filter((key) => key !== "shield_routes/route");

function createInsightsResidual(edgeOnly: boolean): RollupResidual {
  const columns = edgeOnly ? EDGE_ONLY_COLUMNS : COLUMNS;
  const keys = edgeOnly ? EDGE_ONLY_KEYS : KEYS;
  const presentKeys = edgeOnly ? EDGE_ONLY_PRESENT : PRESENT;
  return {
    id: edgeOnly ? "insights-residual-v15-edge-only" : "insights-residual-v15",
    columns,
    maxBytes: 256 * 1024 * 1024,
    preferRanges: true,
    keys,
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
    const fields = new Map<string, Map<string, number>>(INSIGHTS_RESIDUAL_FIELDS.map((field) => [field, new Map()]));
    const refStemCounts = new Map<string, number>();
    const fieldIpSketches = new Map<string, Map<string, Hll>>(IP_SKETCH_FIELDS.map((field) => [field, new Map()]));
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
        const hasEncodingCol = ["content_encoding", "resp_header_content_encoding"].some((name) =>
          kinds.get(name) === "s" && Array.prototype.some.call(readCols.get(name) ?? [], (value) => value != null));
        if (!hasEncodingCol) covered.delete("resp_header_content_encoding");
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
        const physicalFields = INSIGHTS_RESIDUAL_FIELDS.filter((f) => f !== "waf_sig_ind");
        const fieldCols = physicalFields.map((field) => ({
          name: field,
          counts: fields.get(field)!,
          kind: kinds.get(field) ?? null,
          values: readCols.get(field) ?? empty,
        }));
        const sketchCols = (["tls_ciphers_sha", "ja4", "ja3"] as const).map((field) => ({
          sketches: fieldIpSketches.get(field)!,
          kind: kinds.get(field) ?? null,
          values: readCols.get(field) ?? empty,
        }));
        const refStemSketches = fieldIpSketches.get(REF_STEM)!;
        const addDistinct = Hll.cachedAdder();
        const wafCounts = fields.get("waf_sig_ind")!;
        const nonEmpty = (v: string | null | undefined) => (v ? v : null);
        const shields = new Map<string, Array<{ pop: string; us: number | null; weight: number }>>();
        const edgeRows: Array<{ rid: string; pop: string; us: number | null; weight: number }> = [];
        const asFloat = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : typeof v === "bigint" ? Number(v) : null);

        for (let i = 0; i < rows; i++) {
          const t = toNumber(ts[i]);
          if (t === null || t < fromMs || t >= toMs) continue;
          if (!validConnectionColumns) connectionMixExact = false;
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
          if ((!sourceFields || sourceFields.size) && !seenSourceMarkers.has(marker)) {
            if (seenSourceMarkers.size < 128) seenSourceMarkers.add(marker);
            const rowFields = sourceFieldsFromMarker(marker, covered);
            sourceFields = sourceFields ? new Set([...sourceFields].filter((field) => rowFields.has(field))) : rowFields;
          }
          const s = toNumber(status[i]);
          if (s === null || !Number.isInteger(s) || s <= 0) positiveStatus = false;
          const elapsed = toNumber(elapsedCol[i]);
          const ost = toNumber(ostCol[i]);
          const c = cache[i] ?? null;

          const city = aggPair(
            cityPairs,
            geoCountry[i] ?? plainCountry[i] ?? "Unknown",
            geoCity[i] ?? plainCity[i] ?? "Unknown",
          );
          city.requests += weight;
          if (s !== null && (s >= 400 || s === 0)) city.errors += weight;
          if (s !== null && s >= 500 && s <= 599) city.status5xx += weight;

          const proto = aggOf(protos, nonEmpty(protocol[i]) ?? nonEmpty(protoCol[i]) ?? "Other");
          const respBytes = toNumber(respBytesCol[i]) ?? 0;
          proto.requests += weight;
          proto.respBytes += respBytes * weight;
          if (s !== null && (s >= 400 || s === 0)) proto.errors += weight;
          if (s !== null && s >= 500 && s <= 599) proto.status5xx += weight;

          const oip = nonEmpty(oipCol[i]);
          if (oip !== null) {
            const o = aggOf(oips, oip);
            o.requests += weight;
            if (ost !== null) {
              o.ostTotal += weight;
              if (ost >= 500 && ost < 600) o.ost5xx += weight;
            }
          }

          for (const { counts, kind, values } of fieldCols) {
            const key = fieldKey(kind, values[i]);
            if (key !== null) counts.set(key, (counts.get(key) ?? 0) + weight);
          }

          const rawWafSig = wafSigCol[i];
          if (typeof rawWafSig === "string") {
            for (const part of rawWafSig.split(",")) {
              const token = part.trim();
              if (token) wafCounts.set(token, (wafCounts.get(token) ?? 0) + weight);
            }
          }

          const urlKey = fieldKey(urlKind, url[i]);
          if (urlKey !== null) {
            const u = aggOf(insUrl, urlKey);
            u.requests += weight;
            if (s !== null && s >= 400) u.errors += weight;
            if (s !== null && s >= 500) u.status5xx += weight;
            const outcome = cacheOutcome(c);
            if (outcome === "hit") u.hitRequests += weight;
            else if (outcome === "miss") u.missRequests += weight;
            else if (outcome === "pass") u.passRequests += weight;
            if (hasEncodingCol && s === 200 && respBytes >= 1024 && isCompressiblePcrUrl(urlKey)) {
              const pcr = aggOf(insUrlPcr, urlKey);
              pcr.requests += weight;
              if (!isCompressedEncoding(encCol[i] || respEncCol[i] || "")) pcr.count += weight;
            }
            const timed = aggOf(urls, urlKey);
            timed.requests += weight;
            addElapsed(timed, elapsed, weight);
          }

          const addr = nonEmpty(ip[i]);
          if (addr !== null && hasReqHeaderBytesCol) {
            const rsa = aggOf(insIpRsa, addr);
            rsa.requests += weight;
            const hdrBytes = toFiniteNumber(reqHeaderBytesCol[i]);
            if (hdrBytes !== null && hdrBytes >= 0) {
              rsa.count += weight;
              rsa.elapsedSum += hdrBytes * weight;
            }
          }
          if (nonEmpty(ja4Col[i]) !== null) {
            aggOf(fpCov, "ja4").requests += weight;
          }
          if (nonEmpty(ja3Col[i]) !== null) {
            aggOf(fpCov, "ja3").requests += weight;
          }
          const uaVal = nonEmpty(uaCol[i]);
          if (uaVal !== null) {
            if (CRAWLER_UA.test(uaVal)) {
              const crawler = aggOf(crawlerUa, uaVal);
              crawler.requests += weight;
              crawler.respBytes += respBytes * weight;
            }
            const major = staleChromeMajor(uaVal);
            if (major !== null) {
              const sb = aggOf(staleBrowser, `Chrome ${major}`);
              sb.requests += weight;
              if (addr !== null) addDistinct(sb.sketches.authPath ??= new Hll(), addr);
            }
          }

          const proxy = nonEmpty(pType[i]);
          if (proxy !== "hosting") {
            const asnNum = toFiniteNumber(asn[i]);
            const rfdAsnKey = asnNum !== null && Number.isSafeInteger(asnNum)
              ? String(asnNum)
              : fieldKey(asnKind, asn[i]);
            const fpJa4 = nonEmpty(ja4Col[i]);
            if (fpJa4 !== null) {
              const agg = aggOf(rfdJa4, fpJa4);
              agg.requests += weight;
              if (addr !== null) addDistinct(agg.sketches.authPath ??= new Hll(), addr);
              if (rfdAsnKey !== null && rfdAsnKey !== "") addDistinct(agg.sketches.notFoundPath ??= new Hll(), rfdAsnKey);
            }
            const fpJa3 = nonEmpty(ja3Col[i]);
            if (fpJa3 !== null) {
              const agg = aggOf(rfdJa3, fpJa3);
              agg.requests += weight;
              if (addr !== null) addDistinct(agg.sketches.authPath ??= new Hll(), addr);
              if (rfdAsnKey !== null && rfdAsnKey !== "") addDistinct(agg.sketches.notFoundPath ??= new Hll(), rfdAsnKey);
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
            const stem = refStem(addr, uaVal ?? "", refererCol[i] ?? "", asciiLower);
            if (stem !== null) {
              refStemCounts.set(stem, (refStemCounts.get(stem) ?? 0) + weight);
              let hll = refStemSketches.get(stem);
              if (!hll) {
                hll = new Hll();
                refStemSketches.set(stem, hll);
              }
              addDistinct(hll, addr);
            }
            const win = aggOf(insIpWin, addr);
            win.ipTotalReqs += weight;
            const target = nonEmpty(typeof url[i] === "string" && urlKind === "s" ? (url[i] as string) : null);
            if (target !== null && containsAuthToken(target)) {
              win.authAttempts += weight;
              (win.sketches.authPath ??= new Hll()).add(target);
              if (s === 401 || s === 403) {
                win.errors += weight;
                win.requests += weight;
                const x = aggOf(insIp, addr);
                x.errors += weight;
                x.requests += weight;
              }
            }
            if (s === 404) {
              win.count += weight;
              win.requests += weight;
              const x = aggOf(insIp, addr);
              x.count += weight;
              x.requests += weight;
              if (target !== null) (win.sketches.notFoundPath ??= new Hll()).add(target);
            }
            if (target !== null && isNewProbeUrl(target)) {
              const ls = aggOf(ipLs, addr);
              ls.requests += weight;
              (ls.sketches.authPath ??= new Hll()).add(target);
              (ls.hists.elapsed ??= new Histogram()).add(Math.floor(t / 1000), weight);
            }
            if (target !== null && isDeepUrl(target)) {
              const ref = refererCol[i];
              if (ref == null || ref === "" || ref === "-") {
                const odc = aggOf(ipOdc, addr);
                odc.requests += weight;
                (odc.sketches.authPath ??= new Hll()).add(target);
              }
            }
            const cr = toFiniteNumber(connReqsCol[i]);
            if (cr !== null && cr > 0) {
              const ca = aggOf(ipCa, addr);
              ca.requests += weight;
              ca.elapsedSum += cr * weight;
              (ca.hists.elapsed ??= new Histogram()).add(Math.round(cr), weight);
            }
            const sid = nonEmpty(edgeSidCol[i]);
            if (sid !== null) {
              const sh = aggOf(ipSh, addr);
              sh.requests += weight;
              (sh.sketches.authPath ??= new Hll()).add(sid);
            }
          }

          const latCityName = nonEmpty(plainCity[i]);
          if (latCityName !== null) {
            const x = aggTriple(latCityTuples, latCityName, region[i] ?? null, plainCountry[i] ?? null);
            x.requests += weight;
            addElapsed(x, elapsed, weight);
          }
          const popName = nonEmpty(pop[i]);
          if (popName !== null) {
            const x = aggOf(latPop, popName);
            x.requests += weight;
            addElapsed(x, elapsed, weight);
          }
          const serverRegionName = nonEmpty(serverRegion[i]);
          if (serverRegionName !== null) {
            const x = aggOf(latServerRegion, serverRegionName);
            x.requests += weight;
            addElapsed(x, elapsed, weight);
          }
          const metroRaw = toFiniteNumber(metroCol[i]);
          const metroInt = metroRaw !== null ? Math.trunc(metroRaw) : null;
          if (metroInt !== null && metroInt > 0 && metroInt === metroRaw && Number.isSafeInteger(metroInt)) {
            const dr = toFiniteNumber(deliveryRateCol[i]) ?? toFiniteNumber(tcpiDeliveryRateCol[i]);
            if (dr !== null && dr > 0) {
              const drI = Math.round(dr);
              if (drI > 0) {
                const x = aggOf(latMetroDr, String(metroInt));
                x.requests += weight;
                addElapsed(x, drI, weight);
              }
            }
            if (plainCountry[i] === "US") {
              const asnNum = toFiniteNumber(asn[i]);
              const rtt = toFiniteNumber(tcpRttCol[i]);
              if (asnNum !== null && Number.isSafeInteger(asnNum) && rtt !== null && rtt > 0) {
                const x = aggPair(latAsnMetroPairs, asnNum, metroInt);
                x.requests += weight;
                addElapsed(x, Math.round(rtt), weight);
              }
            }
          }
          const asnKey = fieldKey(asnKind, asn[i]);
          if (asnKey !== null) {
            if (proxy !== null) {
              const x = aggOf(insAsn, asnKey);
              x.requests += weight;
              if (proxy === "hosting") x.count += weight;
            }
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
          const cType = nonEmpty(cTypeCol[i]);
          if (cType !== null) {
            const x = aggPair(insAsnCTypePairs, cType, cSpeedCol[i] ?? null);
            x.requests += weight;
          }

          const ottfbUs = toNumber(ottfbCol[i]);
          if (ottfbUs !== null) {
            const x = aggOf(latOttfb, "all");
            x.requests += weight;
            addElapsed(x, Math.round(ottfbUs), weight);
          }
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
      },
      finish(): Rollup {
        for (const [k1, inner] of cityPairs) {
          for (const [k2, agg] of inner) cities.set(JSON.stringify([k1, k2]), agg);
        }
        for (const [k1, mid] of latCityTuples) {
          for (const [k2, inner] of mid) {
            for (const [k3, agg] of inner) latCity.set(JSON.stringify([k1, k2, k3]), agg);
          }
        }
        for (const [k1, inner] of latAsnMetroPairs) {
          for (const [k2, agg] of inner) latAsnMetro.set(JSON.stringify([k1, k2]), agg);
        }
        for (const [k1, inner] of insAsnCTypePairs) {
          for (const [k2, agg] of inner) insAsnCTypeMix.set(JSON.stringify([k1, k2]), agg);
        }
        for (const [k1, inner] of shieldRoutePairs) {
          for (const [k2, agg] of inner) shieldRoutes.set(JSON.stringify([k1, k2]), agg);
        }
        for (const [ipKey, agg] of insIpWin) {
          if (agg.errors <= 0 && agg.count <= 0) {
            insIpWin.delete(ipKey);
          }
        }
        if (refStemCounts.size > 0) fields.set(REF_STEM, refStemCounts);
        const dims = new Map<string, Map<string, RollupAgg>>([["city", cities], ["proto", protos]]);
        if (oips.size > 0) dims.set("oip", oips);
        return {
          weightsExact,
          ...(minSampleProb < 1 || weightsExact ? { minSampleProb } : {}),
          dims,
          series: new Map(),
          seriesStepMs: SERIES_STEP_MS,
          fields,
          fieldTotals: new Map(Object.values(INSIGHT_DIMENSION_COUNTERS).map((field) => {
            let total = 0;
            for (const count of fields.get(field)!.values()) total += count;
            return [field, total];
          })),
          fieldIpSketches,
          truncated: new Set(),
          uncutGroups: new Set([...presentKeys, ...INSIGHTS_RESIDUAL_FIELDS.map((field) => `all_fields/${field}`)]),
          groups: new Map([
            ["crawler_ua", new Map([["ua", crawlerUa]])],
            ["ins_url", new Map([["url", insUrl], ["pcr", insUrlPcr]])],
            ["ins_ip", new Map([
              ["ip", insIp],
              ["ip_win", insIpWin],
              ["ip_rsa", insIpRsa],
              ["fp_cov", fpCov],
              ["stale_browser", staleBrowser],
              ["ip_ls", ipLs],
              ["ip_odc", ipOdc],
              ["ip_ca", ipCa],
              ["ip_sh", ipSh],
              ["rfd_ja4", rfdJa4],
              ["rfd_ja3", rfdJa3],
            ])],
            ["ins_lat", new Map([
              ["city", latCity],
              ["pop", latPop],
              ["server_region", latServerRegion],
              ["ottfb", latOttfb],
              ["timeout_split", latTimeoutSplit],
              ["metro_dr", latMetroDr],
              ["asn_metro", latAsnMetro],
            ])],
            ["ins_asn", new Map([["asn", insAsn], ["c_type_mix", insAsnCTypeMix], ["health", insAsnHealth]])],
            ["urls", new Map([["url", urls]])],
            ...(edgeOnly ? [] : [["shield_routes", new Map([["route", shieldRoutes]])] as const]),
          ]),
          present: new Set([
            ...presentKeys,
            STALE_BROWSER_EXACT_COVERAGE,
            ...[...sourceFields ?? []].map((field) => `ins_source/${field}`),
            ...(unsampled ? [UNSAMPLED_INSIGHT_COVERAGE] : []),
            ...(positiveStatus ? [POSITIVE_STATUS_COVERAGE] : []),
            PROBE_URL_ERRORS_COVERAGE,
            ...(connectionMixExact ? [CONNECTION_MIX_EXACT_COVERAGE] : []),
            ...(completeSourceCoverage ? [COMPLETE_SOURCE_COVERAGE] : []),
          ]),
        };
      },
    };
  },
  };
}

export const INSIGHTS_RESIDUAL: RollupResidual = createInsightsResidual(false);
export const INSIGHTS_EDGE_ONLY_RESIDUAL: RollupResidual = createInsightsResidual(true);
