import { parquetMetadata } from "hyparquet";
import { Histogram } from "./dashboard/histogram";
import { Hll } from "./dashboard/hll";
import { readColumns } from "./dashboard/parquet";
import type { Rollup, RollupAgg, RollupResidual } from "./dashboard/rollup-query";
import {
  addElapsed,
  getOrCreateAgg as aggOf,
  parquetKind,
  type ParquetKind,
} from "./residual-primitives";

const SERIES_STEP_MS = 300_000;

/** The `all_fields` counts /insights reads (`insights-rollup.ts`); `ip` bounds content discovery. */
export const INSIGHTS_RESIDUAL_FIELDS = [
  "country", "p_type", "method", "referer", "ua", "asn", "cache", "transport", "ip",
  "ost", "waf_sig_ind", "tls_ciphers_sha", "ja4", "ja3", "c_type", "metro",
] as const;

const IP_SKETCH_FIELDS = ["tls_ciphers_sha", "ja4", "ja3"] as const;

const KEYS = new Set([
  "dims/city",
  "dims/proto",
  "dims/oip",
  ...INSIGHTS_RESIDUAL_FIELDS.map((field) => `all_fields/${field}`),
  ...IP_SKETCH_FIELDS.map((field) => `all_fields_ip/${field}`),
  "ins_url/url",
  "ins_ip/ip",
  "ins_ip/ip_win",
  "ins_lat/city",
  "ins_lat/pop",
  "ins_asn/asn",
  "urls/url",
  "shield_routes/route",
]);

/** Keys `present` in every v3 summary that has the full `/insights` rollup groups. */
const PRESENT = [
  "dims/city", "dims/proto", "dims/oip",
  "ins_url/url", "ins_ip/ip", "ins_ip/ip_win",
  "ins_lat/city", "ins_lat/pop", "ins_asn/asn",
  "urls/url", "shield_routes/route",
  ...IP_SKETCH_FIELDS.map((field) => `all_fields_ip/${field}`),
];

const COLUMNS = [
  "timestamp", "status", "cache", "url", "elapsed", "ip", "country", "geo_country", "city", "geo_city",
  "region", "pop", "asn", "p_type", "method", "referer", "ua", "transport", "protocol", "proto",
  "oip", "ost", "waf_sig", "tls_ciphers_sha", "ja4", "ja3", "rid", "prid", "edge", "ottfb", "ttfb",
  "c_type", "metro",
];

/** summary.rs `AUTH_TOKENS`, matched ASCII case-insensitively. */
const AUTH_TOKENS = [
  "login", "signin", "sign-in", "log-in", "auth", "oauth", "openid", "token", "sso", "saml", "session",
  "account", "password", "passwd", "passwrd", "credential", "xmlrpc", "mfa", "otp", "2fa", "verify",
];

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
export const INSIGHTS_RESIDUAL: RollupResidual = {
  id: "insights-residual-v5",
  columns: COLUMNS,
  maxBytes: 256 * 1024 * 1024,
  keys: KEYS,
  accumulate(fromMs, toMs) {
    const cities = new Map<string, RollupAgg>();
    const protos = new Map<string, RollupAgg>();
    const oips = new Map<string, RollupAgg>();
    const fields = new Map<string, Map<string, number>>(INSIGHTS_RESIDUAL_FIELDS.map((field) => [field, new Map()]));
    const fieldIpSketches = new Map<string, Map<string, Hll>>(IP_SKETCH_FIELDS.map((field) => [field, new Map()]));
    const insUrl = new Map<string, RollupAgg>();
    const insIp = new Map<string, RollupAgg>();
    const insIpWin = new Map<string, RollupAgg>();
    const latCity = new Map<string, RollupAgg>();
    const latPop = new Map<string, RollupAgg>();
    const insAsn = new Map<string, RollupAgg>();
    const urls = new Map<string, RollupAgg>();
    const shieldRoutes = new Map<string, RollupAgg>();
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, PARQUET_KIND_POLICY),
          ]),
        );
        if (kinds.get("timestamp") !== "ts") return;
        const { rows, columns } = await readColumns(file, COLUMNS.filter((name) => kinds.get(name)));
        const empty: ArrayLike<unknown> = { length: rows };
        const column = (name: string, kind: ParquetKind) =>
          kinds.get(name) === kind ? (columns.get(name) ?? empty) : empty;
        const str = (name: string) => column(name, "s") as ArrayLike<string | null | undefined>;
        const int = (name: string) => column(name, "i");
        const ts = column("timestamp", "ts");
        const status = int("status");
        const elapsedCol = int("elapsed");
        const ostCol = int("ost");
        const ottfbCol = columns.get("ottfb") ?? empty;
        const ttfbCol = columns.get("ttfb") ?? empty;
        const edgeCol = column("edge", "b");
        const [cache, ip, plainCountry, plainCity, region, pop, pType, protocol, protoCol, oipCol, wafSigCol, ridCol, pridCol] =
          ["cache", "ip", "country", "city", "region", "pop", "p_type", "protocol", "proto", "oip", "waf_sig", "rid", "prid"].map(str);
        const geoCountry = str("geo_country");
        const geoCity = str("geo_city");
        const urlKind = kinds.get("url") ?? null;
        const url = columns.get("url") ?? empty;
        const asnKind = kinds.get("asn") ?? null;
        const asn = columns.get("asn") ?? empty;
        const physicalFields = INSIGHTS_RESIDUAL_FIELDS.filter((f) => f !== "waf_sig_ind");
        const fieldCols = physicalFields.map((field) => ({
          name: field,
          counts: fields.get(field)!,
          kind: kinds.get(field) ?? null,
          values: columns.get(field) ?? empty,
        }));
        const sketchCols = IP_SKETCH_FIELDS.map((field) => ({
          sketches: fieldIpSketches.get(field)!,
          kind: kinds.get(field) ?? null,
          values: columns.get(field) ?? empty,
        }));
        const wafCounts = fields.get("waf_sig_ind")!;
        const nonEmpty = (v: string | null | undefined) => (v ? v : null);
        const shields = new Map<string, Array<{ pop: string; us: number | null }>>();
        const edgeRows: Array<{ rid: string; pop: string; us: number | null }> = [];
        const asFloat = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? v : typeof v === "bigint" ? Number(v) : null);

        for (let i = 0; i < rows; i++) {
          const t = toNumber(ts[i]);
          if (t === null || t < fromMs || t >= toMs) continue;
          const s = toNumber(status[i]);
          const elapsed = toNumber(elapsedCol[i]);
          const ost = toNumber(ostCol[i]);
          const c = cache[i] ?? null;

          const city = aggOf(cities, JSON.stringify([
            geoCountry[i] ?? plainCountry[i] ?? "Unknown",
            geoCity[i] ?? plainCity[i] ?? "Unknown",
          ]));
          city.requests += 1;
          if (s !== null && (s >= 400 || s === 0)) city.errors += 1;
          if (s !== null && s >= 500 && s <= 599) city.status5xx += 1;

          const proto = aggOf(protos, nonEmpty(protocol[i]) ?? nonEmpty(protoCol[i]) ?? "Other");
          proto.requests += 1;
          if (s !== null && (s >= 400 || s === 0)) proto.errors += 1;
          if (s !== null && s >= 500 && s <= 599) proto.status5xx += 1;

          const oip = nonEmpty(oipCol[i]);
          if (oip !== null) {
            const o = aggOf(oips, oip);
            o.requests += 1;
            if (ost !== null) {
              o.ostTotal += 1;
              if (ost >= 500 && ost < 600) o.ost5xx += 1;
            }
          }

          for (const { counts, kind, values } of fieldCols) {
            const key = fieldKey(kind, values[i]);
            if (key !== null) counts.set(key, (counts.get(key) ?? 0) + 1);
          }

          const rawWafSig = wafSigCol[i];
          if (typeof rawWafSig === "string") {
            for (const part of rawWafSig.split(",")) {
              const token = part.trim();
              if (token) wafCounts.set(token, (wafCounts.get(token) ?? 0) + 1);
            }
          }

          const urlKey = fieldKey(urlKind, url[i]);
          if (urlKey !== null) {
            const u = aggOf(insUrl, urlKey);
            u.requests += 1;
            if (s !== null && s >= 500) u.status5xx += 1;
            if (c?.startsWith("HIT")) u.hitRequests += 1;
            if (c?.startsWith("MISS")) u.missRequests += 1;
            if (c?.startsWith("PASS")) u.passRequests += 1;
            const timed = aggOf(urls, urlKey);
            timed.requests += 1;
            addElapsed(timed, elapsed);
          }

          const addr = nonEmpty(ip[i]);
          if (addr !== null) {
            for (const { sketches, kind, values } of sketchCols) {
              const key = fieldKey(kind, values[i]);
              if (key !== null && key !== "") {
                let hll = sketches.get(key);
                if (!hll) {
                  hll = new Hll();
                  sketches.set(key, hll);
                }
                hll.add(addr);
              }
            }
            const win = aggOf(insIpWin, addr);
            win.ipTotalReqs += 1;
            const target = nonEmpty(typeof url[i] === "string" && urlKind === "s" ? (url[i] as string) : null);
            if (target !== null && containsAuthToken(target)) {
              win.authAttempts += 1;
              (win.sketches.authPath ??= new Hll()).add(target);
              if (s === 401 || s === 403) {
                win.errors += 1;
                win.requests += 1;
                const x = aggOf(insIp, addr);
                x.errors += 1;
                x.requests += 1;
              }
            }
            if (s === 404) {
              win.count += 1;
              win.requests += 1;
              const x = aggOf(insIp, addr);
              x.count += 1;
              x.requests += 1;
              if (target !== null) (win.sketches.notFoundPath ??= new Hll()).add(target);
            }
          }

          const latCityName = nonEmpty(plainCity[i]);
          if (latCityName !== null) {
            const x = aggOf(latCity, JSON.stringify([latCityName, region[i] ?? null, plainCountry[i] ?? null]));
            x.requests += 1;
            addElapsed(x, elapsed);
          }
          const popName = nonEmpty(pop[i]);
          if (popName !== null) {
            const x = aggOf(latPop, popName);
            x.requests += 1;
            addElapsed(x, elapsed);
          }
          const proxy = nonEmpty(pType[i]);
          const asnKey = proxy === null ? null : fieldKey(asnKind, asn[i]);
          if (asnKey !== null) {
            const x = aggOf(insAsn, asnKey);
            x.requests += 1;
            if (proxy === "hosting") x.count += 1;
          }

          const ottfbUs = toNumber(ottfbCol[i]);
          const ttfbVal = asFloat(ttfbCol[i]);
          const us = ottfbUs !== null ? Math.round(ottfbUs) : (ttfbVal !== null ? Math.round(ttfbVal * 1e6) : null);
          const isEdge = edgeCol[i];
          if (isEdge === false) {
            const prid = nonEmpty(pridCol[i]);
            if (prid !== null) {
              const list = shields.get(prid) ?? [];
              list.push({ pop: pop[i] ?? "", us });
              shields.set(prid, list);
            }
          } else if (isEdge === true) {
            const rid = nonEmpty(ridCol[i]);
            if (rid !== null) edgeRows.push({ rid, pop: pop[i] ?? "", us });
          }
        }

        for (const e of edgeRows) {
          const matched = shields.get(e.rid);
          if (!matched) continue;
          for (const sh of matched) {
            const agg = aggOf(shieldRoutes, JSON.stringify([e.pop, sh.pop]));
            agg.requests += 1;
            if (e.us !== null && sh.us !== null) {
              const delta = e.us - sh.us;
              (agg.hists.overhead ??= new Histogram()).add(delta);
              if (delta < 0) agg.errors += 1;
            }
          }
        }
      },
      finish(): Rollup {
        const dims = new Map<string, Map<string, RollupAgg>>([["city", cities], ["proto", protos]]);
        if (oips.size > 0) dims.set("oip", oips);
        return {
          dims,
          series: new Map(),
          seriesStepMs: SERIES_STEP_MS,
          fields,
          fieldIpSketches,
          truncated: new Set(),
          groups: new Map([
            ["ins_url", new Map([["url", insUrl]])],
            ["ins_ip", new Map([["ip", insIp], ["ip_win", insIpWin]])],
            ["ins_lat", new Map([["city", latCity], ["pop", latPop]])],
            ["ins_asn", new Map([["asn", insAsn]])],
            ["urls", new Map([["url", urls]])],
            ["shield_routes", new Map([["route", shieldRoutes]])],
          ]),
          present: new Set(PRESENT),
        };
      },
    };
  },
};
