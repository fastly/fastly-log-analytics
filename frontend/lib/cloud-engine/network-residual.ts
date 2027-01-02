import { cacheOutcome, type CacheOutcome } from "./cache-state";
import { parquetMetadata } from "hyparquet";
import { Histogram } from "./dashboard/histogram";
import { readColumns } from "./dashboard/parquet";
import { sourceFieldsFromMarker, sourceMarkerCompleteProbabilityV2, UNSAMPLED_SOURCE_COVERAGE } from "./source-coverage";
import {
  DEFAULT_RESIDUAL_MAX_BYTES,
  type Rollup,
  type RollupAgg,
  type RollupResidual,
  type RollupSample,
} from "./dashboard/rollup-query";
import {
  getOrCreateAgg,
  getOrCreateSeriesBucket,
  parquetKind,
  sampleKey,
  toBoolean,
  toFiniteNumber,
  toStringValue,
  trimSamples,
  type ParquetKind,
} from "./residual-primitives";

const FIVE_MINUTES_MS = 300_000;
const SAMPLE_K = 300;
const CITY_SERIES = ["city", "metro_city"] as const;

const PRESENT = [
  "dims/country",
  "dims/asn",
  "dims/city",
  "dims/pop",
  "dims/proto",
  "series5/overall",
  "series5/asn",
  "series5/city",
  "series5/metro_city",
  "series5/origin",
  "quality/overall",
  "quality/asn",
  "quality/region",
  "transport/overall",
  "transport/proto",
  "transport/connection",
] as const;

const RETRANS_SOURCE = new Set(["retrans"]);
const MAX_RETRANS_COUNTER_TEXT = "9223372036854775807";
const MAX_RETRANS_COUNTER = BigInt(MAX_RETRANS_COUNTER_TEXT);
const KEYS = new Set<string>([...PRESENT, "sample", UNSAMPLED_SOURCE_COVERAGE]);

const COLUMNS = [
  "timestamp",
  "status",
  "cache",
  "resp_bytes",
  "resp_body_size",
  "country",
  "geo_country",
  "city",
  "geo_city",
  "region",
  "geo_region",
  "asn",
  "as_name",
  "client_as_name",
  "pop",
  "proto",
  "protocol",
  "transport",
  "sample_prob",
  "rtt",
  "tcp_rtt",
  "client_rtt_us",
  "client_tcpi_rtt",
  "ploss",
  "client_ploss",
  "cwnd",
  "client_cwnd",
  "rttvar",
  "client_tcpi_rttvar",
  "retrans",
  "_fla_source_fields_v1",
  "client_tcpi_total_retrans",
  "delivery_rate",
  "client_tcpi_delivery_rate",
  "lat",
  "lon",
  "metro",
  "ttfb",
  "elapsed",
  "time_elapsed_usec",
  "url",
  "edge",
] as const;

const PARQUET_KIND_POLICY = { boolean: true, int32: true, float32: true } as const;
const NON_EMPTY_STRING_POLICY = { empty: "reject" } as const;

function nonEmptyStr(v: unknown): string | null {
  return toStringValue(v, NON_EMPTY_STRING_POLICY);
}

function counter(value: unknown): number | null {
  if (typeof value === "string") {
    const text = value.replace(/^ +| +$/g, "");
    if (!/^[0-9]+([.]0+)?$/.test(text)) return null;
    const whole = text.split(".", 1)[0].replace(/^0+/, "") || "0";
    if (whole.length > MAX_RETRANS_COUNTER_TEXT.length
        || (whole.length === MAX_RETRANS_COUNTER_TEXT.length && whole > MAX_RETRANS_COUNTER_TEXT)) return null;
    return Number(whole);
  }
  if (typeof value === "bigint") {
    return value >= 0 && value <= MAX_RETRANS_COUNTER ? Number(value) : null;
  }
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function addNetDim(
  agg: RollupAgg,
  s5: boolean,
  outcome: CacheOutcome,
  bytes: number,
  rtt: number | null,
  ploss: number | null,
  cwnd: number | null,
  rttvar: number | null,
  retrans: boolean,
  ttfbUs: number | null,
  withTtfb: boolean,
  label: string | null,
) {
  agg.requests += 1;
  if (s5) agg.status5xx += 1;
  if (outcome === "hit") agg.cacheHits += 1;
  else if (outcome === "miss") agg.missRequests += 1;
  agg.respBytes += bytes;
  if (rtt !== null) {
    const r = Math.round(rtt);
    agg.rttSum += r;
    agg.rttCount += 1;
    (agg.hists.rtt ??= new Histogram()).add(r);
  }
  if (ploss !== null) {
    agg.plossSum += ploss;
    agg.plossCount += 1;
  }
  if (cwnd !== null) {
    agg.cwndSum += cwnd;
    agg.cwndCount += 1;
  }
  if (rttvar !== null) {
    agg.rttvarSum += rttvar;
    agg.rttvarCount += 1;
  }
  if (retrans) agg.retrans += 1;
  if (withTtfb && ttfbUs !== null) {
    (agg.hists.ttfb ??= new Histogram()).add(ttfbUs);
  }
  if (label !== null && (agg.label === null || label < agg.label)) {
    agg.label = label;
  }
}

const POP_HEALTH_COLUMNS = [
  "timestamp",
  "status",
  "cache",
  "resp_bytes",
  "resp_body_size",
  "pop",
  "rtt",
  "tcp_rtt",
  "client_rtt_us",
  "client_tcpi_rtt",
  "ploss",
  "client_ploss",
  "ttfb",
] as const;

const POP_HEALTH_KEYS = new Set<string>(["dims/pop"]);

/** Narrow residual for legacy hour bundles whose `dims/pop` lacks v2 cache classification. */
export const POP_HEALTH_RESIDUAL: RollupResidual = {
  id: "network-pop-health-residual-v1",
  columns: POP_HEALTH_COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: POP_HEALTH_KEYS,
  accumulate(fromMs, toMs) {
    const dimPop = new Map<string, RollupAgg>();
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, PARQUET_KIND_POLICY),
          ]),
        );
        if (kinds.get("timestamp") !== "ts") return;
        const { rows, columns } = await readColumns(file, POP_HEALTH_COLUMNS.filter((name) => kinds.get(name)));
        const empty: ArrayLike<unknown> = { length: rows };
        const ts = columns.get("timestamp") ?? empty;
        const statusCol = columns.get("status") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;
        const respBytesCol = columns.get("resp_bytes") ?? empty;
        const bodySizeCol = columns.get("resp_body_size") ?? empty;
        const popCol = columns.get("pop") ?? empty;
        const rttCol = columns.get("rtt") ?? empty;
        const tcpRttCol = columns.get("tcp_rtt") ?? empty;
        const clientRttCol = columns.get("client_rtt_us") ?? empty;
        const clientTcpiRttCol = columns.get("client_tcpi_rtt") ?? empty;
        const plossCol = columns.get("ploss") ?? empty;
        const clientPlossCol = columns.get("client_ploss") ?? empty;
        const ttfbCol = columns.get("ttfb") ?? empty;

        for (let i = 0; i < rows; i++) {
          const tsMs = toFiniteNumber(ts[i]);
          if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
          const pop = nonEmptyStr(popCol[i]);
          if (pop === null) continue;
          const status = toFiniteNumber(statusCol[i]);
          const s5 = status !== null && status >= 500 && status <= 599;
          const outcome = cacheOutcome(nonEmptyStr(cacheCol[i]));
          const bytes = toFiniteNumber(respBytesCol[i]) ?? toFiniteNumber(bodySizeCol[i]) ?? 0;
          const rtt = toFiniteNumber(rttCol[i]) ??
            toFiniteNumber(tcpRttCol[i]) ??
            toFiniteNumber(clientRttCol[i]) ??
            toFiniteNumber(clientTcpiRttCol[i]);
          const ploss = toFiniteNumber(plossCol[i]) ?? toFiniteNumber(clientPlossCol[i]);
          const ttfbS = toFiniteNumber(ttfbCol[i]);
          const ttfbUs = ttfbS !== null && ttfbS >= 0 ? Math.round(ttfbS * 1_000_000) : null;
          const agg = getOrCreateAgg(dimPop, pop);
          addNetDim(agg, s5, outcome, bytes, rtt, ploss, null, null, false, ttfbUs, true, null);
          agg.cacheV2Requests += 1;
        }
      },
      finish(): Rollup {
        return {
          dims: new Map([["pop", dimPop]]),
          series: new Map(),
          seriesStepMs: FIVE_MINUTES_MS,
          fields: new Map(),
          truncated: new Set(),
          present: new Set(POP_HEALTH_KEYS),
        };
      },
    };
  },
};

const SHIELDING_PREFLIGHT_COLUMNS = ["timestamp", "edge"] as const;
const SHIELDING_PREFLIGHT_KEYS = new Set<string>(["series5/origin"]);

/** Minimal 2-column residual for standalone `shielding_analysis` zero-shield preflight. */
export const SHIELDING_PREFLIGHT_RESIDUAL: RollupResidual = {
  id: "network-shielding-preflight-v1",
  columns: SHIELDING_PREFLIGHT_COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: SHIELDING_PREFLIGHT_KEYS,
  accumulate(fromMs, toMs) {
    const series5 = new Map<string, Map<string, Map<number, RollupAgg>>>();
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, PARQUET_KIND_POLICY),
          ]),
        );
        if (kinds.get("timestamp") !== "ts") return;
        const { rows, columns } = await readColumns(
          file,
          SHIELDING_PREFLIGHT_COLUMNS.filter((name) => kinds.get(name)),
        );
        const empty: ArrayLike<unknown> = { length: rows };
        const ts = columns.get("timestamp") ?? empty;
        const edgeCol = columns.get("edge") ?? empty;
        for (let i = 0; i < rows; i++) {
          const tsMs = toFiniteNumber(ts[i]);
          if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
          const edge = toBoolean(edgeCol[i]);
          if (edge === null) continue;
          const bucket = Math.floor(tsMs / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
          getOrCreateSeriesBucket(series5, "origin", edge ? "true" : "false", bucket).requests += 1;
        }
      },
      finish(): Rollup {
        return {
          dims: new Map(),
          series: series5,
          seriesStepMs: FIVE_MINUTES_MS,
          fields: new Map(),
          truncated: new Set(),
          present: new Set(SHIELDING_PREFLIGHT_KEYS),
        };
      },
    };
  },
};

/**
 * Rolls up unsummarized raw Parquet tail/edge files into the `/network` summary
 * groups (`dims/*`, `series5/*`, `quality/*`, `transport/*`, `shield_routes`,
 * `sample`) so fresh minutes stay on the summary path.
 */
export const NETWORK_RESIDUAL: RollupResidual = {
  id: "network-residual-v10",
  columns: COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: KEYS,
  accumulate(fromMs, toMs) {
    const dimCountry = new Map<string, RollupAgg>();
    const dimAsn = new Map<string, RollupAgg>();
    const dimCity = new Map<string, RollupAgg>();
    const dimPop = new Map<string, RollupAgg>();
    const dimProto = new Map<string, RollupAgg>();
    const series5 = new Map<string, Map<string, Map<number, RollupAgg>>>();
    const qualityOverall = new Map<string, RollupAgg>();
    const qualityAsn = new Map<string, RollupAgg>();
    const qualityRegion = new Map<string, RollupAgg>();
    const transportOverall = new Map<string, RollupAgg>();
    const transportProto = new Map<string, RollupAgg>();
    const transportConnection = new Map<string, RollupAgg>();
    let unsampled = true;
    const samplingMarkers = new Map<unknown, boolean | null>();
    let samples: RollupSample[] = [];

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
        const ts = columns.get("timestamp") ?? empty;
        const statusCol = columns.get("status") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;
        const respBytesCol = columns.get("resp_bytes") ?? empty;
        const bodySizeCol = columns.get("resp_body_size") ?? empty;
        const countryCol = columns.get("country") ?? empty;
        const geoCountryCol = columns.get("geo_country") ?? empty;
        const cityCol = columns.get("city") ?? empty;
        const geoCityCol = columns.get("geo_city") ?? empty;
        const regionCol = columns.get("region") ?? empty;
        const geoRegionCol = columns.get("geo_region") ?? empty;
        const asnCol = columns.get("asn") ?? empty;
        const asNameCol = columns.get("as_name") ?? empty;
        const clientAsNameCol = columns.get("client_as_name") ?? empty;
        const popCol = columns.get("pop") ?? empty;
        const protoCol = columns.get("proto") ?? empty;
        const connectionCol = columns.get("transport") ?? empty;
        const probabilityCol = columns.get("sample_prob") ?? empty;
        const protocolCol = columns.get("protocol") ?? empty;
        const rttCol = columns.get("rtt") ?? empty;
        const tcpRttCol = columns.get("tcp_rtt") ?? empty;
        const clientRttCol = columns.get("client_rtt_us") ?? empty;
        const clientTcpiRttCol = columns.get("client_tcpi_rtt") ?? empty;
        const plossCol = columns.get("ploss") ?? empty;
        const clientPlossCol = columns.get("client_ploss") ?? empty;
        const cwndCol = columns.get("cwnd") ?? empty;
        const clientCwndCol = columns.get("client_cwnd") ?? empty;
        const rttvarCol = columns.get("rttvar") ?? empty;
        const clientRttvarCol = columns.get("client_tcpi_rttvar") ?? empty;
        const retransCol = columns.get("retrans") ?? empty;
        const sourceMarkers = columns.get("_fla_source_fields_v1") ?? empty;
        const clientRetransCol = columns.get("client_tcpi_total_retrans") ?? empty;
        const deliveryCol = columns.get("delivery_rate") ?? empty;
        const clientDeliveryCol = columns.get("client_tcpi_delivery_rate") ?? empty;
        const latCol = columns.get("lat") ?? empty;
        const lonCol = columns.get("lon") ?? empty;
        const metroCol = columns.get("metro") ?? empty;
        const ttfbCol = columns.get("ttfb") ?? empty;
        const elapsedCol = columns.get("elapsed") ?? empty;
        const elapsedUsecCol = columns.get("time_elapsed_usec") ?? empty;
        const urlCol = columns.get("url") ?? empty;
        const edgeCol = columns.get("edge") ?? empty;

        for (let i = 0; i < rows; i++) {
          const tsMs = toFiniteNumber(ts[i]);
          if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;

          const status = toFiniteNumber(statusCol[i]);
          const s5 = status !== null && status >= 500 && status <= 599;
          const cache = nonEmptyStr(cacheCol[i]);
          const outcome = cacheOutcome(cache);
          const respBytes = Math.trunc(toFiniteNumber(respBytesCol[i]) ?? 0);
          const body = toFiniteNumber(bodySizeCol[i]) ?? toFiniteNumber(respBytesCol[i]);
          const bodyInt = body !== null ? Math.trunc(body) : 0;

          const rawCountry = nonEmptyStr(geoCountryCol[i]) ?? nonEmptyStr(countryCol[i]);
          const country = rawCountry ?? "Unknown";
          const rawCity = nonEmptyStr(geoCityCol[i]) ?? nonEmptyStr(cityCol[i]);
          const city = rawCity ?? "Unknown";
          const region = nonEmptyStr(geoRegionCol[i]) ?? nonEmptyStr(regionCol[i]) ?? "Unknown";
          const asnNum = Math.trunc(toFiniteNumber(asnCol[i]) ?? 0);
          const asnStr = String(asnNum);
          const asName = nonEmptyStr(asNameCol[i]) ?? nonEmptyStr(clientAsNameCol[i]);
          const pop = nonEmptyStr(popCol[i]);
          const proto = nonEmptyStr(protoCol[i]) ?? nonEmptyStr(protocolCol[i]) ?? "Other";
          const transportProtoKey = nonEmptyStr(protoCol[i]) ?? nonEmptyStr(protocolCol[i]) ?? "Unknown";

          const rtt =
            toFiniteNumber(rttCol[i]) ??
            toFiniteNumber(clientRttCol[i]) ??
            toFiniteNumber(clientTcpiRttCol[i]) ??
            toFiniteNumber(tcpRttCol[i]);
          const transportRtt =
            toFiniteNumber(tcpRttCol[i]) ??
            toFiniteNumber(clientRttCol[i]) ??
            toFiniteNumber(clientTcpiRttCol[i]) ??
            toFiniteNumber(rttCol[i]);
          const ploss = toFiniteNumber(plossCol[i]) ?? toFiniteNumber(clientPlossCol[i]);
          const clientPloss = toFiniteNumber(clientPlossCol[i]);
          const cwnd = toFiniteNumber(cwndCol[i]) ?? toFiniteNumber(clientCwndCol[i]);
          const rttvar = toFiniteNumber(rttvarCol[i]) ?? toFiniteNumber(clientRttvarCol[i]);
          const clientRttvar = toFiniteNumber(clientRttvarCol[i]);
          const canonicalRetrans = counter(retransCol[i]);
          const retransVal = toFiniteNumber(retransCol[i]) ?? toFiniteNumber(clientRetransCol[i]);
          const capturedRetrans = kinds.get("retrans") === "f" ? null : canonicalRetrans;
          const retrans = retransVal !== null && retransVal > 0;
          if (unsampled) {
            const marker = sourceMarkers[i];
            let enabled = samplingMarkers.get(marker);
            if (enabled === undefined) {
              enabled = sourceMarkerCompleteProbabilityV2(marker);
              if (samplingMarkers.size < 128) samplingMarkers.set(marker, enabled);
            }
            unsampled = enabled != null
              && (!kinds.has("sample_prob") || kinds.get("sample_prob") === "f")
              && (enabled ? probabilityCol[i] === 1 : probabilityCol[i] == null);
          }
          const connection = connectionCol[i] === "tcp" || connectionCol[i] === "quic" ? String(connectionCol[i]) : "Unknown";
          const connectionAgg = getOrCreateAgg(transportConnection, connection);
          connectionAgg.requests += 1;
          if (connection === "tcp" && capturedRetrans !== null
              && sourceFieldsFromMarker(sourceMarkers[i], RETRANS_SOURCE).has("retrans")) {
            connectionAgg.count += 1;
            if (capturedRetrans > 0) connectionAgg.retrans += 1;
          }
          const deliveryRate = toFiniteNumber(deliveryCol[i]) ?? toFiniteNumber(clientDeliveryCol[i]);
          const lat = toFiniteNumber(latCol[i]);
          const lon = toFiniteNumber(lonCol[i]);
          const metroRaw = toFiniteNumber(metroCol[i]);
          const metro = metroRaw !== null && Number.isInteger(metroRaw) && metroRaw > 0 && metroRaw < 2 ** 63
            ? metroRaw : null;
          const metroStr = metro?.toString() ?? null;

          const ttfb = toFiniteNumber(ttfbCol[i]);
          const ttfbUs = ttfb !== null ? Math.round(ttfb * 1e6) : null;
          const tpElapsed = toFiniteNumber(elapsedUsecCol[i]) ?? toFiniteNumber(elapsedCol[i]);

          addNetDim(getOrCreateAgg(dimCountry, country), s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, false, null);
          addNetDim(getOrCreateAgg(dimAsn, asnStr), s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, false, asName);
          const cityKey = JSON.stringify([country, city]);
          addNetDim(getOrCreateAgg(dimCity, cityKey), s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, false, metroStr);
          addNetDim(getOrCreateAgg(dimProto, proto), s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, false, null);
          if (pop !== null) {
            addNetDim(getOrCreateAgg(dimPop, pop), s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, true, null);
          }

          const step = Math.floor(tsMs / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
          const sOverall = getOrCreateSeriesBucket(series5, "overall", "", step);
          sOverall.requests += 1;
          if (s5) sOverall.status5xx += 1;
          if (ploss !== null) { sOverall.plossSum += ploss; sOverall.plossCount += 1; }
          if (rtt !== null) {
            const rounded = Math.round(rtt);
            sOverall.rttSum += rounded;
            sOverall.rttCount += 1;
            (sOverall.hists.rtt ??= new Histogram()).add(rounded);
          }

          const sAsn = getOrCreateSeriesBucket(series5, "asn", asnStr, step);
          sAsn.requests += 1;
          if (s5) sAsn.status5xx += 1;
          if (ploss !== null) { sAsn.plossSum += ploss; sAsn.plossCount += 1; }
          if (rtt !== null) (sAsn.hists.rtt ??= new Histogram()).add(Math.round(rtt));

          if (rawCity !== null) {
            const mapKey = rawCountry === null ? JSON.stringify([null, rawCity]) : cityKey;
            for (const field of CITY_SERIES) {
              if (field === "metro_city" && metroStr === null) continue;
              const sCity = getOrCreateSeriesBucket(series5, field, mapKey, step);
              sCity.requests += 1;
              if (s5) sCity.status5xx += 1;
              if (ploss !== null) { sCity.plossSum += ploss; sCity.plossCount += 1; }
              if (lat !== null && lon !== null) {
                sCity.latSum += lat;
                sCity.lonSum += lon;
                sCity.geoCount += 1;
              }
              if (metro !== null && (sCity.label === null || metro < Number(sCity.label))) {
                sCity.label = metroStr;
              }
              if (rtt !== null) (sCity.hists.rtt ??= new Histogram()).add(Math.round(rtt));
            }
          }

          const edge = toBoolean(edgeCol[i]);
          const originLeg = edge === true ? "true" : edge === false ? "false" : "unknown";
          getOrCreateSeriesBucket(series5, "origin", originLeg, step).requests += 1;

          const qAll = getOrCreateAgg(qualityOverall, "");
          qAll.requests += 1;
          if (tpElapsed !== null && tpElapsed > 0) {
            qAll.throughputSum += (body ?? 0) * 8.0 / tpElapsed;
            qAll.throughputCount += 1;
          }
          if (rawCountry !== null) {
            const qReg = getOrCreateAgg(qualityRegion, JSON.stringify([rawCountry, region]));
            qReg.requests += 1;
            if (rtt !== null) {
              qReg.rttSum += Math.round(rtt);
              qReg.rttCount += 1;
            }
          }
          if (clientPloss !== null || clientRttvar !== null) {
            const qAsn = getOrCreateAgg(qualityAsn, asnStr);
            qAsn.requests += 1;
            if (clientPloss !== null) { qAsn.plossSum += clientPloss; qAsn.plossCount += 1; }
            if (clientRttvar !== null) { qAsn.rttvarSum += clientRttvar; qAsn.rttvarCount += 1; }
          }

          for (const tAgg of [
            getOrCreateAgg(transportOverall, ""),
            getOrCreateAgg(transportProto, transportProtoKey),
          ]) {
            tAgg.requests += 1;
            if (retransVal !== null) tAgg.count += 1;
            tAgg.respBytes += bodyInt;
            if (transportRtt !== null) (tAgg.hists.rtt ??= new Histogram()).add(Math.round(transportRtt));
            if (ploss !== null) { tAgg.plossSum += ploss; tAgg.plossCount += 1; }
            if (deliveryRate !== null) { tAgg.deliverySum += deliveryRate; tAgg.deliveryCount += 1; }
            if (retrans) tAgg.retrans += 1;
          }

          if (ttfb !== null) {
            const url = nonEmptyStr(urlCol[i]);
            samples.push({
              key: sampleKey(tsMs, url, i),
              tsMs,
              ttfbS: ttfb,
              elapsedUs: tpElapsed !== null ? Math.round(tpElapsed) : null,
              rttUs: rtt !== null ? Math.round(rtt) : null,
              cache: cache ?? "",
            });
            if (samples.length > SAMPLE_K * 4) samples = trimSamples(samples, SAMPLE_K);
          }
        }
      },
      finish(): Rollup {
        return {
          dims: new Map([
            ["country", dimCountry],
            ["asn", dimAsn],
            ["city", dimCity],
            ["pop", dimPop],
            ["proto", dimProto],
          ]),
          series: series5,
          seriesStepMs: FIVE_MINUTES_MS,
          fields: new Map(),
          truncated: new Set(),
          groups: new Map([
            [
              "quality",
              new Map([
                ["overall", qualityOverall],
                ["asn", qualityAsn],
                ["region", qualityRegion],
              ]),
            ],
            [
              "transport",
              new Map([
                ["overall", transportOverall],
                ["proto", transportProto],
                ["connection", transportConnection],
              ]),
            ],
          ]),
          present: new Set([...PRESENT, ...(unsampled ? [UNSAMPLED_SOURCE_COVERAGE] : [])]),
          samples: trimSamples(samples, SAMPLE_K),
        };
      },
    };
  },
};

const FILTERED_NET_PRESENT = [
  "filtered_net/status:country",
  "filtered_net/status:asn",
  "filtered_net/status:pop",
  "filtered_net/status:proto",
  "filtered_net/status:q_overall",
  "filtered_net/status:q_region",
  "filtered_net/status:q_asn",
  "filtered_net/status:t_overall",
  "filtered_net/status:t_proto",
  "filtered_net/status:t_connection",
  "filtered_net_series/status:overall",
  "filtered_net_series/status:asn",
  "filtered_net_series/status:city",
  "filtered_net_series/status:metro_city",
] as const;

const FILTERED_NET_KEYS = new Set<string>([...FILTERED_NET_PRESENT, UNSAMPLED_SOURCE_COVERAGE]);
const FILTERED_NET_COLUMNS = COLUMNS.filter((name) => name !== "url" && name !== "edge");

function rawStatusText(value: unknown): string | null {
  if (typeof value === "string") return value.length > 0 ? value : null;
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  return null;
}

function getOrCreateGroupAgg(
  root: Map<string, Map<string, RollupAgg>>,
  field: string,
  key: string,
): RollupAgg {
  let byVal = root.get(field);
  if (!byVal) {
    byVal = new Map();
    root.set(field, byVal);
  }
  return getOrCreateAgg(byVal, key);
}

/**
 * Rolls up unsummarized raw Parquet tail/edge files matching one exact HTTP
 * `status` value into `filtered_net/*` and `filtered_net_series/*`.
 */
export function createNetworkFilteredResidual(statusFilter: string): RollupResidual {
  return {
    id: `network-filtered-status-${statusFilter}-v1`,
    columns: FILTERED_NET_COLUMNS,
    maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    preferRanges: true,
    keys: FILTERED_NET_KEYS,
    accumulate(fromMs, toMs) {
      const filteredNet = new Map<string, Map<string, RollupAgg>>();
      const filteredNetSeries = new Map<string, Map<string, Map<number, RollupAgg>>>();
      let unsampled = true;
      const samplingMarkers = new Map<unknown, boolean | null>();
      const overallKey = JSON.stringify([statusFilter, ""]);

      return {
        async add(file) {
          const kinds = new Map<string, ParquetKind>(
            parquetMetadata(file).schema.slice(1).map((element) => [
              element.name,
              parquetKind(element, PARQUET_KIND_POLICY),
            ]),
          );
          if (kinds.get("timestamp") !== "ts") return;
          const { rows, columns } = await readColumns(file, FILTERED_NET_COLUMNS.filter((name) => kinds.get(name)));
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = columns.get("timestamp") ?? empty;
          const statusCol = columns.get("status") ?? empty;
          const cacheCol = columns.get("cache") ?? empty;
          const respBytesCol = columns.get("resp_bytes") ?? empty;
          const bodySizeCol = columns.get("resp_body_size") ?? empty;
          const countryCol = columns.get("country") ?? empty;
          const geoCountryCol = columns.get("geo_country") ?? empty;
          const cityCol = columns.get("city") ?? empty;
          const geoCityCol = columns.get("geo_city") ?? empty;
          const regionCol = columns.get("region") ?? empty;
          const geoRegionCol = columns.get("geo_region") ?? empty;
          const asnCol = columns.get("asn") ?? empty;
          const asNameCol = columns.get("as_name") ?? empty;
          const clientAsNameCol = columns.get("client_as_name") ?? empty;
          const popCol = columns.get("pop") ?? empty;
          const protoCol = columns.get("proto") ?? empty;
          const connectionCol = columns.get("transport") ?? empty;
          const probabilityCol = columns.get("sample_prob") ?? empty;
          const protocolCol = columns.get("protocol") ?? empty;
          const rttCol = columns.get("rtt") ?? empty;
          const tcpRttCol = columns.get("tcp_rtt") ?? empty;
          const clientRttCol = columns.get("client_rtt_us") ?? empty;
          const clientTcpiRttCol = columns.get("client_tcpi_rtt") ?? empty;
          const plossCol = columns.get("ploss") ?? empty;
          const clientPlossCol = columns.get("client_ploss") ?? empty;
          const cwndCol = columns.get("cwnd") ?? empty;
          const clientCwndCol = columns.get("client_cwnd") ?? empty;
          const rttvarCol = columns.get("rttvar") ?? empty;
          const clientRttvarCol = columns.get("client_tcpi_rttvar") ?? empty;
          const retransCol = columns.get("retrans") ?? empty;
          const sourceMarkers = columns.get("_fla_source_fields_v1") ?? empty;
          const clientRetransCol = columns.get("client_tcpi_total_retrans") ?? empty;
          const deliveryCol = columns.get("delivery_rate") ?? empty;
          const clientDeliveryCol = columns.get("client_tcpi_delivery_rate") ?? empty;
          const latCol = columns.get("lat") ?? empty;
          const lonCol = columns.get("lon") ?? empty;
          const metroCol = columns.get("metro") ?? empty;
          const ttfbCol = columns.get("ttfb") ?? empty;
          const elapsedCol = columns.get("elapsed") ?? empty;
          const elapsedUsecCol = columns.get("time_elapsed_usec") ?? empty;

          for (let i = 0; i < rows; i++) {
            const tsMs = toFiniteNumber(ts[i]);
            if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;

            // Evaluate sampling proof before status filtering so it matches the window-level summary proof.
            if (unsampled) {
              const marker = sourceMarkers[i];
              let enabled = samplingMarkers.get(marker);
              if (enabled === undefined) {
                enabled = sourceMarkerCompleteProbabilityV2(marker);
                if (samplingMarkers.size < 128) samplingMarkers.set(marker, enabled);
              }
              unsampled = enabled != null
                && (!kinds.has("sample_prob") || kinds.get("sample_prob") === "f")
                && (enabled ? probabilityCol[i] === 1 : probabilityCol[i] == null);
            }

            if (rawStatusText(statusCol[i]) !== statusFilter) continue;

            const status = toFiniteNumber(statusCol[i]);
            const s5 = status !== null && status >= 500 && status <= 599;
            const cache = nonEmptyStr(cacheCol[i]);
            const outcome = cacheOutcome(cache);
            const respBytes = Math.trunc(toFiniteNumber(respBytesCol[i]) ?? 0);
            const body = toFiniteNumber(bodySizeCol[i]) ?? toFiniteNumber(respBytesCol[i]);
            const bodyInt = body !== null ? Math.trunc(body) : 0;

            const rawCountry = nonEmptyStr(geoCountryCol[i]) ?? nonEmptyStr(countryCol[i]);
            const country = rawCountry ?? "Unknown";
            const rawCity = nonEmptyStr(geoCityCol[i]) ?? nonEmptyStr(cityCol[i]);
            const region = nonEmptyStr(geoRegionCol[i]) ?? nonEmptyStr(regionCol[i]) ?? "Unknown";
            const asnNum = Math.trunc(toFiniteNumber(asnCol[i]) ?? 0);
            const asnStr = String(asnNum);
            const asName = nonEmptyStr(asNameCol[i]) ?? nonEmptyStr(clientAsNameCol[i]);
            const pop = nonEmptyStr(popCol[i]);
            const proto = nonEmptyStr(protoCol[i]) ?? nonEmptyStr(protocolCol[i]) ?? "Other";
            const transportProtoKey = nonEmptyStr(protoCol[i]) ?? nonEmptyStr(protocolCol[i]) ?? "Unknown";

            const rtt =
              toFiniteNumber(rttCol[i]) ??
              toFiniteNumber(clientRttCol[i]) ??
              toFiniteNumber(clientTcpiRttCol[i]) ??
              toFiniteNumber(tcpRttCol[i]);
            const transportRtt =
              toFiniteNumber(tcpRttCol[i]) ??
              toFiniteNumber(clientRttCol[i]) ??
              toFiniteNumber(clientTcpiRttCol[i]) ??
              toFiniteNumber(rttCol[i]);
            const ploss = toFiniteNumber(plossCol[i]) ?? toFiniteNumber(clientPlossCol[i]);
            const clientPloss = toFiniteNumber(clientPlossCol[i]);
            const cwnd = toFiniteNumber(cwndCol[i]) ?? toFiniteNumber(clientCwndCol[i]);
            const rttvar = toFiniteNumber(rttvarCol[i]) ?? toFiniteNumber(clientRttvarCol[i]);
            const clientRttvar = toFiniteNumber(clientRttvarCol[i]);
            const canonicalRetrans = counter(retransCol[i]);
            const retransVal = toFiniteNumber(retransCol[i]) ?? toFiniteNumber(clientRetransCol[i]);
            const capturedRetrans = kinds.get("retrans") === "f" ? null : canonicalRetrans;
            const retrans = retransVal !== null && retransVal > 0;
            const connection = connectionCol[i] === "tcp" || connectionCol[i] === "quic" ? String(connectionCol[i]) : "Unknown";
            const deliveryRate = toFiniteNumber(deliveryCol[i]) ?? toFiniteNumber(clientDeliveryCol[i]);
            const lat = toFiniteNumber(latCol[i]);
            const lon = toFiniteNumber(lonCol[i]);
            const metroRaw = toFiniteNumber(metroCol[i]);
            const metro = metroRaw !== null && Number.isInteger(metroRaw) && metroRaw > 0 && metroRaw < 2 ** 63
              ? metroRaw : null;
            const metroStr = metro?.toString() ?? null;
            const ttfb = toFiniteNumber(ttfbCol[i]);
            const ttfbUs = ttfb !== null ? Math.round(ttfb * 1e6) : null;
            const tpElapsed = toFiniteNumber(elapsedUsecCol[i]) ?? toFiniteNumber(elapsedCol[i]);
            const rttRounded = rtt !== null ? Math.round(rtt) : null;

            const addFilteredDim = (field: string, key: string, withTtfb: boolean, label: string | null) => {
              const agg = getOrCreateGroupAgg(filteredNet, field, key);
              addNetDim(agg, s5, outcome, respBytes, rtt, ploss, cwnd, rttvar, retrans, ttfbUs, withTtfb, label);
              agg.cacheV2Requests += 1;
            };
            const asnKey = JSON.stringify([statusFilter, asnStr]);
            addFilteredDim("status:country", JSON.stringify([statusFilter, country]), false, null);
            addFilteredDim("status:asn", asnKey, false, asName);
            if (pop !== null) {
              addFilteredDim("status:pop", JSON.stringify([statusFilter, pop]), true, null);
            }
            addFilteredDim("status:proto", JSON.stringify([statusFilter, proto]), false, null);

            const qAll = getOrCreateGroupAgg(filteredNet, "status:q_overall", overallKey);
            qAll.requests += 1;
            qAll.cacheV2Requests += 1;
            if (tpElapsed !== null && tpElapsed > 0) {
              qAll.throughputSum += (body ?? 0) * 8.0 / tpElapsed;
              qAll.throughputCount += 1;
            }
            if (rawCountry !== null) {
              const qReg = getOrCreateGroupAgg(
                filteredNet,
                "status:q_region",
                JSON.stringify([statusFilter, rawCountry, region]),
              );
              qReg.requests += 1;
              qReg.cacheV2Requests += 1;
              if (rttRounded !== null) {
                qReg.rttSum += rttRounded;
                qReg.rttCount += 1;
              }
            }
            if (clientPloss !== null || clientRttvar !== null) {
              const qAsn = getOrCreateGroupAgg(filteredNet, "status:q_asn", asnKey);
              qAsn.requests += 1;
              qAsn.cacheV2Requests += 1;
              if (clientPloss !== null) { qAsn.plossSum += clientPloss; qAsn.plossCount += 1; }
              if (clientRttvar !== null) { qAsn.rttvarSum += clientRttvar; qAsn.rttvarCount += 1; }
              if (asName !== null && (qAsn.label === null || asName < qAsn.label)) qAsn.label = asName;
            }

            for (const tAgg of [
              getOrCreateGroupAgg(filteredNet, "status:t_overall", overallKey),
              getOrCreateGroupAgg(filteredNet, "status:t_proto", JSON.stringify([statusFilter, transportProtoKey])),
            ]) {
              tAgg.requests += 1;
              tAgg.cacheV2Requests += 1;
              if (retransVal !== null) tAgg.count += 1;
              tAgg.respBytes += bodyInt;
              if (transportRtt !== null) (tAgg.hists.rtt ??= new Histogram()).add(Math.round(transportRtt));
              if (ploss !== null) { tAgg.plossSum += ploss; tAgg.plossCount += 1; }
              if (deliveryRate !== null) { tAgg.deliverySum += deliveryRate; tAgg.deliveryCount += 1; }
              if (retrans) tAgg.retrans += 1;
            }

            const connectionAgg = getOrCreateGroupAgg(
              filteredNet,
              "status:t_connection",
              JSON.stringify([statusFilter, connection]),
            );
            connectionAgg.requests += 1;
            connectionAgg.cacheV2Requests += 1;
            if (connection === "tcp" && capturedRetrans !== null
                && sourceFieldsFromMarker(sourceMarkers[i], RETRANS_SOURCE).has("retrans")) {
              connectionAgg.count += 1;
              if (capturedRetrans > 0) connectionAgg.retrans += 1;
            }

            const step = Math.floor(tsMs / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
            const sOverall = getOrCreateSeriesBucket(filteredNetSeries, "status:overall", overallKey, step);
            sOverall.requests += 1;
            if (s5) sOverall.status5xx += 1;
            if (ploss !== null) { sOverall.plossSum += ploss; sOverall.plossCount += 1; }
            if (rttRounded !== null) {
              sOverall.rttSum += rttRounded;
              sOverall.rttCount += 1;
              (sOverall.hists.rtt ??= new Histogram()).add(rttRounded);
            }

            const sAsn = getOrCreateSeriesBucket(filteredNetSeries, "status:asn", asnKey, step);
            sAsn.requests += 1;
            if (s5) sAsn.status5xx += 1;
            if (ploss !== null) { sAsn.plossSum += ploss; sAsn.plossCount += 1; }
            if (rttRounded !== null) {
              sAsn.rttSum += rttRounded;
              sAsn.rttCount += 1;
              (sAsn.hists.rtt ??= new Histogram()).add(rttRounded);
            }
            if (asName !== null && (sAsn.label === null || asName < sAsn.label)) sAsn.label = asName;

            if (rawCity !== null) {
              const cityKey = JSON.stringify([statusFilter, rawCountry, rawCity]);
              for (const field of CITY_SERIES) {
                if (field === "metro_city" && metroStr === null) continue;
                const sCity = getOrCreateSeriesBucket(filteredNetSeries, `status:${field}`, cityKey, step);
                sCity.requests += 1;
                if (s5) sCity.status5xx += 1;
                if (ploss !== null) { sCity.plossSum += ploss; sCity.plossCount += 1; }
                if (rttRounded !== null) {
                  sCity.rttSum += rttRounded;
                  sCity.rttCount += 1;
                  (sCity.hists.rtt ??= new Histogram()).add(rttRounded);
                }
                if (lat !== null && lon !== null) {
                  sCity.latSum += lat;
                  sCity.lonSum += lon;
                  sCity.geoCount += 1;
                }
                if (metro !== null && (sCity.label === null || metro < Number(sCity.label))) {
                  sCity.label = metroStr;
                }
              }
            }
          }
        },
        finish(): Rollup {
          return {
            dims: new Map(),
            series: new Map(),
            seriesStepMs: FIVE_MINUTES_MS,
            fields: new Map(),
            truncated: new Set(),
            filteredNet,
            filteredNetSeries,
            present: new Set([...FILTERED_NET_PRESENT, ...(unsampled ? [UNSAMPLED_SOURCE_COVERAGE] : [])]),
          };
        },
      };
    },
  };
}
