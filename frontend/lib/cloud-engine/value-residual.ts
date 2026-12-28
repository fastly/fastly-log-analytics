import { parquetMetadata } from "hyparquet";
import { cacheOutcome, isBlankCacheState, type CacheOutcome } from "./cache-state";
import { readColumns } from "./dashboard/parquet";
import { sourceMarkerCompleteProbabilityV2 } from "./source-coverage";
import {
  DEFAULT_RESIDUAL_MAX_BYTES,
  type Rollup,
  type RollupAgg,
  type RollupOverview,
  type RollupResidual,
  type RollupValue,
} from "./dashboard/rollup-query";
import {
  getOrCreateSeriesBucket,
  incrementFieldCount,
  parquetKind,
  toBoolean,
  toFiniteNumber,
  type ParquetKind,
} from "./residual-primitives";

export const VALUE_RAW_ALIASES = [
  "cache_status", "resp_body_size", "resp_body_bytes", "time_elapsed_usec", "protocol", "is_ssl",
  "tls_version", "ipv6", "waf_action", "ngwaf_decision", "fastly_is_shield", "is_shield", "content_type",
  "resp_header_content_type", "bot_verified", "verified_bot", "ngwaf_bot_name", "bot_category", "is_bot",
  "ofmt", "ifmt",
] as const;

export const VALUE_ALL_FIELDS_BASE = [
  ...VALUE_RAW_ALIASES, "waf", "cache", "proto", "tls", "is_ipv6", "io_output_format",
] as const;

const SERIES_STEP_MS = 300_000;
const DAY_MS = 86_400_000;
export const VALUE_UNSAMPLED_COVERAGE = "ins_source/!sampling:unsampled_v2";
export const VALUE_RAW_ONLY = "ins_source/!value:raw_only";

const PRESENT = ["value/cache", "value/shield"] as const;
const KEYS = new Set<string>([
  "overview",
  VALUE_UNSAMPLED_COVERAGE,
  VALUE_RAW_ONLY,
  "series5/overall",
  "series5/proto",
  ...PRESENT,
  ...VALUE_ALL_FIELDS_BASE.map((f) => `all_fields/${f}`),
]);

const COLUMNS = [
  "timestamp",
  "resp_bytes",
  "elapsed",
  "edge",
  "waf_resp",
  "sample_prob",
  "_fla_source_fields_v1",
  ...VALUE_ALL_FIELDS_BASE,
] as const;

const PARQUET_KIND_POLICY = { boolean: true, int32: true, float32: true } as const;

function fieldValueString(v: unknown): string | null {
  if (v == null) return null;
  if (typeof v === "string") return v;
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "number" || typeof v === "bigint") return String(v);
  return null;
}

const VALUE_CACHE_CLASS: Record<CacheOutcome, string> = {
  hit: "HIT", miss: "MISS", pass: "PASS", synthetic: "SYNTH", error: "ERROR", other: "OTHER",
};

/** The summary's `value/cache` class: '' when empty, else the classified outcome's class. */
function cacheClass(cache: string | null): string {
  if (!cache || isBlankCacheState(cache)) return "";
  return VALUE_CACHE_CLASS[cacheOutcome(cache)];
}

function emptyValue(): RollupValue {
  return {
    requests: 0,
    respBytes: 0,
    bytesCount: 0,
    elapsedSum: 0,
    elapsedCount: 0,
    ioIn: 0,
    ioOut: 0,
    ratioSum: 0,
    ratioCount: 0,
    cacheV2Requests: 0,
  };
}

function getOrCreateValue(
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

/**
 * Rolls up unsummarized raw Parquet tail/edge files for the `/fastly-value`
 * Summary tab (`overview`, `caching`, `network`) so fresh minutes stay on the
 * summary path instead of falling back to raw DuckDB.
 */
export const VALUE_SUMMARY_TAB_RESIDUAL: RollupResidual = {
  id: "value-summary-tab-residual-v2",
  columns: COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: KEYS,
  accumulate(fromMs, toMs) {
    const series = new Map<string, Map<string, Map<number, RollupAgg>>>();
    const fields = new Map<string, Map<string, number>>();
    const value = new Map<string, Map<string, Map<number, RollupValue>>>();
    let unsampled = true;
    const samplingMarkers = new Map<unknown, boolean | null>();
    const overview: RollupOverview = {
      requests: 0,
      totalBandwidth: 0,
      threatsBlocked: 0,
      hitElapsedSum: 0,
      hitElapsedCount: 0,
      missElapsedSum: 0,
      missElapsedCount: 0,
      cacheV2Requests: 0,
    };
    return {
      async add(file) {
        const kinds = new Map<string, ParquetKind>(
          parquetMetadata(file).schema.slice(1).map((element) => [
            element.name,
            parquetKind(element, PARQUET_KIND_POLICY),
          ]),
        );
        if (kinds.get("timestamp") !== "ts") return;
        const presentCols = COLUMNS.filter((name) => kinds.get(name));
        const { rows, columns } = await readColumns(file, presentCols);
        const empty: ArrayLike<unknown> = { length: rows };
        const ts = columns.get("timestamp") ?? empty;
        const respBytesCol = columns.get("resp_bytes") ?? empty;
        const elapsedCol = columns.get("elapsed") ?? empty;
        const edgeCol = columns.get("edge") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;
        const protoCol = columns.get("proto") ?? empty;
        const wafCol = columns.get("waf") ?? empty;
        const wafRespCol = columns.get("waf_resp") ?? empty;
        const sampleProb = columns.get("sample_prob") ?? empty;
        const sourceMarkers = columns.get("_fla_source_fields_v1") ?? empty;
        const presentFieldCols = VALUE_ALL_FIELDS_BASE
          .map((name) => [name, columns.get(name)] as const)
          .filter((entry): entry is readonly [typeof VALUE_ALL_FIELDS_BASE[number], ArrayLike<unknown>] => entry[1] !== undefined);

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
            if (enabled == null || (kinds.has("sample_prob") && kinds.get("sample_prob") !== "f")
              || (enabled ? prob !== 1 : prob != null)) unsampled = false;
          }

          const body = toFiniteNumber(respBytesCol[i]);
          const bodyInt = body !== null ? Math.trunc(body) : 0;
          const elapsedVal = toFiniteNumber(elapsedCol[i]);
          const edgeBool = toBoolean(edgeCol[i]);
          const wafBool = toBoolean(wafCol[i]);
          const wafResp = toFiniteNumber(wafRespCol[i]);
          const cacheCell = cacheCol[i];
          const rawCache = typeof cacheCell === "string" && cacheCell.length > 0 ? cacheCell : null;
          const cls = cacheClass(rawCache);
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

          const step = Math.floor(tsMs / SERIES_STEP_MS) * SERIES_STEP_MS;
          const overallAgg = getOrCreateSeriesBucket(series, "overall", "", step);
          overallAgg.requests += 1;
          overallAgg.respBytes += bodyInt;
          const protoAgg = getOrCreateSeriesBucket(series, "proto", protoStr, step);
          protoAgg.requests += 1;
          protoAgg.respBytes += bodyInt;

          const day = Math.floor(tsMs / DAY_MS) * DAY_MS;
          const vCache = getOrCreateValue(value, "cache", cls, day);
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
            getOrCreateValue(value, "shield", cls, day).requests += 1;
          }

          for (const [name, col] of presentFieldCols) {
            const sv = fieldValueString(col[i]);
            if (sv !== null) incrementFieldCount(fields, name, sv);
          }
        }
      },
      finish(): Rollup {
        return {
          dims: new Map(),
          series,
          seriesStepMs: SERIES_STEP_MS,
          fields,
          truncated: new Set(),
          groups: new Map(),
          // Intersecting presence across parts removes this marker if a summary contributes.
          present: new Set([...PRESENT, VALUE_RAW_ONLY, ...(unsampled ? [VALUE_UNSAMPLED_COVERAGE] : [])]),
          overview,
          value,
        };
      },
    };
  },
};
