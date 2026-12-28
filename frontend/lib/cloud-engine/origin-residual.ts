import { parquetMetadata } from "hyparquet";
import { classifyCacheState } from "./cache-state";
import { Histogram } from "./dashboard/histogram";
import { readColumns } from "./dashboard/parquet";
import {
  DEFAULT_RESIDUAL_MAX_BYTES,
  type Rollup,
  type RollupAgg,
  type RollupResidual,
} from "./dashboard/rollup-query";
import {
  getOrCreateAgg,
  getOrCreateSeriesBucket,
  parquetKind,
  toBoolean,
  toFiniteNumber,
  toStringValue,
  type ParquetKind,
} from "./residual-primitives";

import { ORIGIN_SOURCES } from "./origin";
import { rangeSources } from "./source-coverage";

const FIVE_MINUTES_MS = 300_000;
const MINUTE_MS = 60_000;

const PRESENT = [
  "origin/overall",
  "origin/edge",
  "origin/pop",
  "urls/url",
  "shield_routes/route",
  "series5/overall",
  "series5/origin",
  "series1/origin",
] as const;

const KEYS = new Set<string>([
  ...PRESENT,
  ...rangeSources(ORIGIN_SOURCES).keys(),
  "dims/oip",
  "all_fields/ost",
]);

const COLUMNS = [
  "_fla_source_fields_v1",
  "timestamp",
  "oip",
  "ost",
  "ottfb",
  "ottlb",
  "ttfb",
  "elapsed",
  "obytes",
  "cache",
  "edge",
  "pop",
  "url",
  "rid",
  "prid",
] as const;

const PARQUET_KIND_POLICY = { boolean: true, int32: true, float32: true } as const;
const ALLOW_EMPTY_STRING = { empty: "allow" } as const;
const REJECT_EMPTY_STRING = { empty: "reject" } as const;

function nonEmptyStr(v: unknown): string | null {
  return toStringValue(v, REJECT_EMPTY_STRING);
}

function strOrNull(v: unknown): string | null {
  return toStringValue(v, ALLOW_EMPTY_STRING);
}

function legKey(edge: boolean | null): string {
  if (edge === true) return "true";
  if (edge === false) return "false";
  return "";
}

function addOriginRow(
  agg: RollupAgg,
  latUs: number,
  full: boolean,
  miss: boolean,
  pass: boolean,
  ost: number | null,
  ottlb: number | null,
  overhead: number | null,
  obytes: number | null,
) {
  agg.requests += 1;
  (agg.hists.ttfb ??= new Histogram()).add(latUs);
  if (!full) return;
  if (miss) agg.missRequests += 1;
  if (pass) agg.passRequests += 1;
  if (ost !== null) {
    agg.ostTotal += 1;
    if (ost >= 500 && ost < 600) agg.ost5xx += 1;
  }
  if (ottlb !== null) (agg.hists.ottlb ??= new Histogram()).add(ottlb);
  if (overhead !== null) (agg.hists.overhead ??= new Histogram()).add(overhead);
  if (obytes !== null) (agg.hists.obytes ??= new Histogram()).add(obytes);
}

/**
 * Rolls up unsummarized raw Parquet tail/edge files into the `/origin` summary
 * groups (`dims/oip`, `origin/*`, `urls/url`, `all_fields/ost`, `shield_routes`,
 * `series5/*`, `series1/origin`) so fresh minutes stay on the summary path.
 */
export const ORIGIN_RESIDUAL: RollupResidual = {
  id: "origin-residual-v1",
  columns: COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: KEYS,
  accumulate(fromMs, toMs) {
    const coverage = rangeSources(ORIGIN_SOURCES);
    const dimsOip = new Map<string, RollupAgg>();
    const originOverall = new Map<string, RollupAgg>();
    const originEdge = new Map<string, RollupAgg>();
    const originPop = new Map<string, RollupAgg>();
    const urls = new Map<string, RollupAgg>();
    const shieldRoutes = new Map<string, RollupAgg>();
    const series5 = new Map<string, Map<string, Map<number, RollupAgg>>>();
    const series1 = new Map<string, Map<string, Map<number, RollupAgg>>>();
    const ostCounts = new Map<string, number>();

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
        const markers = columns.get("_fla_source_fields_v1") ?? empty;
        const oipCol = columns.get("oip") ?? empty;
        const ostCol = columns.get("ost") ?? empty;
        const ottfbCol = columns.get("ottfb") ?? empty;
        const ottlbCol = columns.get("ottlb") ?? empty;
        const ttfbCol = columns.get("ttfb") ?? empty;
        const elapsedCol = columns.get("elapsed") ?? empty;
        const obytesCol = columns.get("obytes") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;
        const edgeCol = columns.get("edge") ?? empty;
        const popCol = columns.get("pop") ?? empty;
        const urlCol = columns.get("url") ?? empty;
        const ridCol = columns.get("rid") ?? empty;
        const pridCol = columns.get("prid") ?? empty;

        const shields = new Map<string, Array<{ pop: string; us: number | null }>>();
        const edgeRows: Array<{ rid: string; pop: string; us: number | null }> = [];

        for (let i = 0; i < rows; i++) {
          const tsMs = toFiniteNumber(ts[i]);
          if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
          coverage.observe(markers[i]);

          const ottfb = toFiniteNumber(ottfbCol[i]);
          const ottlb = toFiniteNumber(ottlbCol[i]);
          const ttfb = toFiniteNumber(ttfbCol[i]);
          const ttfbUs = ttfb !== null ? Math.round(ttfb * 1e6) : null;
          const elapsed = toFiniteNumber(elapsedCol[i]);
          const obytesRaw = toFiniteNumber(obytesCol[i]);
          const obytes = obytesRaw !== null ? Math.round(obytesRaw) : null;
          const ost = toFiniteNumber(ostCol[i]);
          const cache = strOrNull(cacheCol[i]);
          const edge = toBoolean(edgeCol[i]);
          const leg = legKey(edge);
          const pop = strOrNull(popCol[i]);
          const oip = nonEmptyStr(oipCol[i]);
          const url = strOrNull(urlCol[i]);

          const latUs = ottfb !== null ? Math.round(ottfb) : ttfbUs;
          const cacheClass = classifyCacheState(cache);
          const originLat = ottfb === null && cacheClass.origin === "none" ? null : latUs;

          if (ost !== null) {
            const k = String(Math.trunc(ost));
            ostCounts.set(k, (ostCounts.get(k) ?? 0) + 1);
          }

          if (oip !== null) {
            const d = getOrCreateAgg(dimsOip, oip);
            d.requests += 1;
            if (ost !== null) {
              d.ostTotal += 1;
              if (ost >= 500 && ost < 600) d.ost5xx += 1;
            }
            if (latUs !== null) d.latUsCount += 1;
            if (ottfb !== null) (d.hists.ottfb ??= new Histogram()).add(Math.round(ottfb));
            if (ttfbUs !== null) (d.hists.ttfb ??= new Histogram()).add(ttfbUs);
          }

          if (originLat !== null) {
            const miss = cacheClass.outcome === "miss";
            const pass = cacheClass.outcome === "pass";
            const overhead = elapsed !== null && ottlb !== null ? Math.round(elapsed - ottlb) : null;
            const ottlbInt = ottlb !== null ? Math.round(ottlb) : null;
            addOriginRow(
              getOrCreateAgg(originOverall, ""),
              originLat,
              true,
              miss,
              pass,
              ost,
              ottlbInt,
              overhead,
              obytes,
            );
            addOriginRow(
              getOrCreateAgg(originEdge, leg),
              originLat,
              false,
              miss,
              pass,
              ost,
              ottlbInt,
              overhead,
              obytes,
            );
            if (pop !== null && pop.length > 0) {
              addOriginRow(
                getOrCreateAgg(originPop, pop),
                originLat,
                false,
                miss,
                pass,
                ost,
                ottlbInt,
                overhead,
                obytes,
              );
            }
          }

          if (url !== null) {
            const trimmed = url.trim();
            if (trimmed.length > 0) {
              const u = getOrCreateAgg(urls, trimmed);
              u.requests += 1;
              if (originLat !== null) (u.hists.ttfb ??= new Histogram()).add(originLat);
            }
          }

          const step5 = Math.floor(tsMs / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
          const overall5 = getOrCreateSeriesBucket(series5, "overall", "", step5);
          overall5.requests += 1;
          const origin5 = getOrCreateSeriesBucket(series5, "origin", leg, step5);
          origin5.requests += 1;
          origin5.missRequestsKnown = true;
          if (originLat !== null) {
            (origin5.hists.ttfb ??= new Histogram()).add(originLat);
            if (cacheClass.outcome === "miss") origin5.missRequests += 1;
          }
          if (ottlb !== null) (origin5.hists.ottlb ??= new Histogram()).add(Math.round(ottlb));

          const step1 = Math.floor(tsMs / MINUTE_MS) * MINUTE_MS;
          const origin1 = getOrCreateSeriesBucket(series1, "origin", leg, step1);
          origin1.requests += 1;
          origin1.missRequestsKnown = true;
          if (originLat !== null) {
            (origin1.hists.ttfb ??= new Histogram()).add(originLat);
            if (cacheClass.outcome === "miss") origin1.missRequests += 1;
          }
          if (ottlb !== null) (origin1.hists.ottlb ??= new Histogram()).add(Math.round(ottlb));

          if (leg === "false") {
            const prid = nonEmptyStr(pridCol[i]);
            if (prid !== null) {
              let list = shields.get(prid);
              if (!list) {
                list = [];
                shields.set(prid, list);
              }
              list.push({ pop: pop ?? "", us: latUs });
            }
          } else if (leg === "true") {
            const rid = nonEmptyStr(ridCol[i]);
            if (rid !== null) {
              edgeRows.push({ rid, pop: pop ?? "", us: latUs });
            }
          }
        }

        for (const e of edgeRows) {
          const matched = shields.get(e.rid);
          if (!matched) continue;
          for (const s of matched) {
            const key = JSON.stringify([e.pop, s.pop]);
            const agg = getOrCreateAgg(shieldRoutes, key);
            agg.requests += 1;
            if (e.us !== null && s.us !== null) {
              const delta = e.us - s.us;
              (agg.hists.overhead ??= new Histogram()).add(delta);
              if (delta < 0) agg.errors += 1;
            }
          }
        }
      },
      finish(): Rollup {
        const dims = new Map<string, Map<string, RollupAgg>>();
        if (dimsOip.size > 0) dims.set("oip", dimsOip);
        const fields = new Map<string, Map<string, number>>();
        if (ostCounts.size > 0) fields.set("ost", ostCounts);
        return {
          dims,
          series: series5,
          seriesStepMs: FIVE_MINUTES_MS,
          series1,
          fields,
          truncated: new Set(),
          groups: new Map([
            [
              "origin",
              new Map([
                ["overall", originOverall],
                ["edge", originEdge],
                ["pop", originPop],
              ]),
            ],
            ["urls", new Map([["url", urls]])],
            ["shield_routes", new Map([["route", shieldRoutes]])],
          ]),
          present: new Set([...PRESENT, ...coverage.keys()]),
        };
      },
    };
  },
};

const FILTERED_ORIGIN_PRESENT = [
  "filtered_origin/status:overall",
  "filtered_origin/status:edge",
  "filtered_origin/status:pop",
  "filtered_origin/status:oip",
  "filtered_origin/status:url",
  "filtered_origin/status:ost",
  "filtered_origin_series/status:overall",
] as const;

const FILTERED_ORIGIN_KEYS = new Set<string>([
  ...FILTERED_ORIGIN_PRESENT,
  ...rangeSources(ORIGIN_SOURCES).keys(),
]);

const FILTERED_ORIGIN_COLUMNS = [
  "status",
  ...COLUMNS.filter((name) => name !== "rid" && name !== "prid"),
] as const;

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
 * `status` value into `filtered_origin/*` and `filtered_origin_series/*`.
 */
export function createOriginFilteredResidual(statusFilter: string): RollupResidual {
  return {
    id: `origin-filtered-status-${statusFilter}-v1`,
    columns: FILTERED_ORIGIN_COLUMNS,
    maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    keys: FILTERED_ORIGIN_KEYS,
    accumulate(fromMs, toMs) {
      const coverage = rangeSources(ORIGIN_SOURCES);
      const filteredOrigin = new Map<string, Map<string, RollupAgg>>();
      const filteredOriginSeries = new Map<string, Map<string, Map<number, RollupAgg>>>();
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
          const { rows, columns } = await readColumns(file, FILTERED_ORIGIN_COLUMNS.filter((name) => kinds.get(name)));
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = columns.get("timestamp") ?? empty;
          const statusCol = columns.get("status") ?? empty;
          const markers = columns.get("_fla_source_fields_v1") ?? empty;
          const oipCol = columns.get("oip") ?? empty;
          const ostCol = columns.get("ost") ?? empty;
          const ottfbCol = columns.get("ottfb") ?? empty;
          const ottlbCol = columns.get("ottlb") ?? empty;
          const ttfbCol = columns.get("ttfb") ?? empty;
          const elapsedCol = columns.get("elapsed") ?? empty;
          const obytesCol = columns.get("obytes") ?? empty;
          const cacheCol = columns.get("cache") ?? empty;
          const edgeCol = columns.get("edge") ?? empty;
          const popCol = columns.get("pop") ?? empty;
          const urlCol = columns.get("url") ?? empty;

          for (let i = 0; i < rows; i++) {
            const tsMs = toFiniteNumber(ts[i]);
            if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
            // Observe source coverage before filtering so it matches the window-level summary proof.
            coverage.observe(markers[i]);
            if (rawStatusText(statusCol[i]) !== statusFilter) continue;

            const ottfb = toFiniteNumber(ottfbCol[i]);
            const ottlb = toFiniteNumber(ottlbCol[i]);
            const ttfb = toFiniteNumber(ttfbCol[i]);
            const ttfbUs = ttfb !== null ? Math.round(ttfb * 1e6) : null;
            const elapsed = toFiniteNumber(elapsedCol[i]);
            const obytesRaw = toFiniteNumber(obytesCol[i]);
            const obytes = obytesRaw !== null ? Math.round(obytesRaw) : null;
            const ost = toFiniteNumber(ostCol[i]);
            const cache = strOrNull(cacheCol[i]);
            const edge = toBoolean(edgeCol[i]);
            const leg = legKey(edge);
            const pop = strOrNull(popCol[i]);
            const oip = nonEmptyStr(oipCol[i]);
            const url = strOrNull(urlCol[i]);

            const latUs = ottfb !== null ? Math.round(ottfb) : ttfbUs;
            const cacheClass = classifyCacheState(cache);
            const originLat = ottfb === null && cacheClass.origin === "none" ? null : latUs;

            if (ost !== null) {
              const code = Math.trunc(ost);
              const ostKey = code >= 100 && code <= 599 ? String(code) : "-1";
              getOrCreateGroupAgg(filteredOrigin, "status:ost", JSON.stringify([statusFilter, ostKey])).count += 1;
            }

            if (oip !== null && oip !== "-" && ost !== null) {
              const d = getOrCreateGroupAgg(filteredOrigin, "status:oip", JSON.stringify([statusFilter, oip]));
              d.requests += 1;
              d.ostTotal += 1;
              if (ost >= 500 && ost < 600) d.ost5xx += 1;
              if (originLat !== null) (d.hists.ttfb ??= new Histogram()).add(originLat);
            }

            if (originLat !== null) {
              const miss = cacheClass.outcome === "miss";
              const pass = cacheClass.outcome === "pass";
              const overhead = elapsed !== null && ottlb !== null ? Math.round(elapsed - ottlb) : null;
              const ottlbInt = ottlb !== null ? Math.round(ottlb) : null;
              addOriginRow(
                getOrCreateGroupAgg(filteredOrigin, "status:overall", overallKey),
                originLat,
                true,
                miss,
                pass,
                ost,
                ottlbInt,
                overhead,
                obytes,
              );
              addOriginRow(
                getOrCreateGroupAgg(filteredOrigin, "status:edge", JSON.stringify([statusFilter, leg])),
                originLat,
                false,
                miss,
                pass,
                ost,
                ottlbInt,
                overhead,
                obytes,
              );
              if (pop !== null && pop.length > 0) {
                addOriginRow(
                  getOrCreateGroupAgg(filteredOrigin, "status:pop", JSON.stringify([statusFilter, pop])),
                  originLat,
                  false,
                  miss,
                  pass,
                  ost,
                  ottlbInt,
                  overhead,
                  obytes,
                );
              }
              if (url !== null) {
                const trimmed = url.trim();
                if (trimmed.length > 0) {
                  const u = getOrCreateGroupAgg(filteredOrigin, "status:url", JSON.stringify([statusFilter, trimmed]));
                  u.requests += 1;
                  (u.hists.ttfb ??= new Histogram()).add(originLat);
                }
              }
            }

            const step5 = Math.floor(tsMs / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
            const overall5 = getOrCreateSeriesBucket(filteredOriginSeries, "status:overall", overallKey, step5);
            overall5.requests += 1;
            overall5.missRequestsKnown = true;
            if (originLat !== null) {
              (overall5.hists.ttfb ??= new Histogram()).add(originLat);
              if (cacheClass.outcome === "miss") overall5.missRequests += 1;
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
            filteredOrigin,
            filteredOriginSeries,
            present: new Set([...FILTERED_ORIGIN_PRESENT, ...coverage.keys()]),
          };
        },
      };
    },
  };
}
