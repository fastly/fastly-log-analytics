import { parquetMetadata } from "hyparquet";
import { cacheOrigin } from "./cache-state";
import { readColumns } from "./dashboard/parquet";
import {
  DEFAULT_RESIDUAL_MAX_BYTES,
  type Rollup,
  type RollupAgg,
  type RollupResidual,
  type RollupWaterfall,
} from "./dashboard/rollup-query";
import {
  addElapsed,
  getOrCreateAgg,
  parquetKind,
  toFiniteNumber,
  type ParquetKind,
} from "./residual-primitives";

const SERIES_STEP_MS = 300_000;

const PRESENT = ["urls/url", "urls/asn", "urls/ttl_bucket"] as const;
const KEYS = new Set<string>([...PRESENT, "overview/waterfall", "all_fields/ttl"]);

const COLUMNS = [
  "timestamp",
  "url",
  "asn",
  "elapsed",
  "ttfb",
  "ottfb",
  "ottlb",
  "ttl",
  "cache",
] as const;

const PARQUET_KIND_POLICY = { boolean: false, int32: true, float32: true } as const;

function stringKey(v: unknown): string | null {
  if (v == null) return null;
  if (typeof v === "string") {
    const trimmed = v.trim();
    return trimmed ? trimmed : null;
  }
  if (typeof v === "bigint" || typeof v === "number") return String(v);
  return null;
}

function ttlBucketFor(ttl: number): string {
  if (ttl < 60) return "< 60s";
  if (ttl < 3600) return "1m - 1h";
  if (ttl < 86400) return "1h - 1d";
  return "> 1d";
}

function emptyWaterfall(): RollupWaterfall {
  return {
    requests: 0,
    cacheV2Requests: 0,
    count: 0,
    firstByteCount: 0,
    lastByteCount: 0,
    edgeProcessing: 0,
    originWait: 0,
    originDownload: 0,
    clientDownload: 0,
  };
}

function addWaterfallTiming(
  target: RollupWaterfall,
  elapsed: number,
  ttfb: number,
  ottfbRaw: number | null,
  ottlbRaw: number | null,
  noOrigin: boolean,
): void {
  const elapsedMs = elapsed / 1000;
  const ttfbMs = ttfb * 1000;
  const ottfbMs = ottfbRaw !== null && ottfbRaw >= 0 ? ottfbRaw / 1000 : noOrigin ? 0 : null;
  const ottlbMs = ottfbRaw === null && noOrigin
    ? 0
    : ottfbMs !== null && ottlbRaw !== null && ottlbRaw >= 0 ? ottlbRaw / 1000 : null;
  target.count += 1;
  if (ottfbMs !== null) {
    const edgeProc = Math.max(0, ttfbMs - ottfbMs);
    target.firstByteCount += 1;
    target.edgeProcessing += edgeProc;
    target.originWait += ottfbMs;
    if (ottlbMs !== null) {
      const originDl = Math.max(0, ottlbMs - ottfbMs);
      const clientDl = Math.max(0, elapsedMs - Math.max(ottlbMs, ttfbMs));
      target.lastByteCount += 1;
      target.originDownload += originDl;
      target.clientDownload += clientDl;
    }
  }
}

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
 * Rolls up unsummarized raw Parquet tail/edge files into the `/performance`
 * summary groups (`urls/url`, `urls/asn`, `urls/ttl_bucket`, `waterfall`,
 * and `samples`) so fresh minutes are included alongside v3 summaries.
 */
export const PERFORMANCE_RESIDUAL: RollupResidual = {
  id: "performance-residual-v1",
  columns: COLUMNS,
  maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
  keys: KEYS,
  accumulate(fromMs, toMs) {
    const urls = new Map<string, RollupAgg>();
    const asns = new Map<string, RollupAgg>();
    const ttlBuckets = new Map<string, RollupAgg>();
    const ttlCounts = new Map<string, number>();
    const waterfall = emptyWaterfall();
    const waterfallSeries = new Map<number, RollupWaterfall>();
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
        const urlCol = columns.get("url") ?? empty;
        const asnCol = columns.get("asn") ?? empty;
        const elapsedCol = columns.get("elapsed") ?? empty;
        const ttfbCol = columns.get("ttfb") ?? empty;
        const ottfbCol = columns.get("ottfb") ?? empty;
        const ottlbCol = columns.get("ottlb") ?? empty;
        const ttlCol = columns.get("ttl") ?? empty;
        const cacheCol = columns.get("cache") ?? empty;

        for (let i = 0; i < rows; i++) {
          const t = toFiniteNumber(ts[i]);
          if (t === null || t < fromMs || t >= toMs) continue;
          waterfall.requests += 1;
          const elapsed = toFiniteNumber(elapsedCol[i]);
          const ttfb = toFiniteNumber(ttfbCol[i]);
          const ottfbRaw = toFiniteNumber(ottfbCol[i]);

          const urlKey = stringKey(urlCol[i]);
          if (urlKey !== null) {
            const agg = getOrCreateAgg(urls, urlKey);
            agg.requests += 1;
            addElapsed(agg, elapsed);
          }

          const asnKey = stringKey(asnCol[i]);
          if (asnKey !== null) {
            const agg = getOrCreateAgg(asns, asnKey);
            agg.requests += 1;
            addElapsed(agg, elapsed);
          }

          const ttl = toFiniteNumber(ttlCol[i]);
          if (ttl !== null) {
            getOrCreateAgg(ttlBuckets, ttlBucketFor(ttl)).requests += 1;
            const ttlKey = String(ttl);
            ttlCounts.set(ttlKey, (ttlCounts.get(ttlKey) ?? 0) + 1);
          }

          if (elapsed !== null && ttfb !== null) {
            const ottlbRaw = toFiniteNumber(ottlbCol[i]);
            const noOrigin = cacheOrigin(cacheCol[i]) === "none";
            addWaterfallTiming(waterfall, elapsed, ttfb, ottfbRaw, ottlbRaw, noOrigin);
            const bucket = Math.floor(t / SERIES_STEP_MS) * SERIES_STEP_MS;
            let bw = waterfallSeries.get(bucket);
            if (!bw) {
              bw = emptyWaterfall();
              waterfallSeries.set(bucket, bw);
            }
            addWaterfallTiming(bw, elapsed, ttfb, ottfbRaw, ottlbRaw, noOrigin);
          }
        }
      },
      finish(): Rollup {
        return {
          dims: new Map(),
          series: new Map(),
          seriesStepMs: SERIES_STEP_MS,
          fields: ttlCounts.size > 0 ? new Map([["ttl", ttlCounts]]) : new Map(),
          truncated: new Set(),
          waterfall: waterfall.count > 0 ? waterfall : undefined,
          waterfallSeries: waterfallSeries.size > 0 ? waterfallSeries : undefined,
          groups: new Map([
            [
              "urls",
              new Map([
                ["url", urls],
                ["asn", asns],
                ["ttl_bucket", ttlBuckets],
              ]),
            ],
          ]),
          present: new Set(PRESENT),
        };
      },
    };
  },
};

const FILTERED_PERF_PRESENT = [
  "filtered_perf/status:url",
  "filtered_perf/status:asn",
  "filtered_perf/status:ttl_bucket",
  "filtered_perf/status:waterfall",
  "filtered_perf_series/status:waterfall",
] as const;

const FILTERED_PERF_KEYS = new Set<string>(FILTERED_PERF_PRESENT);
const FILTERED_PERF_COLUMNS = ["status", ...COLUMNS] as const;

/**
 * Rolls up unsummarized raw Parquet tail/edge files matching one exact HTTP
 * `status` value into `filtered_perf/*` and `filtered_perf_series/*`.
 */
export function createPerformanceFilteredResidual(statusFilter: string): RollupResidual {
  return {
    id: `performance-filtered-status-${statusFilter}-v1`,
    columns: FILTERED_PERF_COLUMNS,
    maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    keys: FILTERED_PERF_KEYS,
    accumulate(fromMs, toMs) {
      const filteredPerf = new Map<string, Map<string, RollupAgg>>();
      const filteredPerfWaterfall = new Map<string, RollupWaterfall>();
      const filteredPerfSeries = new Map<string, Map<number, RollupWaterfall>>();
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
          const { rows, columns } = await readColumns(file, FILTERED_PERF_COLUMNS.filter((name) => kinds.get(name)));
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = columns.get("timestamp") ?? empty;
          const statusCol = columns.get("status") ?? empty;
          const urlCol = columns.get("url") ?? empty;
          const asnCol = columns.get("asn") ?? empty;
          const elapsedCol = columns.get("elapsed") ?? empty;
          const ttfbCol = columns.get("ttfb") ?? empty;
          const ottfbCol = columns.get("ottfb") ?? empty;
          const ottlbCol = columns.get("ottlb") ?? empty;
          const ttlCol = columns.get("ttl") ?? empty;
          const cacheCol = columns.get("cache") ?? empty;

          for (let i = 0; i < rows; i++) {
            const t = toFiniteNumber(ts[i]);
            if (t === null || t < fromMs || t >= toMs) continue;
            if (rawStatusText(statusCol[i]) !== statusFilter) continue;
            const elapsed = toFiniteNumber(elapsedCol[i]);
            const ttfb = toFiniteNumber(ttfbCol[i]);

            if (elapsed !== null) {
              const urlKey = stringKey(urlCol[i]);
              if (urlKey !== null) {
                const agg = getOrCreateGroupAgg(filteredPerf, "status:url", JSON.stringify([statusFilter, urlKey]));
                agg.requests += 1;
                agg.cacheV2Requests += 1;
                addElapsed(agg, elapsed);
              }

              const asnKey = stringKey(asnCol[i]);
              if (asnKey !== null) {
                const agg = getOrCreateGroupAgg(filteredPerf, "status:asn", JSON.stringify([statusFilter, asnKey]));
                agg.requests += 1;
                agg.cacheV2Requests += 1;
                addElapsed(agg, elapsed);
              }
            }

            const ttl = toFiniteNumber(ttlCol[i]);
            if (ttl !== null) {
              const agg = getOrCreateGroupAgg(
                filteredPerf,
                "status:ttl_bucket",
                JSON.stringify([statusFilter, ttlBucketFor(ttl)]),
              );
              agg.requests += 1;
              agg.cacheV2Requests += 1;
            }

            if (elapsed !== null && ttfb !== null) {
              const ottfbRaw = toFiniteNumber(ottfbCol[i]);
              const ottlbRaw = toFiniteNumber(ottlbCol[i]);
              const noOrigin = cacheOrigin(cacheCol[i]) === "none";
              let wf = filteredPerfWaterfall.get(overallKey);
              if (!wf) {
                wf = emptyWaterfall();
                filteredPerfWaterfall.set(overallKey, wf);
              }
              wf.requests += 1;
              wf.cacheV2Requests += 1;
              addWaterfallTiming(wf, elapsed, ttfb, ottfbRaw, ottlbRaw, noOrigin);

              const bucket = Math.floor(t / SERIES_STEP_MS) * SERIES_STEP_MS;
              let byBucket = filteredPerfSeries.get(overallKey);
              if (!byBucket) {
                byBucket = new Map();
                filteredPerfSeries.set(overallKey, byBucket);
              }
              let bw = byBucket.get(bucket);
              if (!bw) {
                bw = emptyWaterfall();
                byBucket.set(bucket, bw);
              }
              bw.requests += 1;
              bw.cacheV2Requests += 1;
              addWaterfallTiming(bw, elapsed, ttfb, ottfbRaw, ottlbRaw, noOrigin);
            }
          }
        },
        finish(): Rollup {
          return {
            dims: new Map(),
            series: new Map(),
            seriesStepMs: SERIES_STEP_MS,
            fields: new Map(),
            truncated: new Set(),
            filteredPerf,
            filteredPerfWaterfall,
            filteredPerfSeries,
            present: new Set(FILTERED_PERF_PRESENT),
          };
        },
      };
    },
  };
}
