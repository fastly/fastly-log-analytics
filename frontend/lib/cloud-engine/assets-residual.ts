import { parquetMetadata } from "hyparquet";
import { ASSET_KEY_VERSION, ASSET_SOURCES } from "./assets";
import { rangeSources } from "./source-coverage";
import { asciiUpper } from "./cache-state";
import { readColumns } from "./dashboard/parquet";
import {
  DEFAULT_RESIDUAL_MAX_BYTES,
  type Rollup,
  type RollupAsset,
  type RollupOverview,
  type RollupResidual,
} from "./dashboard/rollup-query";
import {
  incrementFieldCount,
  parquetKind,
  toFiniteNumber,
  toStringValue,
  type ParquetKind,
} from "./residual-primitives";

const SERIES_STEP_MS = 300_000;

const BASE_KEYS = new Set<string>([
  ...rangeSources(ASSET_SOURCES).keys(),
  "overview",
  "assets/asset",
  "all_fields/cache",
  "all_fields/cache_status",
]);

const STATUS_KEYS = new Set<string>([
  ...BASE_KEYS,
  "assets/asset_status",
]);

const BASE_COLUMNS = [
  "_fla_source_fields_v1",
  "timestamp",
  "url",
  "path",
  "cache_status",
  "cache",
  "content_encoding",
  "resp_header_content_encoding",
  "resp_body_size",
  "resp_bytes",
  "ttfb_ms",
  "ttfb",
  "time_to_first_byte_ns",
  "time_elapsed_usec",
  "elapsed",
  "origin_Whole_ms",
  "origin_time_ms",
] as const;

const STATUS_COLUMNS = [...BASE_COLUMNS, "status"] as const;

const PARQUET_KIND_POLICY = { boolean: false, int32: true, float32: true } as const;
const ALLOW_EMPTY_STRING = { empty: "allow" } as const;
const REJECT_EMPTY_STRING = { empty: "reject" } as const;

function strOrNull(v: unknown, nonEmpty = false): string | null {
  return toStringValue(v, nonEmpty ? REJECT_EMPTY_STRING : ALLOW_EMPTY_STRING);
}

const IMAGE_EXTS = [".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico"];
const DOC_EXTS = [
  ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".txt", ".csv",
  ".zip", ".tar", ".gz", ".tgz", ".rar", ".7z",
];
const JS_CSS_EXTS = [".js", ".mjs", ".css"];
const FONT_EXTS = [".woff", ".woff2", ".ttf", ".otf", ".eot"];
const VIDEO_EXTS = [".m3u8", ".ts", ".mp4", ".m4s", ".webm"];
const COMPRESSIBLE_EXTS = [".js", ".mjs", ".css", ".svg", ".html", ".json"];

function endsWithAny(lower: string, exts: readonly string[]): boolean {
  for (const ext of exts) {
    if (lower.endsWith(ext)) return true;
  }
  return false;
}

function urlAssetType(lower: string): string {
  if (endsWithAny(lower, IMAGE_EXTS)) return "Images";
  if (endsWithAny(lower, DOC_EXTS)) return "Documents";
  if (endsWithAny(lower, JS_CSS_EXTS)) return "JavaScript/CSS";
  if (endsWithAny(lower, FONT_EXTS)) return "Fonts";
  if (endsWithAny(lower, VIDEO_EXTS)) return "Video";
  return "API/Dynamic";
}

function encodingNorm(encoding: string | null): string {
  if (!encoding) return "uncompressed";
  const lower = encoding.toLowerCase();
  if (lower.includes("br")) return "br";
  if (lower.includes("gzip")) return "gzip";
  if (lower.includes("zstd")) return "zstd";
  return encoding;
}

function encodingCompressed(encoding: string | null): number {
  if (!encoding) return 0;
  const lower = encoding.toLowerCase();
  return lower === "gzip" || lower === "br" || lower === "deflate" || lower === "zstd" ? 1 : 0;
}

/**
 * Rolls up unsummarized raw Parquet tail/edge files into the `/assets-shield`
 * summary groups (`overview`, `assets/asset`, `all_fields/cache`, and
 * `assets/asset_status` when requested) so fresh minutes stay on the summary
 * path instead of falling back to raw DuckDB.
 */
function makeAssetsResidual(includeStatus: boolean): RollupResidual {
  const columns = includeStatus ? STATUS_COLUMNS : BASE_COLUMNS;
  const keys = includeStatus ? STATUS_KEYS : BASE_KEYS;
  return {
    id: includeStatus
      ? `assets-residual-v${ASSET_KEY_VERSION}-status`
      : `assets-residual-v${ASSET_KEY_VERSION}`,
    columns,
    maxBytes: DEFAULT_RESIDUAL_MAX_BYTES,
    keys,
    accumulate(fromMs, toMs) {
      const coverage = rangeSources(ASSET_SOURCES);
      const assets = new Map<string, RollupAsset>();
      const assetsByStatus = includeStatus ? new Map<string, RollupAsset>() : null;
      const fields = new Map<string, Map<string, number>>();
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
          const { rows, columns: colMap } = await readColumns(file, columns.filter((name) => kinds.get(name)));
          const empty: ArrayLike<unknown> = { length: rows };
          const ts = colMap.get("timestamp") ?? empty;
          const statusCol = includeStatus ? (colMap.get("status") ?? empty) : empty;
          const markers = colMap.get("_fla_source_fields_v1") ?? empty;
          const urlCol = colMap.get("url") ?? empty;
          const pathCol = colMap.get("path") ?? empty;
          const cacheStatusCol = colMap.get("cache_status") ?? empty;
          const cacheCol = colMap.get("cache") ?? empty;
          const encCol = colMap.get("content_encoding") ?? empty;
          const respEncCol = colMap.get("resp_header_content_encoding") ?? empty;
          const bodySizeCol = colMap.get("resp_body_size") ?? empty;
          const respBytesCol = colMap.get("resp_bytes") ?? empty;
          const ttfbMsCol = colMap.get("ttfb_ms") ?? empty;
          const ttfbCol = colMap.get("ttfb") ?? empty;
          const ttfbNsCol = colMap.get("time_to_first_byte_ns") ?? empty;
          const elapsedUsecCol = colMap.get("time_elapsed_usec") ?? empty;
          const elapsedCol = colMap.get("elapsed") ?? empty;
          const originWholeCol = colMap.get("origin_Whole_ms") ?? empty;
          const originTimeCol = colMap.get("origin_time_ms") ?? empty;

          for (let i = 0; i < rows; i++) {
            const tsMs = toFiniteNumber(ts[i]);
            if (tsMs === null || tsMs < fromMs || tsMs >= toMs) continue;
            coverage.observe(markers[i]);

            overview.requests += 1;

            const rawCacheStatus = strOrNull(cacheStatusCol[i]);
            if (rawCacheStatus !== null) incrementFieldCount(fields, "cache_status", rawCacheStatus);
            const rawCache = strOrNull(cacheCol[i]);
            if (rawCache !== null) incrementFieldCount(fields, "cache", rawCache);

            const url = strOrNull(urlCol[i]) ?? strOrNull(pathCol[i]) ?? "";
            const path = url.split(/[?#]/, 1)[0].toLowerCase();
            const cacheEff = strOrNull(cacheStatusCol[i], true) ?? strOrNull(cacheCol[i], true) ?? "UNKNOWN";
            const enc = strOrNull(encCol[i], true) ?? strOrNull(respEncCol[i], true);

            const assetType = urlAssetType(path);
            const upperCache = asciiUpper(cacheEff);
            const encNorm = encodingNorm(enc);
            const isComp = encodingCompressed(enc);
            const isCmpr = Number(endsWithAny(path, COMPRESSIBLE_EXTS));
            const key = JSON.stringify([assetType, upperCache, encNorm, isComp, isCmpr, ASSET_KEY_VERSION]);
            let agg = assets.get(key);
            if (!agg) {
              agg = { requests: 0, respBytes: 0, ttfbSum: 0, originWaitSum: 0, originRequests: 0 };
              assets.set(key, agg);
            }

            const body = toFiniteNumber(bodySizeCol[i]) ?? toFiniteNumber(respBytesCol[i]) ?? 0;
            const ttfbMs =
              toFiniteNumber(ttfbMsCol[i]) ??
              (() => {
                const s = toFiniteNumber(ttfbCol[i]);
                return s !== null ? s * 1000 : null;
              })() ??
              (() => {
                const ns = toFiniteNumber(ttfbNsCol[i]);
                return ns !== null ? ns * 1e-6 : null;
              })() ??
              (() => {
                const us = toFiniteNumber(elapsedUsecCol[i]) ?? toFiniteNumber(elapsedCol[i]);
                return us !== null ? us * 1e-3 : null;
              })() ??
              0;
            const originMs = toFiniteNumber(originWholeCol[i]) ?? toFiniteNumber(originTimeCol[i]) ?? 0;

            agg.requests += 1;
            agg.respBytes += Math.trunc(body);
            agg.ttfbSum += ttfbMs;
            agg.originWaitSum += originMs;
            if (originMs > 0) agg.originRequests += 1;

            if (assetsByStatus) {
              const rawStatus = toFiniteNumber(statusCol[i]);
              const statusKey = rawStatus !== null ? Math.trunc(rawStatus) : null;
              const sKey = JSON.stringify([statusKey, assetType, upperCache, encNorm, isComp, isCmpr, ASSET_KEY_VERSION]);
              let sAgg = assetsByStatus.get(sKey);
              if (!sAgg) {
                sAgg = { requests: 0, respBytes: 0, ttfbSum: 0, originWaitSum: 0, originRequests: 0 };
                assetsByStatus.set(sKey, sAgg);
              }
              sAgg.requests += 1;
              sAgg.respBytes += Math.trunc(body);
              sAgg.ttfbSum += ttfbMs;
              sAgg.originWaitSum += originMs;
              if (originMs > 0) sAgg.originRequests += 1;
            }
          }
        },
        finish(): Rollup {
          return {
            dims: new Map(),
            series: new Map(),
            seriesStepMs: SERIES_STEP_MS,
            fields,
            truncated: new Set(),
            groups: new Map(),
            present: new Set(
              includeStatus
                ? ["assets/asset", "assets/asset_status", ...coverage.keys()]
                : ["assets/asset", ...coverage.keys()],
            ),
            overview,
            assets,
            ...(assetsByStatus ? { assetsByStatus } : {}),
          };
        },
      };
    },
  };
}

export const ASSETS_RESIDUAL: RollupResidual = makeAssetsResidual(false);
export const ASSETS_STATUS_RESIDUAL: RollupResidual = makeAssetsResidual(true);
