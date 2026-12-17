import { ASSET_KEY_VERSION, ASSET_SOURCES, computeSummaryFromDims, emptyAssetsAggregates, missingAssetFields, selectAssetsSections, type DimRowInput } from "./assets";
import type { PrefetchedRollupManifest, RollupResult } from "./dashboard/rollup-query";
import { queryRollup } from "./dashboard/rollup-query";
import { parseEpochMs } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import { ASSETS_ROLLUP_SECTIONS, assetsRollupCacheFilter, hasFilterValues } from "./rollup-sections";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { ASSETS_RESIDUAL } from "./assets-residual";

export type AssetsRollupBody = {
  start_time?: string | number | null;
  end_time?: string | number | null;
  filters?: unknown;
  custom_filters?: unknown;
  sections?: readonly string[] | null;
  active_log_field_ids?: readonly string[];
};

const ASCII = /^[\x00-\x7f]*$/;

function assetKey(key: string) {
  const parts = JSON.parse(key) as unknown[];
  // Five-part summaries cannot distinguish query suffixes or correctly count zstd.
  if (parts.length !== 6 || parts[5] !== ASSET_KEY_VERSION) return null;
  return parts as [string, string, string, number, number, number];
}

function currentAssetRecipe(part: RollupResult["rollup"]) {
  for (const key of part.assets?.keys() ?? []) {
    if (!assetKey(key)) return false;
  }
  return true;
}

/** Whether summaries may answer this /assets read at all, before any range or listing is resolved. */
export function assetsRollupEligible(path: string, body: AssetsRollupBody): boolean {
  if (hasFilterValues(body.custom_filters)) return false;
  if (!/^\/api\/assets\/aggregates\/*$/.test(path) || assetsRollupCacheFilter(body.filters) === false) return false;
  const servable = new Set<string>(ASSETS_ROLLUP_SECTIONS);
  return Array.isArray(body.sections) && body.sections.length > 0 &&
    body.sections.every((section) => servable.has(section));
}

/**
 * The /assets totals and breakdowns from the `assets` rows' `[asset_type,
 * cache, encoding_norm, compressed, compressible, version]` sums (High-Scale's rules),
 * shaped like `queryAssetsAggregates` with sections `["summary"]`, or null when
 * they can't match it exactly: a summary predates those keys, the summaries cut
 * the keys to their top K, or a key holds non-ASCII text (summaries case-fold
 * ASCII only; DuckDB folds all of Unicode). A cache filter is applied to the
 * keys only when the logged `cache` values are all upper case, none is
 * `UNKNOWN` (the key's stand-in for no cache value) and no `cache_status`
 * column outranks `cache`, so the key's cache is exactly the filtered column.
 */
export function assetsAggregatesFromRollup(result: RollupResult, body: AssetsRollupBody) {
  const { assets, overview, fields, truncated } = result.rollup;
  if (truncated.has("assets/asset")) return null;
  const cacheFilter = assetsRollupCacheFilter(body.filters);
  if (cacheFilter === false) return null;
  if (cacheFilter) {
    // A range-wide gap might belong only to rows excluded by this filter.
    if (ASSET_SOURCES.some(field => !result.rollup.present?.has(`ins_source/${field}`))) return null;
    const logged = fields.get("cache");
    if (truncated.has("all_fields/cache") || fields.has("cache_status")) return null;
    for (const value of logged?.keys() ?? []) {
      if (value === "UNKNOWN" || value !== value.toUpperCase()) return null;
    }
  }
  const rows: DimRowInput[] = [];
  let requests = 0;
  for (const [key, asset] of assets ?? []) {
    const parts = assetKey(key);
    if (!parts) return null;
    const [assetType, cache, encoding, compressed, compressible] = parts;
    if (!ASCII.test(cache) || !ASCII.test(encoding)) return null;
    requests += asset.requests;
    if (cacheFilter && (cacheFilter.mode === "include"
      ? cache === "UNKNOWN" || !cacheFilter.values.includes(cache)
      : cache !== "UNKNOWN" && cacheFilter.values.includes(cache))) continue;
    rows.push({
      asset_type: assetType,
      cache_status: cache,
      content_encoding: encoding,
      is_compressed: compressed,
      is_compressible: compressible,
      requests: asset.requests,
      total_bytes: asset.respBytes,
      sum_ttfb: asset.ttfbSum,
      sum_origin_ms: asset.originWaitSum,
      origin_count: asset.originRequests,
    });
  }
  // Every request lands in one key, so a shortfall means a summary without `assets` rows.
  if (requests !== (overview?.requests ?? 0)) return null;
  const meta: NetworkRollupMeta = {
    data_from: new Date(result.dataFromMs).toISOString(),
    data_through: new Date(result.dataThroughMs).toISOString(),
    approximate: [],
    lower_bound: [],
  };
  if (rows.length === 0) return { ...selectAssetsSections(emptyAssetsAggregates(), ["summary"]), rollup: meta };
  rows.sort((a, b) => [a.asset_type!, a.cache_status!, a.content_encoding!].join("\0")
    .localeCompare([b.asset_type!, b.cache_status!, b.content_encoding!].join("\0")));
  const computed = computeSummaryFromDims(rows);
  const activeSet = Array.isArray(body.active_log_field_ids)
    ? new Set(body.active_log_field_ids)
    : null;
  const missingFields = missingAssetFields(activeSet, field => result.rollup.present?.has(`ins_source/${field}`) === true);
  return {
    ...selectAssetsSections({
      ...emptyAssetsAggregates(missingFields),
      summary: {
        total_requests: computed.total_requests,
        total_bytes: computed.total_bytes,
        overall_hit_ratio: computed.overall_hit_ratio,
        overall_hit_ratio_pct: computed.overall_hit_ratio_pct,
        avg_ttfb_ms: computed.avg_ttfb_ms,
        avg_origin_ms: computed.avg_origin_ms,
      },
      asset_type_breakdown: computed.asset_type_breakdown,
      cache_performance: computed.cache_performance,
      compression_performance: computed.compression_performance,
    }, ["summary"]),
    rollup: meta,
  };
}

const COMPLETE_SOURCE_PROOF = "!source_coverage:complete_v1";
const BOUNDED_CAPTURE_PROOF = "!capture:bounded_v1";

/** The summary groups and columns /assets reads. */
export const ASSETS_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "assets", "all_fields", "field_totals", "dim_totals", "ins_source"],
  fields: { ins_source: [...ASSET_SOURCES, COMPLETE_SOURCE_PROOF, BOUNDED_CAPTURE_PROOF] },
  columns: ["requests", "resp_bytes_sum", "ttfb_sum", "origin_wait_sum", "origin_requests"],
});

/**
 * Answers a Cloud /assets read of the summary section, unfiltered or filtered
 * on cache status alone, from v3 summaries, or returns null when the raw scan
 * must: another filter, a URL-level section (large uncompressed and low-TTL
 * assets), or a range the summaries don't cover (see `queryRollup`).
 */
export async function assetsFromRollup(
  path: string,
  body: AssetsRollupBody,
  source: Parameters<typeof queryRollup>[0],
  signal?: AbortSignal,
  spec: SummarySpec | null = ASSETS_SUMMARY_SPEC,
  options?: { rollupManifest?: PrefetchedRollupManifest },
) {
  if (!assetsRollupEligible(path, body)) return null;
  const fromMs = parseEpochMs(body.start_time ?? undefined);
  const toMs = parseEpochMs(body.end_time ?? undefined);
  if (fromMs === null || toMs === null || fromMs >= toMs) return null;
  const activeIds = Array.isArray(body.active_log_field_ids) ? new Set(body.active_log_field_ids) : null;
  const strictFirstPass =
    Boolean(assetsRollupCacheFilter(body.filters)) ||
    Boolean(
      activeIds &&
        ASSET_SOURCES.some(
          (field) =>
            activeIds.has(field) || (field === "resp_header_content_encoding" && activeIds.has("content_encoding")),
        ),
    );
  const acceptCapturedSource = (part: RollupResult["rollup"]) =>
    currentAssetRecipe(part) && (!part.present?.size ||
    part.present.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) ||
    part.present.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) ||
    ASSET_SOURCES.some((field) => part.present?.has(`ins_source/${field}`) === true));
  let result = await queryRollup(source, {
    fromMs,
    toMs,
    signal,
    spec: spec ?? undefined,
    residual: ASSETS_RESIDUAL,
    acceptPartId: strictFirstPass ? "assets-v3:strict-src" : "assets-v3",
    acceptPart: strictFirstPass ? acceptCapturedSource : currentAssetRecipe,
    ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
  });
  if (
    !strictFirstPass &&
    result &&
    !result.rollup.present?.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) &&
    ASSET_SOURCES.some((field) => result?.missingRanges?.has(`ins_source/${field}`) === true)
  ) {
    result = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: spec ?? undefined,
      residual: ASSETS_RESIDUAL,
      acceptPartId: "assets-v3:strict-src",
      acceptPart: acceptCapturedSource,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    });
  }
  return result ? assetsAggregatesFromRollup(result, body) : null;
}
