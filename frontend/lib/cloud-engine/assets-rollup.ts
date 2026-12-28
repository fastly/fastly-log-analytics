import { ASSET_KEY_VERSION, ASSET_SOURCES, computeSummaryFromDims, emptyAssetsAggregates, missingAssetFields, selectAssetsSections, type DimRowInput } from "./assets";
import type { PrefetchedRollupManifest, RollupResult } from "./dashboard/rollup-query";
import { queryRollup } from "./dashboard/rollup-query";
import { parseEpochMs } from "./network";
import type { NetworkRollupMeta } from "./network-rollup";
import { ASSETS_ROLLUP_SECTIONS, assetsRollupFilter, hasFilterValues } from "./rollup-sections";
import { samplingMeta } from "./dashboard/summaries";
import { defineSummarySpec, type SummarySpec } from "./dashboard/summary-projection";
import { ASSETS_RESIDUAL, ASSETS_STATUS_RESIDUAL } from "./assets-residual";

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

function assetStatusKey(key: string) {
  const parts = JSON.parse(key) as unknown[];
  if (parts.length !== 7 || parts[6] !== ASSET_KEY_VERSION) return null;
  const status = parts[0];
  if (status !== null && (typeof status !== "number" || !Number.isInteger(status))) return null;
  return parts as [number | null, string, string, string, number, number, number];
}

function currentAssetRecipe(part: RollupResult["rollup"]) {
  for (const key of part.assets?.keys() ?? []) {
    if (!assetKey(key)) return false;
  }
  return true;
}

function currentAssetStatusRecipe(part: RollupResult["rollup"]) {
  if (!part.present?.has("assets/asset_status")) return false;
  for (const key of part.assetsByStatus?.keys() ?? []) {
    if (!assetStatusKey(key)) return false;
  }
  return true;
}

/** Whether summaries may answer this /assets read at all, before any range or listing is resolved. */
export function assetsRollupEligible(path: string, body: AssetsRollupBody): boolean {
  if (hasFilterValues(body.custom_filters)) return false;
  if (!/^\/api\/assets\/aggregates\/*$/.test(path) || assetsRollupFilter(body.filters) === false) return false;
  const servable = new Set<string>(ASSETS_ROLLUP_SECTIONS);
  return Array.isArray(body.sections) && body.sections.length > 0 &&
    body.sections.every((section) => servable.has(section));
}

/**
 * The /assets totals and breakdowns from the `assets` rows' `[asset_type,
 * cache, encoding_norm, compressed, compressible, version]` sums (or
 * `assets/asset_status` for an exact `status` include filter), shaped like
 * `queryAssetsAggregates` with sections `["summary"]`, or null when they can't
 * match it exactly.
 */
export function assetsAggregatesFromRollup(result: RollupResult, body: AssetsRollupBody) {
  const { assets, assetsByStatus, overview, fields, truncated } = result.rollup;
  const filter = assetsRollupFilter(body.filters);
  if (filter === false) return null;
  if (filter?.kind === "status") {
    if (!result.rollup.present?.has("assets/asset_status") || truncated.has("assets/asset_status")) return null;
    if (ASSET_SOURCES.some(field => !result.rollup.present?.has(`ins_source/${field}`))) return null;
  } else {
    if (truncated.has("assets/asset")) return null;
    if (filter?.kind === "cache") {
      // A range-wide gap might belong only to rows excluded by this filter.
      if (ASSET_SOURCES.some(field => !result.rollup.present?.has(`ins_source/${field}`))) return null;
      const logged = fields.get("cache");
      if (truncated.has("all_fields/cache") || fields.has("cache_status")) return null;
      for (const value of logged?.keys() ?? []) {
        if (value === "UNKNOWN" || value !== value.toUpperCase()) return null;
      }
    }
  }
  const rows: DimRowInput[] = [];
  let requests = 0;
  if (filter?.kind === "status") {
    for (const [key, asset] of assetsByStatus ?? []) {
      const parts = assetStatusKey(key);
      if (!parts) return null;
      const [status, assetType, cache, encoding, compressed, compressible] = parts;
      if (!ASCII.test(cache) || !ASCII.test(encoding)) return null;
      requests += asset.requests;
      if (status === null || !filter.values.includes(status)) continue;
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
  } else {
    for (const [key, asset] of assets ?? []) {
      const parts = assetKey(key);
      if (!parts) return null;
      const [assetType, cache, encoding, compressed, compressible] = parts;
      if (!ASCII.test(cache) || !ASCII.test(encoding)) return null;
      requests += asset.requests;
      if (filter?.kind === "cache" && (filter.mode === "include"
        ? cache === "UNKNOWN" || !filter.values.includes(cache)
        : cache !== "UNKNOWN" && filter.values.includes(cache))) continue;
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
  }
  // Every request lands in one key, so a shortfall means a summary without those rows.
  if (requests !== (overview?.requests ?? 0)) return null;
  const meta: NetworkRollupMeta = {
    data_from: new Date(result.dataFromMs).toISOString(),
    data_through: new Date(result.dataThroughMs).toISOString(),
    approximate: [],
    lower_bound: [],
  };
  const sampling = samplingMeta(result.rollup.minSampleProb);
  if (rows.length === 0) return { ...selectAssetsSections(emptyAssetsAggregates(), ["summary"]), ...sampling, rollup: meta };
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
    ...sampling,
    rollup: meta,
  };
}

const COMPLETE_SOURCE_PROOF = "!source_coverage:complete_v1";
const BOUNDED_CAPTURE_PROOF = "!capture:bounded_v1";

/** The summary groups and columns /assets reads. */
export const ASSETS_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "assets", "all_fields", "field_totals", "dim_totals", "ins_source"],
  columns: ["requests", "resp_bytes_sum", "ttfb_sum", "origin_wait_sum", "origin_requests"],
  only: {
    requests: ["overview", "assets"],
    resp_bytes_sum: ["assets"],
    ttfb_sum: ["assets"],
    origin_wait_sum: ["assets"],
    origin_requests: ["assets"],
  },
  fields: {
    all_fields: ["cache", "cache_status"],
    ins_source: [...ASSET_SOURCES, COMPLETE_SOURCE_PROOF, BOUNDED_CAPTURE_PROOF],
  },
});

/**
 * Answers a Cloud /assets read of the summary section, unfiltered or filtered
 * on cache status or exact HTTP status alone, from v3 summaries, or returns null
 * when the raw scan must.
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
  const filter = assetsRollupFilter(body.filters);
  const isStatusFilter = filter !== null && filter !== false && filter.kind === "status";
  const activeIds = Array.isArray(body.active_log_field_ids) ? new Set(body.active_log_field_ids) : null;
  const strictFirstPass =
    Boolean(filter) ||
    Boolean(
      activeIds &&
        ASSET_SOURCES.some(
          (field) =>
            activeIds.has(field) || (field === "resp_header_content_encoding" && activeIds.has("content_encoding")),
        ),
    );
  const hasSourceCoverage = (part: RollupResult["rollup"]) =>
    !part.present?.size ||
    part.present.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) ||
    part.present.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) ||
    ASSET_SOURCES.some((field) => part.present?.has(`ins_source/${field}`) === true);
  const acceptCapturedSource = (part: RollupResult["rollup"]) =>
    (isStatusFilter ? currentAssetStatusRecipe(part) : currentAssetRecipe(part)) && hasSourceCoverage(part);
  const describeCapturedSourceRejection = (part: RollupResult["rollup"]) => {
    if (isStatusFilter) {
      if (!currentAssetStatusRecipe(part)) return "asset_status_recipe" as const;
    } else if (!currentAssetRecipe(part)) {
      return "asset_recipe" as const;
    }
    if (!hasSourceCoverage(part)) return "source_coverage" as const;
    return null;
  };
  const acceptPartId = isStatusFilter
    ? "assets-v3:status"
    : strictFirstPass
      ? "assets-v3:strict-src"
      : "assets-v3";
  let sawFirstPassPart = false;
  let firstPassLackedSourceCoverage = false;
  const acceptFirstPass = (part: RollupResult["rollup"]) => {
    sawFirstPassPart = true;
    const recipeOk = currentAssetRecipe(part);
    if (recipeOk && !hasSourceCoverage(part)) firstPassLackedSourceCoverage = true;
    return recipeOk;
  };
  const describeFirstPassRejection = (part: RollupResult["rollup"]) =>
    currentAssetRecipe(part) ? null : ("asset_recipe" as const);
  const residual = isStatusFilter ? ASSETS_STATUS_RESIDUAL : ASSETS_RESIDUAL;
  let result = await queryRollup(source, {
    fromMs,
    toMs,
    signal,
    spec: spec ?? undefined,
    residual,
    acceptPartId,
    acceptPart: strictFirstPass ? acceptCapturedSource : acceptFirstPass,
    describeRejection: strictFirstPass ? describeCapturedSourceRejection : describeFirstPassRejection,
    ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
  });
  const hasFullSourceProof =
    result?.rollup.present?.has(`ins_source/${COMPLETE_SOURCE_PROOF}`) === true ||
    result?.rollup.present?.has(`ins_source/${BOUNDED_CAPTURE_PROOF}`) === true;
  if (
    !strictFirstPass &&
    result &&
    !hasFullSourceProof &&
    (!sawFirstPassPart || firstPassLackedSourceCoverage) &&
    ASSET_SOURCES.some((field) => result?.missingRanges?.has(`ins_source/${field}`) === true)
  ) {
    result = await queryRollup(source, {
      fromMs,
      toMs,
      signal,
      spec: spec ?? undefined,
      residual,
      acceptPartId: "assets-v3:strict-src",
      acceptPart: acceptCapturedSource,
      describeRejection: describeCapturedSourceRejection,
      ...(options?.rollupManifest ? { manifest: options.rollupManifest } : {}),
    });
  }
  return result ? assetsAggregatesFromRollup(result, body) : null;
}
