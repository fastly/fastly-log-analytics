import { abortError } from "../abort";
import { joinSharedWork, type SharedWork } from "../shared-work";
import { parquetMetadata } from "hyparquet";
import { GENERATED_INSIGHT_SUMMARY_CONTRACT, GENERATED_VIRTUAL_CSV_COLUMNS } from "../../generated/catalogMeta.generated";
import { fetchLanes, rawLaneForBytes } from "../fetch-lanes";
import type { FileSource, MinuteBucket, Scalar } from "./engine";
import { MissingCloudFileError } from "./file-errors";
import { catalogReadIdentity } from "./catalog-manifest";
import { Histogram } from "./histogram";
import { Hll } from "./hll";
import {
  fetchManifest,
  fetchManifestWithSummaries,
  filesOverlapping,
  IncompleteManifestError,
  readPersistedSummarySnapshot,
  type FetchJson,
  type Manifest,
  type ManifestFile,
} from "./manifest";
import { projectedReader, wholeFileIdentity } from "./projected-read";
import {
  parseInsSourceMeta, readSummaryColumns, readSummaryProjection, summaryFileIdentity,
  summaryProjectionLimits,
  type SummaryProjectionSource, type SummarySpec,
} from "./summary-projection";
import {
  CARD_FIELDS,
  SUPPORTED_SUMMARY_VERSIONS,
  capCompactWindowFanout,
  countsEqual,
  parseSummaryMinSampleProb,
  planCoarsestFirst,
  planCompactsFromWindows,
  summaryValue,
  type CustomField,
  type DecodedSummary,
  type PivotSlices,
  type SummaryUse,
} from "./summaries";

const FIVE_MINUTES_MS = 300_000;
const QUARTER_MS = 900_000;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;

/** Matches `INSIGHTS_RESIDUAL.maxBytes` (256 MiB) across section residual specs. */
export const DEFAULT_RESIDUAL_MAX_BYTES = 256 * 1024 * 1024;

export type TimeInterval = { startMs: number; endMs: number };

export type PrefetchedRollupManifest = {
  raw: { files: ManifestFile[]; complete: boolean };
  summaries: { files: ManifestFile[]; complete: boolean };
  /**
   * When true, complete day/hour bundles from `summaries` are planned directly
   * without requiring raw files for bundled intervals; raw files are only
   * expected for intervals not covered by complete bundles.
   */
  summaryFirst?: boolean;
  /**
   * When true alongside `summaryFirst`, `queryRollup` recovers rejected or
   * missing summaries by falling back to healthy finer bundles or fetching
   * `view=raw` only for newly uncovered intervals.
   */
  allowRawRecovery?: boolean;
  /**
   * Intervals successfully listed via `view=raw` (including empty intervals),
   * omitted/empty when a catalog generation change occurred during discovery.
   */
  fetchedRawIntervals?: TimeInterval[];
  /**
   * Per-chunk raw listings carried across the worker boundary when `raw`
   * advanced past `summaries`, so the worker can seed its `recent` cache
   * without re-listing empty gaps against a stale HTTP cache.
   */
  rawManifests?: Array<{ from: string; to: string; manifest: Manifest }>;
};

const isoFloor = (ms: number) => new Date(Math.floor(ms / 1000) * 1000).toISOString();
const isoCeil = (ms: number) => new Date(Math.ceil(ms / 1000) * 1000).toISOString();

export function subtractTimeIntervals(
  intervals: readonly TimeInterval[],
  covered: readonly TimeInterval[],
): TimeInterval[] {
  const mergedNeeded = mergeTimeIntervals(intervals);
  const mergedCovered = mergeTimeIntervals(covered);
  if (!mergedNeeded.length || !mergedCovered.length) return mergedNeeded;
  const out: TimeInterval[] = [];
  let ci = 0;
  for (const iv of mergedNeeded) {
    let cursor = iv.startMs;
    while (ci < mergedCovered.length && mergedCovered[ci].endMs <= cursor) ci++;
    for (let j = ci; j < mergedCovered.length && mergedCovered[j].startMs < iv.endMs; j++) {
      if (mergedCovered[j].startMs > cursor) {
        out.push({ startMs: cursor, endMs: mergedCovered[j].startMs });
      }
      cursor = Math.max(cursor, mergedCovered[j].endMs);
      if (cursor >= iv.endMs) break;
    }
    if (cursor < iv.endMs) out.push({ startMs: cursor, endMs: iv.endMs });
  }
  return out;
}

// Matches backend catalog discovery::MIN_HOURS_PER_FORK so <=26-hour uncovered spans stay one inline request.
const MAX_INLINE_RAW_HOURS = 26;

function touchedUtcHours(startMs: number, endMs: number): number {
  const floorMs = Math.floor(startMs / 1000) * 1000;
  const ceilMs = Math.ceil(endMs / 1000) * 1000;
  if (!(ceilMs > floorMs)) return 0;
  return Math.floor((ceilMs - 1) / HOUR_MS) - Math.floor(floorMs / HOUR_MS) + 1;
}

function splitIntervalsByDay(intervals: readonly TimeInterval[]): TimeInterval[] {
  const out: TimeInterval[] = [];
  for (const iv of mergeTimeIntervals(intervals)) {
    if (touchedUtcHours(iv.startMs, iv.endMs) <= MAX_INLINE_RAW_HOURS) {
      out.push(iv);
      continue;
    }
    let cursor = iv.startMs;
    while (cursor < iv.endMs) {
      const nextDay = (Math.floor(cursor / DAY_MS) + 1) * DAY_MS;
      const endMs = Math.min(iv.endMs, nextDay);
      out.push({ startMs: cursor, endMs });
      cursor = endMs;
    }
  }
  return out;
}

export async function fetchRawIntervals(
  fetchJson: FetchJson,
  intervals: readonly TimeInterval[],
  signal?: AbortSignal,
): Promise<{
  files: ManifestFile[];
  intervals: TimeInterval[];
  catalogGeneration?: number;
  rawManifests?: Array<{ from: string; to: string; manifest: Manifest }>;
} | null> {
  const chunks = splitIntervalsByDay(intervals);
  if (!chunks.length) return { files: [], intervals: [] };
  const results = await Promise.all(
    chunks.map(async (chunk) => {
      try {
        const from = isoFloor(chunk.startMs);
        const to = isoCeil(chunk.endMs);
        const raw = await fetchManifest(fetchJson, from, to, signal);
        return raw.complete
          ? { files: raw.files, chunk, catalogGeneration: raw.catalogGeneration, from, to, manifest: raw }
          : null;
      } catch (error) {
        if (error instanceof IncompleteManifestError) return null;
        throw error;
      }
    }),
  );
  if (results.some((entry) => entry === null)) return null;
  const rawByKey = new Map<string, ManifestFile>();
  const listedIntervals: TimeInterval[] = [];
  const rawManifests: Array<{ from: string; to: string; manifest: Manifest }> = [];
  const generations = new Set<number>();
  for (const entry of results) {
    for (const file of entry!.files) rawByKey.set(file.key, file);
    listedIntervals.push(entry!.chunk);
    rawManifests.push({ from: entry!.from, to: entry!.to, manifest: entry!.manifest });
    if (entry!.catalogGeneration !== undefined) generations.add(entry!.catalogGeneration);
  }
  if (generations.size > 1) {
    return { files: [...rawByKey.values()], intervals: [] };
  }
  const [catalogGeneration] = generations;
  return {
    files: [...rawByKey.values()],
    intervals: mergeTimeIntervals(listedIntervals),
    rawManifests,
    ...(catalogGeneration !== undefined ? { catalogGeneration } : {}),
  };
}

/**
 * Fetches `view=summary` first and only lists `view=raw` for intervals not
 * covered by complete day/hour bundles (split on UTC day boundaries so wide
 * unbundled spans never walk multiple days in one catalog request).
 */
export async function fetchSummaryFirstManifest(
  fetchJson: FetchJson,
  fromMs: number,
  toMs: number,
  signal?: AbortSignal,
  options?: { allowRawRecovery?: boolean; reuseClosedSummaryPrefix?: boolean },
): Promise<PrefetchedRollupManifest | null> {
  let summaryFiles: ManifestFile[];
  let summaryGeneration: number | undefined;
  let uncovered: TimeInterval[];
  const fromIso = isoFloor(fromMs);
  const toIso = isoCeil(toMs);
  const flooredFromMs = Date.parse(fromIso);
  const ceiledToMs = Date.parse(toIso);
  const closedCutoffMs = Math.floor(Date.now() / HOUR_MS) * HOUR_MS;
  const closedSummary =
    options?.reuseClosedSummaryPrefix &&
    Number.isFinite(flooredFromMs) &&
    Number.isFinite(ceiledToMs) &&
    flooredFromMs < closedCutoffMs &&
    ceiledToMs > closedCutoffMs
      ? await readPersistedSummarySnapshot(
          fetchJson,
          fromIso,
          new Date(closedCutoffMs).toISOString(),
          signal,
        )
      : null;
  if (closedSummary) {
    summaryFiles = closedSummary.files;
    summaryGeneration = closedSummary.catalogGeneration;
    uncovered = mergeTimeIntervals([
      ...planBundleCoverage(summaryFiles, fromMs, closedCutoffMs).uncovered,
      { startMs: closedCutoffMs, endMs: toMs },
    ]);
  } else {
    try {
      const sum = await fetchManifest(
        fetchJson,
        fromIso,
        toIso,
        signal,
        undefined,
        "summary",
      );
      if (!sum.complete) return null;
      summaryFiles = sum.files;
      summaryGeneration = sum.catalogGeneration;
    } catch (error) {
      if (error instanceof IncompleteManifestError) return null;
      throw error;
    }
    uncovered = planBundleCoverage(summaryFiles, fromMs, toMs).uncovered;
  }
  const rawResult = uncovered.length
    ? await fetchRawIntervals(fetchJson, uncovered, signal)
    : { files: [] as ManifestFile[], intervals: [] as TimeInterval[] };
  if (!rawResult) return null;
  const generationChanged =
    summaryGeneration !== undefined &&
    rawResult.catalogGeneration !== undefined &&
    summaryGeneration !== rawResult.catalogGeneration;
  const fetchedRawIntervals = generationChanged ? [] : rawResult.intervals;
  const rawNotOlderThanSummary =
    summaryGeneration === undefined ||
    rawResult.catalogGeneration === undefined ||
    rawResult.catalogGeneration >= summaryGeneration;
  const rawManifests =
    generationChanged && rawNotOlderThanSummary ? rawResult.rawManifests : undefined;
  return {
    raw: { files: filesOverlapping(rawResult.files, fromMs, toMs), complete: true },
    summaries: { files: summaryFiles, complete: true },
    summaryFirst: true,
    ...(fetchedRawIntervals.length ? { fetchedRawIntervals } : {}),
    ...(rawManifests?.length ? { rawManifests } : {}),
    ...(options?.allowRawRecovery ? { allowRawRecovery: true } : {}),
  };
}

export function mergeTimeIntervals(intervals: readonly TimeInterval[]): TimeInterval[] {
  const valid = intervals
    .filter((iv) => iv.endMs > iv.startMs)
    .sort((a, b) => a.startMs - b.startMs || a.endMs - b.endMs);
  const merged: TimeInterval[] = [];
  for (const iv of valid) {
    const prev = merged[merged.length - 1];
    if (prev && iv.startMs <= prev.endMs) {
      prev.endMs = Math.max(prev.endMs, iv.endMs);
    } else {
      merged.push({ startMs: iv.startMs, endMs: iv.endMs });
    }
  }
  return merged;
}

function isDayBundle(file: ManifestFile): boolean {
  return file.kind === "day" || file.key.includes("/day_bundle=");
}

function isSubBundle(file: ManifestFile): boolean {
  return file.key.includes("/sub_bundle=");
}

function isHourBundle(file: ManifestFile): boolean {
  return (
    (file.kind === "hour" || file.key.includes("/hour_bundle=")) &&
    !file.key.includes("/open_bundle=") &&
    !isSubBundle(file)
  );
}

function rollupBundleKind(file: ManifestFile): RollupBundleKind {
  if (isDayBundle(file)) return "day";
  if (file.key.includes("/open_bundle=")) return "open";
  if (isHourBundle(file) || isSubBundle(file)) return "hour";
  return "summary";
}

function formatCountMap(counts: Partial<Record<string, number>>): string {
  return (
    Object.entries(counts)
      .filter(([, count]) => typeof count === "number" && count > 0)
      .map(([key, count]) => `${key}=${count}`)
      .join(",") || "unknown"
  );
}

function preferBundle(a: ManifestFile, b: ManifestFile): ManifestFile {
  const aSources = a.sources ?? 0;
  const bSources = b.sources ?? 0;
  if (aSources !== bSources) return aSources > bSources ? a : b;
  const aRows = a.rows ?? 0;
  const bRows = b.rows ?? 0;
  if (aRows !== bRows) return aRows > bRows ? a : b;
  return a.key >= b.key ? a : b;
}

/**
 * Picks non-overlapping complete `day_bundle`, `hour_bundle`, and 15-minute
 * `sub_bundle` summaries wholly inside `[fromMs, toMs]` and returns the
 * remaining uncovered intervals.
 */
export function planBundleCoverage(
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
): { bundles: ManifestFile[]; uncovered: TimeInterval[] } {
  if (toMs <= fromMs) return { bundles: [], uncovered: [] };

  const daysByStart = new Map<number, ManifestFile>();
  for (const file of summaryFiles) {
    if (!isDayBundle(file)) continue;
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
    if (s < fromMs || e > toMs) continue;
    if (s % DAY_MS !== 0 || e - s !== DAY_MS) continue;
    const prev = daysByStart.get(s);
    daysByStart.set(s, prev ? preferBundle(prev, file) : file);
  }

  const hoursByStart = new Map<number, ManifestFile>();
  for (const file of summaryFiles) {
    if (!isHourBundle(file)) continue;
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
    if (s < fromMs || e > toMs) continue;
    if (s % HOUR_MS !== 0 || e - s !== HOUR_MS) continue;
    const dayStart = Math.floor(s / DAY_MS) * DAY_MS;
    if (daysByStart.has(dayStart)) continue;
    const prev = hoursByStart.get(s);
    hoursByStart.set(s, prev ? preferBundle(prev, file) : file);
  }

  const subsByStart = new Map<number, ManifestFile>();
  for (const file of summaryFiles) {
    if (!isSubBundle(file)) continue;
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
    if (s < fromMs || e > toMs) continue;
    if (s % QUARTER_MS !== 0 || e - s !== QUARTER_MS) continue;
    const dayStart = Math.floor(s / DAY_MS) * DAY_MS;
    const hourStart = Math.floor(s / HOUR_MS) * HOUR_MS;
    if (daysByStart.has(dayStart) || hoursByStart.has(hourStart)) continue;
    const prev = subsByStart.get(s);
    subsByStart.set(s, prev ? preferBundle(prev, file) : file);
  }

  const bundles = [...daysByStart.values(), ...hoursByStart.values(), ...subsByStart.values()].sort(
    (a, b) => Date.parse(a.start) - Date.parse(b.start),
  );

  const uncovered: TimeInterval[] = [];
  let cursor = fromMs;
  for (const b of bundles) {
    const s = Date.parse(b.start);
    const e = Date.parse(b.end);
    if (s > cursor) uncovered.push({ startMs: cursor, endMs: s });
    cursor = Math.max(cursor, e);
  }
  if (cursor < toMs) uncovered.push({ startMs: cursor, endMs: toMs });

  return { bundles, uncovered };
}

  /** Latency histograms per row, in microseconds (summary.rs `HIST_COLS`). */
export type RollupHists = {
  ttfb: Histogram | null;
  elapsed: Histogram | null;
  rtt: Histogram | null;
  ottfb: Histogram | null;
  ottlb: Histogram | null;
  /** Origin bytes (`origin` rows only), not microseconds. */
  obytes: Histogram | null;
  /** `elapsed - ottlb` (`origin` rows only); negative values are underflow. */
  overhead: Histogram | null;
};

/** HLL++ path sketches kept per IP in `ins_ip/ip_win` rows. */
export type RollupSketches = {
  authPath: Hll | null;
  notFoundPath: Hll | null;
};

/**
 * Exact sums for one dimension value or series bucket, as summary.rs writes
 * them: `status5xx` is 500-599, `errors` is status >= 400 or 0, `cacheHits`,
 * `missRequests` and `passRequests` count classified outcomes, trustworthy only
 * where `cacheOutcomesKnown` holds, `rtt*` is the coalesced client RTT in µs and
 * `ploss*` the coalesced packet loss. Series rows carry no `errors`,
 * `cacheHits`, latency, origin or TCP sums beyond RTT and loss (`city` rows add
 * coordinates). The `transport`, `origin`, `urls` and `quality` groups carry
 * their own subsets (see `Rollup.groups`).
 */
export type RollupAgg = {
  requests: number;
  count: number;
  errors: number;
  status5xx: number;
  cacheHits: number;
  hitRequests: number;
  respBytes: number;
  latUsSum: number;
  latUsCount: number;
  ost5xx: number;
  ostTotal: number;
  rttSum: number;
  rttCount: number;
  plossSum: number;
  plossCount: number;
  cwndSum: number;
  cwndCount: number;
  rttvarSum: number;
  rttvarCount: number;
  retransSum: number;
  retrans: number;
  latSum: number;
  lonSum: number;
  geoCount: number;
  missRequests: number;
  /** True when `miss_requests` was present and non-null on every merged `series5`/`series1` `origin` row. */
  missRequestsKnown?: boolean;
  passRequests: number;
  /** Error-outcome requests: `filtered_rollups` rows only. */
  errorRequests: number;
  /** Requests whose cache outcome counts come from the shared classifier (`cache_state_v2_requests`). */
  cacheV2Requests: number;
  deliverySum: number;
  deliveryCount: number;
  elapsedSum: number;
  elapsedCount: number;
  /** `quality` rows: response bits per elapsed µs, over rows with an elapsed above 0. */
  throughputSum: number;
  throughputCount: number;
  /** `ins_ip/ip_win` rows: requests on auth paths and total requests from this IP. */
  authAttempts: number;
  ipTotalReqs: number;
  /** AS name for `asn` values (the smallest seen), or CBSA metro code string for `series5/city`. */
  label: string | null;
  hists: RollupHists;
  sketches: RollupSketches;
  /** Clone-safe serialized `hists.elapsed` used when `insightsBaselineRollup` crosses a worker boundary. */
  elapsedHist?: Uint8Array | null;
  /** Clone-safe serialized `hists.overhead` used when `insightsBaselineRollup` crosses a worker boundary. */
  overheadHist?: Uint8Array | null;
};

export type RollupPivotSlice = {
  buckets: MinuteBucket[];
  fields: Map<string, Map<string, number>>;
  fieldTotals: Map<string, number>;
  truncated: Set<string>;
  ipSketch: Hll | null;
  total: number;
};

export type RollupPivotSlices = {
  total: number;
  truncated: boolean;
  values: Map<string, RollupPivotSlice>;
};

export type Rollup = {
  /** Lowest valid request sampling probability represented by this rollup. */
  minSampleProb?: number;
  /** True when every merged input uses exact v4 weights or is proven unsampled (`!sampling:unsampled_v2`). */
  weightsExact?: boolean;
  /** `dims` rows: dimension (pop, oip, edge, backend, country, region, asn, city, proto) → value → sums. */
  dims: Map<string, Map<string, RollupAgg>>;
  /**
   * `series5` rows: field (overall, proto, asn, origin, city, metro_city) → value → bucket start ms → sums.
   * `origin` and `city` are newer than some summaries: check `present` before reading them.
   */
  series: Map<string, Map<string, Map<number, RollupAgg>>>;
  /** The coarsest series bucket merged: 5 minutes, or an hour once a day bundle is in. */
  seriesStepMs: number;
  /**
   * `series1` rows, like `series` per minute: `origin` only. Window summaries and hour bundles
   * carry them, day bundles don't: check `present` (`series1/origin`) before reading them.
   */
  series1?: Map<string, Map<string, Map<number, RollupAgg>>>;
  /** `all_fields` rows: field → value → row count; null values are not counted, '' is. */
  fields: Map<string, Map<string, number>>;
  /** `all_fields_ip` rows: field → value → distinct-IP HLL++ sketch. */
  fieldIpSketches?: Map<string, Map<string, Hll>>;
  /** Clone-safe serialized `fieldIpSketches` used when `insightsBaselineRollup` crosses a worker boundary. */
  fieldIpSketchBytes?: Map<string, Map<string, Uint8Array>>;
  /**
   * `group/field` (e.g. `dims/asn`, `series5/asn`, `all_fields/ua`) where some source
   * cut values to its top K: kept counts there are lower bounds and cut values are absent.
   */
  truncated: Set<string>;
  /** Groups explicitly proven uncut in every merged input. */
  uncutGroups?: Set<string>;
  /**
   * `overview` waterfall: `count` rows with both TTFB and elapsed, and sums in ms over
   * the rows with known origin first-/last-byte timing (absent before any overview row).
   */
  waterfall?: RollupWaterfall;
  /** Per-bucket `overview` waterfall sums keyed by bucket start ms (absent before any overview row). */
  waterfallSeries?: Map<number, RollupWaterfall>;
  /** `overview` request, byte and exact HIT/MISS elapsed sums (absent before any overview row). */
  overview?: RollupOverview;
  /** `overview` distinct client IP HLL++ sketch for Dashboard unique visitors. */
  ipSketch?: Hll | null;
  /** `time_series` 1-minute Dashboard buckets. */
  timeSeries?: MinuteBucket[];
  /** `field_totals` non-null counts per Dashboard card field. */
  fieldTotals?: Map<string, number>;
  /** `pivot_totals` / `slice_*` Dashboard pivot slices for `PIVOT_FIELDS`. */
  slices?: Map<string, RollupPivotSlices>;
  /** `filtered_rollups` bucketed series: field → value → bucket start ms → sums. */
  filteredSeries?: Map<string, Map<string, Map<number, RollupAgg>>>;
  /** `assets` rows: JSON `[asset_type, cache, encoding_norm, compressed, compressible, version]` → sums. */
  assets?: Map<string, RollupAsset>;
  /** `assets/asset_status` rows: JSON `[status, asset_type, cache, encoding_norm, compressed, compressible, version]` → sums. */
  assetsByStatus?: Map<string, RollupAsset>;
  /** `transport`, `origin`, `urls` and `quality` rows: group → field → value → sums; read them through `rollupGroup`. */
  groups?: Map<string, Map<string, Map<string, RollupAgg>>>;
  /**
   * `group/field` with a `dim_totals` row in every merged file. Summaries written before a
   * group or field existed lack the row, so its data is unknown there, not zero.
   */
  present?: Set<string>;
  /** `sample` rows: up to `SAMPLE_K` rows with a TTFB per file, by `sample_key`. */
  samples?: RollupSample[];
  /**
   * The groups decoded, when a spec limited them (every group otherwise).
   * Outside production, reading any other group throws rather than reading
   * as "no rows" or "summary predates rows"; columns the spec left out read
   * as NaN sums, null labels and null histograms.
   */
  loaded?: ReadonlySet<string>;
  /** `value` rows: field → value → UTC day start ms → sums (absent before any value row). */
  value?: Map<string, Map<string, Map<number, RollupValue>>>;
  /** `filtered_value` rows: `"{filter_field}:{metric}"` → JSON `[filter_value, dim_value]` → bucket start ms → sums. */
  filteredValue?: Map<string, Map<string, Map<number, RollupValue>>>;
  /** `filtered_net` rows: `"{filter_field}:{dim}"` → JSON `[status, dim_val]` or `[status, country, region]` → sums. */
  filteredNet?: Map<string, Map<string, RollupAgg>>;
  /** `filtered_net_series` rows: `"{filter_field}:{dim}"` → JSON `[status, dim_val]` or `[status, country_or_null, city]` → bucket start ms → sums. */
  filteredNetSeries?: Map<string, Map<string, Map<number, RollupAgg>>>;
  /** `filtered_origin` rows: `"{filter_field}:{dim}"` → JSON `[status, dim_val]` or `[status, ""]` → sums. */
  filteredOrigin?: Map<string, Map<string, RollupAgg>>;
  /** `filtered_origin_series` rows: `"{filter_field}:{dim}"` → JSON `[status, ""]` → bucket start ms → sums. */
  filteredOriginSeries?: Map<string, Map<string, Map<number, RollupAgg>>>;
  /** `filtered_perf` rows (`status:url`, `status:asn`, `status:ttl_bucket`): field → JSON `[status, dim_val]` → sums. */
  filteredPerf?: Map<string, Map<string, RollupAgg>>;
  /** `filtered_perf` `status:waterfall` rows: JSON `[status, ""]` → waterfall sums. */
  filteredPerfWaterfall?: Map<string, RollupWaterfall>;
  /** `filtered_perf_series` `status:waterfall` rows: JSON `[status, ""]` → bucket start ms → waterfall sums. */
  filteredPerfSeries?: Map<string, Map<number, RollupWaterfall>>;
  /** `value` `dim_totals` counts: field → requests over every value, kept or cut. */
  valueTotals?: Map<string, number>;
  /** `bins` `dim_totals` counts: field → requests (e.g. `verified_bot`). */
  binsTotals?: Map<string, number>;
};

/**
 * Requests a summary row counted with the shared cache-state classifier, equal to the
 * row's request count only when every request under it was. Rows merged from older
 * producers fall short, and their cache outcome counts and waterfall must not be used.
 */
export const CACHE_V2_COLUMN = "cache_state_v2_requests";

/** True when every request behind these sums had its cache outcome classified by the shared classifier. */
export function cacheOutcomesKnown(sums: { requests: number; cacheV2Requests: number }): boolean {
  return countsEqual(sums.cacheV2Requests, sums.requests);
}

/** `cacheOutcomesKnown` for every value of a keyed group (a missing group counts as known). */
export function allCacheOutcomesKnown(values: Iterable<{ requests: number; cacheV2Requests: number }> | null | undefined): boolean {
  for (const sums of values ?? []) if (!cacheOutcomesKnown(sums)) return false;
  return true;
}

/**
 * One /fastly-value `value` row: requests, plus per field the body bytes over rows with a body
 * (`cache`, `io`), elapsed µs over rows with one (`cache`), Image Optimizer bytes (`io_both`)
 * and input/output ratios over rows with output bytes (`io_pair`).
 */
export type RollupValue = {
  requests: number;
  respBytes: number;
  bytesCount: number;
  elapsedSum: number;
  elapsedCount: number;
  ioIn: number;
  ioOut: number;
  ratioSum: number;
  ratioCount: number;
  cacheV2Requests: number;
};

const VALUE_COLUMNS = {
  requests: "requests",
  respBytes: "resp_bytes_sum",
  bytesCount: "count",
  elapsedSum: "elapsed_sum",
  elapsedCount: "elapsed_count",
  ioIn: "io_in_sum",
  ioOut: "io_out_sum",
  ratioSum: "ratio_sum",
  ratioCount: "ratio_count",
  cacheV2Requests: CACHE_V2_COLUMN,
} as const;
const VALUE_KEYS = Object.keys(VALUE_COLUMNS) as (keyof RollupValue)[];

function addValue(
  into: Map<string, Map<string, Map<number, RollupValue>>>,
  field: string,
  value: string,
  day: number,
  sums: RollupValue,
) {
  const values = into.get(field) ?? new Map<string, Map<number, RollupValue>>();
  into.set(field, values);
  const days = values.get(value) ?? new Map<number, RollupValue>();
  values.set(value, days);
  days.set(day, addSums(days.get(day), sums, VALUE_KEYS));
}

/** One `sample` row: a raw row with a TTFB, picked by its hashed `key`. */
export type RollupSample = {
  key: bigint;
  tsMs: number;
  cache: string | null;
  ttfbS: number;
  ottfbUs?: number | null;
  elapsedUs: number | null;
  rttUs: number | null;
};

const KEYED_GROUPS = new Set(["transport", "origin", "urls", "quality", "ins_url", "ins_ip", "ins_lat", "ins_asn", "shield_routes", "filtered_rollups", "filtered_net", "filtered_net_series", "filtered_origin", "filtered_origin_series", "crawler_ua"]);

/**
 * One field of a `transport`, `origin`, `urls` or `quality` group, or null when
 * some merged summary predates it (raw must answer then).
 */
export function rollupGroup(rollup: Rollup, group: string, field: string): Map<string, RollupAgg> | null {
  assertLoaded(rollup.loaded, group);
  if (!rollup.present?.has(`${group}/${field}`)) return null;
  return rollup.groups?.get(group)?.get(field) ?? new Map();
}

/**
 * `overview` sums: hit elapsed covers cache HIT, HIT-STALE and HIT-CLUSTER exactly
 * and miss elapsed cache MISS exactly, each over rows with an elapsed (µs).
 */
export type RollupOverview = {
  requests: number;
  totalBandwidth: number;
  hitElapsedSum: number;
  hitElapsedCount: number;
  missElapsedSum: number;
  missElapsedCount: number;
  threatsBlocked: number;
  cacheV2Requests: number;
};

const OVERVIEW_COLUMNS = {
  requests: "requests",
  totalBandwidth: "total_bandwidth_bytes",
  hitElapsedSum: "hit_elapsed_sum",
  hitElapsedCount: "hit_elapsed_count",
  missElapsedSum: "miss_elapsed_sum",
  missElapsedCount: "miss_elapsed_count",
  threatsBlocked: "threats_blocked",
  cacheV2Requests: CACHE_V2_COLUMN,
} as const;
const OVERVIEW_KEYS = Object.keys(OVERVIEW_COLUMNS) as (keyof RollupOverview)[];

/** /assets sums for one asset key: body bytes, TTFB ms, and origin ms over rows with origin time. */
export type RollupAsset = {
  requests: number;
  respBytes: number;
  ttfbSum: number;
  originWaitSum: number;
  originRequests: number;
};

const ASSET_COLUMNS = {
  requests: "requests",
  respBytes: "resp_bytes_sum",
  ttfbSum: "ttfb_sum",
  originWaitSum: "origin_wait_sum",
  originRequests: "origin_requests",
} as const;
const ASSET_KEYS = Object.keys(ASSET_COLUMNS) as (keyof RollupAsset)[];

function addSums<T extends Record<string, number>>(into: T | undefined, from: T, keys: readonly (keyof T)[]): T {
  const out = { ...(into ?? from) };
  if (into) for (const key of keys) (out[key] as number) += from[key];
  return out;
}

export type RollupWaterfall = {
  requests: number;
  cacheV2Requests: number;
  count: number;
  firstByteCount: number;
  lastByteCount: number;
  edgeProcessing: number;
  originWait: number;
  originDownload: number;
  clientDownload: number;
};

const WATERFALL_COLUMNS = {
  requests: "requests",
  cacheV2Requests: CACHE_V2_COLUMN,
  count: "waterfall_count",
  firstByteCount: "waterfall_first_byte_count",
  lastByteCount: "waterfall_last_byte_count",
  edgeProcessing: "edge_processing_sum",
  originWait: "origin_wait_sum",
  originDownload: "origin_download_sum",
  clientDownload: "client_download_sum",
} as const;
const WATERFALL_KEYS = Object.keys(WATERFALL_COLUMNS) as (keyof RollupWaterfall)[];

function addWaterfall(into: RollupWaterfall | undefined, from: RollupWaterfall): RollupWaterfall {
  const out = { ...(into ?? from) };
  if (into) for (const key of WATERFALL_KEYS) out[key] += from[key];
  return out;
}

function addFieldCounts(
  into: Map<string, Map<string, number>>,
  from: Map<string, Map<string, number>>,
) {
  for (const [field, values] of from) {
    const target = into.get(field) ?? new Map<string, number>();
    into.set(field, target);
    for (const [value, count] of values) target.set(value, (target.get(value) ?? 0) + count);
  }
}

const SUM_COLUMNS = {
  requests: "requests",
  count: "count",
  errors: "errors",
  status5xx: "status_5xx",
  cacheHits: "cache_hits",
  hitRequests: "hit_requests",
  respBytes: "resp_bytes_sum",
  latUsSum: "lat_us_sum",
  latUsCount: "lat_us_count",
  ost5xx: "ost_5xx_count",
  ostTotal: "ost_total_count",
  rttSum: "rtt_sum",
  rttCount: "rtt_count",
  plossSum: "ploss_sum",
  plossCount: "ploss_count",
  cwndSum: "cwnd_sum",
  cwndCount: "cwnd_count",
  rttvarSum: "rttvar_sum",
  rttvarCount: "rttvar_count",
  retransSum: "retrans_sum",
  retrans: "retrans_count",
  latSum: "lat_sum",
  lonSum: "lon_sum",
  geoCount: "geo_count",
  missRequests: "miss_requests",
  passRequests: "pass_requests",
  errorRequests: "error_requests",
  cacheV2Requests: CACHE_V2_COLUMN,
  deliverySum: "delivery_rate_sum",
  deliveryCount: "delivery_rate_count",
  elapsedSum: "elapsed_sum",
  elapsedCount: "elapsed_count",
  throughputSum: "throughput_sum",
  throughputCount: "throughput_count",
  authAttempts: "auth_attempts",
  ipTotalReqs: "ip_total_reqs",
} as const;
type SumKey = keyof typeof SUM_COLUMNS;
const SUM_KEYS = Object.keys(SUM_COLUMNS) as SumKey[];

const HIST_COLUMNS = {
  ttfb: "ttfb_hist",
  elapsed: "elapsed_hist",
  rtt: "rtt_hist",
  ottfb: "ottfb_hist",
  ottlb: "ottlb_hist",
  obytes: "obytes_hist",
  overhead: "overhead_hist",
} as const;
const HIST_KEYS = Object.keys(HIST_COLUMNS) as (keyof RollupHists)[];

const SKETCH_COLUMNS = {
  authPath: "auth_path_sketch",
  notFoundPath: "not_found_path_sketch",
} as const;
const SKETCH_KEYS = Object.keys(SKETCH_COLUMNS) as (keyof RollupSketches)[];

/** An aggregate of no rows: zero sums, no label, no histograms. */
export function emptyAgg(): RollupAgg {
  return {
    requests: 0,
    count: 0,
    errors: 0,
    status5xx: 0,
    cacheHits: 0,
    hitRequests: 0,
    respBytes: 0,
    latUsSum: 0,
    latUsCount: 0,
    ost5xx: 0,
    ostTotal: 0,
    rttSum: 0,
    rttCount: 0,
    plossSum: 0,
    plossCount: 0,
    cwndSum: 0,
    cwndCount: 0,
    rttvarSum: 0,
    rttvarCount: 0,
    retransSum: 0,
    retrans: 0,
    latSum: 0,
    lonSum: 0,
    geoCount: 0,
    missRequests: 0,
    passRequests: 0,
    errorRequests: 0,
    cacheV2Requests: 0,
    deliverySum: 0,
    deliveryCount: 0,
    elapsedSum: 0,
    elapsedCount: 0,
    throughputSum: 0,
    throughputCount: 0,
    authAttempts: 0,
    ipTotalReqs: 0,
    label: null,
    hists: {
      ttfb: null,
      elapsed: null,
      rtt: null,
      ottfb: null,
      ottlb: null,
      obytes: null,
      overhead: null,
    },
    sketches: {
      authPath: null,
      notFoundPath: null,
    },
  };
}

/** Adds `from` into `into`; histograms and sketches are copied, never shared. */
function addAgg(into: RollupAgg, from: RollupAgg) {
  for (const key of SUM_KEYS) into[key] += from[key];
  if (from.missRequestsKnown !== undefined) {
    into.missRequestsKnown = into.missRequestsKnown === false ? false : from.missRequestsKnown;
  }
  if (from.label !== null && (into.label === null || from.label < into.label)) {
    into.label = from.label;
  }
  for (const key of HIST_KEYS) {
    const h = from.hists[key];
    if (!h) continue;
    const target = (into.hists[key] ??= new Histogram());
    target.merge(h);
  }
  for (const key of SKETCH_KEYS) {
    const sk = from.sketches?.[key];
    if (!sk) continue;
    const target = into.sketches[key];
    if (target) target.merge(sk);
    else into.sketches[key] = sk.clone();
  }
}

const num = (value: unknown) =>
  typeof value === "bigint" ? Number(value) : typeof value === "number" ? value : 0;

export function bucketMs(value: unknown): number | null {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "number") return value;
  return null;
}

const GUARDED = process.env.NODE_ENV !== "production";

export const SHIELD_ROUTE_PROOF = "shield_routes/!complete_v2";
export const SUMMARY_UNCUT_GROUPS: ReadonlySet<string> = new Set([
  ...Object.values(GENERATED_INSIGHT_SUMMARY_CONTRACT).flatMap((requirement) => requirement.uncut ?? []),
  SHIELD_ROUTE_PROOF,
]);

function assertLoaded(loaded: ReadonlySet<string> | undefined, group: string) {
  if (GUARDED && loaded && !loaded.has(group)) throw new Error(`Summary group ${group} was not loaded`);
}

/** A container of a group the spec did not load: any read throws. */
class UnloadedMap<K, V> extends Map<K, V> {
  constructor(private readonly group: string) {
    super();
  }

  private fail(): never {
    throw new Error(`Summary group ${this.group} was not loaded`);
  }

  override get(): V | undefined {
    return this.fail();
  }

  override has(): boolean {
    return this.fail();
  }

  override get size(): number {
    return this.fail();
  }

  override forEach(): void {
    this.fail();
  }

  override entries(): MapIterator<[K, V]> {
    return this.fail();
  }

  override keys(): MapIterator<K> {
    return this.fail();
  }

  override values(): MapIterator<V> {
    return this.fail();
  }

  override [Symbol.iterator](): MapIterator<[K, V]> {
    return this.fail();
  }
}

/** `group/field` keys: membership throws unless both the group and the group recording them were loaded. */
class GuardedKeys extends Set<string> {
  constructor(values: Iterable<string>, private readonly check: (key: string) => void) {
    super(values);
  }

  override has(key: string): boolean {
    this.check(key);
    return super.has(key);
  }
}

const groupOf = (key: string) => key.slice(0, key.indexOf("/"));

/**
 * Applies `loaded` to `rollup` (see `Rollup.loaded`). Guarded containers
 * structured-clone as plain ones, and the guarded properties are not
 * enumerable, so a posted rollup clones without throwing.
 */
function guard(rollup: Rollup, loaded: ReadonlySet<string> | undefined): Rollup {
  if (!loaded) return rollup;
  rollup.loaded = loaded;
  if (!GUARDED) return rollup;
  if (!loaded.has("dims")) rollup.dims = new UnloadedMap("dims");
  if (!loaded.has("series5")) rollup.series = new UnloadedMap("series5");
  if (!loaded.has("all_fields")) rollup.fields = new UnloadedMap("all_fields");
  rollup.present = new GuardedKeys(rollup.present ?? [], (key) => {
    const group = groupOf(key);
    assertLoaded(loaded, group);
    assertLoaded(loaded, group === "all_fields_ip" ? "field_ip_totals" : "dim_totals");
  });
  rollup.truncated = new GuardedKeys(rollup.truncated, (key) => {
    const group = groupOf(key);
    assertLoaded(loaded, group);
    assertLoaded(loaded, group === "all_fields" ? "field_totals" : "dim_totals");
  });
  const unloaded = (property: keyof Rollup, ...needs: string[]) => {
    if (needs.every((group) => loaded.has(group))) return;
    Object.defineProperty(rollup, property, {
      configurable: true,
      enumerable: false,
      get: () => needs.forEach((group) => assertLoaded(loaded, group)),
    });
  };
  unloaded("waterfall", "overview");
  unloaded("waterfallSeries", "overview");
  unloaded("overview", "overview");
  unloaded("ipSketch", "overview");
  unloaded("timeSeries", "time_series");
  unloaded("fieldTotals", "field_totals");
  unloaded("slices", "pivot_totals");
  unloaded("filteredSeries", "filtered_rollups");
  unloaded("assets", "assets");
  unloaded("assetsByStatus", "assets");
  unloaded("samples", "sample");
  unloaded("series1", "series1");
  unloaded("value", "value");
  unloaded("filteredValue", "filtered_value");
  unloaded("filteredNet", "filtered_net");
  unloaded("filteredNetSeries", "filtered_net_series");
  unloaded("filteredOrigin", "filtered_origin");
  unloaded("filteredOriginSeries", "filtered_origin_series");
  unloaded("filteredPerf", "filtered_perf");
  unloaded("filteredPerfWaterfall", "filtered_perf");
  unloaded("filteredPerfSeries", "filtered_perf_series");
  unloaded("valueTotals", "value", "dim_totals");
  unloaded("binsTotals", "dim_totals");
  unloaded("fieldIpSketches", "all_fields_ip");
  return rollup;
}

/** A guarded property's value without tripping its guard (undefined when its group was not loaded). */
const own = <K extends keyof Rollup>(rollup: Rollup, property: K): Rollup[K] | undefined => {
  const descriptor = Object.getOwnPropertyDescriptor(rollup, property);
  return descriptor && "value" in descriptor ? descriptor.value : undefined;
};

/**
 * Decodes the rollup groups of a v3 window summary or bundle, or returns null
 * for any other format version so the caller reads raw Parquet instead.
 * `seriesStepMs` is the file's `series5` bucket: an hour for day bundles.
 */
export async function decodeRollup(
  bytes: ArrayBuffer | readonly ArrayBuffer[],
  seriesStepMs: number,
  /** Decode only these groups and columns (`parts` from `readSummaryProjection` may hold more). */
  spec?: SummarySpec,
): Promise<Rollup | null> {
  const parts = Array.isArray(bytes) ? bytes : [bytes as ArrayBuffer];
  if (parts.length === 0) return null;
  const metas = parts.map((part) => parquetMetadata(part));
  const kvMetadata = metas[0].key_value_metadata;
  const version = kvMetadata?.find((kv) => kv.key === "flp_summary")?.value;
  if (!SUPPORTED_SUMMARY_VERSIONS.has(version ?? "")) return null;
  const minSampleProb = parseSummaryMinSampleProb(kvMetadata);
  const hasWeightsExactMeta =
    kvMetadata?.find((kv) => kv.key === "flp_summary_weights_exact")?.value === "1";
  const insSourceFields = parseInsSourceMeta(metas[0]);
  const readSpec =
    spec &&
    insSourceFields !== null &&
    spec.groups.has("ins_source") &&
    [...spec.groups].some((group) => group !== "dim_totals" && group !== "ins_source")
      ? { ...spec, groups: new Set([...spec.groups].filter((group) => group !== "ins_source")) }
      : spec;
  const sumNames = Object.values(SUM_COLUMNS);
  const read = (names: string[]) => (spec ? names.filter((name) => spec.columns.has(name)) : names);
  const textWanted = read([...new Set([
    "bundle",
    "bucket",
    "field",
    "value",
    "truncated",
    "label",
    "count",
    "sample_key",
    "ttfb_sum",
    "elapsed_us",
    "ottfb_us",
    "status_4xx",
    "status_5xx",
    "hits",
    "cache_total",
    "pivot",
    "pivot_value",
    ...sumNames,
    ...Object.values(WATERFALL_COLUMNS),
    ...Object.values(OVERVIEW_COLUMNS),
    ...Object.values(ASSET_COLUMNS),
    ...Object.values(VALUE_COLUMNS),
  ])]);
  const binaryWanted = read([...Object.values(HIST_COLUMNS), ...Object.values(SKETCH_COLUMNS), "ip_sketch"]);
  const binarySet = binaryWanted.length ? new Set(binaryWanted) : undefined;
  const wanted = binaryWanted.length ? [...textWanted, ...binaryWanted] : textWanted;
  const { rows, columns } = await readSummaryColumns(parts, wanted, true, readSpec, metas, binarySet);
  // A column the spec left out reads as NaN; one the file lacks (an older summary) as 0.
  const skipped = (name: string) => spec !== undefined && !spec.columns.has(name);
  const colNum = (name: string, i: number) => {
    const values = columns.get(name);
    if (values) return num(values[i]);
    return skipped(name) ? NaN : 0;
  };
  const emptyCol: ArrayLike<unknown> = [];
  const group = columns.get("bundle") ?? emptyCol;
  const bucket = columns.get("bucket") ?? emptyCol;
  const field = columns.get("field") ?? emptyCol;
  const value = columns.get("value") ?? emptyCol;
  const truncated = columns.get("truncated") ?? emptyCol;
  const labelCol = columns.get("label");
  const countCol = columns.get("count");
  const countSkipped = !countCol && skipped("count");
  const ttfbSumCol = columns.get("ttfb_sum");
  const sampleKeyCol = columns.get("sample_key");
  const rttSumCol = columns.get("rtt_sum");
  const elapsedUsCol = columns.get("elapsed_us");
  const ottfbUsCol = columns.get("ottfb_us");
  const pivotCol = columns.get("pivot");
  const pivotValueCol = columns.get("pivot_value");
  const missCol = columns.get("miss_requests");
  const tsBucketsMap = new Map<number, MinuteBucket>();
  const sliceBuilders = new Map<string, {
    total: number;
    truncated: boolean;
    values: Map<string, {
      buckets: Map<number, MinuteBucket>;
      fields: Map<string, Map<string, number>>;
      fieldTotals: Map<string, number>;
      truncated: Set<string>;
      ipSketch: Hll | null;
      total: number;
    }>;
  }>();
  const pivotOf = (i: number) => {
    const pName = pivotCol?.[i];
    if (typeof pName !== "string") return null;
    let entry = sliceBuilders.get(pName);
    if (!entry) {
      entry = { total: 0, truncated: false, values: new Map() };
      sliceBuilders.set(pName, entry);
    }
    return entry;
  };
  const sliceOf = (i: number) => {
    const entry = pivotOf(i);
    const pVal = pivotValueCol?.[i];
    if (!entry || typeof pVal !== "string") return null;
    let slice = entry.values.get(pVal);
    if (!slice) {
      slice = {
        buckets: new Map(),
        fields: new Map(),
        fieldTotals: new Map(),
        truncated: new Set(),
        ipSketch: null,
        total: 0,
      };
      entry.values.set(pVal, slice);
    }
    return slice;
  };
  const addMinuteBucket = (into: Map<number, MinuteBucket>, i: number) => {
    const t = bucketMs(bucket[i]);
    if (t === null) return false;
    const b = into.get(t) ?? {
      t,
      requests: 0,
      bytes: 0,
      s4xx: 0,
      s5xx: 0,
      hits: 0,
      misses: 0,
      cacheRows: 0,
    };
    const requests = colNum("requests", i);
    b.requests += requests;
    b.bytes += colNum("resp_bytes_sum", i);
    b.s4xx += colNum("status_4xx", i);
    b.s5xx += colNum("status_5xx", i);
    b.hits += colNum("hits", i);
    b.misses += colNum("miss_requests", i);
    b.cacheRows += colNum("cache_total", i);
    if (!countsEqual(colNum(CACHE_V2_COLUMN, i), requests)) b.cacheUnknown = (b.cacheUnknown ?? 0) + requests;
    into.set(t, b);
    return true;
  };

  const presentSums: [SumKey, ArrayLike<unknown>][] = [];
  const skippedSumKeys: SumKey[] = [];
  for (const key of SUM_KEYS) {
    const colName = SUM_COLUMNS[key];
    const values = columns.get(colName);
    if (values) presentSums.push([key, values]);
    else if (skipped(colName)) skippedSumKeys.push(key);
  }
  const presentHists: [keyof RollupHists, ArrayLike<unknown>][] = [];
  for (const key of HIST_KEYS) {
    const values = columns.get(HIST_COLUMNS[key]);
    if (values) presentHists.push([key, values]);
  }
  const presentSketches: [keyof RollupSketches, ArrayLike<unknown>][] = [];
  for (const key of SKETCH_KEYS) {
    const values = columns.get(SKETCH_COLUMNS[key]);
    if (values) presentSketches.push([key, values]);
  }
  const ipSketchCol = columns.get("ip_sketch");
  const rollup: Rollup = {
    dims: new Map(),
    series: new Map(),
    seriesStepMs,
    fields: new Map(),
    truncated: new Set(),
    uncutGroups: new Set(),
    groups: new Map(),
    present: new Set(),
  };
  if (ottfbUsCol) (rollup.present ??= new Set()).add("sample/ottfb_us");
  const groups = spec?.groups;
  const allowedFields = spec?.fields;
  if (insSourceFields !== null && (!groups || (groups.has("dim_totals") && groups.has("ins_source")))) {
    const allowedIns = allowedFields?.get("ins_source");
    for (const name of insSourceFields) {
      if (allowedIns && !allowedIns.has(name)) continue;
      rollup.present!.add(`ins_source/${name}`);
    }
  }
  const readAgg = (i: number) => {
    const agg = emptyAgg();
    for (let s = 0; s < skippedSumKeys.length; s++) agg[skippedSumKeys[s]] = NaN;
    for (let s = 0; s < presentSums.length; s++) {
      const [key, values] = presentSums[s];
      agg[key] = num(values[i]);
    }
    if (labelCol) {
      const v = labelCol[i];
      agg.label = typeof v === "string" ? v : null;
    }
    for (let h = 0; h < presentHists.length; h++) {
      const [key, values] = presentHists[h];
      const blob = values[i];
      agg.hists[key] = blob instanceof Uint8Array ? Histogram.fromBytes(blob) : null;
    }
    for (let s = 0; s < presentSketches.length; s++) {
      const [key, values] = presentSketches[s];
      const blob = values[i];
      agg.sketches[key] = blob instanceof Uint8Array ? Hll.fromBytes(blob) : null;
    }
    return agg;
  };
  // Values and totals can arrive in either order. A missing total is not proof of an empty cut.
  const completeness = new Map<string, Map<number | null, boolean | undefined>>();
  for (let i = 0; i < rows; i++) {
    const g = group[i];
    const gStr = String(g);
    const name = String(field[i] ?? "");
    if (groups && (!groups.has(gStr)
      || g === "dim_totals" && !groups.has(String(value[i])))) continue;
    if (g === "dim_totals" && value[i] === "ins_source" && insSourceFields !== null) continue;
    const fieldGroup = g === "dim_totals"
      ? String(value[i])
      : g === "field_totals"
        ? "all_fields"
        : g === "field_ip_totals"
          ? "all_fields_ip"
          : gStr;
    const allowed = allowedFields?.get(fieldGroup);
    if (allowed && !allowed.has(name)) continue;
    const total = g === "dim_totals" || g === "field_totals";
    const categoryKey = `${fieldGroup}/${name}`;
    if (SUMMARY_UNCUT_GROUPS.has(categoryKey)) {
      const buckets = completeness.get(categoryKey) ?? new Map<number | null, boolean | undefined>();
      const t = bucketMs(bucket[i]);
      if (total) buckets.set(t, truncated[i] === false && buckets.get(t) !== false);
      else if (!buckets.has(t)) buckets.set(t, undefined);
      completeness.set(categoryKey, buckets);
    }
    switch (g) {
      case "dims": {
        const values = rollup.dims.get(name) ?? new Map<string, RollupAgg>();
        rollup.dims.set(name, values);
        const key = String(value[i] ?? "");
        const agg = values.get(key);
        if (agg) addAgg(agg, readAgg(i));
        else values.set(key, readAgg(i));
        break;
      }
      case "series5":
      case "series1": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        const series = g === "series5" ? rollup.series : (rollup.series1 ??= new Map());
        const values = series.get(name) ?? new Map();
        series.set(name, values);
        const key = String(value[i] ?? "");
        const buckets: Map<number, RollupAgg> = values.get(key) ?? new Map();
        values.set(key, buckets);
        const aggData = readAgg(i);
        if (name === "origin") aggData.missRequestsKnown = missCol != null && missCol[i] != null;
        const agg = buckets.get(t);
        if (agg) addAgg(agg, aggData);
        else buckets.set(t, aggData);
        break;
      }
      case "dim_totals":
        rollup.present!.add(`${String(value[i])}/${name}`);
        if (truncated[i] === true) rollup.truncated.add(`${String(value[i])}/${name}`);
        if (value[i] === "value") {
          const totals = (rollup.valueTotals ??= new Map());
          totals.set(name, (totals.get(name) ?? 0) + colNum("requests", i));
        } else if (value[i] === "bins") {
          const totals = (rollup.binsTotals ??= new Map());
          totals.set(name, (totals.get(name) ?? 0) + colNum("requests", i));
        }
        break;
      case "value": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        const sums = {} as RollupValue;
        for (const key of VALUE_KEYS) sums[key] = colNum(VALUE_COLUMNS[key], i);
        addValue((rollup.value ??= new Map()), name, String(value[i] ?? ""), t, sums);
        break;
      }
      case "filtered_value": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        const sums = {} as RollupValue;
        for (const key of VALUE_KEYS) sums[key] = colNum(VALUE_COLUMNS[key], i);
        addValue((rollup.filteredValue ??= new Map()), name, String(value[i] ?? ""), t, sums);
        break;
      }
      case "overview": {
        const sums = {} as RollupWaterfall;
        for (const key of WATERFALL_KEYS) sums[key] = colNum(WATERFALL_COLUMNS[key], i);
        rollup.waterfall = addWaterfall(rollup.waterfall, sums);
        const t = bucketMs(bucket[i]);
        if (t !== null) {
          const series = (rollup.waterfallSeries ??= new Map<number, RollupWaterfall>());
          series.set(t, addWaterfall(series.get(t), sums));
        }
        const overview = {} as RollupOverview;
        for (const key of OVERVIEW_KEYS) overview[key] = colNum(OVERVIEW_COLUMNS[key], i);
        rollup.overview = addSums(rollup.overview, overview, OVERVIEW_KEYS);
        const blob = ipSketchCol?.[i];
        if (blob instanceof Uint8Array) {
          const hll = Hll.fromBytes(blob);
          if (hll) {
            if (rollup.ipSketch) rollup.ipSketch.merge(hll);
            else rollup.ipSketch = hll;
          }
        }
        break;
      }
      case "time_series": {
        if (!addMinuteBucket(tsBucketsMap, i)) return null;
        break;
      }
      case "assets": {
        const asset = {} as RollupAsset;
        for (const key of ASSET_KEYS) asset[key] = colNum(ASSET_COLUMNS[key], i);
        const target = name === "asset_status"
          ? (rollup.assetsByStatus ??= new Map())
          : (rollup.assets ??= new Map());
        const key = String(value[i] ?? "");
        target.set(key, addSums(target.get(key), asset, ASSET_KEYS));
        break;
      }
      case "all_fields": {
        const values = rollup.fields.get(name) ?? new Map<string, number>();
        rollup.fields.set(name, values);
        const key = String(value[i] ?? "");
        values.set(key, (values.get(key) ?? 0) + (countCol ? num(countCol[i]) : countSkipped ? NaN : 0));
        break;
      }
      case "field_totals": {
        const ft = (rollup.fieldTotals ??= new Map<string, number>());
        ft.set(name, (ft.get(name) ?? 0) + (countCol ? num(countCol[i]) : countSkipped ? NaN : 0));
        if (truncated[i] === true) rollup.truncated.add(`all_fields/${name}`);
        break;
      }
      case "pivot_totals": {
        const entry = pivotOf(i);
        if (!entry) break;
        entry.total += countCol ? num(countCol[i]) : 0;
        if (truncated[i] === true) entry.truncated = true;
        break;
      }
      case "slice_overview": {
        const slice = sliceOf(i);
        if (!slice) break;
        const blob = ipSketchCol?.[i];
        if (blob instanceof Uint8Array) {
          const hll = Hll.fromBytes(blob);
          if (hll) {
            if (slice.ipSketch) slice.ipSketch.merge(hll);
            else slice.ipSketch = hll;
          }
        }
        break;
      }
      case "slice_ts": {
        const slice = sliceOf(i);
        if (!slice) break;
        if (!addMinuteBucket(slice.buckets, i)) return null;
        slice.total += colNum("requests", i);
        break;
      }
      case "slice_totals": {
        const slice = sliceOf(i);
        if (!slice) break;
        slice.fieldTotals.set(name, (slice.fieldTotals.get(name) ?? 0) + (countCol ? num(countCol[i]) : 0));
        if (truncated[i] === true) slice.truncated.add(name);
        break;
      }
      case "slice_fields": {
        const slice = sliceOf(i);
        if (!slice) break;
        const fMap = slice.fields.get(name) ?? new Map<string, number>();
        slice.fields.set(name, fMap);
        const key = String(value[i] ?? "");
        fMap.set(key, (fMap.get(key) ?? 0) + (countCol ? num(countCol[i]) : 0));
        break;
      }
      case "field_ip_totals":
        rollup.present!.add(`all_fields_ip/${name}`);
        if (truncated[i] === true) rollup.truncated.add(`all_fields_ip/${name}`);
        break;
      case "all_fields_ip": {
        const blob = ipSketchCol?.[i];
        if (!(blob instanceof Uint8Array)) break;
        const hll = Hll.fromBytes(blob);
        if (!hll) break;
        const root = (rollup.fieldIpSketches ??= new Map());
        const byVal = root.get(name) ?? new Map<string, Hll>();
        root.set(name, byVal);
        const key = String(value[i] ?? "");
        const held = byVal.get(key);
        if (held) held.merge(hll);
        else byVal.set(key, hll);
        break;
      }
      case "sample": {
        const t = bucketMs(bucket[i]);
        const ttfb = ttfbSumCol ? ttfbSumCol[i] : skipped("ttfb_sum") ? NaN : undefined;
        const key = sampleKeyCol ? sampleKeyCol[i] : skipped("sample_key") ? NaN : undefined;
        if (t === null || ttfb == null || key == null) break;
        const rtt = rttSumCol ? rttSumCol[i] : skipped("rtt_sum") ? NaN : undefined;
        const elapsed = elapsedUsCol ? elapsedUsCol[i] : skipped("elapsed_us") ? NaN : undefined;
        const ottfb = ottfbUsCol ? ottfbUsCol[i] : skipped("ottfb_us") ? NaN : undefined;
        (rollup.samples ??= []).push({
          key: typeof key === "bigint" ? key : BigInt(Math.trunc(num(key))),
          tsMs: t,
          cache: typeof value[i] === "string" ? (value[i] as string) : null,
          ttfbS: num(ttfb),
          ottfbUs: ottfb == null ? null : num(ottfb),
          elapsedUs: elapsed == null ? null : num(elapsed),
          rttUs: rtt == null ? null : num(rtt),
        });
        break;
      }
      case "filtered_perf": {
        const valKey = String(value[i] ?? "");
        if (name === "status:waterfall") {
          const sums = {} as RollupWaterfall;
          for (const key of WATERFALL_KEYS) sums[key] = colNum(WATERFALL_COLUMNS[key], i);
          const root = (rollup.filteredPerfWaterfall ??= new Map());
          root.set(valKey, addWaterfall(root.get(valKey), sums));
        } else {
          const agg = readAgg(i);
          const root = (rollup.filteredPerf ??= new Map());
          const byVal = root.get(name) ?? new Map<string, RollupAgg>();
          root.set(name, byVal);
          const target = byVal.get(valKey);
          if (target) addAgg(target, agg);
          else byVal.set(valKey, sumAggs([agg]));
        }
        break;
      }
      case "filtered_perf_series": {
        const t = bucketMs(bucket[i]);
        if (t === null) return null;
        if (name === "status:waterfall") {
          const sums = {} as RollupWaterfall;
          for (const key of WATERFALL_KEYS) sums[key] = colNum(WATERFALL_COLUMNS[key], i);
          const root = (rollup.filteredPerfSeries ??= new Map());
          const valKey = String(value[i] ?? "");
          const byBucket = root.get(valKey) ?? new Map<number, RollupWaterfall>();
          root.set(valKey, byBucket);
          byBucket.set(t, addWaterfall(byBucket.get(t), sums));
        }
        break;
      }
      default:
        if (KEYED_GROUPS.has(String(g))) {
          const agg = readAgg(i);
          const valKey = String(value[i] ?? "");
          addKeyed(rollup.groups!, String(g), name, valKey, agg, false);
          if (g === "filtered_rollups") {
            const t = bucketMs(bucket[i]);
            if (t !== null) {
              const root = (rollup.filteredSeries ??= new Map());
              const byVal = root.get(name) ?? new Map<string, Map<number, RollupAgg>>();
              root.set(name, byVal);
              const byBucket = byVal.get(valKey) ?? new Map<number, RollupAgg>();
              byVal.set(valKey, byBucket);
              const target = byBucket.get(t);
              if (target) addAgg(target, agg);
              else byBucket.set(t, sumAggs([agg]));
            }
          } else if (g === "filtered_net") {
            const root = (rollup.filteredNet ??= new Map());
            const byVal = root.get(name) ?? new Map<string, RollupAgg>();
            root.set(name, byVal);
            const target = byVal.get(valKey);
            if (target) addAgg(target, agg);
            else byVal.set(valKey, sumAggs([agg]));
          } else if (g === "filtered_net_series") {
            const t = bucketMs(bucket[i]);
            if (t === null) return null;
            const root = (rollup.filteredNetSeries ??= new Map());
            const byVal = root.get(name) ?? new Map<string, Map<number, RollupAgg>>();
            root.set(name, byVal);
            const byBucket = byVal.get(valKey) ?? new Map<number, RollupAgg>();
            byVal.set(valKey, byBucket);
            const target = byBucket.get(t);
            if (target) addAgg(target, agg);
            else byBucket.set(t, sumAggs([agg]));
          } else if (g === "filtered_origin") {
            const root = (rollup.filteredOrigin ??= new Map());
            const byVal = root.get(name) ?? new Map<string, RollupAgg>();
            root.set(name, byVal);
            const target = byVal.get(valKey);
            if (target) addAgg(target, agg);
            else byVal.set(valKey, sumAggs([agg]));
          } else if (g === "filtered_origin_series") {
            const t = bucketMs(bucket[i]);
            if (t === null) return null;
            if (name === "status:overall") agg.missRequestsKnown = missCol != null && missCol[i] != null;
            const root = (rollup.filteredOriginSeries ??= new Map());
            const byVal = root.get(name) ?? new Map<string, Map<number, RollupAgg>>();
            root.set(name, byVal);
            const byBucket = byVal.get(valKey) ?? new Map<number, RollupAgg>();
            byVal.set(valKey, byBucket);
            const target = byBucket.get(t);
            if (target) addAgg(target, agg);
            else byBucket.set(t, sumAggs([agg]));
          }
        }
    }
  }
  for (const [key, buckets] of completeness) {
    if ([...buckets.values()].every(Boolean)) rollup.uncutGroups!.add(key);
  }
  if (tsBucketsMap.size > 0) {
    rollup.timeSeries = [...tsBucketsMap.values()].sort((a, b) => a.t - b.t);
  }
  if (sliceBuilders.size > 0) {
    rollup.slices = new Map(
      [...sliceBuilders].map(([pName, entry]) => [
        pName,
        {
          total: entry.total,
          truncated: entry.truncated,
          values: new Map(
            [...entry.values].map(([pVal, slice]) => [
              pVal,
              {
                buckets: [...slice.buckets.values()].sort((a, b) => a.t - b.t),
                fields: slice.fields,
                fieldTotals: slice.fieldTotals,
                truncated: slice.truncated,
                ipSketch: slice.ipSketch,
                total: slice.total,
              },
            ]),
          ),
        },
      ]),
    );
  }
  if (minSampleProb !== undefined) rollup.minSampleProb = minSampleProb;
  const rawMinSampleProb = kvMetadata?.find((kv) => kv.key === "flp_summary_min_sample_prob")?.value ?? null;
  const hasUnsampledV2 = rollup.present!.has("ins_source/!sampling:unsampled_v2");
  rollup.weightsExact = (version === "4" && hasWeightsExactMeta) || hasUnsampledV2;
  rollupSamplingMeta.set(rollup, {
    version: version ?? "",
    hasWeightsExactMeta,
    rawMinSampleProb,
    hasUnsampledV2,
  });
  return guard(rollup, groups);
}

type RollupSamplingMeta = {
  version: string;
  hasWeightsExactMeta: boolean;
  rawMinSampleProb: string | null;
  hasUnsampledV2: boolean;
};

const rollupSamplingMeta = new WeakMap<Rollup, RollupSamplingMeta>();

function describeRollupSamplingMeta(rollup: Rollup): string {
  const meta = rollupSamplingMeta.get(rollup);
  if (!meta) {
    return `exact=${rollup.weightsExact === undefined ? "unset" : rollup.weightsExact ? "1" : "0"} minProb=${rollup.minSampleProb ?? "unset"} unsampled=${rollup.present?.has("ins_source/!sampling:unsampled_v2") ? "1" : "0"}`;
  }
  return `v=${meta.version} exactMeta=${meta.hasWeightsExactMeta ? "1" : "0"} minProb=${meta.rawMinSampleProb ?? "unset"} unsampled=${meta.hasUnsampledV2 ? "1" : "0"}`;
}

function addKeyed(
  into: Map<string, Map<string, Map<string, RollupAgg>>>,
  group: string,
  field: string,
  value: string,
  agg: RollupAgg,
  copy = true,
) {
  const fields = into.get(group) ?? new Map<string, Map<string, RollupAgg>>();
  into.set(group, fields);
  const values = fields.get(field) ?? new Map<string, RollupAgg>();
  fields.set(field, values);
  const target = values.get(value);
  if (target) addAgg(target, agg);
  else values.set(value, copy ? sumAggs([agg]) : agg);
}

/**
 * Sums rollups into new aggregates; the inputs (often cached) are not changed.
 * With `keys`, only those `group/field` keys (`dims/city`, `series5/overall`,
 * `all_fields/ua`, `ins_url/url`...) are kept, and no other rows.
 */
export function mergeRollups(rollups: readonly Rollup[], keys?: ReadonlySet<string>): Rollup {
  const keep = (key: string) => !keys || keys.has(key);
  const out: Rollup = {
    dims: new Map(),
    series: new Map(),
    seriesStepMs: Math.max(FIVE_MINUTES_MS, ...rollups.map((r) => r.seriesStepMs)),
    fields: new Map(),
    truncated: new Set(rollups.flatMap((r) => [...r.truncated]).filter(keep)),
    uncutGroups: new Set(rollups.length ? [...rollups[0].uncutGroups ?? []].filter(keep) : []),
    groups: new Map(),
    present: new Set(rollups.length ? [...rollups[0].present ?? []].filter(keep) : []),
    ...(rollups.some((rollup) => rollup.minSampleProb !== undefined)
      ? { minSampleProb: Math.min(...rollups.map((rollup) => rollup.minSampleProb ?? 1)) }
      : {}),
    ...(rollups.length > 0 && rollups.some((rollup) => rollup.weightsExact !== undefined)
      ? {
          weightsExact: rollups.every(
            (rollup) =>
              rollup.weightsExact === true ||
              (rollup.weightsExact === undefined &&
                rollup.present?.has("ins_source/!sampling:unsampled_v2") === true),
          ),
        }
      : {}),
  };
  const specced = rollups.flatMap((rollup) => (rollup.loaded ? [rollup.loaded] : []));
  const loaded = specced.length
    ? new Set([...specced[0]].filter((group) => specced.every((set) => set.has(group)))) : undefined;
  const has = (rollup: Rollup, group: string) => !rollup.loaded || rollup.loaded.has(group);
  for (const rollup of rollups) {
    for (const key of out.uncutGroups!) {
      if (!rollup.uncutGroups?.has(key)) out.uncutGroups!.delete(key);
    }
    for (const key of out.present!) {
      if (!rollup.present || !Set.prototype.has.call(rollup.present, key)) out.present!.delete(key);
    }
    for (const [group, fields] of rollup.groups ?? []) {
      for (const [field, values] of fields) {
        if (!keep(`${group}/${field}`)) continue;
        for (const [value, agg] of values) addKeyed(out.groups!, group, field, value, agg);
      }
    }
    if (keys) {
      mergeKept(out, rollup, keep, has);
      continue;
    }
    mergeKept(out, rollup, keep, has);
  }
  if (keep("pivot_totals")) mergeSlicesInto(out, rollups);
  return guard(out, loaded);
}

function mergeMinuteBuckets(
  existing: readonly MinuteBucket[] | undefined,
  incoming: readonly MinuteBucket[],
): MinuteBucket[] {
  const byT = new Map<number, MinuteBucket>();
  for (const b of existing ?? []) byT.set(b.t, { ...b });
  for (const b of incoming) {
    const cur = byT.get(b.t);
    if (cur) {
      cur.requests += b.requests;
      cur.bytes += b.bytes;
      cur.s4xx += b.s4xx;
      cur.s5xx += b.s5xx;
      cur.hits += b.hits;
      cur.misses += b.misses;
      cur.cacheRows += b.cacheRows;
      if (b.cacheUnknown) cur.cacheUnknown = (cur.cacheUnknown ?? 0) + b.cacheUnknown;
    } else {
      byT.set(b.t, { ...b });
    }
  }
  return [...byT.values()].sort((a, b) => a.t - b.t);
}

function mergeSlicesInto(
  out: Rollup,
  rollups: readonly Rollup[],
): void {
  if (rollups.length === 0) return;
  const allSlices = rollups.map((rollup) => own(rollup, "slices"));
  // A rollup missing pivot_totals leaves that slice unknown rather than zero.
  if (!allSlices.every((slices): slices is Map<string, RollupPivotSlices> => slices !== undefined && slices.size > 0)) {
    return;
  }
  const commonPivots = [...allSlices[0].keys()].filter((pName) =>
    allSlices.every((slices) => slices.has(pName)),
  );
  if (commonPivots.length === 0) return;
  const mergedSlices = new Map<string, RollupPivotSlices>();
  for (const pName of commonPivots) {
    const mergedValues = new Map<string, RollupPivotSlice>();
    let total = 0;
    let truncated = false;
    for (const slices of allSlices) {
      const entry = slices.get(pName)!;
      total += entry.total;
      truncated ||= entry.truncated;
      for (const [pVal, slice] of entry.values) {
        const cur = mergedValues.get(pVal);
        if (!cur) {
          mergedValues.set(pVal, {
            buckets: slice.buckets.map((b) => ({ ...b })),
            fields: new Map([...slice.fields].map(([f, m]) => [f, new Map(m)])),
            fieldTotals: new Map(slice.fieldTotals),
            truncated: new Set(slice.truncated),
            ipSketch: slice.ipSketch ? slice.ipSketch.clone() : null,
            total: slice.total,
          });
          continue;
        }
        cur.buckets = mergeMinuteBuckets(cur.buckets, slice.buckets);
        addFieldCounts(cur.fields, slice.fields);
        for (const [f, n] of slice.fieldTotals) {
          cur.fieldTotals.set(f, (cur.fieldTotals.get(f) ?? 0) + n);
        }
        for (const f of slice.truncated) cur.truncated.add(f);
        if (slice.ipSketch) {
          if (cur.ipSketch) cur.ipSketch.merge(slice.ipSketch);
          else cur.ipSketch = slice.ipSketch.clone();
        }
        cur.total += slice.total;
      }
    }
    mergedSlices.set(pName, { total, truncated, values: mergedValues });
  }
  out.slices = mergedSlices;
}

function mergeKept(
  out: Rollup,
  rollup: Rollup,
  keep: (key: string) => boolean,
  has: (rollup: Rollup, group: string) => boolean,
) {
  if (has(rollup, "all_fields")) {
    addFieldCounts(out.fields, new Map([...rollup.fields].filter(([field]) => keep(`all_fields/${field}`))));
  }
  for (const [dim, values] of has(rollup, "dims") ? rollup.dims : []) {
    if (!keep(`dims/${dim}`)) continue;
    const target = out.dims.get(dim) ?? new Map<string, RollupAgg>();
    out.dims.set(dim, target);
    for (const [value, agg] of values) {
      const into = target.get(value) ?? emptyAgg();
      target.set(value, into);
      addAgg(into, agg);
    }
  }
  if (has(rollup, "series5")) addSeries(out.series, rollup.series, (field) => keep(`series5/${field}`));
  const series1 = own(rollup, "series1");
  if (series1) addSeries((out.series1 ??= new Map()), series1, (field) => keep(`series1/${field}`));
  if (keep("overview")) {
    const overview = own(rollup, "overview");
    if (overview) out.overview = addSums(out.overview, overview, OVERVIEW_KEYS);
  }
  if (keep("assets/asset")) {
    const assets = own(rollup, "assets");
    if (assets) {
      const into = (out.assets ??= new Map());
      for (const [key, asset] of assets) into.set(key, addSums(into.get(key), asset, ASSET_KEYS));
    }
  }
  if (keep("assets/asset_status")) {
    const assetsByStatus = own(rollup, "assetsByStatus");
    if (assetsByStatus) {
      const into = (out.assetsByStatus ??= new Map());
      for (const [key, asset] of assetsByStatus) into.set(key, addSums(into.get(key), asset, ASSET_KEYS));
    }
  }
  for (const [field, values] of own(rollup, "value") ?? []) {
    if (!keep(`value/${field}`)) continue;
    for (const [value, days] of values) {
      for (const [day, sums] of days) addValue((out.value ??= new Map()), field, value, day, sums);
    }
  }
  for (const [field, values] of own(rollup, "filteredValue") ?? []) {
    if (!keep(`filtered_value/${field}`)) continue;
    for (const [value, buckets] of values) {
      for (const [t, sums] of buckets) addValue((out.filteredValue ??= new Map()), field, value, t, sums);
    }
  }
  for (const [field, n] of own(rollup, "valueTotals") ?? []) {
    if (!keep(`value/${field}`)) continue;
    const totals = (out.valueTotals ??= new Map());
    totals.set(field, (totals.get(field) ?? 0) + n);
  }
  for (const [field, n] of own(rollup, "binsTotals") ?? []) {
    if (!keep(`bins/${field}`)) continue;
    const totals = (out.binsTotals ??= new Map());
    totals.set(field, (totals.get(field) ?? 0) + n);
  }
  if (keep("overview/waterfall")) {
    const waterfall = own(rollup, "waterfall");
    if (waterfall) out.waterfall = addWaterfall(out.waterfall, waterfall);
    const waterfallSeries = own(rollup, "waterfallSeries");
    if (waterfallSeries && waterfallSeries.size > 0) {
      const target = (out.waterfallSeries ??= new Map<number, RollupWaterfall>());
      for (const [t, sums] of waterfallSeries) target.set(t, addWaterfall(target.get(t), sums));
    }
  }
  if (keep("sample")) {
    const samples = own(rollup, "samples");
    if (samples) (out.samples ??= []).push(...samples);
  }
  const fieldIpSketches = own(rollup, "fieldIpSketches");
  if (fieldIpSketches) {
    const targetRoot = (out.fieldIpSketches ??= new Map<string, Map<string, Hll>>());
    for (const [field, values] of fieldIpSketches) {
      if (!keep(`all_fields_ip/${field}`)) continue;
      const targetByVal = targetRoot.get(field) ?? new Map<string, Hll>();
      targetRoot.set(field, targetByVal);
      for (const [v, hll] of values) {
        const held = targetByVal.get(v);
        if (held) held.merge(hll);
        else targetByVal.set(v, hll.clone());
      }
    }
  }
  if (keep("overview")) {
    const ipSketch = own(rollup, "ipSketch");
    if (ipSketch) {
      if (out.ipSketch) out.ipSketch.merge(ipSketch);
      else out.ipSketch = ipSketch.clone();
    }
  }
  if (keep("time_series")) {
    const timeSeries = own(rollup, "timeSeries");
    if (timeSeries && timeSeries.length > 0) {
      out.timeSeries = mergeMinuteBuckets(out.timeSeries, timeSeries);
    }
  }
  if (keep("field_totals")) {
    const fieldTotals = own(rollup, "fieldTotals");
    // A missing shard total is unknown, not a measured zero.
    if (!out.fieldTotals) {
      out.fieldTotals = new Map([...fieldTotals ?? []].filter(([field]) => keep(`all_fields/${field}`)));
    } else {
      for (const [field, total] of out.fieldTotals) {
        const count = fieldTotals?.get(field);
        if (count === undefined) out.fieldTotals.delete(field);
        else out.fieldTotals.set(field, total + count);
      }
    }
  }
  const filteredSeries = own(rollup, "filteredSeries");
  if (filteredSeries) {
    const target = (out.filteredSeries ??= new Map());
    addSeries(target, filteredSeries, (field) => keep(`filtered_rollups/${field}`));
  }
  const filteredNet = own(rollup, "filteredNet");
  if (filteredNet) {
    const target = (out.filteredNet ??= new Map());
    for (const [field, values] of filteredNet) {
      if (!keep(`filtered_net/${field}`)) continue;
      const byVal = target.get(field) ?? new Map<string, RollupAgg>();
      target.set(field, byVal);
      for (const [value, agg] of values) {
        const into = byVal.get(value) ?? emptyAgg();
        byVal.set(value, into);
        addAgg(into, agg);
      }
    }
  }
  const filteredNetSeries = own(rollup, "filteredNetSeries");
  if (filteredNetSeries) {
    const target = (out.filteredNetSeries ??= new Map());
    addSeries(target, filteredNetSeries, (field) => keep(`filtered_net_series/${field}`));
  }
  const filteredOrigin = own(rollup, "filteredOrigin");
  if (filteredOrigin) {
    const target = (out.filteredOrigin ??= new Map());
    for (const [field, values] of filteredOrigin) {
      if (!keep(`filtered_origin/${field}`)) continue;
      const byVal = target.get(field) ?? new Map<string, RollupAgg>();
      target.set(field, byVal);
      for (const [value, agg] of values) {
        const into = byVal.get(value) ?? emptyAgg();
        byVal.set(value, into);
        addAgg(into, agg);
      }
    }
  }
  const filteredOriginSeries = own(rollup, "filteredOriginSeries");
  if (filteredOriginSeries) {
    const target = (out.filteredOriginSeries ??= new Map());
    addSeries(target, filteredOriginSeries, (field) => keep(`filtered_origin_series/${field}`));
  }
  const filteredPerf = own(rollup, "filteredPerf");
  if (filteredPerf) {
    const target = (out.filteredPerf ??= new Map());
    for (const [field, values] of filteredPerf) {
      if (!keep(`filtered_perf/${field}`)) continue;
      const byVal = target.get(field) ?? new Map<string, RollupAgg>();
      target.set(field, byVal);
      for (const [value, agg] of values) {
        const into = byVal.get(value) ?? emptyAgg();
        byVal.set(value, into);
        addAgg(into, agg);
      }
    }
  }
  const filteredPerfWaterfall = own(rollup, "filteredPerfWaterfall");
  if (filteredPerfWaterfall && keep("filtered_perf/status:waterfall")) {
    const target = (out.filteredPerfWaterfall ??= new Map<string, RollupWaterfall>());
    for (const [value, sums] of filteredPerfWaterfall) {
      target.set(value, addWaterfall(target.get(value), sums));
    }
  }
  const filteredPerfSeries = own(rollup, "filteredPerfSeries");
  if (filteredPerfSeries && keep("filtered_perf_series/status:waterfall")) {
    const target = (out.filteredPerfSeries ??= new Map<string, Map<number, RollupWaterfall>>());
    for (const [value, buckets] of filteredPerfSeries) {
      const byBucket = target.get(value) ?? new Map<number, RollupWaterfall>();
      target.set(value, byBucket);
      for (const [t, sums] of buckets) {
        byBucket.set(t, addWaterfall(byBucket.get(t), sums));
      }
    }
  }
}

function addSeries(
  out: Map<string, Map<string, Map<number, RollupAgg>>>,
  series: Map<string, Map<string, Map<number, RollupAgg>>>,
  keep: (field: string) => boolean,
) {
  for (const [field, values] of series) {
    if (!keep(field)) continue;
    const target = out.get(field) ?? new Map();
    out.set(field, target);
    for (const [value, buckets] of values) {
      const byBucket: Map<number, RollupAgg> = target.get(value) ?? new Map();
      target.set(value, byBucket);
      for (const [t, agg] of buckets) {
        const into = byBucket.get(t) ?? emptyAgg();
        byBucket.set(t, into);
        addAgg(into, agg);
      }
    }
  }
}

/**
 * Sums one `series5` (or per-minute `series1`) field into `bucketMs` buckets aligned to the
 * epoch, as the raw queries' `floor(ts_ms / bucketMs)` does, or returns null when `bucketMs`
 * is not a whole number of the rollup's steps (raw rows must answer then).
 */
export function rebucketSeries(
  rollup: Rollup,
  field: string,
  bucketMs: number,
  group: "series5" | "series1" = "series5",
): Map<string, Map<number, RollupAgg>> | null {
  const minutes = group === "series1";
  if (bucketMs % (minutes ? 60_000 : rollup.seriesStepMs) !== 0) return null;
  const out = new Map<string, Map<number, RollupAgg>>();
  for (const [value, buckets] of (minutes ? rollup.series1 : rollup.series)?.get(field) ?? []) {
    const target = new Map<number, RollupAgg>();
    out.set(value, target);
    for (const [t, agg] of buckets) {
      const at = Math.floor(t / bucketMs) * bucketMs;
      const into = target.get(at) ?? emptyAgg();
      target.set(at, into);
      addAgg(into, agg);
    }
  }
  return out;
}

/** Sums aggregates into a new one (e.g. a whole series, or several dimension values). */
export function sumAggs(aggs: Iterable<RollupAgg>): RollupAgg {
  const out = emptyAgg();
  for (const agg of aggs) addAgg(out, agg);
  return out;
}

export type RollupPlan = {
  files: SummaryUse[];
  /** Raw files no summary answers, read whole and clipped to the range (with `residualBytes`). */
  residual?: ManifestFile[];
  /** Per-residual-file uncovered intervals when planning around complete bundles. */
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>;
  /** Start of the earliest raw window the summaries (and residual) answer. */
  dataFromMs: number;
  /** End of the newest raw window the summaries (and residual) answer; newer data is omitted. */
  dataThroughMs: number;
};

/** Keep raw ownership per summary until the caller has checked each part's coverage. */
export function planRollupParts(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  options?: { capWindowFanout?: boolean },
) {
  const raw = filesOverlapping([...rawFiles], fromMs, toMs);
  const coarse = planCoarsestFirst(raw, summaryFiles, fromMs, toMs);
  const used = new Set(coarse.summaries.map((use) => use.file.key));
  const compacted = planCompactsFromWindows(
    coarse.raw,
    summaryFiles.filter((file) => !used.has(file.key)),
    fromMs,
    toMs,
  );
  // Only revert high-fanout window summaries when the caller can read the raw compact as residual.
  const tail = options?.capWindowFanout ? capCompactWindowFanout(coarse, compacted) : compacted;
  return {
    summaries: [...coarse.summaries, ...tail.summaries],
    raw: tail.raw,
  };
}

/**
 * Picks the summaries that answer [fromMs, toMs), or null when raw Parquet
 * must answer instead. A raw window that starts before the range is trimmed
 * (it is only partly inside). Compacts of the open hour are answered by their
 * windows' summaries. Plain windows newer than every summary are an open tail
 * that is omitted only when it spans at most one of those windows (one log
 * period, a window listed between the raw and summary listings). Any other
 * file without a summary is a gap, which a rollup would show as zero, so it is
 * null.
 *
 * With `residualBytes`, every raw file no summary answers (one crossing either
 * edge of the range, an open tail or a gap) is planned as `residual` instead,
 * for the caller to roll up from raw rows clipped to the range, so the plan is
 * exact through `toMs`; it is null when their listed sizes sum past the budget.
 * Summaries only claim raw files they hold every row of (by identity and row
 * count), so no row is counted by both.
 */
export function planRollup(
  rawFiles: readonly ManifestFile[],
  summaryFiles: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  options: { residualBytes?: number } = {},
): RollupPlan | null {
  const plan = planRollupParts(rawFiles, summaryFiles, fromMs, toMs, {
    capWindowFanout: options.residualBytes !== undefined,
  });
  if (options.residualBytes !== undefined) {
    const residual = plan.raw;
    if (!plan.summaries.length && !residual.length) return null;
    const bytes = residual.reduce((sum, file) => sum + (file.size >= 0 ? file.size : Infinity), 0);
    if (bytes > options.residualBytes) return null;
    const spans = [
      ...plan.summaries.flatMap((use) => use.covers).map((f) => [Date.parse(f.start), Date.parse(f.end)]),
      ...residual.map((f) => [Math.max(fromMs, Date.parse(f.start)), Math.min(toMs, Date.parse(f.end))]),
    ];
    return {
      files: plan.summaries,
      residual,
      dataFromMs: Math.min(...spans.map(([start]) => start)),
      dataThroughMs: Math.max(...spans.map(([, end]) => end)),
    };
  }
  if (!plan.summaries.length) return null;
  const covered = plan.summaries.flatMap((use) => use.covers);
  const dataFromMs = Math.min(...covered.map((f) => Date.parse(f.start)));
  const dataThroughMs = Math.max(...covered.map((f) => Date.parse(f.end)));
  let trimmedHeadEndMs = -Infinity;
  for (const s of summaryFiles) {
    if (!isHourBundle(s) && !isDayBundle(s)) continue;
    const sStart = Date.parse(s.start);
    const sEnd = Date.parse(s.end);
    if (sStart < fromMs && sEnd > fromMs && sEnd <= dataFromMs) {
      trimmedHeadEndMs = Math.max(trimmedHeadEndMs, sEnd);
    }
  }
  let tailEndMs = dataThroughMs;
  let windowMs = 0;
  for (const file of plan.raw) {
    const start = Date.parse(file.start);
    const end = Date.parse(file.end);
    if (start < fromMs) {
      if (end > dataFromMs) return null;
    } else if (end <= trimmedHeadEndMs) {
      continue;
    } else if (start < dataThroughMs || !file.key.includes("/window=")) {
      return null;
    } else {
      tailEndMs = Math.max(tailEndMs, Math.min(end, toMs));
      windowMs = Math.max(windowMs, end - start);
    }
  }
  const maxTailMs = toMs - fromMs >= HOUR_MS ? Math.max(windowMs, FIVE_MINUTES_MS) : windowMs;
  if (tailEndMs - dataThroughMs > maxTailMs) return null;
  return { files: plan.summaries, dataFromMs, dataThroughMs };
}

export function planSummaryFirstRollup(
  rawFiles: ManifestFile[],
  summaryFiles: ManifestFile[],
  fromMs: number,
  toMs: number,
  options: { residualBytes?: number } = {},
): RollupPlan | null {
  const { bundles, uncovered } = planBundleCoverage(summaryFiles, fromMs, toMs);
  if (!bundles.length) {
    return planRollup(rawFiles, summaryFiles, fromMs, toMs, options);
  }
  const files: SummaryUse[] = bundles.map((file) => ({ file, covers: [file] }));
  const residualByKey = new Map<string, ManifestFile>();
  const windowsByKey = new Map<string, TimeInterval[]>();
  let residualBytesUsed = 0;
  let dataFromMs = Math.min(...bundles.map((f) => Date.parse(f.start)));
  let dataThroughMs = Math.max(...bundles.map((f) => Date.parse(f.end)));

  for (const iv of uncovered) {
    const ivRaw = filesOverlapping(rawFiles, iv.startMs, iv.endMs);
    if (!ivRaw.length) continue;
    const ivSummaries = filesOverlapping(summaryFiles, iv.startMs, iv.endMs);
    const remainingBytes =
      options.residualBytes !== undefined
        ? Math.max(0, options.residualBytes - residualBytesUsed)
        : undefined;
    const subPlan = planRollup(
      ivRaw,
      ivSummaries,
      iv.startMs,
      iv.endMs,
      remainingBytes !== undefined ? { residualBytes: remainingBytes } : {},
    );
    if (!subPlan) return null;
    files.push(...subPlan.files);
    if (subPlan.residual?.length) {
      for (const rf of subPlan.residual) {
        if (!residualByKey.has(rf.key)) {
          residualByKey.set(rf.key, rf);
          residualBytesUsed += rf.size >= 0 ? rf.size : Infinity;
        }
        const rfStart = Date.parse(rf.start);
        const rfEnd = Date.parse(rf.end);
        const startMs = Number.isFinite(rfStart) ? Math.max(iv.startMs, rfStart) : iv.startMs;
        const endMs = Number.isFinite(rfEnd) ? Math.min(iv.endMs, rfEnd) : iv.endMs;
        if (endMs > startMs) {
          let list = windowsByKey.get(rf.key);
          if (!list) {
            list = [];
            windowsByKey.set(rf.key, list);
          }
          list.push({ startMs, endMs });
        }
      }
      if (options.residualBytes !== undefined && residualBytesUsed > options.residualBytes) {
        return null;
      }
    }
    dataFromMs = Math.min(dataFromMs, subPlan.dataFromMs);
    dataThroughMs = Math.max(dataThroughMs, subPlan.dataThroughMs);
  }

  const residual = [...residualByKey.values()];
  const residualWindows = new Map<string, readonly TimeInterval[]>();
  for (const [key, list] of windowsByKey) {
    const merged = mergeTimeIntervals(list);
    if (merged.length > 0) residualWindows.set(key, merged);
  }

  return {
    files,
    ...(residual.length ? { residual } : {}),
    ...(residualWindows.size ? { residualWindows } : {}),
    dataFromMs,
    dataThroughMs,
  };
}

export type RollupResult = {
  rollup: Rollup;
  dataFromMs: number;
  dataThroughMs: number;
  /** Earliest-start to latest-end ms across files that lacked a `group/field` present in other files. */
  missingRanges?: Map<string, { startMs: number; endMs: number }>;
};

export type RollupRejectedReason =
  | "asset_recipe"
  | "asset_status_recipe"
  | "source_coverage"
  | "missing_parts"
  | "sampling_untrusted";

export type RollupBundleKind = "day" | "hour" | "open" | "summary";

export type RollupTelemetry = {
  planMs: number;
  cacheLookupMs: number;
  fetchWaitMs: number;
  decodeMs: number;
  mergeMs: number;
  replanCount: number;
  rejectedCount: number;
  rejectedReason: RollupRejectedReason | null;
  rejectedCounts?: Partial<Record<RollupRejectedReason, number>>;
  rejectedKinds?: Partial<Record<RollupBundleKind, number>>;
};

export type RollupTelemetryCollector = {
  planMs: number;
  mergeMs: number;
  decodeMs: number;
  cacheIntervals: TimeInterval[];
  fetchIntervals: TimeInterval[];
  replanCount: number;
  rejectedCount: number;
  rejectedReason: RollupRejectedReason | null;
  rejectedCounts: Partial<Record<RollupRejectedReason, number>>;
  rejectedKinds: Partial<Record<RollupBundleKind, number>>;
};

export const createRollupTelemetryCollector = (): RollupTelemetryCollector => ({
  planMs: 0,
  mergeMs: 0,
  decodeMs: 0,
  cacheIntervals: [],
  fetchIntervals: [],
  replanCount: 0,
  rejectedCount: 0,
  rejectedReason: null,
  rejectedCounts: {},
  rejectedKinds: {},
});

export const perfNow = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
const roundTelemetryMs = (ms: number) => Math.max(0, Math.round(ms * 10) / 10);
const sumIntervalsMs = (intervals: readonly TimeInterval[]) => {
  if (!intervals.length) return 0;
  let total = 0;
  for (const iv of mergeTimeIntervals(intervals)) total += iv.endMs - iv.startMs;
  return total;
};
export const recordInterval = (list: TimeInterval[], startMs: number, endMs: number) => {
  if (endMs > startMs) list.push({ startMs, endMs });
};
export const snapshotTelemetry = (collector: RollupTelemetryCollector): RollupTelemetry => {
  const hasRejectedCounts = Object.keys(collector.rejectedCounts).length > 0;
  const hasRejectedKinds = Object.keys(collector.rejectedKinds).length > 0;
  return {
    planMs: roundTelemetryMs(collector.planMs),
    cacheLookupMs: roundTelemetryMs(sumIntervalsMs(collector.cacheIntervals)),
    fetchWaitMs: roundTelemetryMs(sumIntervalsMs(collector.fetchIntervals)),
    decodeMs: roundTelemetryMs(collector.decodeMs),
    mergeMs: roundTelemetryMs(collector.mergeMs),
    replanCount: collector.replanCount,
    rejectedCount: collector.rejectedCount,
    rejectedReason: collector.rejectedReason,
    ...(hasRejectedCounts ? { rejectedCounts: { ...collector.rejectedCounts } } : {}),
    ...(hasRejectedKinds ? { rejectedKinds: { ...collector.rejectedKinds } } : {}),
  };
};

type RollupSource = Pick<FileSource, "fetchJson"> & SummaryProjectionSource & {
  onRollupTelemetry?: (telemetry: RollupTelemetry) => void;
};

/**
 * Rolls up the raw rows no summary answers (see `planRollup`), so a range
 * whose edges cut through bundled hours stays exact. The merged result holds
 * only `keys`, the `group/field` keys the residual computes exactly.
 */
export type MissingGroupGap = { intervals: TimeInterval[]; keys: string[] };

export type FillMissingGroupsOption = boolean | "summary-disagreement" | ReadonlySet<string>;

export type RollupResidual = {
  /** Distinguishes cached results. */
  id: string;
  /** The raw columns `accumulate` reads. */
  columns: readonly string[];
  /** Largest summed listed size of residual raw files worth reading; more answers null. */
  maxBytes: number;
  /** Optional lower cap for summary-disagreement patch reads so missing keys defer to bounded follow-ups. */
  patchMaxBytes?: number;
  /** Skip wide whole-first escalation so footer pruning and column ranges run first. */
  preferRanges?: boolean;
  keys: ReadonlySet<string>;
  /** Builds a narrower residual covering only the requested subset of `keys`, or null if none apply. */
  forKeys?: (keys: ReadonlySet<string>) => RollupResidual | null;
  /** Adds decoded raw files' rows with a timestamp in [fromMs, toMs), one file at a time. */
  accumulate(fromMs: number, toMs: number): {
    add(file: ArrayBuffer): Promise<void>;
    finish(): Rollup;
  };
};

const UNSAMPLED_COVERAGE_KEY = "ins_source/!sampling:unsampled_v2";
const COMPLETE_SOURCE_COVERAGE_KEY = "ins_source/!source_coverage:complete_v1";

function serializeFillMissingGroups(option: FillMissingGroupsOption | undefined): string {
  if (!option) return "";
  if (option === true) return "all";
  if (option === "summary-disagreement") return "summary";
  return [...option].sort().join(",");
}

function patchableMissingKeys(
  part: Rollup,
  targetKeys: ReadonlySet<string>,
  residual: RollupResidual,
): string[] {
  if (!residual.forKeys || targetKeys.size === 0) return [];
  const hasCompleteSource = part.present?.has(COMPLETE_SOURCE_COVERAGE_KEY) === true;
  const candidates: string[] = [];
  for (const key of targetKeys) {
    if (key === UNSAMPLED_COVERAGE_KEY || key === COMPLETE_SOURCE_COVERAGE_KEY) continue;
    if (hasCompleteSource && key.startsWith("ins_source/")) continue;
    if (part.present?.has(key)) continue;
    candidates.push(key);
  }
  if (!candidates.length) return [];
  const narrowed = residual.forKeys(new Set(candidates));
  return narrowed && narrowed.keys.size > 0 ? [...narrowed.keys].sort() : [];
}

function rollupIsExact(rollup: Rollup): boolean {
  return rollup.weightsExact === true
    || (rollup.weightsExact === undefined && rollup.present?.has(UNSAMPLED_COVERAGE_KEY) === true);
}

/**
 * Replaces only `keys` on a shallow copy of `base` with `patch`'s data and
 * coverage flags, never mutating cached `base` or weakening sampling metadata.
 */
export function overlayPartKeys(base: Rollup, patch: Rollup, keys: ReadonlySet<string>): Rollup {
  const dims = new Map(base.dims);
  const fields = new Map(base.fields);
  const present = new Set(base.present ?? []);
  const uncutGroups = new Set(base.uncutGroups ?? []);
  const truncated = new Set(base.truncated);
  let fieldTotals = base.fieldTotals ? new Map(base.fieldTotals) : undefined;
  let fieldIpSketches = base.fieldIpSketches
    ? new Map([...base.fieldIpSketches].map(([field, values]) => [field, new Map(values)]))
    : undefined;
  let groups = base.groups ? new Map(base.groups) : undefined;

  for (const key of keys) {
    present.delete(key);
    if (patch.present?.has(key)) present.add(key);
    uncutGroups.delete(key);
    if (patch.uncutGroups?.has(key)) uncutGroups.add(key);
    truncated.delete(key);
    if (patch.truncated.has(key)) truncated.add(key);

    if (key === "field_totals") {
      fieldTotals = patch.fieldTotals ? new Map(patch.fieldTotals) : undefined;
      continue;
    }
    const slash = key.indexOf("/");
    if (slash < 0) continue;
    const group = key.slice(0, slash);
    const field = key.slice(slash + 1);
    if (group === "ins_source") continue;
    if (group === "dims") {
      const patched = patch.dims.get(field);
      if (patched) dims.set(field, patched);
      else dims.delete(field);
      continue;
    }
    if (group === "all_fields") {
      const patched = patch.fields.get(field);
      if (patched) fields.set(field, patched);
      else fields.delete(field);
      continue;
    }
    if (group === "all_fields_ip") {
      const patched = patch.fieldIpSketches?.get(field);
      if (patched) {
        fieldIpSketches ??= new Map();
        fieldIpSketches.set(field, new Map(patched));
      } else {
        fieldIpSketches?.delete(field);
      }
      continue;
    }
    if (KEYED_GROUPS.has(group)) {
      const patched = patch.groups?.get(group)?.get(field);
      if (groups?.has(group) || patched) {
        groups ??= new Map();
        const nextFields = new Map(groups.get(group) ?? []);
        if (patched) nextFields.set(field, patched);
        else nextFields.delete(field);
        if (nextFields.size > 0) groups.set(group, nextFields);
        else groups.delete(group);
      }
    }
  }

  if (!patch.present?.has(UNSAMPLED_COVERAGE_KEY)) {
    present.delete(UNSAMPLED_COVERAGE_KEY);
  }
  const hasMinSampleProb = base.minSampleProb !== undefined || patch.minSampleProb !== undefined;
  const hasWeightsExact = base.weightsExact !== undefined || patch.weightsExact !== undefined;
  return {
    ...base,
    dims,
    fields,
    present,
    uncutGroups,
    truncated,
    ...(fieldTotals !== undefined ? { fieldTotals } : {}),
    ...(fieldIpSketches !== undefined ? { fieldIpSketches } : {}),
    ...(groups !== undefined ? { groups } : {}),
    ...(hasMinSampleProb
      ? { minSampleProb: Math.min(base.minSampleProb ?? 1, patch.minSampleProb ?? 1) }
      : {}),
    ...(hasWeightsExact
      ? { weightsExact: rollupIsExact(base) && rollupIsExact(patch) }
      : {}),
  };
}

function spanIntervals(files: readonly ManifestFile[], fromMs: number, toMs: number): TimeInterval[] {
  const out: TimeInterval[] = [];
  for (const file of files) {
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
    const startMs = Math.max(fromMs, s);
    const endMs = Math.min(toMs, e);
    if (endMs > startMs) out.push({ startMs, endMs });
  }
  return mergeTimeIntervals(out);
}

function intervalsCoveredByRaw(
  intervals: readonly TimeInterval[],
  rawFiles: readonly ManifestFile[],
): boolean {
  if (!intervals.length) return false;
  const rawSpans: TimeInterval[] = [];
  for (const file of rawFiles) {
    const s = Date.parse(file.start);
    const e = Date.parse(file.end);
    if (Number.isFinite(s) && Number.isFinite(e) && e > s) rawSpans.push({ startMs: s, endMs: e });
  }
  return rawSpans.length > 0 && subtractTimeIntervals(intervals, rawSpans).length === 0;
}

const DECODED_LIMIT = 4096;
const IDLE_WRITE_LIMIT = 8192;
const MERGED_LIMIT = 32;
const RESIDUAL_READ_CONCURRENCY = 8;
let rollupEpoch = 0;

export function rollupCacheEpoch(): number {
  return rollupEpoch;
}
type SharedRollup = SharedWork<RollupResult | null> & {
  rejected?: string[];
  rejectedReason?: RollupRejectedReason | null;
  rejectedCounts?: Partial<Record<RollupRejectedReason, number>>;
  rejectedKinds?: Partial<Record<RollupBundleKind, number>>;
  missingGroupGaps?: MissingGroupGap[];
};
const decoded = new Map<string, SharedWork<Rollup | null>>();
const mergedResults = new Map<string, RollupResult>();
const inflight = new Map<string, SharedRollup>();
const inflightMerged = new Map<string, Promise<RollupResult | null>>();
const rejectedByMerged = new WeakMap<Promise<RollupResult | null>, readonly string[]>();
const activeRollupControllers = new Set<AbortController>();

const IDLE_WRITE_DELAY_MS = 250;
const idleWrites: Array<() => Promise<void>> = [];
let idleWriteTimer: ReturnType<typeof setTimeout> | null = null;

/**
 * Runs `write` once no rollup is being read or merged. Serializing a decoded rollup takes about
 * as long as decoding it and only helps a later visit, so it must not hold up this one's answer.
 */
export function writeWhenIdle(write: () => Promise<void>): void {
  const epoch = rollupEpoch;
  const run = () => (epoch === rollupEpoch ? write() : Promise.resolve());
  idleWrites.push(run);
  if (idleWrites.length > IDLE_WRITE_LIMIT) {
    // Flush overflow instead of silently dropping derived cache writes on large warm sweeps.
    const overflow = idleWrites.shift()!;
    void overflow().catch(() => {});
  }
  idleWriteTimer ??= setTimeout(drainIdleWrites, IDLE_WRITE_DELAY_MS);
}

async function drainIdleWrites(): Promise<void> {
  while (idleWrites.length && !activeRollupControllers.size) {
    await idleWrites.shift()!().catch(() => {});
    // One file at a time, so a query that arrives meanwhile starts between two of them.
    await new Promise((resolve) => setTimeout(resolve));
  }
  idleWriteTimer = idleWrites.length ? setTimeout(drainIdleWrites, IDLE_WRITE_DELAY_MS) : null;
}

/** Runs every pending `writeWhenIdle` now; for tests. */
export async function flushIdleWrites(): Promise<void> {
  while (idleWrites.length) await idleWrites.shift()!();
}

export function clearRollupQueryCache(): void {
  rollupEpoch += 1;
  idleWrites.length = 0;
  if (idleWriteTimer) clearTimeout(idleWriteTimer);
  idleWriteTimer = null;
  for (const controller of activeRollupControllers) {
    controller.abort(abortError());
  }
  activeRollupControllers.clear();
  for (const shared of inflight.values()) {
    shared.controller.abort(
      abortError(),
    );
  }
  inflight.clear();
  inflightMerged.clear();
  decoded.clear();
  decodedReadStats.clear();
  mergedResults.clear();
}

const DECODED_ROLLUP_CACHE_VERSION = "decoded-rollup-v4";

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary);
}

function base64ToBytes(encoded: string): Uint8Array {
  const binary = atob(encoded);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i);
  return out;
}

type EncodedAgg = {
  s?: Record<string, number | null>;
  mk?: boolean;
  l?: string;
  h?: Partial<Record<keyof RollupHists, string>>;
  sk?: Partial<Record<keyof RollupSketches, string>>;
};

type EncodedPivotSlice = {
  buckets: MinuteBucket[];
  fields: [string, [string, number][]][];
  fieldTotals: [string, number][];
  truncated: string[];
  ipSketch?: string | null;
  total: number;
};

type EncodedRollup = {
  v: 1 | 2 | 3;
  step: number;
  minSampleProb?: number;
  weightsExact?: boolean;
  dims?: [string, [string, EncodedAgg][]][];
  series?: [string, [string, [number, EncodedAgg][]][]][];
  series1?: [string, [string, [number, EncodedAgg][]][]][];
  fields?: [string, [string, number | null][]][];
  fieldIpSketches?: [string, [string, string][]][];
  truncated: string[];
  uncutGroups?: string[];
  present?: string[];
  groups?: [string, [string, [string, EncodedAgg][]][]][];
  waterfall?: Record<string, number | null>;
  waterfallSeries?: [number, Record<string, number | null>][];
  overview?: Record<string, number | null>;
  ipSketch?: string | null;
  timeSeries?: MinuteBucket[];
  fieldTotals?: [string, number | null][];
  slices?: [string, { total: number; truncated: boolean; values: [string, EncodedPivotSlice][] }][];
  filteredSeries?: [string, [string, [number, EncodedAgg][]][]][];
  assets?: [string, Record<string, number | null>][];
  assetsByStatus?: [string, Record<string, number | null>][];
  samples?: [string, number, string | null, number | null, number | null, number | null, (number | null)?][];
  value?: [string, [string, [number, Record<string, number | null>][]][]][];
  filteredValue?: [string, [string, [number, Record<string, number | null>][]][]][];
  filteredNet?: [string, [string, EncodedAgg][]][];
  filteredNetSeries?: [string, [string, [number, EncodedAgg][]][]][];
  filteredOrigin?: [string, [string, EncodedAgg][]][];
  filteredOriginSeries?: [string, [string, [number, EncodedAgg][]][]][];
  filteredPerf?: [string, [string, EncodedAgg][]][];
  filteredPerfWaterfall?: [string, Record<string, number | null>][];
  filteredPerfSeries?: [string, [number, Record<string, number | null>][]][];
  valueTotals?: [string, number | null][];
  binsTotals?: [string, number | null][];
};

const encodeNum = (n: number): number | null => (Number.isNaN(n) ? null : n);
const decodeNum = (n: number | null | undefined): number => (n === null ? NaN : (n ?? 0));

function encodeAgg(agg: RollupAgg): EncodedAgg {
  const out: EncodedAgg = {};
  let sums: Record<string, number | null> | undefined;
  for (let i = 0; i < SUM_KEYS.length; i++) {
    const key = SUM_KEYS[i];
    const v = agg[key];
    if (v !== 0) {
      sums ??= {};
      sums[key] = encodeNum(v);
    }
  }
  if (sums) out.s = sums;
  if (agg.missRequestsKnown !== undefined) out.mk = agg.missRequestsKnown;
  if (agg.label !== null) out.l = agg.label;
  let hists: Partial<Record<keyof RollupHists, string>> | undefined;
  for (let i = 0; i < HIST_KEYS.length; i++) {
    const key = HIST_KEYS[i];
    const hist = agg.hists[key];
    if (hist) {
      const bytes = hist.toBytes();
      if (bytes) {
        hists ??= {};
        hists[key] = bytesToBase64(bytes);
      }
    }
  }
  if (hists) out.h = hists;
  let sketches: Partial<Record<keyof RollupSketches, string>> | undefined;
  for (let i = 0; i < SKETCH_KEYS.length; i++) {
    const key = SKETCH_KEYS[i];
    const sk = agg.sketches?.[key];
    if (sk) {
      sketches ??= {};
      sketches[key] = bytesToBase64(sk.toBytes());
    }
  }
  if (sketches) out.sk = sketches;
  return out;
}

function decodeAgg(raw: EncodedAgg): RollupAgg {
  const agg = emptyAgg();
  if (raw.s) {
    for (const key of SUM_KEYS) {
      if (key in raw.s) agg[key] = decodeNum(raw.s[key]);
    }
  }
  if (typeof raw.mk === "boolean") agg.missRequestsKnown = raw.mk;
  if (typeof raw.l === "string") agg.label = raw.l;
  if (raw.h) {
    for (const key of HIST_KEYS) {
      const encoded = raw.h[key];
      if (typeof encoded === "string") {
        agg.hists[key] = Histogram.fromBytes(base64ToBytes(encoded));
      }
    }
  }
  if (raw.sk) {
    for (const key of SKETCH_KEYS) {
      const encoded = raw.sk[key];
      if (typeof encoded === "string") {
        agg.sketches[key] = Hll.fromBytes(base64ToBytes(encoded));
      }
    }
  }
  return agg;
}

function encodeNumsRecord<K extends string>(
  record: Record<K, number>,
  keys: readonly K[],
): Record<string, number | null> {
  const out: Record<string, number | null> = {};
  for (const key of keys) out[key] = encodeNum(record[key]);
  return out;
}

function decodeNumsRecord<T extends Record<string, number>>(
  raw: Record<string, number | null>,
  keys: readonly (keyof T)[],
): T {
  const out = {} as T;
  for (const key of keys) out[key] = decodeNum(raw[key as string]) as T[keyof T];
  return out;
}

function encodeSeriesMap(
  series: Map<string, Map<string, Map<number, RollupAgg>>>,
): [string, [string, [number, EncodedAgg][]][]][] {
  const out: [string, [string, [number, EncodedAgg][]][]][] = [];
  for (const [field, values] of series) {
    const valList: [string, [number, EncodedAgg][]][] = [];
    for (const [value, buckets] of values) {
      const bucketList: [number, EncodedAgg][] = [];
      for (const [t, agg] of buckets) bucketList.push([t, encodeAgg(agg)]);
      valList.push([value, bucketList]);
    }
    out.push([field, valList]);
  }
  return out;
}

function decodeSeriesMap(
  raw: [string, [string, [number, EncodedAgg][]][]][],
): Map<string, Map<string, Map<number, RollupAgg>>> {
  const out = new Map<string, Map<string, Map<number, RollupAgg>>>();
  for (const [field, values] of raw) {
    const valMap = new Map<string, Map<number, RollupAgg>>();
    for (const [value, buckets] of values) {
      const bucketMap = new Map<number, RollupAgg>();
      for (const [t, agg] of buckets) bucketMap.set(t, decodeAgg(agg));
      valMap.set(value, bucketMap);
    }
    out.set(field, valMap);
  }
  return out;
}

export function serializeDecodedRollup(rollup: Rollup): ArrayBuffer {
  const has = (group: string) => !rollup.loaded || rollup.loaded.has(group);
  const payload: EncodedRollup = {
    v: 3,
    step: rollup.seriesStepMs,
    truncated: [...Set.prototype.values.call(rollup.truncated)],
  };
  if (rollup.uncutGroups) payload.uncutGroups = [...rollup.uncutGroups];
  if (rollup.minSampleProb !== undefined) payload.minSampleProb = rollup.minSampleProb;
  if (rollup.weightsExact !== undefined) payload.weightsExact = rollup.weightsExact;
  if (rollup.present) {
    payload.present = [...Set.prototype.values.call(rollup.present)];
  }
  if (has("dims") && rollup.dims.size > 0) {
    payload.dims = [...rollup.dims].map(([dim, values]) => [
      dim,
      [...values].map(([v, agg]) => [v, encodeAgg(agg)]),
    ]);
  }
  if (has("series5") && rollup.series.size > 0) {
    payload.series = encodeSeriesMap(rollup.series);
  }
  const series1 = own(rollup, "series1");
  if (series1 && series1.size > 0) {
    payload.series1 = encodeSeriesMap(series1);
  }
  if (has("all_fields") && rollup.fields.size > 0) {
    payload.fields = [...rollup.fields].map(([field, values]) => [
      field,
      [...values].map(([v, count]) => [v, encodeNum(count)]),
    ]);
  }
  const fieldIpSketches = own(rollup, "fieldIpSketches");
  if (fieldIpSketches && fieldIpSketches.size > 0) {
    payload.fieldIpSketches = [...fieldIpSketches].map(([field, values]) => [
      field,
      [...values].map(([v, hll]) => [v, bytesToBase64(hll.toBytes())]),
    ]);
  }
  if (rollup.groups && rollup.groups.size > 0) {
    payload.groups = [...rollup.groups].map(([group, fields]) => [
      group,
      [...fields].map(([field, values]) => [
        field,
        [...values].map(([v, agg]) => [v, encodeAgg(agg)]),
      ]),
    ]);
  }
  const waterfall = own(rollup, "waterfall");
  if (waterfall) payload.waterfall = encodeNumsRecord(waterfall, WATERFALL_KEYS);
  const waterfallSeries = own(rollup, "waterfallSeries");
  if (waterfallSeries && waterfallSeries.size > 0) {
    payload.waterfallSeries = [...waterfallSeries].map(([t, sums]) => [t, encodeNumsRecord(sums, WATERFALL_KEYS)]);
  }
  const overview = own(rollup, "overview");
  if (overview) payload.overview = encodeNumsRecord(overview, OVERVIEW_KEYS);
  const ipSketch = own(rollup, "ipSketch");
  if (ipSketch) payload.ipSketch = bytesToBase64(ipSketch.toBytes());
  const timeSeries = own(rollup, "timeSeries");
  if (timeSeries && timeSeries.length > 0) payload.timeSeries = timeSeries;
  const fieldTotals = own(rollup, "fieldTotals");
  if (fieldTotals && fieldTotals.size > 0) {
    payload.fieldTotals = [...fieldTotals].map(([k, n]) => [k, encodeNum(n)]);
  }
  const slices = own(rollup, "slices");
  if (slices && slices.size > 0) {
    payload.slices = [...slices].map(([pName, pEntry]) => [
      pName,
      {
        total: pEntry.total,
        truncated: pEntry.truncated,
        values: [...pEntry.values].map(([pVal, slice]) => [
          pVal,
          {
            buckets: slice.buckets,
            fields: [...slice.fields].map(([f, m]) => [f, [...m]]),
            fieldTotals: [...slice.fieldTotals],
            truncated: [...slice.truncated],
            ...(slice.ipSketch ? { ipSketch: bytesToBase64(slice.ipSketch.toBytes()) } : {}),
            total: slice.total,
          },
        ]),
      },
    ]);
  }
  const filteredSeries = own(rollup, "filteredSeries");
  if (filteredSeries && filteredSeries.size > 0) {
    payload.filteredSeries = encodeSeriesMap(filteredSeries);
  }
  const assets = own(rollup, "assets");
  if (assets && assets.size > 0) {
    payload.assets = [...assets].map(([k, asset]) => [k, encodeNumsRecord(asset, ASSET_KEYS)]);
  }
  const assetsByStatus = own(rollup, "assetsByStatus");
  if (assetsByStatus && assetsByStatus.size > 0) {
    payload.assetsByStatus = [...assetsByStatus].map(([k, asset]) => [k, encodeNumsRecord(asset, ASSET_KEYS)]);
  }
  const samples = own(rollup, "samples");
  if (samples && samples.length > 0) {
    payload.samples = samples.map((s) => [
      s.key.toString(),
      s.tsMs,
      s.cache,
      encodeNum(s.ttfbS),
      s.elapsedUs === null ? null : encodeNum(s.elapsedUs),
      s.rttUs === null ? null : encodeNum(s.rttUs),
      s.ottfbUs == null ? null : encodeNum(s.ottfbUs),
    ]);
  }
  const value = own(rollup, "value");
  if (value && value.size > 0) {
    payload.value = [...value].map(([field, values]) => [
      field,
      [...values].map(([v, days]) => [
        v,
        [...days].map(([day, sums]) => [day, encodeNumsRecord(sums, VALUE_KEYS)]),
      ]),
    ]);
  }
  const filteredValue = own(rollup, "filteredValue");
  if (filteredValue && filteredValue.size > 0) {
    payload.filteredValue = [...filteredValue].map(([field, values]) => [
      field,
      [...values].map(([v, buckets]) => [
        v,
        [...buckets].map(([t, sums]) => [t, encodeNumsRecord(sums, VALUE_KEYS)]),
      ]),
    ]);
  }
  const filteredNet = own(rollup, "filteredNet");
  if (filteredNet && filteredNet.size > 0) {
    payload.filteredNet = [...filteredNet].map(([field, values]) => [
      field,
      [...values].map(([v, agg]) => [v, encodeAgg(agg)]),
    ]);
  }
  const filteredNetSeries = own(rollup, "filteredNetSeries");
  if (filteredNetSeries && filteredNetSeries.size > 0) {
    payload.filteredNetSeries = encodeSeriesMap(filteredNetSeries);
  }
  const filteredOrigin = own(rollup, "filteredOrigin");
  if (filteredOrigin && filteredOrigin.size > 0) {
    payload.filteredOrigin = [...filteredOrigin].map(([field, values]) => [
      field,
      [...values].map(([v, agg]) => [v, encodeAgg(agg)]),
    ]);
  }
  const filteredOriginSeries = own(rollup, "filteredOriginSeries");
  if (filteredOriginSeries && filteredOriginSeries.size > 0) {
    payload.filteredOriginSeries = encodeSeriesMap(filteredOriginSeries);
  }
  const filteredPerf = own(rollup, "filteredPerf");
  if (filteredPerf && filteredPerf.size > 0) {
    payload.filteredPerf = [...filteredPerf].map(([field, values]) => [
      field,
      [...values].map(([v, agg]) => [v, encodeAgg(agg)]),
    ]);
  }
  const filteredPerfWaterfall = own(rollup, "filteredPerfWaterfall");
  if (filteredPerfWaterfall && filteredPerfWaterfall.size > 0) {
    payload.filteredPerfWaterfall = [...filteredPerfWaterfall].map(([v, sums]) => [
      v,
      encodeNumsRecord(sums, WATERFALL_KEYS),
    ]);
  }
  const filteredPerfSeries = own(rollup, "filteredPerfSeries");
  if (filteredPerfSeries && filteredPerfSeries.size > 0) {
    payload.filteredPerfSeries = [...filteredPerfSeries].map(([v, buckets]) => [
      v,
      [...buckets].map(([t, sums]) => [t, encodeNumsRecord(sums, WATERFALL_KEYS)]),
    ]);
  }
  const valueTotals = own(rollup, "valueTotals");
  if (valueTotals && valueTotals.size > 0) {
    payload.valueTotals = [...valueTotals].map(([k, n]) => [k, encodeNum(n)]);
  }
  const binsTotals = own(rollup, "binsTotals");
  if (binsTotals && binsTotals.size > 0) {
    payload.binsTotals = [...binsTotals].map(([k, n]) => [k, encodeNum(n)]);
  }
  const bytes = new TextEncoder().encode(JSON.stringify(payload));
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
}

export function deserializeDecodedRollup(
  bytes: ArrayBuffer,
  spec?: SummarySpec,
): Rollup | null {
  let raw: EncodedRollup;
  try {
    raw = JSON.parse(new TextDecoder().decode(bytes)) as EncodedRollup;
  } catch {
    return null;
  }
  if (
    !raw ||
    (raw.v !== 1 && raw.v !== 2 && raw.v !== 3) ||
    typeof raw.step !== "number" ||
    !Array.isArray(raw.truncated) ||
    (raw.uncutGroups !== undefined && (!Array.isArray(raw.uncutGroups) || !raw.uncutGroups.every(key => typeof key === "string")))
  ) {
    return null;
  }
  const rollup: Rollup = {
    dims: new Map(),
    series: new Map(),
    seriesStepMs: raw.step,
    fields: new Map(),
    truncated: new Set(raw.truncated),
    uncutGroups: new Set(raw.uncutGroups ?? []),
    groups: new Map(),
    present: new Set(raw.present ?? []),
    ...(raw.v >= 3 && typeof raw.minSampleProb === "number"
      ? { minSampleProb: raw.minSampleProb }
      : {}),
    ...(raw.v >= 3 && typeof raw.weightsExact === "boolean"
      ? { weightsExact: raw.weightsExact }
      : {}),
  };
  if (raw.dims) {
    for (const [dim, values] of raw.dims) {
      const m = new Map<string, RollupAgg>();
      for (const [v, agg] of values) m.set(v, decodeAgg(agg));
      rollup.dims.set(dim, m);
    }
  }
  if (raw.series) rollup.series = decodeSeriesMap(raw.series);
  if (raw.series1) rollup.series1 = decodeSeriesMap(raw.series1);
  if (raw.fields) {
    for (const [field, values] of raw.fields) {
      const m = new Map<string, number>();
      for (const [v, count] of values) m.set(v, decodeNum(count));
      rollup.fields.set(field, m);
    }
  }
  if (raw.fieldIpSketches) {
    const skRoot = new Map<string, Map<string, Hll>>();
    for (const [field, values] of raw.fieldIpSketches) {
      const m = new Map<string, Hll>();
      for (const [v, encoded] of values) {
        const hll = Hll.fromBytes(base64ToBytes(encoded));
        if (hll) m.set(v, hll);
      }
      skRoot.set(field, m);
    }
    rollup.fieldIpSketches = skRoot;
  }
  if (raw.groups) {
    for (const [group, fields] of raw.groups) {
      const fMap = new Map<string, Map<string, RollupAgg>>();
      for (const [field, values] of fields) {
        const vMap = new Map<string, RollupAgg>();
        for (const [v, agg] of values) vMap.set(v, decodeAgg(agg));
        fMap.set(field, vMap);
      }
      rollup.groups!.set(group, fMap);
    }
  }
  if (raw.waterfall) rollup.waterfall = decodeNumsRecord<RollupWaterfall>(raw.waterfall, WATERFALL_KEYS);
  if (raw.waterfallSeries) {
    const series = new Map<number, RollupWaterfall>();
    for (const [t, sums] of raw.waterfallSeries) {
      series.set(t, decodeNumsRecord<RollupWaterfall>(sums, WATERFALL_KEYS));
    }
    rollup.waterfallSeries = series;
  }
  if (raw.overview) rollup.overview = decodeNumsRecord<RollupOverview>(raw.overview, OVERVIEW_KEYS);
  if (typeof raw.ipSketch === "string") {
    rollup.ipSketch = Hll.fromBytes(base64ToBytes(raw.ipSketch));
  }
  if (raw.timeSeries) rollup.timeSeries = raw.timeSeries;
  if (raw.fieldTotals) {
    rollup.fieldTotals = new Map(raw.fieldTotals.map(([k, n]) => [k, decodeNum(n)]));
  }
  if (raw.slices) {
    rollup.slices = new Map(
      raw.slices.map(([pName, pEntry]) => [
        pName,
        {
          total: pEntry.total,
          truncated: pEntry.truncated,
          values: new Map(
            pEntry.values.map(([pVal, slice]) => [
              pVal,
              {
                buckets: slice.buckets,
                fields: new Map(slice.fields.map(([f, pairs]) => [f, new Map(pairs)])),
                fieldTotals: new Map(slice.fieldTotals),
                truncated: new Set(slice.truncated),
                ipSketch: typeof slice.ipSketch === "string" ? Hll.fromBytes(base64ToBytes(slice.ipSketch)) : null,
                total: slice.total,
              },
            ]),
          ),
        },
      ]),
    );
  }
  if (raw.filteredSeries) rollup.filteredSeries = decodeSeriesMap(raw.filteredSeries);
  if (raw.assets) {
    const assets = new Map<string, RollupAsset>();
    for (const [k, asset] of raw.assets) assets.set(k, decodeNumsRecord<RollupAsset>(asset, ASSET_KEYS));
    rollup.assets = assets;
  }
  if (raw.assetsByStatus) {
    const assetsByStatus = new Map<string, RollupAsset>();
    for (const [k, asset] of raw.assetsByStatus) assetsByStatus.set(k, decodeNumsRecord<RollupAsset>(asset, ASSET_KEYS));
    rollup.assetsByStatus = assetsByStatus;
  }
  if (raw.samples) {
    rollup.samples = raw.samples.map(([k, tsMs, cache, ttfbS, elapsedUs, rttUs, ottfbUs]) => ({
      key: BigInt(k),
      tsMs,
      cache,
      ttfbS: decodeNum(ttfbS),
      ottfbUs: ottfbUs == null ? null : decodeNum(ottfbUs),
      elapsedUs: elapsedUs === null ? null : elapsedUs,
      rttUs: rttUs === null ? null : rttUs,
    }));
  }
  if (raw.value) {
    const valueMap = new Map<string, Map<string, Map<number, RollupValue>>>();
    for (const [field, values] of raw.value) {
      const vMap = new Map<string, Map<number, RollupValue>>();
      for (const [v, days] of values) {
        const dMap = new Map<number, RollupValue>();
        for (const [day, sums] of days) dMap.set(day, decodeNumsRecord<RollupValue>(sums, VALUE_KEYS));
        vMap.set(v, dMap);
      }
      valueMap.set(field, vMap);
    }
    rollup.value = valueMap;
  }
  if (raw.filteredValue) {
    const fvMap = new Map<string, Map<string, Map<number, RollupValue>>>();
    for (const [field, values] of raw.filteredValue) {
      const vMap = new Map<string, Map<number, RollupValue>>();
      for (const [v, buckets] of values) {
        const bMap = new Map<number, RollupValue>();
        for (const [t, sums] of buckets) bMap.set(t, decodeNumsRecord<RollupValue>(sums, VALUE_KEYS));
        vMap.set(v, bMap);
      }
      fvMap.set(field, vMap);
    }
    rollup.filteredValue = fvMap;
  }
  if (raw.filteredNet) {
    const fnMap = new Map<string, Map<string, RollupAgg>>();
    for (const [field, values] of raw.filteredNet) {
      const vMap = new Map<string, RollupAgg>();
      for (const [v, agg] of values) vMap.set(v, decodeAgg(agg));
      fnMap.set(field, vMap);
    }
    rollup.filteredNet = fnMap;
  }
  if (raw.filteredNetSeries) rollup.filteredNetSeries = decodeSeriesMap(raw.filteredNetSeries);
  if (raw.filteredOrigin) {
    const foMap = new Map<string, Map<string, RollupAgg>>();
    for (const [field, values] of raw.filteredOrigin) {
      const vMap = new Map<string, RollupAgg>();
      for (const [v, agg] of values) vMap.set(v, decodeAgg(agg));
      foMap.set(field, vMap);
    }
    rollup.filteredOrigin = foMap;
  }
  if (raw.filteredOriginSeries) rollup.filteredOriginSeries = decodeSeriesMap(raw.filteredOriginSeries);
  if (raw.filteredPerf) {
    const fpMap = new Map<string, Map<string, RollupAgg>>();
    for (const [field, values] of raw.filteredPerf) {
      const vMap = new Map<string, RollupAgg>();
      for (const [v, agg] of values) vMap.set(v, decodeAgg(agg));
      fpMap.set(field, vMap);
    }
    rollup.filteredPerf = fpMap;
  }
  if (raw.filteredPerfWaterfall) {
    rollup.filteredPerfWaterfall = new Map(
      raw.filteredPerfWaterfall.map(([v, sums]) => [v, decodeNumsRecord<RollupWaterfall>(sums, WATERFALL_KEYS)]),
    );
  }
  if (raw.filteredPerfSeries) {
    const fpsMap = new Map<string, Map<number, RollupWaterfall>>();
    for (const [v, buckets] of raw.filteredPerfSeries) {
      const bMap = new Map<number, RollupWaterfall>();
      for (const [t, sums] of buckets) bMap.set(t, decodeNumsRecord<RollupWaterfall>(sums, WATERFALL_KEYS));
      fpsMap.set(v, bMap);
    }
    rollup.filteredPerfSeries = fpsMap;
  }
  if (raw.valueTotals) {
    rollup.valueTotals = new Map(raw.valueTotals.map(([k, n]) => [k, decodeNum(n)]));
  }
  if (raw.binsTotals) {
    rollup.binsTotals = new Map(raw.binsTotals.map(([k, n]) => [k, decodeNum(n)]));
  }
  return guard(rollup, spec?.groups);
}

function decodedRollupIdentity(
  source: RollupSource,
  file: ManifestFile,
  spec: SummarySpec | undefined,
): string {
  return JSON.stringify([
    source.cacheScope ?? "default",
    ...summaryFileIdentity(file),
    DECODED_ROLLUP_CACHE_VERSION,
    spec?.id ?? "whole",
  ]);
}

const decodedReadStats = new Map<string, { byteLength: number; cached: boolean; downloadedBytes: number; cdn?: string | null }>();

export function decodeCached(
  source: RollupSource,
  file: ManifestFile,
  spec: SummarySpec | undefined,
  callerSignal: AbortSignal | undefined,
  callRollupEpoch: number,
  telemetry?: RollupTelemetryCollector,
): Promise<Rollup | null> {
  file = { ...file };
  callerSignal?.throwIfAborted();
  if (callRollupEpoch !== rollupEpoch) {
    return Promise.reject(
      abortError(),
    );
  }
  const key = decodedRollupIdentity(source, file, spec);
  const hit = decoded.get(key);
  if (hit && !hit.controller.signal.aborted) {
    decoded.delete(key);
    decoded.set(key, hit);
    if (hit.settled) return hit.promise;
    const joined = joinSharedWork(hit, callerSignal);
    if (!telemetry) return joined;
    const waitStart = perfNow();
    return joined.finally(() => recordInterval(telemetry.fetchIntervals, waitStart, perfNow()));
  }
  const controller = new AbortController();
  const signal = controller.signal;
  activeRollupControllers.add(controller);
  const step = file.key.includes("/day_bundle=") ? HOUR_MS : FIVE_MINUTES_MS;
  const derivedId = source.readDerivedFile || source.writeDerivedFile ? key : null;

  const load = async (): Promise<Rollup | null> => {
    if (derivedId && source.readDerivedFile) {
      const cacheStart = telemetry ? perfNow() : 0;
      const stored = await source.readDerivedFile(file.key, derivedId).catch(() => null);
      signal?.throwIfAborted();
      if (callRollupEpoch !== rollupEpoch) {
        throw abortError();
      }
      if (stored && stored.meta === DECODED_ROLLUP_CACHE_VERSION) {
        const rawBytes = await stored.bytes().catch(() => null);
        signal?.throwIfAborted();
        if (callRollupEpoch !== rollupEpoch) {
          throw abortError();
        }
        if (rawBytes) {
          const cached = deserializeDecodedRollup(rawBytes, spec);
          if (telemetry) recordInterval(telemetry.cacheIntervals, cacheStart, perfNow());
          if (cached) {
            decodedReadStats.set(key, { byteLength: rawBytes.byteLength, cached: true, downloadedBytes: 0, cdn: null });
            return cached;
          }
        }
      }
      if (telemetry) recordInterval(telemetry.cacheIntervals, cacheStart, perfNow());
    }
    let rollup: Rollup | null;
    let cacheDecoded = true;
    if (spec) {
      const fetchStart = telemetry ? perfNow() : 0;
      const { parts, cached, downloadedBytes, cdn } = await readSummaryProjection(source, file, spec, signal);
      if (telemetry) recordInterval(telemetry.fetchIntervals, fetchStart, perfNow());
      signal?.throwIfAborted();
      if (callRollupEpoch !== rollupEpoch) {
        throw abortError();
      }
      const byteLength = parts.reduce((sum, part) => sum + part.byteLength, 0);
      decodedReadStats.set(key, { byteLength, cached, downloadedBytes, cdn });
      if (spec.requiredGroups?.size && parts.length === 0) {
        // Let acceptPart reject just this bundle so mixed ranges fall back only for missing slices.
        rollup = {
          dims: new Map(),
          series: new Map(),
          seriesStepMs: step,
          fields: new Map(),
          truncated: new Set(),
          present: new Set(),
        };
        cacheDecoded = false;
      } else {
        const decodeStart = telemetry ? perfNow() : 0;
        rollup = await decodeRollup(parts, step, spec);
        if (telemetry) telemetry.decodeMs += perfNow() - decodeStart;
      }
    } else {
      const fetchStart = telemetry ? perfNow() : 0;
      const { bytes, cached, cdn } = await fetchLanes.run(
        "summary",
        () => source.fetchFile(file.key, signal, {
          priority: "high", identity: wholeFileIdentity(source.cacheScope, file), expectedEtag: file.etag,
        }),
        signal,
      );
      if (telemetry) recordInterval(telemetry.fetchIntervals, fetchStart, perfNow());
      signal?.throwIfAborted();
      if (callRollupEpoch !== rollupEpoch) {
        throw abortError();
      }
      decodedReadStats.set(key, {
        byteLength: bytes.byteLength,
        cached,
        downloadedBytes: cached ? 0 : bytes.byteLength,
        cdn,
      });
      const decodeStart = telemetry ? perfNow() : 0;
      rollup = await decodeRollup(bytes, step);
      if (telemetry) telemetry.decodeMs += perfNow() - decodeStart;
    }
    if (callRollupEpoch !== rollupEpoch || signal?.aborted) {
      throw (
        signal?.reason ??
        abortError()
      );
    }
    if (rollup && cacheDecoded && derivedId && source.writeDerivedFile) {
      writeWhenIdle(async () => source.writeDerivedFile?.(
        file.key,
        derivedId,
        serializeDecodedRollup(rollup),
        DECODED_ROLLUP_CACHE_VERSION,
      ));
    }
    return rollup;
  };

  const pending: SharedWork<Rollup | null> = {
    controller,
    waiters: 0,
    settled: false,
    promise: load().catch((err) => {
      if (decoded.get(key) === pending) decoded.delete(key);
      throw err;
    }).finally(() => {
      pending.settled = true;
      activeRollupControllers.delete(controller);
    }),
  };
  if (callRollupEpoch === rollupEpoch && !signal?.aborted) {
    decoded.set(key, pending);
    while (decoded.size > DECODED_LIMIT) {
      const oldest = decoded.keys().next().value!;
      decoded.delete(oldest);
      decodedReadStats.delete(oldest);
    }
  }
  return joinSharedWork(pending, callerSignal);
}

/**
 * Converts a decoded `Rollup` from the shared `rollup-query.ts` reader into a
 * Dashboard `DecodedSummary`, preserving `PIVOT_FIELDS` slices for older summaries
 * and checking bucket bounds + custom-field completeness.
 */
export type DashboardSummaryRejectReason = "decode_null" | "bounds" | "missing_custom" | "slice_bounds";

export function rollupToDecodedSummary(
  rollup: Rollup,
  fromMs: number,
  toMs: number,
  custom: readonly CustomField[] = [],
  {
    slices: withSlices = false,
    allowMissingCustom = false,
    onReject,
  }: {
    slices?: boolean;
    allowMissingCustom?: boolean;
    onReject?: (reason: Exclude<DashboardSummaryRejectReason, "decode_null">) => void;
  } = {},
): DecodedSummary | null {
  const ownTimeSeries = own(rollup, "timeSeries") ?? [];
  for (const b of ownTimeSeries) {
    if (b.t < fromMs || b.t + 60_000 > toMs) {
      onReject?.("bounds");
      return null;
    }
  }
  const cards = new Set<string>(CARD_FIELDS);
  const types = new Map(custom.map((f) => [f.id, f.type]));
  for (const f of custom) cards.add(f.id);

  const ownFieldTotals = own(rollup, "fieldTotals") ?? new Map<string, number>();
  const missingCustom = custom.filter((f) => !ownFieldTotals.has(f.id));
  if (missingCustom.length && (!allowMissingCustom || withSlices)) {
    onReject?.("missing_custom");
    return null;
  }

  const convertCounts = (fieldsMap: Map<string, Map<string, number>>) => {
    const out: Record<string, [Scalar, number][]> = {};
    for (const [name, valMap] of fieldsMap) {
      if (!cards.has(name)) continue;
      const entries: [Scalar, number][] = [];
      for (const [rawVal, count] of valMap) {
        const typed = summaryValue(name, rawVal, types.get(name));
        if (typed === null) continue;
        entries.push([typed, count]);
      }
      if (entries.length > 0) out[name] = entries;
    }
    return out;
  };

  const nonNull: Record<string, number> = {};
  for (const [name, n] of ownFieldTotals) {
    if (cards.has(name)) nonNull[name] = n;
  }
  const truncated: string[] = [];
  for (const key of rollup.truncated) {
    if (key.startsWith("all_fields/")) {
      const name = key.slice("all_fields/".length);
      if (cards.has(name)) truncated.push(name);
    }
  }
  const sortedBuckets = ownTimeSeries.map((b) => ({ ...b })).sort((a, b) => a.t - b.t);
  const totalRequests = sortedBuckets.reduce((sum, b) => sum + b.requests, 0);
  const sourceFields = new Set(
    [...(rollup.present ?? [])]
      .filter((key) => key.startsWith("ins_source/"))
      .map((key) => key.slice("ins_source/".length)),
  );
  const missingCardFields = (totals: ReadonlyMap<string, number>) =>
    CARD_FIELDS.filter(
      (field) =>
        !totals.has(field) &&
        sourceFields.has(GENERATED_VIRTUAL_CSV_COLUMNS[field] ?? field),
    );
  const missingFields = totalRequests > 0 ? missingCardFields(ownFieldTotals) : [];
  // Older producers lack both the custom total and the source marker. Only
  // the covered raw windows can distinguish a missing card from an empty one.
  for (const field of missingCustom) missingFields.push(field.id);

  const minSampleProb =
    rollup.minSampleProb !== undefined &&
    Number.isFinite(rollup.minSampleProb) &&
    rollup.minSampleProb > 0 &&
    rollup.minSampleProb < 1
      ? rollup.minSampleProb
      : undefined;
  let slices: Map<string, PivotSlices> | undefined;
  const ownSlices = withSlices ? own(rollup, "slices") : undefined;
  if (ownSlices && ownSlices.size > 0) {
    slices = new Map();
    for (const [pName, pEntry] of ownSlices) {
      const valMap = new Map<string, DecodedSummary>();
      for (const [pVal, slice] of pEntry.values) {
        for (const b of slice.buckets) {
          if (b.t < fromMs || b.t + 60_000 > toMs) {
            onReject?.("slice_bounds");
            return null;
          }
        }
        const sliceNonNull: Record<string, number> = {};
        for (const [f, n] of slice.fieldTotals) {
          if (cards.has(f)) sliceNonNull[f] = n;
        }
        const sliceBuckets = slice.buckets.map((b) => ({ ...b })).sort((a, b) => a.t - b.t);
        valMap.set(pVal, {
          rollup: {
            minTs: sliceBuckets.length ? sliceBuckets[0].t : Infinity,
            maxTs: sliceBuckets.length ? sliceBuckets[sliceBuckets.length - 1].t : -Infinity,
            totalRequests: slice.total,
            ...(minSampleProb !== undefined ? { minSampleProb } : {}),
            hasBytes: true,
            buckets: sliceBuckets,
            counts: convertCounts(slice.fields),
            nonNull: sliceNonNull,
          },
          truncated: [...slice.truncated].filter((f) => cards.has(f)),
          ipSketch: slice.ipSketch ? slice.ipSketch.clone() : null,
          sourceFields,
          ...(missingFields.length ? { missingFields } : {}),
        });
      }
      slices.set(pName, { total: pEntry.total, truncated: pEntry.truncated, values: valMap });
    }
  }

  return {
    rollup: {
      minTs: sortedBuckets.length ? sortedBuckets[0].t : Infinity,
      maxTs: sortedBuckets.length ? sortedBuckets[sortedBuckets.length - 1].t : -Infinity,
      totalRequests,
      ...(minSampleProb !== undefined ? { minSampleProb } : {}),
      hasBytes: true,
      buckets: sortedBuckets,
      counts: convertCounts(rollup.fields),
      nonNull,
    },
    truncated,
    sourceFields,
    ...(missingFields.length ? { missingFields } : {}),
    ipSketch: own(rollup, "ipSketch")?.clone() ?? null,
    ...(slices ? { slices } : {}),
  };
}

/** Whether the shared rollup cache holds a decoded entry for this summary file & spec. */
export function hasCachedSummaryRollup(
  source: RollupSource,
  file: ManifestFile,
  spec?: SummarySpec,
): boolean {
  const key = decodedRollupIdentity(source, file, spec);
  return decoded.has(key);
}

/**
 * Reads a Dashboard summary file through the shared `rollup-query.ts` reader
 * and cache, returning the decoded Dashboard summary plus byte/cache stats.
 */
export async function readDashboardSummaryViaRollup(
  source: RollupSource,
  file: ManifestFile,
  spec: SummarySpec,
  fromMs: number,
  toMs: number,
  customFields: readonly CustomField[] = [],
  signal?: AbortSignal,
  options: { slices?: boolean; allowMissingCustom?: boolean } = {},
): Promise<{
  decoded: DecodedSummary | null;
  byteLength: number;
  cached: boolean;
  downloadedBytes: number;
  cdn?: string | null;
  rejectReason?: DashboardSummaryRejectReason;
}> {
  file = { ...file };
  const key = decodedRollupIdentity(source, file, spec);
  const wasCached = decoded.has(key);
  const rollup = await decodeCached(source, file, spec, signal, rollupEpoch);
  const meta = decodedReadStats.get(key);
  const byteLength = meta?.byteLength ?? file.size;
  const cached = wasCached || (meta?.cached ?? false);
  const downloadedBytes = wasCached ? 0 : (meta?.downloadedBytes ?? 0);
  if (!rollup) {
    return { decoded: null, byteLength, cached, downloadedBytes, cdn: meta?.cdn, rejectReason: "decode_null" };
  }
  let rejectReason: DashboardSummaryRejectReason | undefined;
  const converted = rollupToDecodedSummary(rollup, fromMs, toMs, customFields, {
    ...options,
    onReject: (reason) => { rejectReason = reason; },
  });
  return {
    decoded: converted,
    byteLength,
    cached,
    downloadedBytes: wasCached ? 0 : downloadedBytes,
    cdn: meta?.cdn,
    ...(!converted && rejectReason ? { rejectReason } : {}),
  };
}

/**
 * Returns the bucketed `filtered_rollups` series for a `(field, value)` filter,
 * or null if the rollup lacks `filtered_rollups` for that field.
 */
export function rollupFilteredSeries(
  rollup: Rollup,
  field: string,
  value: string,
): Map<number, RollupAgg> | null {
  assertLoaded(rollup.loaded, "filtered_rollups");
  if (!rollup.present?.has(`filtered_rollups/${field}`)) return null;
  return own(rollup, "filteredSeries")?.get(field)?.get(value) ?? new Map();
}

/**
 * Starts `decodeCached` for each summary file in the background so downloads
 * and Parquet decodes overlap with concurrent raw gap listings.
 */
export function prefetchSummaryRollups(
  source: RollupSource,
  files: readonly ManifestFile[],
  spec?: SummarySpec,
  signal?: AbortSignal,
): void {
  if (!files.length || signal?.aborted) return;
  const callRollupEpoch = rollupEpoch;
  const seen = new Set<string>();
  for (const file of files) {
    if (seen.has(file.key)) continue;
    seen.add(file.key);
    decodeCached(source, file, spec, signal, callRollupEpoch).catch(() => {});
  }
}

/**
 * Merges the v3 summaries that answer [fromMs, toMs) for the unfiltered data,
 * or returns null when raw Parquet must answer (no listing, a gap, a long open
 * tail or a file that is not v3). Concurrent calls for one range share a read,
 * and decoded files are kept for later ranges. With `spec`, only its groups
 * and columns are read and decoded (see `Rollup.loaded`).
 */
export function queryRollup(
  source: RollupSource,
  range: {
    fromMs: number;
    toMs: number;
    signal?: AbortSignal;
    spec?: SummarySpec;
    residual?: RollupResidual;
    manifest?: PrefetchedRollupManifest;
    acceptPart?: (part: Rollup) => boolean;
    acceptPartId?: string;
    /** Return null instead of replanning rejected summaries (`"all"` only when none passed). */
    rejectWithoutReplan?: boolean | "all";
    /** Optional classifier invoked when `acceptPart` returns false. */
    describeRejection?: (part: Rollup) => RollupRejectedReason | null;
    /** Receives summary keys that caused a summary-first query to return null. */
    onSummaryRejected?: (keys: readonly string[]) => void;
    /** Opt-in partial raw gap recovery for valid summaries missing specific groups. */
    fillMissingGroups?: FillMissingGroupsOption;
    /** Receives uncovered gap intervals and missing keys when raw files are not yet listed. */
    onMissingGroupGaps?: (gaps: readonly MissingGroupGap[]) => void;
  },
): Promise<RollupResult | null> {
  const { signal, onSummaryRejected, fillMissingGroups, onMissingGroupGaps } = range;
  const manifest = range.manifest && {
    ...range.manifest,
    raw: { ...range.manifest.raw, files: range.manifest.raw.files.map((file) => ({ ...file })) },
    summaries: { ...range.manifest.summaries, files: range.manifest.summaries.files.map((file) => ({ ...file })) },
  };
  signal?.throwIfAborted();
  const canRecoverSummaryFirst = Boolean(manifest?.summaryFirst && manifest?.allowRawRecovery && !onSummaryRejected);
  const fillMissingKey = serializeFillMissingGroups(fillMissingGroups);
  const key = JSON.stringify([
    source.cacheScope ?? "default", range.fromMs, range.toMs, range.spec?.id ?? "whole",
    range.residual?.id ?? "", manifest?.summaryFirst ?? false, canRecoverSummaryFirst, range.acceptPartId ?? "",
    fillMissingKey,
    manifest ? null : catalogReadIdentity(source.fetchJson),
    manifest && [
      manifest.raw.complete, manifest.summaries.complete,
      manifest.raw.files.map(summaryFileIdentity),
      manifest.summaries.files.map(summaryFileIdentity),
    ],
  ]);
  let shared = inflight.get(key);
  let joinedExisting = false;
  if (!shared || shared.settled || shared.controller.signal.aborted) {
    const controller = new AbortController();
    const callRollupEpoch = rollupEpoch;
    activeRollupControllers.add(controller);
    const created: SharedRollup = {
      controller,
      waiters: 0,
      settled: false,
      promise: undefined as unknown as Promise<RollupResult | null>,
    };
    const rejected: string[] = [];
    const missingGroupGaps: MissingGroupGap[] = [];
    const rejectedCounts: Partial<Record<RollupRejectedReason, number>> = {};
    const rejectedKinds: Partial<Record<RollupBundleKind, number>> = {};
    created.rejected = rejected;
    created.missingGroupGaps = missingGroupGaps;
    created.rejectedReason = null;
    created.rejectedCounts = rejectedCounts;
    created.rejectedKinds = rejectedKinds;
    created.promise = runRollup(
      source,
      range.fromMs,
      range.toMs,
      range.spec,
      range.residual,
      manifest,
      controller.signal,
      callRollupEpoch,
      range.acceptPart,
      range.acceptPartId,
      (keys) => rejected.push(...keys),
      range.describeRejection,
      (reason, count, kind) => {
        if (reason) {
          created.rejectedReason ??= reason;
          rejectedCounts[reason] = (rejectedCounts[reason] ?? 0) + count;
        }
        if (kind) rejectedKinds[kind] = (rejectedKinds[kind] ?? 0) + count;
      },
      range.rejectWithoutReplan,
      canRecoverSummaryFirst,
      fillMissingGroups,
      (gaps) => missingGroupGaps.push(...gaps),
    ).finally(() => {
      created.settled = true;
      activeRollupControllers.delete(controller);
      if (inflight.get(key) === created) inflight.delete(key);
    });
    inflight.set(key, created);
    shared = created;
  } else {
    joinedExisting = true;
  }
  const waitStart = joinedExisting && source.onRollupTelemetry ? perfNow() : 0;
  const resultPromise = joinSharedWork(shared, signal, { abortedSignal: "leave", settleWithoutSignal: true });
  const sharedRef = shared;
  if (!onSummaryRejected && !onMissingGroupGaps && !(joinedExisting && source.onRollupTelemetry)) return resultPromise;
  return resultPromise.then((result) => {
    if (result === null && sharedRef.rejected?.length) {
      onSummaryRejected?.(sharedRef.rejected);
    }
    if (result !== null && sharedRef.missingGroupGaps?.length) {
      onMissingGroupGaps?.(sharedRef.missingGroupGaps);
    }
    if (joinedExisting && source.onRollupTelemetry && !signal?.aborted) {
      const hasRejectedCounts = result === null && Object.keys(sharedRef.rejectedCounts ?? {}).length > 0;
      const hasRejectedKinds = result === null && Object.keys(sharedRef.rejectedKinds ?? {}).length > 0;
      source.onRollupTelemetry({
        planMs: 0,
        cacheLookupMs: 0,
        fetchWaitMs: roundTelemetryMs(perfNow() - waitStart),
        decodeMs: 0,
        mergeMs: 0,
        replanCount: 0,
        rejectedCount: result === null ? sharedRef.rejected?.length ?? 0 : 0,
        rejectedReason: result === null ? sharedRef.rejectedReason ?? null : null,
        ...(hasRejectedCounts ? { rejectedCounts: { ...sharedRef.rejectedCounts } } : {}),
        ...(hasRejectedKinds ? { rejectedKinds: { ...sharedRef.rejectedKinds } } : {}),
      });
    }
    return result;
  });
}

async function runRollup(
  source: RollupSource,
  fromMs: number,
  toMs: number,
  spec: SummarySpec | undefined,
  residual: RollupResidual | undefined,
  manifest: PrefetchedRollupManifest | undefined,
  signal: AbortSignal,
  callRollupEpoch: number,
  acceptPart?: (part: Rollup) => boolean,
  acceptPartId?: string,
  onRejected?: (keys: readonly string[]) => void,
  describeRejection?: (part: Rollup) => RollupRejectedReason | null,
  onRejectedReason?: (reason: RollupRejectedReason | null, count: number, kind?: RollupBundleKind) => void,
  rejectWithoutReplan?: boolean | "all",
  allowRawRecovery = false,
  fillMissingGroups?: FillMissingGroupsOption,
  onMissingGroupGaps?: (gaps: readonly MissingGroupGap[]) => void,
): Promise<RollupResult | null> {
  const assertRollupActive = () => {
    signal.throwIfAborted();
    if (callRollupEpoch !== rollupEpoch) {
      throw abortError();
    }
  };
  assertRollupActive();
  const onTelemetry = source.onRollupTelemetry;
  const telemetry: RollupTelemetryCollector | undefined = onTelemetry
    ? createRollupTelemetryCollector()
    : undefined;
  const noteRejection = (reason: RollupRejectedReason | null, count = 1, kind?: RollupBundleKind) => {
    if (telemetry) {
      telemetry.rejectedCount += count;
      if (reason) {
        telemetry.rejectedReason ??= reason;
        telemetry.rejectedCounts[reason] = (telemetry.rejectedCounts[reason] ?? 0) + count;
      }
      if (kind) {
        telemetry.rejectedKinds[kind] = (telemetry.rejectedKinds[kind] ?? 0) + count;
      }
    }
    onRejectedReason?.(reason, count, kind);
  };
  try {
    const from = new Date(Math.floor(fromMs / 1000) * 1000).toISOString();
    const to = new Date(Math.ceil(toMs / 1000) * 1000).toISOString();
    let raw: PrefetchedRollupManifest["raw"];
    let summaries: PrefetchedRollupManifest["summaries"];
    if (manifest) {
      ({ raw, summaries } = manifest);
    } else {
      const fetchStart = telemetry ? perfNow() : 0;
      ({ raw, summaries } = await fetchManifestWithSummaries(source.fetchJson, from, to, signal));
      if (telemetry) recordInterval(telemetry.fetchIntervals, fetchStart, perfNow());
    }
    assertRollupActive();
    if (!raw.complete || !summaries.complete) return null;
    // A listed summary whose object is gone is planned around like an unlisted
    // one: its raw files fall to other summaries or the residual, so it stays exact.
    const missing = new Set<string>();
    const activeRaw = new Map(raw.files.map((file) => [file.key, file]));
    const summaryByKey = new Map(summaries.files.map((file) => [file.key, file]));
    let fetchedIntervals = allowRawRecovery
      ? mergeTimeIntervals(planBundleCoverage(summaries.files, fromMs, toMs).uncovered)
      : [];
    const raceAbort = <T>(promise: Promise<T>): Promise<T> => {
      signal.throwIfAborted();
      return new Promise<T>((resolve, reject) => {
        const onAbort = () => reject(signal.reason);
        signal.addEventListener("abort", onAbort, { once: true });
        promise.then(
          (value) => {
            signal.removeEventListener("abort", onAbort);
            resolve(value);
          },
          (err: unknown) => {
            signal.removeEventListener("abort", onAbort);
            reject(err);
          },
        );
      });
    };
    for (;;) {
      const availableSummaries = missing.size
        ? summaries.files.filter((file) => !missing.has(file.key))
        : summaries.files;
      const activeRawFiles = allowRawRecovery ? [...activeRaw.values()] : raw.files;
      const planOptions = residual ? { residualBytes: residual.maxBytes } : {};
      const planStart = telemetry ? perfNow() : 0;
      let plan = manifest?.summaryFirst
        ? planSummaryFirstRollup(activeRawFiles, availableSummaries, fromMs, toMs, planOptions)
        : planRollup(activeRawFiles, availableSummaries, fromMs, toMs, planOptions);
      if (!plan && residual) {
        // Avoid cliff-falling back from a summary+residual plan to a full raw DuckDB scan
        // when residual files exceed maxBytes but summaries still cover part of the range.
        const unbounded = manifest?.summaryFirst
          ? planSummaryFirstRollup(activeRawFiles, availableSummaries, fromMs, toMs, { residualBytes: Infinity })
          : planRollup(activeRawFiles, availableSummaries, fromMs, toMs, { residualBytes: Infinity });
        if (unbounded && unbounded.files.length > 0) {
          const residualBytes = (unbounded.residual ?? []).reduce(
            (sum, file) => sum + (file.size >= 0 ? file.size : Infinity),
            0,
          );
          if (Number.isFinite(residualBytes)) {
            if (manifest?.summaryFirst) {
              if (residualBytes <= Math.max(residual.maxBytes, DEFAULT_RESIDUAL_MAX_BYTES)) {
                plan = unbounded;
              }
            } else {
              const totalRawBytes = filesOverlapping([...activeRawFiles], fromMs, toMs).reduce(
                (sum, file) => sum + (file.size >= 0 ? file.size : Infinity),
                0,
              );
              if (residualBytes < totalRawBytes) plan = unbounded;
            }
          }
        }
      }
      if (telemetry) telemetry.planMs += perfNow() - planStart;
      if (!plan) return null;
      const residualWinKey = plan.residualWindows
        ? [...plan.residualWindows]
            .map(([k, ivs]) => `${k}@${ivs.map((iv) => `${iv.startMs}-${iv.endMs}`).join("+")}`)
            .join(";")
        : "";
      const fillMissingKey = serializeFillMissingGroups(fillMissingGroups);
      const fillRawSig = fillMissingGroups
        ? [...activeRaw.values()].map(summaryFileIdentity).sort()
        : [];
      const baseMergedKey = JSON.stringify([
        source.cacheScope ?? "default", spec?.id ?? "whole", residual?.id ?? "", fillMissingKey, fillRawSig,
        plan.dataFromMs, plan.dataThroughMs,
        plan.files.map((use) => summaryFileIdentity(use.file)),
        (plan.residual ?? []).map(summaryFileIdentity), residualWinKey,
      ]);
      const mergedKey = acceptPartId
        ? JSON.stringify([
            source.cacheScope ?? "default", spec?.id ?? "whole", residual?.id ?? "", acceptPartId, fillMissingKey, fillRawSig,
            plan.dataFromMs, plan.dataThroughMs,
            plan.files.map((use) => summaryFileIdentity(use.file)),
            (plan.residual ?? []).map(summaryFileIdentity), residualWinKey,
          ])
        : baseMergedKey;
      const cacheStart = telemetry ? perfNow() : 0;
      const cachedMerged = mergedResults.get(mergedKey);
      if (telemetry) recordInterval(telemetry.cacheIntervals, cacheStart, perfNow());
      if (cachedMerged) {
        mergedResults.delete(mergedKey);
        mergedResults.set(mergedKey, cachedMerged);
        return cachedMerged;
      }
      const inflightKey = `${callRollupEpoch}|${mergedKey}`;
      const existingMerged = inflightMerged.get(inflightKey);
      if (existingMerged) {
        const waitStart = telemetry ? perfNow() : 0;
        const merged = await raceAbort(existingMerged);
        if (telemetry) recordInterval(telemetry.fetchIntervals, waitStart, perfNow());
        if (merged === null) {
          const rej = rejectedByMerged.get(existingMerged);
          if (rej?.length) onRejected?.(rej);
        }
        return merged;
      }
      const unbundledCount = plan.files.filter(
        (use) => !isDayBundle(use.file) && !isHourBundle(use.file),
      ).length;
      const effectiveSpec = (() => {
        if (!spec || unbundledCount <= 8) return spec;
        const cap = Math.min(summaryProjectionLimits.wholeBelowBytes, 512 * 1024);
        if (spec.wholeBelowBytes !== undefined && spec.wholeBelowBytes <= cap) return spec;
        if (spec.wholeBelowBytes === undefined && cap === summaryProjectionLimits.wholeBelowBytes) return spec;
        return { ...spec, wholeBelowBytes: cap };
      })();
      const sharedController = new AbortController();
      activeRollupControllers.add(sharedController);
      const sharedSignal = sharedController.signal;
      const assertSharedActive = () => {
        sharedSignal.throwIfAborted();
        if (callRollupEpoch !== rollupEpoch) {
          throw abortError();
        }
      };
      let shouldReplan = false;
      const missingInPass: string[] = [];
      const rejectedInPass: string[] = [];
      const summaryFirstRejected: string[] = [];
      const passRejectedReasons: Partial<Record<RollupRejectedReason, number>> = {};
      const passRejectedKinds: Partial<Record<RollupBundleKind, number>> = {};
      const execute = async (): Promise<RollupResult | null> => {
        const readResidualSafe = () => {
          if (!residual || !plan.residual?.length) return Promise.resolve({ ok: true as const, value: null });
          return readResidual(source, residual, plan.residual, fromMs, toMs, sharedSignal, assertSharedActive, plan.residualWindows, telemetry).then(
            (value) => ({ ok: true as const, value }),
            (error: unknown) => ({ ok: false as const, error }),
          );
        };
        const residualPromise = acceptPart ? null : readResidualSafe();
        const settledParts = await Promise.allSettled(
          plan.files.map((use) =>
            decodeCached(source, use.file, effectiveSpec, sharedSignal, callRollupEpoch, telemetry),
          ),
        );
        assertSharedActive();
        const plannedKeys = new Set(plan.files.map((use) => use.file.key));
        for (const entry of settledParts) {
          if (entry.status === "fulfilled") continue;
          const error = entry.reason;
          if (
            !(error instanceof MissingCloudFileError) ||
            missing.has(error.key) ||
            !plannedKeys.has(error.key)
          ) {
            throw error;
          }
          missingInPass.push(error.key);
        }
        if (missingInPass.length > 0) {
          const fileByKey = new Map(plan.files.map((use) => [use.file.key, use.file]));
          for (const key of missingInPass) {
            const file = fileByKey.get(key);
            const kind = file ? rollupBundleKind(file) : "summary";
            passRejectedReasons.missing_parts = (passRejectedReasons.missing_parts ?? 0) + 1;
            passRejectedKinds[kind] = (passRejectedKinds[kind] ?? 0) + 1;
            noteRejection("missing_parts", 1, kind);
          }
          if (manifest?.summaryFirst && !allowRawRecovery) {
            console.warn(`fla: summary ${missingInPass[0]} is listed but missing in summary-first mode; falling back`);
            summaryFirstRejected.push(...missingInPass);
            return null;
          }
          shouldReplan = true;
          return null;
        }
        const decodedParts = settledParts.map((entry) => (entry as PromiseFulfilledResult<Rollup | null>).value);
        assertSharedActive();
        if (decodedParts.some((part) => part === null)) {
          for (let i = 0; i < decodedParts.length; i++) {
            if (decodedParts[i] === null) {
              const file = plan.files[i].file;
              if (manifest?.summaryFirst) summaryFirstRejected.push(file.key);
              noteRejection("missing_parts", 1, rollupBundleKind(file));
            }
          }
          return null;
        }
        if (acceptPart) {
          const samplingUntrustedSamples: string[] = [];
          for (let i = 0; i < decodedParts.length; i++) {
            if (!acceptPart(decodedParts[i]!)) {
              const file = plan.files[i].file;
              const fileKey = file.key;
              if (!missing.has(fileKey)) {
                const kind = rollupBundleKind(file);
                rejectedInPass.push(fileKey);
                const reason = describeRejection?.(decodedParts[i]!) ?? null;
                if (reason) {
                  passRejectedReasons[reason] = (passRejectedReasons[reason] ?? 0) + 1;
                }
                if (reason === "sampling_untrusted" && samplingUntrustedSamples.length < 5) {
                  samplingUntrustedSamples.push(`${fileKey} (${describeRollupSamplingMeta(decodedParts[i]!)})`);
                }
                passRejectedKinds[kind] = (passRejectedKinds[kind] ?? 0) + 1;
                noteRejection(reason, 1, kind);
              }
            }
          }
          if (samplingUntrustedSamples.length > 0) {
            console.warn(
              `fla: rollup sampling_untrusted acceptPartId=${acceptPartId ?? "none"} count=${passRejectedReasons.sampling_untrusted} samples=[${samplingUntrustedSamples.join(", ")}]`,
            );
          }
          if (rejectedInPass.length > 0) {
            if (manifest?.summaryFirst && !allowRawRecovery) {
              summaryFirstRejected.push(...rejectedInPass);
              return null;
            }
            if (
              rejectWithoutReplan === true ||
              (rejectWithoutReplan === "all" && rejectedInPass.length === decodedParts.length)
            ) {
              return null;
            }
            shouldReplan = true;
            return null;
          }
          const cachedBase = mergedResults.get(baseMergedKey);
          if (cachedBase) {
            mergedResults.delete(baseMergedKey);
            mergedResults.set(baseMergedKey, cachedBase);
            mergedResults.set(mergedKey, cachedBase);
            return cachedBase;
          }
        }
        const settledResidual = await (residualPromise ?? readResidualSafe());
        if (!settledResidual.ok) {
          throw settledResidual.error;
        }
        const residualPart = settledResidual.value;
        assertSharedActive();
        const mergeStart = telemetry ? perfNow() : 0;
        const rawDecodedParts = decodedParts as Rollup[];
        const summarySpans = plan.files.map((use) => (use.covers.length ? use.covers : [use.file]));
        const patchedParts = rawDecodedParts.slice();
        const pendingGaps: MissingGroupGap[] = [];
        if (fillMissingGroups && residual?.forKeys && rawDecodedParts.length > 0) {
          const targetKeys = new Set<string>();
          if (fillMissingGroups instanceof Set) {
            for (const key of fillMissingGroups) targetKeys.add(key);
          } else {
            const keySources =
              fillMissingGroups === "summary-disagreement"
                ? rawDecodedParts
                : [...rawDecodedParts, ...(residualPart ? [residualPart] : [])];
            for (const part of keySources) {
              for (const key of part.present ?? []) {
                if (residual.keys.has(key)) targetKeys.add(key);
              }
            }
          }
          const rawPool = [...activeRaw.values()];
          type PatchGroup = {
            keys: string[];
            keySet: Set<string>;
            targets: Array<{ index: number; intervals: TimeInterval[] }>;
          };
          const patchGroups = new Map<string, PatchGroup>();
          for (let i = 0; i < rawDecodedParts.length; i++) {
            const missingKeys = patchableMissingKeys(rawDecodedParts[i], targetKeys, residual);
            if (!missingKeys.length) continue;
            const partIntervals = spanIntervals(summarySpans[i], fromMs, toMs);
            if (!partIntervals.length) continue;
            if (!intervalsCoveredByRaw(partIntervals, rawPool)) {
              pendingGaps.push({ intervals: partIntervals, keys: missingKeys });
              continue;
            }
            const groupId = missingKeys.join("\0");
            let group = patchGroups.get(groupId);
            if (!group) {
              group = { keys: missingKeys, keySet: new Set(missingKeys), targets: [] };
              patchGroups.set(groupId, group);
            }
            group.targets.push({ index: i, intervals: partIntervals });
          }
          type ActivePatchGroup = {
            group: PatchGroup;
            partialResidual: RollupResidual;
            accumulators: Map<string, ReturnType<RollupResidual["accumulate"]>>;
          };
          const activeGroups: ActivePatchGroup[] = [];
          const filePlans = new Map<string, PatchGroupFilePlan>();
          for (const group of patchGroups.values()) {
            const partialResidual = residual.forKeys(group.keySet);
            if (!partialResidual || partialResidual.keys.size === 0) continue;
            const rawByKey = new Map<string, ManifestFile>();
            const clippedByFile = new Map<string, TimeInterval[]>();
            const targetIntervalsByFile = new Map<string, Map<string, TimeInterval>>();
            for (const target of group.targets) {
              for (const iv of target.intervals) {
                const ivKey = `${iv.startMs}:${iv.endMs}`;
                for (const file of filesOverlapping(rawPool, iv.startMs, iv.endMs)) {
                  rawByKey.set(file.key, file);
                  const fStart = Date.parse(file.start);
                  const fEnd = Date.parse(file.end);
                  const startMs = Number.isFinite(fStart) ? Math.max(iv.startMs, fStart) : iv.startMs;
                  const endMs = Number.isFinite(fEnd) ? Math.min(iv.endMs, fEnd) : iv.endMs;
                  if (endMs <= startMs) continue;
                  const clipped = clippedByFile.get(file.key) ?? [];
                  clipped.push({ startMs, endMs });
                  clippedByFile.set(file.key, clipped);
                  let targetMap = targetIntervalsByFile.get(file.key);
                  if (!targetMap) {
                    targetMap = new Map();
                    targetIntervalsByFile.set(file.key, targetMap);
                  }
                  if (!targetMap.has(ivKey)) targetMap.set(ivKey, iv);
                }
              }
            }
            const gapRawFiles = [...rawByKey.values()];
            const gapBytes = gapRawFiles.reduce((sum, file) => sum + (file.size >= 0 ? file.size : Infinity), 0);
            const patchByteLimit = partialResidual.patchMaxBytes ?? partialResidual.maxBytes;
            if (!gapRawFiles.length || gapBytes > patchByteLimit) continue;
            const groupIndex = activeGroups.length;
            activeGroups.push({ group, partialResidual, accumulators: new Map() });
            for (const file of gapRawFiles) {
              const clipped = clippedByFile.get(file.key);
              const targetMap = targetIntervalsByFile.get(file.key);
              if (!clipped?.length || !targetMap?.size) continue;
              let planEntry = filePlans.get(file.key);
              if (!planEntry) {
                planEntry = { file, unionKeys: new Set(), groupIndices: new Set(), intervals: [], entries: [] };
                filePlans.set(file.key, planEntry);
              }
              for (const key of partialResidual.keys) planEntry.unionKeys.add(key);
              planEntry.groupIndices.add(groupIndex);
              planEntry.intervals.push(...clipped);
              for (const [ivKey, interval] of targetMap) {
                planEntry.entries.push({ groupIndex, ivKey, interval });
              }
            }
          }
          if (filePlans.size > 0) {
            await readPatchGroupFiles(
              source,
              residual,
              activeGroups,
              [...filePlans.values()],
              sharedSignal,
              assertSharedActive,
              telemetry,
            );
          }
          assertSharedActive();
          const patchMergeStart = telemetry ? perfNow() : 0;
          for (const active of activeGroups) {
            const byInterval = new Map<string, Rollup>();
            for (const [ivKey, acc] of active.accumulators) {
              byInterval.set(ivKey, markCacheClassified(acc.finish()));
            }
            for (const target of active.group.targets) {
              const ivRollups: Rollup[] = [];
              for (const iv of target.intervals) {
                const r = byInterval.get(`${iv.startMs}:${iv.endMs}`);
                if (r) ivRollups.push(r);
              }
              const patch = ivRollups.length === 0
                ? markCacheClassified(active.partialResidual.accumulate(target.intervals[0].startMs, target.intervals[0].endMs).finish())
                : ivRollups.length === 1
                  ? ivRollups[0]
                  : mergeRollups(ivRollups, active.partialResidual.keys);
              patchedParts[target.index] = overlayPartKeys(rawDecodedParts[target.index], patch, active.partialResidual.keys);
            }
          }
          if (telemetry) telemetry.mergeMs += perfNow() - patchMergeStart;
          if (pendingGaps.length > 0) {
            onMissingGroupGaps?.(pendingGaps);
          }
        }
        const parts = [...patchedParts, ...(residualPart ? [residualPart] : [])];
        const spans = [
          ...summarySpans,
          ...(residualPart ? [plan.residual!] : []),
        ];
        const merged = mergeRollups(parts, residual?.keys);
        const seenKeys = new Set<string>();
        for (const part of parts) {
          for (const key of part.present ?? []) {
            if (!residual || residual.keys.has(key)) seenKeys.add(key);
          }
        }
        const missingRanges = new Map<string, { startMs: number; endMs: number }>();
        for (const key of seenKeys) {
          if (merged.present && Set.prototype.has.call(merged.present, key)) continue;
          let startMs = Infinity;
          let endMs = -Infinity;
          for (let i = 0; i < parts.length; i++) {
            const present = parts[i].present;
            if (present && Set.prototype.has.call(present, key)) continue;
            for (const f of spans[i]) {
              startMs = Math.min(startMs, Date.parse(f.start));
              endMs = Math.max(endMs, Date.parse(f.end));
            }
          }
          if (startMs < endMs) missingRanges.set(key, { startMs, endMs });
        }
        const result: RollupResult = {
          rollup: merged,
          dataFromMs: plan.dataFromMs,
          dataThroughMs: plan.dataThroughMs,
          missingRanges,
        };
        if (telemetry) telemetry.mergeMs += perfNow() - mergeStart;
        if (callRollupEpoch === rollupEpoch && !sharedSignal.aborted && pendingGaps.length === 0) {
          mergedResults.set(baseMergedKey, result);
          if (mergedKey !== baseMergedKey) mergedResults.set(mergedKey, result);
          while (mergedResults.size > MERGED_LIMIT) {
            mergedResults.delete(mergedResults.keys().next().value!);
          }
        }
        return result;
      };
      const pending = execute().finally(() => {
        activeRollupControllers.delete(sharedController);
        if (inflightMerged.get(inflightKey) === pending) {
          inflightMerged.delete(inflightKey);
        }
      });
      rejectedByMerged.set(pending, summaryFirstRejected);
      if (callRollupEpoch === rollupEpoch && !sharedSignal.aborted) {
        inflightMerged.set(inflightKey, pending);
      }
      const result = await raceAbort(pending);
      if (shouldReplan) {
        if (telemetry) telemetry.replanCount += 1;
        const totalRejected = missingInPass.length + rejectedInPass.length;
        if (totalRejected > 0) {
          console.warn(
            `fla: rollup replan acceptPartId=${acceptPartId ?? "none"} count=${totalRejected} reasons=${formatCountMap(passRejectedReasons)} kinds=${formatCountMap(passRejectedKinds)}`,
          );
        }
        for (const key of missingInPass) {
          missing.add(key);
        }
        for (const key of rejectedInPass) {
          missing.add(key);
        }
        if (allowRawRecovery) {
          const remainingSummaries = summaries.files.filter((file) => !missing.has(file.key));
          const needed: TimeInterval[] = [...planBundleCoverage(remainingSummaries, fromMs, toMs).uncovered];
          for (const key of [...missingInPass, ...rejectedInPass]) {
            const file = summaryByKey.get(key);
            if (!file || isDayBundle(file) || isHourBundle(file)) continue;
            const s = Date.parse(file.start);
            const e = Date.parse(file.end);
            if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
            const startMs = Math.max(fromMs, s);
            const endMs = Math.min(toMs, e);
            if (endMs > startMs) needed.push({ startMs, endMs });
          }
          const toFetch = subtractTimeIntervals(needed, fetchedIntervals);
          if (toFetch.length > 0) {
            const fetched = await fetchRawIntervals(source.fetchJson, toFetch, signal);
            assertRollupActive();
            if (fetched === null) return null;
            for (const file of filesOverlapping(fetched.files, fromMs, toMs)) activeRaw.set(file.key, file);
            fetchedIntervals = mergeTimeIntervals([...fetchedIntervals, ...toFetch]);
          }
        }
        continue;
      }
      if (result === null && summaryFirstRejected.length > 0) {
        onRejected?.(summaryFirstRejected);
      }
      return result;
    }
  } finally {
    if (onTelemetry && telemetry && !signal.aborted) {
      onTelemetry(snapshotTelemetry(telemetry));
    }
  }
}

type PatchGroupFilePlan = {
  file: ManifestFile;
  unionKeys: Set<string>;
  groupIndices: Set<number>;
  intervals: TimeInterval[];
  entries: Array<{ groupIndex: number; ivKey: string; interval: TimeInterval }>;
};

async function readPatchGroupFiles(
  source: RollupSource,
  residual: RollupResidual,
  activeGroups: readonly {
    partialResidual: RollupResidual;
    accumulators: Map<string, ReturnType<RollupResidual["accumulate"]>>;
  }[],
  filePlans: readonly PatchGroupFilePlan[],
  signal: AbortSignal,
  assertActive: () => void,
  telemetry?: RollupTelemetryCollector,
): Promise<void> {
  let added = Promise.resolve();
  let hasDecodeError = false;
  let firstDecodeError: unknown;
  let next = 0;
  const worker = async () => {
    let prevAdd: Promise<void> = Promise.resolve();
    while (next < filePlans.length) {
      const plan = filePlans[next++];
      assertActive();
      const { file } = plan;
      const mergedIntervals = mergeTimeIntervals(plan.intervals);
      if (mergedIntervals.length === 0) continue;
      const fileResidual =
        plan.groupIndices.size === 1
          ? activeGroups[[...plan.groupIndices][0]].partialResidual
          : residual.forKeys?.(plan.unionKeys) ?? null;
      if (!fileResidual) continue;
      const readerOptions = fileResidual.preferRanges ? { preferRanges: true } : undefined;
      let bytes: ArrayBuffer | null = null;
      const fetchStart = telemetry ? perfNow() : 0;
      try {
        if (source.fetchRange && file.size > 0) {
          const project = projectedReader(
            source,
            fileResidual.columns,
            signal,
            {
              fromMs: mergedIntervals[0].startMs,
              toMs: mergedIntervals[mergedIntervals.length - 1].endMs,
              intervals: mergedIntervals,
            },
            "request",
            readerOptions,
          );
          const projected = await project(file);
          if (projected.empty) continue;
          bytes = (await projected.read()).bytes;
        } else {
          bytes = (
            await fetchLanes.run(
              rawLaneForBytes(file.size),
              () => {
                assertActive();
                const lane = rawLaneForBytes(file.size);
                return source.fetchFile(file.key, signal, {
                  priority: lane === "large" ? "low" : undefined,
                  identity: wholeFileIdentity(source.cacheScope, file),
                  expectedEtag: file.etag,
                });
              },
              signal,
            )
          ).bytes;
        }
      } finally {
        if (telemetry) recordInterval(telemetry.fetchIntervals, fetchStart, perfNow());
      }
      assertActive();
      await prevAdd;
      if (hasDecodeError) throw firstDecodeError;
      // Decoding one file at a time bounds the decoded columns held at once.
      const add = added.then(async () => {
        if (hasDecodeError) return;
        assertActive();
        const decodeStart = telemetry ? perfNow() : 0;
        try {
          for (const entry of plan.entries) {
            const active = activeGroups[entry.groupIndex];
            let acc = active.accumulators.get(entry.ivKey);
            if (!acc) {
              acc = active.partialResidual.accumulate(entry.interval.startMs, entry.interval.endMs);
              active.accumulators.set(entry.ivKey, acc);
            }
            await acc.add(bytes!);
          }
        } finally {
          if (telemetry) telemetry.decodeMs += perfNow() - decodeStart;
        }
      }).catch((err) => {
        if (!hasDecodeError) {
          hasDecodeError = true;
          firstDecodeError = err;
        }
      });
      added = add;
      prevAdd = add;
      assertActive();
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(RESIDUAL_READ_CONCURRENCY, filePlans.length) }, worker),
  );
  await added;
  assertActive();
  if (hasDecodeError) throw firstDecodeError;
}

/**
 * Reads residual raw files as projections of `residual.columns` (row groups
 * outside the range left out, the projection kept as a derived file), or
 * whole without range reads, and rolls up their rows in the range.
 */
async function readResidual(
  source: RollupSource,
  residual: RollupResidual,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal: AbortSignal,
  assertActive: () => void,
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
  telemetry?: RollupTelemetryCollector,
): Promise<Rollup> {
  const { merged } = await readResidualIntervals(
    source,
    residual,
    files,
    fromMs,
    toMs,
    signal,
    assertActive,
    residualWindows,
    telemetry,
  );
  return merged;
}

async function readResidualIntervals(
  source: RollupSource,
  residual: RollupResidual,
  files: readonly ManifestFile[],
  fromMs: number,
  toMs: number,
  signal: AbortSignal,
  assertActive: () => void,
  residualWindows?: ReadonlyMap<string, readonly TimeInterval[]>,
  telemetry?: RollupTelemetryCollector,
): Promise<{ merged: Rollup; byInterval: Map<string, Rollup> }> {
  const readerOptions = residual.preferRanges ? { preferRanges: true } : undefined;
  const wholeProject = !residualWindows && source.fetchRange
    ? projectedReader(source, residual.columns, signal, { fromMs, toMs }, "request", readerOptions)
    : null;
  const wholeInto = residualWindows ? null : residual.accumulate(fromMs, toMs);
  const accumulators = residualWindows
    ? new Map<string, ReturnType<RollupResidual["accumulate"]>>()
    : null;
  let added = Promise.resolve();
  let hasDecodeError = false;
  let firstDecodeError: unknown;
  let next = 0;
  const worker = async () => {
    let prevAdd: Promise<void> = Promise.resolve();
    while (next < files.length) {
      const file = files[next++];
      assertActive();
      const intervals = residualWindows
        ? (residualWindows.get(file.key) ?? [{ startMs: fromMs, endMs: toMs }])
        : [{ startMs: fromMs, endMs: toMs }];
      if (intervals.length === 0) continue;
      let bytes: ArrayBuffer | null = null;
      const fetchStart = telemetry ? perfNow() : 0;
      try {
        if (source.fetchRange && file.size > 0) {
          const project = wholeProject ?? projectedReader(source, residual.columns, signal, {
            fromMs: intervals[0].startMs,
            toMs: intervals[intervals.length - 1].endMs,
            intervals,
          }, "request", readerOptions);
          const projected = await project(file);
          if (projected.empty) continue;
          bytes = (await projected.read()).bytes;
        } else {
          bytes = (
            await fetchLanes.run(
              rawLaneForBytes(file.size),
              () => {
                assertActive();
                const lane = rawLaneForBytes(file.size);
                return source.fetchFile(
                  file.key,
                  signal,
                  {
                    priority: lane === "large" ? "low" : undefined,
                    identity: wholeFileIdentity(source.cacheScope, file),
                    expectedEtag: file.etag,
                  },
                );
              },
              signal,
            )
          ).bytes;
        }
      } finally {
        if (telemetry) recordInterval(telemetry.fetchIntervals, fetchStart, perfNow());
      }
      assertActive();
      await prevAdd;
      if (hasDecodeError) throw firstDecodeError;
      // Decoding one file at a time bounds the decoded columns held at once.
      const add = added.then(async () => {
        if (hasDecodeError) return;
        assertActive();
        const decodeStart = telemetry ? perfNow() : 0;
        try {
          if (wholeInto) {
            await wholeInto.add(bytes!);
            return;
          }
          for (const iv of intervals) {
            const ivKey = `${iv.startMs}:${iv.endMs}`;
            let acc = accumulators!.get(ivKey);
            if (!acc) {
              acc = residual.accumulate(iv.startMs, iv.endMs);
              accumulators!.set(ivKey, acc);
            }
            await acc.add(bytes!);
          }
        } finally {
          if (telemetry) telemetry.decodeMs += perfNow() - decodeStart;
        }
      }).catch((err) => {
        if (!hasDecodeError) {
          hasDecodeError = true;
          firstDecodeError = err;
        }
      });
      added = add;
      prevAdd = add;
      assertActive();
    }
  };
  await Promise.all(
    Array.from(
      { length: Math.min(RESIDUAL_READ_CONCURRENCY, files.length) },
      worker,
    ),
  );
  await added;
  assertActive();
  if (hasDecodeError) throw firstDecodeError;
  const mergeStart = telemetry ? perfNow() : 0;
  try {
    if (wholeInto) {
      const merged = markCacheClassified(wholeInto.finish());
      return { merged, byInterval: new Map([[`${fromMs}:${toMs}`, merged]]) };
    }
    if (accumulators!.size === 0) {
      const merged = markCacheClassified(residual.accumulate(fromMs, toMs).finish());
      return { merged, byInterval: new Map() };
    }
    const byInterval = new Map<string, Rollup>();
    for (const [ivKey, acc] of accumulators!) {
      byInterval.set(ivKey, markCacheClassified(acc.finish()));
    }
    const built = [...byInterval.values()];
    return {
      merged: markCacheClassified(built.length === 1 ? built[0] : mergeRollups(built, residual.keys)),
      byInterval,
    };
  } finally {
    if (telemetry) telemetry.mergeMs += perfNow() - mergeStart;
  }
}

/**
 * Residual rollups classify every raw row with the shared classifier, so each of their
 * sums counts all its requests as classified, as a current summary row does.
 */
export function markCacheClassified(rollup: Rollup): Rollup {
  const mark = (sums: { requests: number; cacheV2Requests: number }) => {
    sums.cacheV2Requests = sums.requests;
  };
  const markKeyed = (map: Map<string, Map<string, Map<number, RollupAgg>>> | undefined) => {
    for (const values of map?.values() ?? []) for (const buckets of values.values()) for (const agg of buckets.values()) mark(agg);
  };
  for (const values of rollup.dims.values()) for (const agg of values.values()) mark(agg);
  markKeyed(rollup.series);
  markKeyed(rollup.series1);
  markKeyed(rollup.filteredSeries);
  for (const fields of rollup.groups?.values() ?? []) for (const values of fields.values()) for (const agg of values.values()) mark(agg);
  for (const values of rollup.value?.values() ?? []) for (const days of values.values()) for (const sums of days.values()) mark(sums);
  for (const values of rollup.filteredValue?.values() ?? []) for (const buckets of values.values()) for (const sums of buckets.values()) mark(sums);
  for (const values of rollup.filteredNet?.values() ?? []) for (const agg of values.values()) mark(agg);
  markKeyed(rollup.filteredNetSeries);
  for (const values of rollup.filteredOrigin?.values() ?? []) for (const agg of values.values()) mark(agg);
  markKeyed(rollup.filteredOriginSeries);
  for (const values of rollup.filteredPerf?.values() ?? []) for (const agg of values.values()) mark(agg);
  for (const wf of rollup.filteredPerfWaterfall?.values() ?? []) mark(wf);
  for (const buckets of rollup.filteredPerfSeries?.values() ?? []) for (const wf of buckets.values()) mark(wf);
  if (rollup.overview) mark(rollup.overview);
  if (rollup.waterfall) mark(rollup.waterfall);
  return rollup;
}
