import { GENERATED_VIRTUAL_CSV_COLUMNS } from "../../generated/catalogMeta.generated";
import { BOT_UA_CLASSIFY_LIMIT } from "../bots/classify";
import { fetchLanes, rawLaneForBytes } from "../fetch-lanes";
import { isCatalogHeadBehindError } from "../manifest-error";
import { SourceCoverageError, sourceFieldsFromRow } from "../source-coverage";
import { cacheOutcome } from "../cache-state";
import { isCdnHit } from "./cdn-cache";
import {
  FIELD_DUCKDB_TYPES,
  getDuckDBEngine,
  type DuckDBLease,
  type ParquetAccess,
} from "./duckdb";
import {
  fetchManifest,
  filesOverlapping,
  IncompleteManifestError,
  type FetchJson,
  type Manifest,
  type ManifestFile,
} from "./manifest";
import {
  compileFilters,
  createFieldFilterMatcher,
  isEdgeValue,
  isExcludeFilterMode,
  type DashboardFilter,
  type Matcher,
  type RowFilter,
} from "./filters";
import type { FilteredFileResult } from "./filtered-cache";
import { Hll } from "./hll";
import { readColumns } from "./parquet";
import { wholeReadLimits, type ParquetQuerySchema } from "./parquet-projection";
import { dashboardScanColumns, projectedReader, wholeFileIdentity, type ProjectionSource } from "./projected-read";
import { canonicalSampleProb } from "./sampling";
import {
  CARD_FIELDS,
  capCompactWindowFanout,
  countsEqual,
  customFieldsKey,
  integerScalar,
  isDayCompactKey,
  isHourCompactKey,
  normalizeDashboardValue,
  groupByCovers,
  planCoarsestFirst,
  planCompactsFromWindows,
  planFilteredSummaries,
  PIVOT_FIELDS,
  SLICE_COLUMNS,
  SLICE_GROUPS,
  SUMMARY_COLUMNS,
  summaryValue,
  type CardField,
  type CustomField,
  type DecodedSummary,
  type SummaryUse,
} from "./summaries";
import {
  clearRollupQueryCache,
  fetchRawIntervals,
  fetchSummaryFirstManifest,
  hasCachedSummaryRollup,
  mergeTimeIntervals,
  planBundleCoverage,
  planSummaryFirstRollup,
  readDashboardSummaryViaRollup,
  subtractTimeIntervals,
  type DashboardSummaryRejectReason,
  type TimeInterval,
} from "./rollup-query";
import { MissingCloudFileError } from "./file-errors";
import {
  defineSummarySpec,
  hasSummaryProjection,
  summaryProjectionLimits,
  type SummarySpec,
} from "./summary-projection";

export type Scalar = string | number | boolean;

/** The summary groups and columns `readDashboardSummaryViaRollup` reads. */
export const DASHBOARD_SUMMARY_SPEC = defineSummarySpec({
  groups: ["overview", "time_series", "field_totals", "all_fields", "dim_totals", "ins_source"],
  columns: [...SUMMARY_COLUMNS, "ip_sketch"],
  only: {
    ip_sketch: ["overview"],
    count: ["all_fields", "field_totals"],
    requests: ["overview", "time_series"],
    cache_state_v2_requests: ["overview", "time_series"],
    status_4xx: ["time_series"],
    status_5xx: ["time_series"],
    hits: ["time_series"],
    miss_requests: ["time_series"],
    cache_total: ["time_series"],
    resp_bytes_sum: ["time_series"],
  },
  wholeBelowBytes: 512 * 1024,
});

/** `DASHBOARD_SUMMARY_SPEC` plus the pivot slices that answer filtered runs. */
export const DASHBOARD_FILTERED_SUMMARY_SPEC = defineSummarySpec({
  groups: [...DASHBOARD_SUMMARY_SPEC.groups, ...SLICE_GROUPS],
  columns: [...SUMMARY_COLUMNS, ...SLICE_COLUMNS, "ip_sketch"],
  only: {
    ip_sketch: ["overview", "slice_overview"],
    count: ["all_fields", "field_totals", "pivot_totals", "slice_totals", "slice_fields"],
    requests: ["overview", "time_series", "slice_ts"],
    cache_state_v2_requests: ["overview", "time_series", "slice_ts"],
    status_4xx: ["time_series", "slice_ts"],
    status_5xx: ["time_series", "slice_ts"],
    hits: ["time_series", "slice_ts"],
    miss_requests: ["time_series", "slice_ts"],
    cache_total: ["time_series", "slice_ts"],
    resp_bytes_sum: ["time_series", "slice_ts"],
    pivot: SLICE_GROUPS,
    pivot_value: SLICE_GROUPS,
  },
  wholeBelowBytes: 512 * 1024,
});

const UNBUNDLED_SUMMARY_PROJECTION_BYTES = 512 * 1024;
const isUnbundledSummaryFile = (key: string) =>
  !key.includes("/day_bundle=") && !(key.includes("/hour_bundle=") && !key.includes("/open_bundle="));
const summarySpecForCount = (spec: SummarySpec, unbundledCount: number): SummarySpec => {
  if (unbundledCount <= 8) return spec;
  const cap = Math.min(summaryProjectionLimits.wholeBelowBytes, UNBUNDLED_SUMMARY_PROJECTION_BYTES);
  if (spec.wholeBelowBytes !== undefined && spec.wholeBelowBytes <= cap) return spec;
  if (spec.wholeBelowBytes === undefined && cap === summaryProjectionLimits.wholeBelowBytes) return spec;
  return { ...spec, wholeBelowBytes: cap };
};

export type MinuteBucket = {
  t: number;
  requests: number;
  bytes: number;
  s4xx: number;
  s5xx: number;
  hits: number;
  misses: number;
  cacheRows: number;
  /** Requests whose `hits`/`misses` came from summary rows an older producer counted: present only when above 0. */
  cacheUnknown?: number;
};

export type CardResult = {
  /** Rows with a non-null value; 0 means the column is absent or all null. */
  total: number;
  distinct: number;
  top: { value: Scalar; count: number }[];
  topNLimit?: number;
  topNCutoffCount?: number | null;
  topNTieCount?: number;
  topNOrder?: "count_desc_value_asc";
  /** Every value, kept only for the country card that feeds the map. */
  all?: { value: Scalar; count: number }[];
  /** The top values past `top`, kept only for user agents to classify bots. */
  ranked?: { value: Scalar; count: number }[];
  /**
   * Some source summary kept only its top values for this field: `total` is
   * exact, but `top` counts are lower bounds and `distinct` is an estimate.
   */
  approximate?: boolean;
  /**
   * With `approximate`: non-null rows whose values fell outside every kept
   * list. No shown count is low by more than this.
   */
  unattributed?: number;
  /** With `approximate`: `distinct` is an HLL estimate, not a lower bound. */
  distinctEstimated?: boolean;
};

function topNMetadata(counts: ReadonlyMap<Scalar, number>, top: CardResult["top"]) {
  const cutoff = top.length > 0 ? top[top.length - 1].count : null;
  return {
    topNLimit: TOP_N,
    topNCutoffCount: cutoff,
    topNTieCount: cutoff === null ? 0 : [...counts.values()].filter((count) => count === cutoff).length,
    topNOrder: "count_desc_value_asc" as const,
  };
}

export type SummaryRejectionReason =
  | DashboardSummaryRejectReason
  | "missing_fields"
  | "source_coverage"
  | "truncated_fields"
  | "read_error"
  | "missing_file"
  | "supplement_error"
  | "supplement_mismatch";

export type FetchStats = {
  listed: number;
  fetched: number;
  cached: number;
  cdnHits: number;
  rows: number;
  bytes: number;
  elapsedMs: number;
  /** Selective HTTP/OPFS scan rows and bytes are not measured; counters are partial. */
  selectiveIOUnmeasured?: boolean;
  /** Set when the run could use summaries: where their listing came from, or why it was not used. */
  summaryListing?: "inline" | "listed" | "incomplete" | "failed";
  /** Summary files planned in place of raw windows. */
  summaryFiles?: number;
  /** Exact rejection counts when `readSummary` falls back from summaries to raw files. */
  summaryRejections?: Partial<Record<SummaryRejectionReason, number>>;
};

export type DashboardResult = {
  from: string;
  to: string;
  totalRequests: number;
  hasBytes: boolean;
  buckets: MinuteBucket[];
  cards: Record<string, CardResult>;
  sampling?: { weighted: true; min_sample_prob: number };
  stats: FetchStats;
};

export type FileRollupData = {
  minTs: number;
  maxTs: number;
  totalRequests: number;
  minSampleProb?: number;
  hasBytes: boolean;
  buckets: MinuteBucket[];
  counts: Record<string, [Scalar, number][]>;
  nonNull: Record<string, number>;
  sourceFields?: string[];
};

export type FileRollup = FileRollupData & {
  version: 1;
  key: string;
  rawRows: number;
  byteLength: number;
  edgeRollup?: FileRollupData;
};

/** Aggregates computed elsewhere (DuckDB) for one field. */
export type FieldAggregate = {
  nonNull: number;
  distinct: number;
  entries: [Scalar, number][];
  /** False when `entries` holds only the top values plus ties. */
  complete: boolean;
  approximate?: boolean;
};

export type PartialAggregates = {
  totalRequests: number;
  minTs: number;
  maxTs: number;
  buckets: MinuteBucket[];
  fields: Record<string, FieldAggregate>;
};

export type FileSource = {
  fetchJson: FetchJson;
  openParquet?: (
    file: ManifestFile,
    signal?: AbortSignal,
    variant?: string,
  ) => Promise<import("./duckdb").ParquetAccess>;
  persistFile?: (
    file: ManifestFile,
    signal?: AbortSignal,
    variant?: string,
  ) => Promise<void | { downloaded: boolean }>;
  /** Presence hint only; openParquet must revalidate before pinning the file. */
  hasPersistentFile?: (
    file: ManifestFile,
    signal?: AbortSignal,
    variant?: string,
  ) => Promise<boolean>;
  /**
   * With `transfer`, the caller takes ownership of `bytes` (it may be
   * detached by a transfer), so the source must not keep it in memory.
   * `identity` distinguishes manifest revisions without changing the fetch URL.
   */
  fetchFile: (
    key: string,
    signal?: AbortSignal,
    mode?: {
      transfer?: boolean;
      identity?: string;
      expectedEtag?: string;
      priority?: RequestPriority;
    },
  ) => Promise<{ bytes: ArrayBuffer; cached: boolean; cdn?: string | null }>;
  /**
   * Bytes `[start, end)` of an immutable file, uncached. `priority` hints the
   * browser to order it against reads in other realms (see `fetchLanes`).
   */
  fetchRange?: (
    file: ManifestFile,
    start: number,
    end: number,
    signal?: AbortSignal,
    priority?: RequestPriority,
  ) => Promise<ArrayBuffer>;
  /** Whether `fetchFile` can serve the bytes without a network request. */
  hasFile?: (key: string, mode?: { identity?: string; expectedEtag?: string }) => Promise<boolean>;
  /** `variant` names the custom fields the rollup also counts (`customFieldsKey`). */
  readRollup?: (key: string, variant?: string) => Promise<FileRollup | null>;
  writeRollup?: (
    key: string,
    rollup: FileRollup,
    variant?: string,
  ) => Promise<void>;
  /**
   * One file's whole-file aggregates under one filtered query. `id` names the
   * file's immutable identity and the query (`filteredResultId`).
   */
  readFilteredResult?: (id: string) => Promise<FilteredFileResult | null>;
  writeFilteredResult?: (
    id: string,
    result: FilteredFileResult,
  ) => Promise<void>;
  clearMemoryCache?: () => void;
  pruneCache?: (
    manifest: Manifest,
    fromMs: number,
    toMs: number,
  ) => Promise<void>;
  beacon?: (body: Record<string, number>) => Promise<void>;
  cacheScope?: string;
};

/**
 * Work left in a run. `cached` files were answered from stored summaries;
 * `toFetch` must be downloaded and `toDecode` are decoded from local bytes.
 * `done` counts finished files out of `toFetch + toDecode`.
 */
export type RunProgress = {
  phase?: "cache" | "files" | "aggregate";
  cached: number;
  toFetch: number;
  toDecode: number;
  done: number;
  /** Bytes fetched over the network so far. */
  downloadedBytes: number;
  /** File bytes answered from the browser cache, cached rollups or memory. */
  cachedBytes: number;
  /** Files DuckDB read with HTTP range requests; their bytes are in neither total. */
  rangedFiles?: number;
};

export type EngineOptions = {
  from: string;
  to: string;
  serviceId?: string;
  filters?: DashboardFilter[];
  edgeOnly?: boolean;
  manifest?: Manifest;
  signal?: AbortSignal;
  onProgress?: (progress: RunProgress) => void;
  concurrency?: number;
  now?: () => number;
  wallNow?: () => number;
  /** Omitted counts every built-in card; an empty list counts none. */
  builtinFields?: readonly string[];
  /** Custom card fields counted next to the selected built-ins. */
  customFields?: readonly CustomField[];
  /** Custom fields only filters name: read to filter, never counted as cards. */
  filterFields?: readonly CustomField[];
};

function columnFields(options: EngineOptions): CustomField[] {
  const cards = options.customFields ?? [];
  const ids = new Set(cards.map((field) => field.id));
  return [
    ...cards,
    ...(options.filterFields ?? []).filter((field) => !ids.has(field.id)),
  ];
}

// /api/file is latency-bound (~0.55 s per file whatever the width); live
// probes halved wall time from 8 to 16 lanes, and 32 added little. The edge
// allows 100 HTTP/2 streams, so this is a tuning choice, not a browser cap.
const FETCH_CONCURRENCY = 24;
const EDGE_PRUNE_MIN_SPAN_MS = 10 * 60_000;
// Cache probes read local storage only, so they run wider than network lanes.
const CACHE_PROBE_CONCURRENCY = 64;
// One coalesced selective query registers every file it reads in DuckDB memory.
const SELECTIVE_BATCH_FILES = 16;
const SELECTIVE_BATCH_BYTES = 16 * 1024 * 1024;

/** Starts each read once, at most `lanes` at a time, so results can be consumed in order. */
function prefetcher<T>(lanes: number, read: (key: string) => Promise<T>) {
  let active = 0;
  const waiting: (() => void)[] = [];
  const started = new Map<string, Promise<T>>();
  return (key: string): Promise<T> => {
    let pending = started.get(key);
    if (!pending) {
      pending = (async () => {
        if (active < lanes) active++;
        else await new Promise<void>((resolve) => waiting.push(resolve));
        try {
          return await read(key);
        } finally {
          const next = waiting.shift();
          if (next) next();
          else active--;
        }
      })();
      // Awaited later, or never once an earlier failure decides the group.
      pending.catch(() => {});
      started.set(key, pending);
    }
    return pending;
  };
}
// Larger files keep DuckDB's HTTP ranges; whole reads hold their bytes from
// fetch until their query settles, within an in-flight budget per run.
const WHOLE_READ_MAX_BYTES = 64 * 1024 * 1024;
const WHOLE_READ_INFLIGHT_BYTES = 160 * 1024 * 1024;

export type SearchFieldOptions = {
  from: string;
  to: string;
  column: CardField;
  query: string;
  filters?: DashboardFilter[];
  edgeOnly?: boolean;
  manifest?: Manifest;
  limit?: number;
  signal?: AbortSignal;
  concurrency?: number;
  now?: () => number;
  customFields?: readonly CustomField[];
  serviceId?: string;
};

export const MINUTE_MS = 60_000;
const TOP_N = 10;
/** The country card keeps every value for the map. */
const ALL_VALUES_FIELD = "country";
/** Fields whose top values past `TOP_N` feed another card. */
const RANKED_FIELDS: Readonly<Record<string, number>> = {
  ua: BOT_UA_CLASSIFY_LIMIT,
};
const NUMERIC_COLLATOR = new Intl.Collator(undefined, { numeric: true });
const BASE_COLUMNS = ["timestamp", "status", "cache", "resp_bytes", "sample_prob"];
/** Shorter ranges read raw Parquet, whose rollups answer them exactly. */
const SUMMARY_MIN_RANGE_MS = 3_600_000;

function compareScalars(a: Scalar, b: Scalar): number {
  return NUMERIC_COLLATOR.compare(String(a), String(b));
}

function topEntries(
  counts: ReadonlyMap<Scalar, number>,
  limit: number,
): { value: Scalar; count: number }[] {
  if (counts.size === 0 || limit <= 0) return [];
  if (counts.size <= limit) {
    return [...counts]
      .sort((a, b) => b[1] - a[1] || compareScalars(a[0], b[0]))
      .map(([value, count]) => ({ value, count }));
  }
  if (limit > TOP_N) {
    const heap: { value: Scalar; count: number; order: number }[] = [];
    const compare = (a: (typeof heap)[number], b: (typeof heap)[number]) =>
      a.count - b.count ||
      compareScalars(b.value, a.value) ||
      b.order - a.order;
    let order = 0;
    for (const [value, count] of counts) {
      const entry = { value, count, order: order++ };
      if (heap.length < limit) {
        heap.push(entry);
        let child = heap.length - 1;
        while (child > 0) {
          const parent = (child - 1) >> 1;
          if (compare(heap[parent], heap[child]) <= 0) break;
          const swap = heap[parent];
          heap[parent] = heap[child];
          heap[child] = swap;
          child = parent;
        }
      } else {
        if (compare(entry, heap[0]) <= 0) continue;
        heap[0] = entry;
        let parent = 0;
        while (parent * 2 + 1 < heap.length) {
          let child = parent * 2 + 1;
          if (
            child + 1 < heap.length &&
            compare(heap[child + 1], heap[child]) < 0
          ) {
            child++;
          }
          if (compare(heap[parent], heap[child]) <= 0) break;
          const swap = heap[parent];
          heap[parent] = heap[child];
          heap[child] = swap;
          parent = child;
        }
      }
    }
    return heap
      .sort((a, b) => compare(b, a))
      .map(({ value, count }) => ({ value, count }));
  }
  const top: { value: Scalar; count: number }[] = [];
  for (const [value, count] of counts) {
    if (top.length === limit) {
      const worst = top[limit - 1];
      if (count < worst.count) continue;
      if (count === worst.count && compareScalars(value, worst.value) >= 0) {
        continue;
      }
    }
    let idx = top.length < limit ? top.length : limit - 1;
    while (idx > 0) {
      const prev = top[idx - 1];
      if (
        count > prev.count ||
        (count === prev.count && compareScalars(value, prev.value) < 0)
      ) {
        top[idx] = prev;
        idx--;
      } else {
        break;
      }
    }
    top[idx] = { value, count };
  }
  return top;
}

function timestampMs(value: unknown): number | null {
  if (value instanceof Date) return value.getTime();
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    return Number.isNaN(parsed) ? null : parsed;
  }
  return null;
}

function toNumber(value: unknown): number | null {
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  return null;
}

function toScalar(value: unknown): Scalar | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "bigint") return integerScalar(value);
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isNaN(value) ? null : value;
  return String(value);
}

export class Aggregator {
  readonly buckets = new Map<number, MinuteBucket>();
  readonly counts = new Map<string, Map<Scalar, number>>();
  readonly nonNull = new Map<string, number>();
  private readonly topSummaries = new Map<string, FieldAggregate>();
  private readonly truncated = new Set<string>();
  private ipSketch: Hll | null = null;
  totalRequests = 0;
  minSampleProb = 1;
  hasBytes = false;
  minTs = Infinity;
  maxTs = -Infinity;
  private readonly fromMs: number;
  private readonly toMs: number;
  private readonly rowFilter: RowFilter | null;
  private readonly edgeOnly: boolean;
  private sourceFields: Set<string> | null = null;

  constructor(
    from: string | number,
    to: string | number,
    readonly fields: readonly string[] = CARD_FIELDS,
    filters: readonly DashboardFilter[] = [],
    edgeOnly = false,
  ) {
    this.rowFilter = compileFilters(filters);
    this.edgeOnly = edgeOnly;
    this.fromMs = typeof from === "number" ? from : Date.parse(from);
    this.toMs = typeof to === "number" ? to : Date.parse(to);
    for (const field of fields) {
      this.counts.set(field, new Map());
      this.nonNull.set(field, 0);
    }
  }

  add(
    rows: number,
    columns: Map<string, ArrayLike<unknown>>,
    alreadyFiltered = false,
  ): void {
    const timestamps = columns.get("timestamp");
    if (!timestamps) return;
    const status = columns.get("status");
    const cache = columns.get("cache");
    const bytes = columns.get("resp_bytes");
    const sampleProb = columns.get("sample_prob");
    const edgeCol =
      !alreadyFiltered && this.edgeOnly ? columns.get("edge") : undefined;
    if (bytes) this.hasBytes = true;
    const fieldColumns = this.fields.flatMap((field) => {
      const column = columns.get(field);
      if (column) {
        return [{ field, column, counts: this.counts.get(field)!, csvSplit: false, added: 0 }];
      }
      const backing = Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)
        ? columns.get(GENERATED_VIRTUAL_CSV_COLUMNS[field])
        : undefined;
      return backing
        ? [{ field, column: backing, counts: this.counts.get(field)!, csvSplit: true, added: 0 }]
        : [];
    });
    const filterColumns =
      !alreadyFiltered && this.rowFilter
        ? new Map(this.rowFilter.fields.map((f) => [f, columns.get(f)]))
        : null;
    let i = 0;
    const read = (field: string) => toScalar(filterColumns!.get(field)?.[i]);
    for (i = 0; i < rows; i++) {
      const ts = timestampMs(timestamps[i]);
      if (ts === null) continue;
      if (!alreadyFiltered) {
        if (ts < this.fromMs || ts >= this.toMs) continue;
        if (edgeCol && !isEdgeValue(edgeCol[i])) continue;
        if (this.rowFilter && !this.rowFilter.accepts(read)) continue;
      }
      if (ts < this.minTs) this.minTs = ts;
      if (ts > this.maxTs) this.maxTs = ts;
      const probability = canonicalSampleProb(toNumber(sampleProb?.[i]));
      const weight = 1 / probability;
      this.minSampleProb = Math.min(this.minSampleProb, probability);
      this.totalRequests += weight;
      const t = Math.floor(ts / MINUTE_MS) * MINUTE_MS;
      let bucket = this.buckets.get(t);
      if (!bucket) {
        bucket = {
          t,
          requests: 0,
          bytes: 0,
          s4xx: 0,
          s5xx: 0,
          hits: 0,
          misses: 0,
          cacheRows: 0,
        };
        this.buckets.set(t, bucket);
      }
      bucket.requests += weight;
      if (bytes) bucket.bytes += (toNumber(bytes[i]) ?? 0) * weight;
      const code = status ? toNumber(status[i]) : null;
      if (code !== null) {
        if (code >= 500 && code < 600) bucket.s5xx += weight;
        else if (code >= 400) bucket.s4xx += weight;
      }
      const state = cache?.[i];
      if (typeof state === "string") {
        bucket.cacheRows += weight;
        const outcome = cacheOutcome(state);
        if (outcome === "hit") bucket.hits += weight;
        else if (outcome === "miss") bucket.misses += weight;
      }
      for (const entry of fieldColumns) {
        const value = toScalar(entry.column[i]);
        if (value === null) continue;
        if (entry.csvSplit) {
          for (const part of String(value).split(",")) {
            const token = part.trim();
            if (!token) continue;
            entry.counts.set(token, (entry.counts.get(token) ?? 0) + weight);
            entry.added += weight;
          }
        } else {
          entry.counts.set(value, (entry.counts.get(value) ?? 0) + weight);
          entry.added += weight;
        }
      }
    }
    for (const entry of fieldColumns) {
      if (entry.added > 0) {
        this.nonNull.set(
          entry.field,
          this.nonNull.get(entry.field)! + entry.added,
        );
      }
    }
  }

  toRollupData(): FileRollupData {
    const counts: Record<string, [Scalar, number][]> = {};
    const nonNull: Record<string, number> = {};
    for (const field of this.fields) {
      const fieldCounts = this.counts.get(field);
      if (fieldCounts && fieldCounts.size > 0) {
        counts[field] = [...fieldCounts.entries()];
      }
      const nn = this.nonNull.get(field) ?? 0;
      if (nn > 0) {
        nonNull[field] = nn;
      }
    }
    return {
      minTs: this.minTs,
      maxTs: this.maxTs,
      totalRequests: this.totalRequests,
      ...(this.minSampleProb < 1 ? { minSampleProb: this.minSampleProb } : {}),
      hasBytes: this.hasBytes,
      buckets: [...this.buckets.values()].sort((a, b) => a.t - b.t),
      counts,
      nonNull,
      ...(this.sourceFields ? { sourceFields: [...this.sourceFields] } : {}),
    };
  }

  recordSourceFields(fields: ReadonlySet<string>): void {
    if (this.sourceFields === null) this.sourceFields = new Set(fields);
    else for (const field of this.sourceFields) if (!fields.has(field)) this.sourceFields.delete(field);
  }

  toRollup(
    key: string,
    rawRows: number,
    byteLength: number,
    edgeRollup?: FileRollupData,
  ): FileRollup {
    return {
      version: 1,
      key,
      rawRows,
      byteLength,
      ...this.toRollupData(),
      ...(edgeRollup ? { edgeRollup } : {}),
    };
  }

  mergeRollup(rollup: FileRollupData): void {
    this.totalRequests += rollup.totalRequests;
    this.minSampleProb = Math.min(this.minSampleProb, rollup.minSampleProb ?? 1);
    if (rollup.hasBytes) this.hasBytes = true;
    if (rollup.minTs < this.minTs) this.minTs = rollup.minTs;
    if (rollup.maxTs > this.maxTs) this.maxTs = rollup.maxTs;
    for (const b of rollup.buckets) {
      const existing = this.buckets.get(b.t);
      if (!existing) {
        this.buckets.set(b.t, { ...b });
      } else {
        existing.requests += b.requests;
        existing.bytes += b.bytes;
        existing.s4xx += b.s4xx;
        existing.s5xx += b.s5xx;
        existing.hits += b.hits;
        existing.misses += b.misses;
        existing.cacheRows += b.cacheRows;
        if (b.cacheUnknown) existing.cacheUnknown = (existing.cacheUnknown ?? 0) + b.cacheUnknown;
      }
    }
    for (const [field, entries] of Object.entries(rollup.counts)) {
      const map = this.counts.get(field);
      if (!map) continue;
      for (const [value, count] of entries) {
        map.set(value, (map.get(value) ?? 0) + count);
      }
    }
    for (const [field, nn] of Object.entries(rollup.nonNull)) {
      if (this.nonNull.has(field)) {
        this.nonNull.set(field, this.nonNull.get(field)! + nn);
      }
    }
  }

  mergeSummary(summary: DecodedSummary): void {
    this.mergeRollup(summary.rollup);
    for (const field of summary.truncated) {
      if (this.counts.has(field)) this.truncated.add(field);
    }
    if (summary.ipSketch) {
      if (this.ipSketch) this.ipSketch.merge(summary.ipSketch);
      else this.ipSketch = summary.ipSketch.clone();
    }
  }

  /** Takes back a contribution merged earlier with `mergeRollup`. */
  subtractRollup(rollup: FileRollupData): void {
    this.totalRequests -= rollup.totalRequests;
    for (const b of rollup.buckets) {
      const existing = this.buckets.get(b.t);
      if (!existing) continue;
      existing.requests -= b.requests;
      existing.bytes -= b.bytes;
      existing.s4xx -= b.s4xx;
      existing.s5xx -= b.s5xx;
      existing.hits -= b.hits;
      existing.misses -= b.misses;
      existing.cacheRows -= b.cacheRows;
      if (b.cacheUnknown) {
        const left = (existing.cacheUnknown ?? 0) - b.cacheUnknown;
        if (left > 1e-9) existing.cacheUnknown = left;
        else delete existing.cacheUnknown;
      }
      if (
        Math.abs(existing.requests) <= 1e-9 &&
        Math.abs(existing.bytes) <= 1e-9 &&
        Math.abs(existing.cacheRows) <= 1e-9
      ) {
        this.buckets.delete(b.t);
      }
    }
    for (const [field, entries] of Object.entries(rollup.counts)) {
      const map = this.counts.get(field);
      if (!map) continue;
      for (const [value, count] of entries) {
        const left = (map.get(value) ?? 0) - count;
        if (left > 0) map.set(value, left);
        else map.delete(value);
      }
    }
    for (const [field, nn] of Object.entries(rollup.nonNull)) {
      if (this.nonNull.has(field)) {
        this.nonNull.set(field, this.nonNull.get(field)! - nn);
      }
    }
  }

  /** Rebuilds the truncation marks and IP sketch from the summaries still merged. */
  resetSummaries(summaries: Iterable<DecodedSummary>): void {
    this.truncated.clear();
    this.ipSketch = null;
    for (const summary of summaries) {
      for (const field of summary.truncated) {
        if (this.counts.has(field)) this.truncated.add(field);
      }
      if (summary.ipSketch) {
        if (this.ipSketch) this.ipSketch.merge(summary.ipSketch);
        else this.ipSketch = summary.ipSketch.clone();
      }
    }
  }

  /** Distinct count of a truncated field: an HLL estimate for `ip`. */
  private approximateDistinct(field: string, counts: Map<Scalar, number>) {
    if (field !== "ip" || !this.ipSketch) return counts.size;
    const sketch = this.ipSketch.clone();
    for (const value of counts.keys()) sketch.add(String(value));
    return Math.max(sketch.count(), counts.size);
  }

  /** True until anything has been added or merged. */
  isPristine(): boolean {
    return (
      this.totalRequests === 0 &&
      this.buckets.size === 0 &&
      this.topSummaries.size === 0 &&
      [...this.counts.values()].every((counts) => counts.size === 0)
    );
  }

  /**
   * Merges SQL aggregates. Complete fields merge like rollups; top-only
   * fields are kept as the card's answer, so they are valid only on a
   * pristine aggregator.
   */
  mergeAggregates(aggregates: PartialAggregates): void {
    const counts: Record<string, [Scalar, number][]> = {};
    const nonNull: Record<string, number> = {};
    const pristine = this.isPristine();
    for (const [field, aggregate] of Object.entries(aggregates.fields)) {
      if (!this.counts.has(field)) continue;
      if (aggregate.complete || aggregate.approximate) {
        counts[field] = aggregate.entries;
        nonNull[field] = aggregate.nonNull;
        if (aggregate.approximate) this.truncated.add(field);
      } else {
        if (!pristine) {
          throw new Error(`Top-only ${field} counts cannot merge exactly`);
        }
        this.topSummaries.set(field, aggregate);
      }
    }
    this.mergeRollup({
      minTs: aggregates.minTs,
      maxTs: aggregates.maxTs,
      totalRequests: aggregates.totalRequests,
      hasBytes: false,
      buckets: aggregates.buckets,
      counts,
      nonNull,
    });
  }

  boundRankings(): void {
    const entriesPerField = Math.min(
      4096,
      Math.floor(150_000 / Math.max(1, this.fields.length)),
    );
    const bytesPerField = Math.floor(
      (32 * 1024 * 1024) / Math.max(1, this.fields.length),
    );
    for (const [field, counts] of this.counts) {
      let bytes = 0;
      for (const value of counts.keys()) {
        bytes += 48 + (typeof value === "string" ? value.length * 2 : 8);
      }
      if (counts.size <= entriesPerField && bytes <= bytesPerField) continue;
      const kept = new Map<Scalar, number>();
      bytes = 0;
      for (const { value, count } of topEntries(counts, entriesPerField)) {
        const size = 48 + (typeof value === "string" ? value.length * 2 : 8);
        if (bytes + size > bytesPerField) continue;
        kept.set(value, count);
        bytes += size;
      }
      this.counts.set(field, kept);
      this.truncated.add(field);
    }
  }

  result(): Pick<
    DashboardResult,
    "totalRequests" | "hasBytes" | "buckets" | "cards" | "sampling"
  > {
    const cards: Record<string, CardResult> = {};
    for (const field of this.fields) {
      const summary = this.topSummaries.get(field);
      const rankedLimit = RANKED_FIELDS[field];
      if (summary) {
        const entries = new Map<Scalar, number>();
        for (const [raw, count] of summary.entries) {
          const value = normalizeDashboardValue(field, raw);
          if (value === null) continue;
          entries.set(value, (entries.get(value) ?? 0) + count);
        }
        const top = topEntries(entries, TOP_N);
        cards[field] = {
          total: summary.nonNull,
          distinct: summary.distinct,
          top,
          ...topNMetadata(entries, top),
          ...(rankedLimit ? { ranked: topEntries(entries, rankedLimit) } : {}),
        };
        continue;
      }
      const rawCounts = this.counts.get(field)!;
      const counts = new Map<Scalar, number>();
      for (const [raw, count] of rawCounts) {
        const value = normalizeDashboardValue(field, raw);
        if (value === null) continue;
        counts.set(value, (counts.get(value) ?? 0) + count);
      }
      const top = topEntries(counts, TOP_N);
      const approximate = this.truncated.has(field);
      const total = this.nonNull.get(field)!;
      let attributed = 0;
      if (approximate) for (const count of counts.values()) attributed += count;
      cards[field] = {
        total,
        distinct: approximate
          ? this.approximateDistinct(field, counts)
          : counts.size,
        top,
        ...topNMetadata(counts, top),
        ...(approximate
          ? {
              approximate,
              unattributed: Math.max(0, total - attributed),
              ...(field === "ip" && this.ipSketch
                ? { distinctEstimated: true }
                : {}),
            }
          : {}),
        ...(field === ALL_VALUES_FIELD
          ? {
              all: [...counts].map(([value, count]) => ({ value, count })),
            }
          : {}),
        ...(rankedLimit ? { ranked: topEntries(counts, rankedLimit) } : {}),
      };
    }
    return {
      totalRequests: this.totalRequests,
      hasBytes: this.hasBytes,
      buckets: [...this.buckets.values()].sort((a, b) => a.t - b.t),
      cards,
      ...(this.minSampleProb < 1
        ? { sampling: { weighted: true as const, min_sample_prob: this.minSampleProb } }
        : {}),
    };
  }

  isTruncated(field: string): boolean {
    return this.truncated.has(field);
  }

  truncatedFields(): string[] {
    return [...this.truncated];
  }

  searchValues(
    field: string,
    query: string,
    limit: number,
  ): { value: Scalar; count: number }[] {
    const rawCounts = this.counts.get(field);
    if (!rawCounts) return [];
    const normalized = new Map<Scalar, number>();
    for (const [raw, count] of rawCounts) {
      if (count <= 0) continue;
      const value = normalizeDashboardValue(field, raw);
      if (value === null) continue;
      normalized.set(value, (normalized.get(value) ?? 0) + count);
    }
    const needle = query.trim().toLowerCase();
    if (needle === "") return topEntries(normalized, limit);
    const filtered = new Map<Scalar, number>();
    for (const [value, count] of normalized) {
      if (String(value).toLowerCase().includes(needle)) {
        filtered.set(value, count);
      }
    }
    return topEntries(filtered, limit);
  }
}

/** JSON with sorted object keys, so equal queries always give one id. */
function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value)
      .sort()
      .filter((key) => (value as Record<string, unknown>)[key] !== undefined)
      .map(
        (key) =>
          `${JSON.stringify(key)}:${canonicalJson((value as Record<string, unknown>)[key])}`,
      )
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

const FILTERED_RESULT_FORMAT = 2;

/**
 * Names a whole-file filtered result: the file's immutable identity plus
 * everything that shapes the answer (filters, edge mode, counted fields and
 * every custom column type, the minute grid). Any change misses the cache.
 */
export function filteredResultId(
  file: Pick<ManifestFile, "key" | "size" | "etag" | "schema_version">,
  query: {
    filters: readonly DashboardFilter[];
    edgeOnly: boolean;
    fields: readonly string[];
    columns: readonly CustomField[];
  },
): string {
  return canonicalJson([
    FILTERED_RESULT_FORMAT,
    file.key,
    file.size,
    file.etag ?? null,
    file.schema_version ?? null,
    {
      filters: query.filters,
      edgeOnly: query.edgeOnly,
      fields: query.fields,
      columns: query.columns.map((field) => [field.id, field.type]),
      bucketMs: MINUTE_MS,
    },
  ]);
}

function isInteriorRollup(
  rollup: Pick<FileRollupData, "totalRequests" | "minTs" | "maxTs">,
  fromMs: number,
  toMs: number,
): boolean {
  return (
    rollup.totalRequests === 0 ||
    (rollup.minTs >= fromMs && rollup.maxTs < toMs)
  );
}

function isRollupCompatibleWithEdgeOnly(
  rollup: FileRollupData,
  edgeOnly: boolean,
): boolean {
  if (!edgeOnly) return true;
  const edgeNonNull = rollup.nonNull.edge ?? 0;
  // Files without an edge column (or all-null edge column) are treated as edge.
  if (edgeNonNull === 0) return true;
  if (edgeNonNull !== rollup.totalRequests) return false;
  const edgeEntries = rollup.counts.edge ?? [];
  return edgeEntries.every(
    ([value, count]) => count === 0 || isEdgeValue(value),
  );
}

function getEffectiveRollup(
  rollup: FileRollup,
  edgeOnly: boolean,
): FileRollupData | null {
  if (!edgeOnly || isRollupCompatibleWithEdgeOnly(rollup, true)) {
    return rollup;
  }
  return rollup.edgeRollup ?? null;
}

export function classifyRollupAgainstFilters(
  rollup: FileRollupData,
  filters: readonly DashboardFilter[],
): "none" | "all" | "partial" {
  if (filters.length === 0) return "all";
  if (rollup.totalRequests === 0) return "none";

  const includes = new Map<string, Matcher[]>();
  const excludes = new Map<string, Matcher[]>();
  for (const { field, value, mode, customType } of filters) {
    if (!field || value === "") continue;
    const target = isExcludeFilterMode(mode) ? excludes : includes;
    const list = target.get(field) ?? [];
    list.push(createFieldFilterMatcher(field, value, mode, customType));
    target.set(field, list);
  }

  let allMatch = true;

  for (const [field, matchers] of includes) {
    if (Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)) {
      allMatch = false;
      continue;
    }
    const entries = rollup.counts[field];
    if (!entries || entries.length === 0) {
      return "none";
    }
    let matchingRows = 0;
    for (const [value, count] of entries) {
      if (count > 0 && matchers.some((m) => m(value))) {
        matchingRows += count;
      }
    }
    if (matchingRows === 0) {
      return "none";
    }
    if (matchingRows < rollup.totalRequests) {
      allMatch = false;
    }
  }

  for (const [field, matchers] of excludes) {
    if (Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)) {
      allMatch = false;
      continue;
    }
    const entries = rollup.counts[field];
    if (!entries || entries.length === 0) {
      continue;
    }
    let excludedRows = 0;
    for (const [value, count] of entries) {
      if (count > 0 && matchers.some((m) => m(value))) {
        excludedRows += count;
      }
    }
    if (excludedRows >= rollup.totalRequests) {
      return "none";
    }
    if (excludedRows > 0) {
      allMatch = false;
    }
  }

  return allMatch ? "all" : "partial";
}

export function classifySummaryAgainstFilters(
  summary: DecodedSummary,
  filters: readonly DashboardFilter[],
  edgeOnly = false,
): "none" | "all" | "partial" {
  const { rollup } = summary;
  if (rollup.totalRequests === 0) return "none";
  if (!summaryCoversFilters(summary, filters)) return "partial";

  const truncatedSet = new Set(summary.truncated);
  let allMatch = true;

  if (edgeOnly) {
    const edgeNonNull = rollup.nonNull.edge ?? 0;
    const edgeTruncated = truncatedSet.has("edge");
    if (edgeNonNull > 0 || edgeTruncated) {
      let edgeTrue = 0;
      for (const [value, count] of rollup.counts.edge ?? []) {
        if (count > 0 && isEdgeValue(value)) {
          edgeTrue += count;
        }
      }
      if (edgeTrue === 0 && !edgeTruncated) {
        return "none";
      }
      if (edgeTrue < rollup.totalRequests) {
        allMatch = false;
      }
    }
  }

  const includes = new Map<string, Matcher[]>();
  const excludes = new Map<string, Matcher[]>();
  for (const { field, value, mode, customType } of filters) {
    if (!field || value === "") continue;
    const target = isExcludeFilterMode(mode) ? excludes : includes;
    const list = target.get(field) ?? [];
    list.push(createFieldFilterMatcher(field, value, mode, customType));
    target.set(field, list);
  }

  for (const [field, matchers] of includes) {
    if (Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)) {
      allMatch = false;
      continue;
    }
    const entries = rollup.counts[field] ?? [];
    const isTruncated = truncatedSet.has(field);
    let matchingRows = 0;
    for (const [value, count] of entries) {
      if (count > 0 && matchers.some((m) => m(value))) {
        matchingRows += count;
      }
    }
    if (matchingRows === 0) {
      if (!isTruncated) {
        return "none";
      }
      allMatch = false;
    } else if (matchingRows < rollup.totalRequests) {
      allMatch = false;
    }
  }

  for (const [field, matchers] of excludes) {
    if (Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, field)) {
      allMatch = false;
      continue;
    }
    const entries = rollup.counts[field] ?? [];
    const isTruncated = truncatedSet.has(field);
    let excludedRows = 0;
    for (const [value, count] of entries) {
      if (count > 0 && matchers.some((m) => m(value))) {
        excludedRows += count;
      }
    }
    if (excludedRows >= rollup.totalRequests) {
      return "none";
    }
    if (excludedRows > 0 || isTruncated) {
      allMatch = false;
    }
  }

  return allMatch ? "all" : "partial";
}

function summaryCoversFilters(
  summary: DecodedSummary,
  filters: readonly DashboardFilter[],
): boolean {
  return filters.every(({ field, value }) =>
    !field || value === "" ||
    (!summary.missingFields?.includes(field) &&
      Boolean(summary.sourceFields?.has(GENERATED_VIRTUAL_CSV_COLUMNS[field] ?? field))),
  );
}

function mergeDecoded(parts: readonly DecodedSummary[]): DecodedSummary {
  const buckets = new Map<number, MinuteBucket>();
  const counts = new Map<string, Map<Scalar, number>>();
  const nonNull: Record<string, number> = {};
  const truncated = new Set<string>();
  const missingFields = new Set<string>();
  let ipSketch: Hll | null = null;
  let totalRequests = 0;
  const sourceFields = new Set(parts[0]?.sourceFields ?? []);
  for (const part of parts.slice(1)) {
    for (const field of sourceFields) {
      if (!part.sourceFields?.has(field)) sourceFields.delete(field);
    }
  }
  for (const { rollup, truncated: cut, missingFields: missing, ipSketch: sketch } of parts) {
    totalRequests += rollup.totalRequests;
    for (const b of rollup.buckets) {
      const into = buckets.get(b.t);
      if (!into) {
        buckets.set(b.t, { ...b });
        continue;
      }
      into.requests += b.requests;
      into.bytes += b.bytes;
      into.s4xx += b.s4xx;
      into.s5xx += b.s5xx;
      into.hits += b.hits;
      into.misses += b.misses;
      into.cacheRows += b.cacheRows;
      if (b.cacheUnknown) into.cacheUnknown = (into.cacheUnknown ?? 0) + b.cacheUnknown;
    }
    for (const [field, entries] of Object.entries(rollup.counts)) {
      const map = counts.get(field) ?? new Map<Scalar, number>();
      for (const [value, count] of entries) {
        map.set(value, (map.get(value) ?? 0) + count);
      }
      counts.set(field, map);
    }
    for (const [field, n] of Object.entries(rollup.nonNull)) {
      nonNull[field] = (nonNull[field] ?? 0) + n;
    }
    for (const field of cut) truncated.add(field);
    for (const field of missing ?? []) missingFields.add(field);
    if (sketch) {
      if (ipSketch) ipSketch.merge(sketch);
      else ipSketch = sketch.clone();
    }
  }
  const sorted = [...buckets.values()].sort((a, b) => a.t - b.t);
  return {
    rollup: {
      minTs: sorted.length ? sorted[0].t : Infinity,
      maxTs: sorted.length ? sorted[sorted.length - 1].t : -Infinity,
      totalRequests,
      hasBytes: true,
      buckets: sorted,
      counts: Object.fromEntries(
        [...counts].map(([field, map]) => [field, [...map]]),
      ),
      nonNull,
    },
    truncated: [...truncated],
    sourceFields,
    ...(missingFields.size ? { missingFields: [...missingFields] } : {}),
    ipSketch,
  };
}

/**
 * Answers `filters` exactly from the pivot slices of `summary`: the slices of
 * a filtered pivot field whose values pass its filters, merged, when the
 * other filters then keep all or none of their rows. A pivot with cut values
 * can't say which rows the filter keeps, nor can an exclude when some rows
 * lack the field (excludes keep them, and no slice holds them). Null when the
 * slices can't answer, so the caller classifies the whole summary instead.
 */
export function resolveSummaryFromSlices(
  summary: DecodedSummary,
  filters: readonly DashboardFilter[],
  edgeOnly = false,
): DecodedSummary | "none" | null {
  if (!summary.slices || !summaryCoversFilters(summary, filters)) return null;
  for (const [field, pivot] of summary.slices) {
    const own = filters.filter((f) => f.field === field && f.value !== "");
    if (own.length === 0 || pivot.truncated) continue;
    const includes = own
      .filter((f) => !isExcludeFilterMode(f.mode))
      .map((f) => createFieldFilterMatcher(field, f.value, f.mode));
    const excludes = own
      .filter((f) => isExcludeFilterMode(f.mode))
      .map((f) => createFieldFilterMatcher(field, f.value, f.mode));
    const values = [...pivot.values].map(
      ([text, slice]) => [summaryValue(field, text), slice] as const,
    );
    if (excludes.length > 0) {
      const sliced = values.reduce(
        (sum, [, slice]) => sum + slice.rollup.totalRequests,
        0,
      );
      if (sliced !== summary.rollup.totalRequests) continue;
    }
    const kept = values
      .filter(
        ([value]) =>
          value !== null &&
          (includes.length === 0 || includes.some((m) => m(value))) &&
          !excludes.some((m) => m(value)),
      )
      .map(([, slice]) => slice);
    if (kept.length === 0) return "none";
    const merged = mergeDecoded(kept);
    const rest = filters.filter((f) => f.field !== field);
    const match = classifySummaryAgainstFilters(merged, rest, edgeOnly);
    if (match === "none") return "none";
    if (match === "all") return merged;
  }
  return null;
}

type UnitMeta = {
  minTs: number;
  maxTs: number;
  totalRequests: number;
  hasBytes: boolean;
  rawRows: number;
  byteLength: number;
};

/**
 * The last unfiltered dashboard aggregate of a cache scope and the units it
 * sums: interior files (their rollups are re-read to subtract), boundary
 * slices and summaries. A refresh subtracts the units that left or changed and
 * adds only the new ones, so it equals a full recompute.
 */
type Memo = {
  aggregator: Aggregator;
  /** `customFieldsKey` of the custom fields the aggregate counts. */
  variant: string;
  fromMs: number;
  toMs: number;
  interior: Map<string, UnitMeta>;
  boundary: Map<
    string,
    { data: FileRollupData; rawRows: number; byteLength: number }
  >;
  summaries: Map<
    string,
    { decoded: DecodedSummary; rows: number; byteLength: number }
  >;
};

const MEMO_SCOPES = 2;
const memos = new Map<string, Memo>();
const summaryListings = new Map<string, Map<string, ManifestFile>>();

function setScopeEntry<V>(
  outer: Map<string, Map<string, V>>,
  scope: string,
  key: string,
  value: V,
): void {
  let inner = outer.get(scope);
  if (inner) {
    outer.delete(scope);
  } else {
    inner = new Map();
  }
  inner.set(key, value);
  outer.set(scope, inner);
  for (const k of outer.keys()) {
    if (outer.size <= MEMO_SCOPES) break;
    outer.delete(k);
  }
}

/** Forgets every kept dashboard aggregate. */
export function clearDashboardMemo(): void {
  memos.clear();
  summaryListings.clear();
  clearRollupQueryCache();
}

/**
 * Turns `prev` into the kept part of the next run over `[fromMs, toMs)`, or
 * returns null when recomputing is cheaper or a rollup to subtract is gone.
 */
async function reuseMemo(
  prev: Memo,
  source: FileSource,
  files: readonly ManifestFile[],
  summaryUses: readonly SummaryUse[],
  fromMs: number,
  toMs: number,
  assertActive: () => void,
): Promise<Memo | null> {
  const next: Memo = {
    aggregator: prev.aggregator,
    variant: prev.variant,
    fromMs,
    toMs,
    interior: new Map(),
    boundary: new Map(),
    summaries: new Map(),
  };
  const sameRange = prev.fromMs === fromMs && prev.toMs === toMs;
  for (const file of files) {
    const meta = prev.interior.get(file.key);
    if (meta && isInteriorRollup(meta, fromMs, toMs)) {
      next.interior.set(file.key, meta);
    }
    const slice = sameRange ? prev.boundary.get(file.key) : undefined;
    if (slice) next.boundary.set(file.key, slice);
  }
  for (const use of summaryUses) {
    const kept = prev.summaries.get(use.file.key);
    if (
      kept &&
      kept.decoded.rollup.buckets.every(
        (b) => b.t >= fromMs && b.t + MINUTE_MS <= toMs,
      )
    ) {
      next.summaries.set(use.file.key, kept);
    }
  }
  const leaving = [...prev.interior.keys()].filter(
    (key) => !next.interior.has(key),
  );
  if (leaving.length > next.interior.size + next.summaries.size) return null;
  assertActive();
  const rollups = await Promise.all(
    leaving.map((key) => source.readRollup!(key, prev.variant)),
  );
  assertActive();
  if (rollups.some((rollup) => !rollup)) return null;
  const aggregator = next.aggregator;
  for (const rollup of rollups) aggregator.subtractRollup(rollup!);
  for (const [key, slice] of prev.boundary) {
    if (!next.boundary.has(key)) aggregator.subtractRollup(slice.data);
  }
  for (const [key, kept] of prev.summaries) {
    if (!next.summaries.has(key))
      aggregator.subtractRollup(kept.decoded.rollup);
  }
  aggregator.resetSummaries(
    [...next.summaries.values()].map((kept) => kept.decoded),
  );
  return next;
}

function unitMeta(
  rollup: FileRollupData,
  file: { rawRows: number; byteLength: number },
): UnitMeta {
  return {
    minTs: rollup.minTs,
    maxTs: rollup.maxTs,
    totalRequests: rollup.totalRequests,
    hasBytes: rollup.hasBytes,
    rawRows: file.rawRows,
    byteLength: file.byteLength,
  };
}

async function collectAggregator(
  source: FileSource,
  options: EngineOptions,
  fields: readonly string[],
  topK: number | null,
  lease: DuckDBLease,
  searchQuery?: string,
  allowTruncatedSummaries = false,
): Promise<{
  aggregator: Aggregator;
  stats: FetchStats;
  started: number;
  now: () => number;
}> {
  const now = options.now ?? (() => performance.now());
  const started = now();
  const { from, to, signal } = options;
  const edgeOnly = Boolean(options.edgeOnly);
  const fromMs = Date.parse(from);
  const toMs = Date.parse(to);
  const hasFilters = Boolean(options.filters && options.filters.length > 0);
  const sourceCoverageFields = [...new Set([
    ...(options.filters ?? []).filter(({ field, value }) => field && value !== "").map(({ field }) =>
      GENERATED_VIRTUAL_CSV_COLUMNS[field] ?? field),
    ...(searchQuery === undefined ? [] : [GENERATED_VIRTUAL_CSV_COLUMNS[fields[0]] ?? fields[0]]),
  ])];
  const requiredSources = new Set(sourceCoverageFields);
  const customFields = options.customFields ?? [];
  const generation = lease.readContext();
  const assertActive = () => {
    generation.assertCurrent();
    signal?.throwIfAborted();
  };
  const cardFields = [...CARD_FIELDS, ...customFields.map((field) => field.id)];
  const summaryEligibleFields = fields.every((field) => cardFields.includes(field));
  const fullCards = fields.length === cardFields.length && summaryEligibleFields;
  const canSupplementMissing = !hasFilters && !edgeOnly && searchQuery === undefined;
  const supplementReaders = new Map<string, ReturnType<typeof projectedReader>>();
  const getSupplementReader = (
    suppCols: readonly string[],
    rangeFromMs = fromMs,
    rangeToMs = toMs,
  ) => {
    const cacheKey = `${rangeFromMs}:${rangeToMs}:${[...suppCols].sort().join(",")}`;
    let reader = supplementReaders.get(cacheKey);
    if (!reader) {
      const projSource: ProjectionSource = {
        ...(source as ProjectionSource),
        fetchFile: undefined,
      };
      reader = projectedReader(
        projSource,
        suppCols,
        signal,
        { fromMs: rangeFromMs, toMs: rangeToMs },
      );
      supplementReaders.set(cacheKey, reader);
    }
    return reader;
  };
  const isSummaryUsableForFields = (
    summary: Pick<DecodedSummary, "truncated" | "sourceFields" | "missingFields">,
    allowMissingSupplement = false,
  ) =>
    (allowMissingSupplement ||
      !summary.missingFields?.some((field) => fields.includes(field))) &&
    (searchQuery === undefined || sourceCoverageFields.every((field) => summary.sourceFields?.has(field))) &&
    (topK !== null ||
      allowTruncatedSummaries ||
      !fields.some((field) => summary.truncated.includes(field)));
  const variant = customFieldsKey(customFields);
  const readFields = columnFields(options);
  const filterList = (options.filters ?? []).map(filter => {
    const customType = readFields.find(field => field.id === filter.field)?.type;
    return customType ? { ...filter, customType } : filter;
  });
  const unknownFilter = (options.filters ?? []).find(
    (filter) =>
      !Object.hasOwn(FIELD_DUCKDB_TYPES, filter.field) &&
      !Object.hasOwn(GENERATED_VIRTUAL_CSV_COLUMNS, filter.field) &&
      !readFields.some((field) => field.id === filter.field),
  );
  if (unknownFilter) {
    throw new Error(`Unknown dashboard filter field: ${unknownFilter.field}`);
  }
  // Unlike full rollups, filtered results include the card selection in their key.
  const filteredCaching =
    (hasFilters || edgeOnly || !fullCards) &&
    topK !== null &&
    searchQuery === undefined &&
    Boolean(
      source.openParquet &&
        source.readFilteredResult &&
        source.writeFilteredResult,
    );
  const filteredId = (file: ManifestFile) =>
    filteredResultId(file, {
      filters: options.filters ?? [],
      edgeOnly,
      fields,
      columns: readFields,
    });
  const insideRange = (file: ManifestFile) =>
    Date.parse(file.start) >= fromMs && Date.parse(file.end) <= toMs;
  // Rollups and summaries count only card fields; any other filter needs rows.
  const countedFilters = (options.filters ?? []).every((filter) =>
    cardFields.includes(filter.field),
  );
  // Summaries come inline with the raw listing (and its deltas) rather than
  // from a separate chain of pages. File reads wait for the whole listing:
  // the planner needs every raw and summary file to know which raw files
  // summaries cover, and a delta listing only resolves once replayed.
  // A filter on a pivot field is answered from the summaries' slices, so it
  // lists them like an unfiltered run rather than only reusing cached ones.
  const sliceable =
    hasFilters &&
    countedFilters &&
    summaryEligibleFields &&
    toMs - fromMs >= SUMMARY_MIN_RANGE_MS &&
    (options.filters ?? []).some((filter) =>
      PIVOT_FIELDS.includes(filter.field),
    );
  const wantSummaries =
    ((!hasFilters && !edgeOnly) || sliceable) &&
    summaryEligibleFields &&
    toMs - fromMs >= SUMMARY_MIN_RANGE_MS;
  const wantSummaryFirst =
    !options.manifest &&
    !hasFilters &&
    !edgeOnly &&
    searchQuery === undefined &&
    summaryEligibleFields &&
    toMs - fromMs >= SUMMARY_MIN_RANGE_MS;
  let summaryFirstPrefetch: Awaited<
    ReturnType<typeof fetchSummaryFirstManifest>
  > = null;
  let summaryFirstFailed = false;
  if (wantSummaryFirst) {
    try {
      summaryFirstPrefetch = await fetchSummaryFirstManifest(
        source.fetchJson,
        fromMs,
        toMs,
        signal,
        { reuseClosedSummaryPrefix: true },
      );
    } catch (error) {
      assertActive();
      if (isCatalogHeadBehindError(error)) throw error;
      if (error instanceof IncompleteManifestError) {
        summaryFirstPrefetch = null;
      } else {
        summaryFirstFailed = true;
        console.warn(
          "fla: summary listing failed; reading raw Parquet",
          error,
        );
      }
    }
  }
  const manifest =
    options.manifest ??
    (summaryFirstPrefetch
      ? {
          files: summaryFirstPrefetch.raw.files,
          complete: true,
          summaryFiles: summaryFirstPrefetch.summaries.files,
          summaryRange: { from, to },
        }
      : await fetchManifest(
          source.fetchJson,
          from,
          to,
          signal,
          undefined,
          undefined,
          summaryFirstFailed ? false : wantSummaries,
        ));
  generation.assertCurrent();
  signal?.throwIfAborted();
  if (!manifest.complete) {
    throw new Error(
      "The file manifest for this range is incomplete; choose a shorter range.",
    );
  }
  const summaryFirstHasBundles =
    summaryFirstPrefetch !== null &&
    planBundleCoverage(summaryFirstPrefetch.summaries.files, fromMs, toMs)
      .bundles.length > 0;
  // Never prune cached raw files in bundled hours against a partial raw manifest.
  void source
    .pruneCache?.(
      summaryFirstHasBundles ? { ...manifest, complete: false } : manifest,
      fromMs,
      toMs,
    )
    .catch(() => {});
  const scope = source.cacheScope ?? "default";
  if (manifest.summaryFiles) {
    for (const file of manifest.summaryFiles) {
      setScopeEntry(summaryListings, scope, file.key, file);
    }
  }
  let files: ManifestFile[] = filesOverlapping(manifest.files, fromMs, toMs);
  const fetchedRawByKey = new Map(files.map((file) => [file.key, file]));
  let rawIntervalsFetched: TimeInterval[] =
    summaryFirstPrefetch?.fetchedRawIntervals
      ? [...summaryFirstPrefetch.fetchedRawIntervals]
      : [];
  let rawFetchTail: Promise<unknown> = Promise.resolve();
  const ensureRawForInterval = (iv: TimeInterval): Promise<ManifestFile[]> => {
    const work = rawFetchTail
      .catch(() => {})
      .then(async () => {
        assertActive();
        const missing = subtractTimeIntervals([iv], rawIntervalsFetched);
        if (missing.length > 0) {
          const fetched = await fetchRawIntervals(
            source.fetchJson,
            missing,
            signal,
          );
          assertActive();
          if (!fetched) {
            throw new Error(
              "The file manifest for this range is incomplete; choose a shorter range.",
            );
          }
          for (const file of filesOverlapping(fetched.files, fromMs, toMs)) {
            fetchedRawByKey.set(file.key, file);
          }
          rawIntervalsFetched = mergeTimeIntervals([
            ...rawIntervalsFetched,
            ...missing,
          ]);
        }
        return filesOverlapping(
          [...fetchedRawByKey.values()],
          iv.startMs,
          iv.endMs,
        );
      });
    rawFetchTail = work;
    return work;
  };
  let summaryUses: SummaryUse[] = [];
  const compactGroups: SummaryUse[][] = [];
  const summaryFallbackIntervals = new Map<string, TimeInterval>();
  const lazySummaryKeys = new Set<string>();
  const rawClipIntervals = new Map<string, readonly TimeInterval[]>();
  let summaryListing: FetchStats["summaryListing"] = summaryFirstFailed
    ? "failed"
    : undefined;
  const hasCompleteSummaryBundle = (
    summaryFiles: readonly ManifestFile[] | undefined,
  ) =>
    summaryFiles !== undefined &&
    planBundleCoverage(summaryFiles, fromMs, toMs).bundles.length > 0;
  const canUseSummaries =
    summaryEligibleFields &&
    toMs - fromMs >= SUMMARY_MIN_RANGE_MS &&
    (files.some(
      (file) =>
        Date.parse(file.start) >= fromMs && Date.parse(file.end) <= toMs,
    ) ||
      hasCompleteSummaryBundle(manifest.summaryFiles) ||
      (manifest.summaryFiles === undefined &&
        files.some((file) => isDayCompactKey(file.key))));
  let slicedListing: ManifestFile[] | null = null;
  if (((!hasFilters && !edgeOnly) || sliceable) && canUseSummaries && !summaryFirstFailed) {
    const inlineSummaries =
      manifest.summaryFiles &&
      (!manifest.summaryRange ||
        (manifest.summaryRange.from === from &&
          manifest.summaryRange.to === to))
        ? { files: manifest.summaryFiles, complete: true }
        : null;
    const listing =
      inlineSummaries ??
      (await fetchManifest(
        source.fetchJson,
        from,
        to,
        signal,
        undefined,
        "summary",
      ).catch((error: unknown) => {
        assertActive();
        if (error instanceof IncompleteManifestError) {
          return { files: [], complete: false };
        }
        console.warn("fla: summary listing failed; reading raw Parquet", error);
        return null;
      }));
    assertActive();
    summaryListing = !listing
      ? "failed"
      : !listing.complete
        ? "incomplete"
        : summaryFirstPrefetch
          ? "listed"
          : inlineSummaries
            ? "inline"
            : "listed";
    if (listing && !listing.complete) {
      console.warn("fla: summary listing incomplete; reading raw Parquet");
    }
    if (listing?.complete) {
      for (const file of listing.files) {
        setScopeEntry(summaryListings, scope, file.key, file);
      }
      if (sliceable) {
        slicedListing = listing.files;
      } else {
        const planInterval = (
          ivRaw: ManifestFile[],
          ivSummaries: ManifestFile[],
          ivFromMs: number,
          ivToMs: number,
        ): {
          summaries: SummaryUse[];
          groups: SummaryUse[][];
          raw: ManifestFile[];
        } => {
          const plan = planCoarsestFirst(ivRaw, ivSummaries, ivFromMs, ivToMs);
          // An open hour's compacts the open bundle cannot prove it holds are answered by the
          // window summaries their names tag, as rollups do (`planRollup`).
          const used = new Set(plan.summaries.map((use) => use.file.key));
          const compacted = planCompactsFromWindows(
            plan.raw,
            ivSummaries.filter((file) => !used.has(file.key)),
            ivFromMs,
            ivToMs,
          );
          const capped = capCompactWindowFanout(
            plan,
            compacted,
            isUnbundledSummaryFile,
          );
          const outSummaries = [...plan.summaries];
          const outGroups: SummaryUse[][] = [];
          for (const group of groupByCovers(capped.summaries)) {
            if (group.length === 1) outSummaries.push(group[0]);
            else outGroups.push(group);
          }
          const outRaw = capped.raw;
          return { summaries: outSummaries, groups: outGroups, raw: outRaw };
        };

        const candidates = summaryFirstPrefetch
          ? planBundleCoverage(listing.files, fromMs, toMs).bundles.map(
              (file) => ({ file, covers: [file] }),
            )
          : (planSummaryFirstRollup(files, listing.files, fromMs, toMs, {
              residualBytes: Infinity,
            })?.files.filter(
              (use) =>
                use.covers.length === 1 && use.covers[0].key === use.file.key,
            ) ?? []);
        const acceptedBundles: ManifestFile[] = [];
        const rejectedCandidateIntervals: TimeInterval[] = [];
        for (const use of candidates) {
          const b = use.file;
          const bStart = Date.parse(b.start);
          const bEnd = Date.parse(b.end);
          const overlapping = filesOverlapping(files, bStart, bEnd);
          const dayCompacts = overlapping.filter((f) => isDayCompactKey(f.key));
          const nonDayCompacts = overlapping.filter(
            (f) => !isDayCompactKey(f.key),
          );
          const hasCompleteRaw =
            summaryFirstPrefetch === null ||
            subtractTimeIntervals(
              [{ startMs: bStart, endMs: bEnd }],
              rawIntervalsFetched,
            ).length === 0;
          const dayCompactsMatch = () => {
            const allInteriorWithRows = dayCompacts.every(
              (f) =>
                Date.parse(f.start) >= bStart &&
                Date.parse(f.end) <= bEnd &&
                typeof f.rows === "number",
            );
            return (
              !allInteriorWithRows ||
              typeof b.rows !== "number" ||
              dayCompacts.reduce((sum, f) => sum + (f.rows ?? 0), 0) === b.rows
            );
          };
          let accepted = false;
          if (!hasCompleteRaw) {
            const hasExtraWindowSummary = listing.files.some(
              (f) =>
                f.key.includes("/summary=") &&
                Date.parse(f.end) > bStart &&
                Date.parse(f.start) < bEnd,
            );
            if (!hasExtraWindowSummary) {
              const allBridgingHourCompacts =
                b.key.includes("/sub_bundle=") &&
                nonDayCompacts.every((f) => {
                  const fs = Date.parse(f.start);
                  const fe = Date.parse(f.end);
                  return (
                    isHourCompactKey(f.key) &&
                    Number.isFinite(fs) &&
                    Number.isFinite(fe) &&
                    (fs < bStart || fe > bEnd)
                  );
                });
              if (overlapping.length === 0) accepted = true;
              else if (nonDayCompacts.length === 0 || allBridgingHourCompacts) {
                accepted = dayCompacts.length === 0 || dayCompactsMatch();
              }
            }
          } else if (dayCompacts.length === 0) {
            if (nonDayCompacts.length > 0) {
              const check = planCoarsestFirst(
                nonDayCompacts,
                [b],
                bStart,
                bEnd,
              );
              accepted =
                check.raw.length === 0 && check.summaries.length === 1;
            }
          } else if (nonDayCompacts.length === 0) {
            accepted = dayCompactsMatch();
          }
          if (accepted) {
            acceptedBundles.push(b);
            summaryUses.push({ file: b, covers: overlapping });
            summaryFallbackIntervals.set(b.key, {
              startMs: bStart,
              endMs: bEnd,
            });
            if (!hasCompleteRaw) lazySummaryKeys.add(b.key);
          } else if (!hasCompleteRaw) {
            rejectedCandidateIntervals.push({ startMs: bStart, endMs: bEnd });
          }
        }
        if (rejectedCandidateIntervals.length > 0) {
          for (const iv of mergeTimeIntervals(rejectedCandidateIntervals)) {
            await ensureRawForInterval(iv);
          }
          files = [...fetchedRawByKey.values()];
        }
        if (acceptedBundles.length === 0) {
          const planned = planInterval(files, listing.files, fromMs, toMs);
          summaryUses = planned.summaries;
          compactGroups.push(...planned.groups);
          files = planned.raw;
        } else {
          const uncovered: TimeInterval[] = [];
          let cursor = fromMs;
          for (const b of acceptedBundles) {
            const bStart = Date.parse(b.start);
            const bEnd = Date.parse(b.end);
            if (bStart > cursor) {
              uncovered.push({ startMs: cursor, endMs: bStart });
            }
            cursor = Math.max(cursor, bEnd);
          }
          if (cursor < toMs) uncovered.push({ startMs: cursor, endMs: toMs });
          const nextFiles = new Map<string, ManifestFile>();
          const rawClipLists = new Map<string, TimeInterval[]>();
          for (const iv of uncovered) {
            const ivRaw = filesOverlapping(files, iv.startMs, iv.endMs);
            if (ivRaw.length === 0) continue;
            const ivSummaries = filesOverlapping(
              listing.files,
              iv.startMs,
              iv.endMs,
            );
            const planned = planInterval(
              ivRaw,
              ivSummaries,
              iv.startMs,
              iv.endMs,
            );
            summaryUses.push(...planned.summaries);
            compactGroups.push(...planned.groups);
            for (const f of planned.raw) {
              nextFiles.set(f.key, f);
              const fStart = Date.parse(f.start);
              const fEnd = Date.parse(f.end);
              if (
                acceptedBundles.some(
                  (b) =>
                    Date.parse(b.start) < fEnd && Date.parse(b.end) > fStart,
                )
              ) {
                const list = rawClipLists.get(f.key) ?? [];
                list.push(iv);
                rawClipLists.set(f.key, list);
              }
            }
          }
          files = [...nextFiles.values()];
          for (const [key, list] of rawClipLists) {
            const merged = mergeTimeIntervals(list);
            if (merged.length > 0) rawClipIntervals.set(key, merged);
          }
        }
      }
    }
  }
  const incremental =
    topK === TOP_N &&
    !source.openParquet &&
    !hasFilters &&
    !edgeOnly &&
    fullCards &&
    rawClipIntervals.size === 0 &&
    Boolean(source.readRollup && source.writeRollup);
  let usedClippedFallback = false;
  let listed = files.length + summaryUses.length;
  let memo: Memo | null = null;
  if (incremental) {
    // Taken, not shared: a concurrent or failed run recomputes in full.
    const prev = memos.get(scope);
    memos.delete(scope);
    memo =
      (prev &&
        prev.variant === variant &&
        (await reuseMemo(
          prev,
          source,
          files,
          summaryUses,
          fromMs,
          toMs,
          assertActive,
        ))) ||
      null;
  }
  const aggregator =
    memo?.aggregator ??
    new Aggregator(from, to, fields, filterList, edgeOnly);
  memo ??= incremental
    ? {
        aggregator,
        variant,
        fromMs,
        toMs,
        interior: new Map(),
        boundary: new Map(),
        summaries: new Map(),
      }
    : null;
  const next = memo;
  const keptRows = { cached: 0, fetched: 0, rows: 0, bytes: 0, downloaded: 0, cachedBytes: 0 };
  const scopeListings = summaryListings.get(scope);
  assertActive();
  if (next) {
    for (const meta of [...next.interior.values(), ...next.boundary.values()]) {
      keptRows.cached++;
      keptRows.rows += meta.rawRows;
      keptRows.bytes += meta.byteLength;
      keptRows.cachedBytes += meta.byteLength;
    }
    for (const kept of next.summaries.values()) {
      keptRows.cached++;
      keptRows.rows += kept.rows;
      keptRows.bytes += kept.byteLength;
      keptRows.cachedBytes += kept.byteLength;
    }
    files = files.filter(
      (file) => !next.interior.has(file.key) && !next.boundary.has(file.key),
    );
    summaryUses = summaryUses.filter(
      (use) => !next.summaries.has(use.file.key),
    );
  } else if (
    (hasFilters || edgeOnly) &&
    countedFilters &&
    canUseSummaries &&
    (slicedListing || (scopeListings && scopeListings.size > 0))
  ) {
    const cachedSummaryFiles: ManifestFile[] = slicedListing
      ? [...slicedListing]
      : [];
    for (const file of slicedListing ? [] : scopeListings!.values()) {
      assertActive();
      if (
        hasCachedSummaryRollup(source, file, DASHBOARD_SUMMARY_SPEC) ||
        hasCachedSummaryRollup(source, file, DASHBOARD_FILTERED_SUMMARY_SPEC) ||
        (await hasSummaryProjection(source, file, DASHBOARD_SUMMARY_SPEC))
      ) {
        cachedSummaryFiles.push(file);
      }
    }
    assertActive();
    if (cachedSummaryFiles.length > 0) {
      const initialPlan = planFilteredSummaries(
        files,
        cachedSummaryFiles,
        fromMs,
        toMs,
      );
      const remainingRaw = new Set(initialPlan.raw.map((f) => f.key));
      const triedSummaries = new Set<string>();
      const queue: SummaryUse[][] = [];
      let resolvedSummaries = 0;
      const baseSpec = sliceable
        ? DASHBOARD_FILTERED_SUMMARY_SPEC
        : DASHBOARD_SUMMARY_SPEC;
      const uses = new Map<string, SummaryUse>();
      const resolve = async (use: SummaryUse) => {
        let decoded: DecodedSummary | null = null;
        let summaryBytes = 0;
        let downloaded = 0;
        try {
          const unbundledCount = [...uses.values()].filter((u) =>
            isUnbundledSummaryFile(u.file.key),
          ).length;
          const read = await readDashboardSummaryViaRollup(
            source,
            use.file,
            summarySpecForCount(baseSpec, unbundledCount),
            fromMs,
            toMs,
            customFields,
            signal,
            { slices: sliceable },
          );
          assertActive();
          summaryBytes = read.byteLength;
          downloaded = read.cached ? 0 : read.downloadedBytes;
          decoded = read.decoded;
        } catch {
          assertActive();
        }
        assertActive();
        const fromSlices =
          decoded && sliceable
            ? resolveSummaryFromSlices(decoded, filterList, edgeOnly)
            : null;
        const matchClass =
          fromSlices === "none"
            ? "none"
            : fromSlices
              ? "all"
              : decoded
                ? classifySummaryAgainstFilters(decoded, filterList, edgeOnly)
                : "partial";
        const interiorBuckets =
          decoded !== null &&
          decoded.rollup.buckets.every(
            (b) => b.t >= fromMs && b.t + MINUTE_MS <= toMs,
          );
        const resolvedSummary =
          fromSlices && fromSlices !== "none" ? fromSlices : decoded;
        const answer =
          decoded && matchClass === "none"
            ? ("none" as const)
            : resolvedSummary &&
                matchClass === "all" &&
                interiorBuckets &&
                isSummaryUsableForFields(resolvedSummary)
              ? resolvedSummary
              : null;
        return { decoded, answer, summaryBytes, downloaded };
      };
      const prefetch = prefetcher(options.concurrency ?? FETCH_CONCURRENCY, (key) =>
        resolve(uses.get(key)!),
      );
      const enqueue = (groups: SummaryUse[][]) => {
        queue.push(...groups);
        for (const use of groups.flat()) {
          uses.set(use.file.key, use);
          void prefetch(use.file.key);
        }
      };
      enqueue(initialPlan.groups);

      while (queue.length > 0) {
        assertActive();
        const group = queue.shift()!;
        const resolved = [];
        for (const use of group) {
          triedSummaries.add(use.file.key);
          const one = await prefetch(use.file.key);
          resolved.push(one);
          if (!one.answer) break;
        }
        if (resolved.every((one) => one.answer)) {
          const covers = new Map(
            group.flatMap((use) => use.covers).map((f) => [f.key, f]),
          );
          for (const { decoded, answer, summaryBytes, downloaded } of resolved) {
            if (decoded!.rollup.hasBytes && answer === "none") {
              aggregator.hasBytes = true;
            }
            if (answer !== "none") aggregator.mergeSummary(answer!);
            if (downloaded > 0) {
              keptRows.fetched++;
              keptRows.downloaded += downloaded;
            } else {
              keptRows.cached++;
              keptRows.cachedBytes += summaryBytes;
            }
            keptRows.bytes += summaryBytes;
            resolvedSummaries++;
          }
          for (const covered of covers.values()) keptRows.rows += covered.rows ?? 0;
        } else if (group.length === 1) {
          const finerAvailable = cachedSummaryFiles.filter(
            (f) => !triedSummaries.has(f.key),
          );
          const subPlan = planFilteredSummaries(
            group[0].covers,
            finerAvailable,
            fromMs,
            toMs,
          );
          enqueue(subPlan.groups);
          for (const rawFile of subPlan.raw) {
            remainingRaw.add(rawFile.key);
          }
        } else {
          // Several summaries answer these raw files together, or none do.
          for (const use of group) {
            for (const rawFile of use.covers) remainingRaw.add(rawFile.key);
          }
        }
      }

      files = files.filter((file) => remainingRaw.has(file.key));
      listed = files.length + summaryUses.length + resolvedSummaries;
      if (!next && topK !== null && searchQuery === undefined && resolvedSummaries > 0) {
        aggregator.boundRankings();
      }
    }
  }
  type GroupRead = {
    use: SummaryUse;
    decoded: DecodedSummary;
    byteLength: number;
    downloaded: number;
  };
  const groupUses = new Map(compactGroups.flat().map((use) => [use.file.key, use]));
  const groupSpec = summarySpecForCount(
    DASHBOARD_SUMMARY_SPEC,
    [...groupUses.values()].filter((u) => isUnbundledSummaryFile(u.file.key)).length,
  );
  const readGroupUse = prefetcher(
    options.concurrency ?? FETCH_CONCURRENCY,
    async (key): Promise<GroupRead | null> => {
      const use = groupUses.get(key)!;
      assertActive();
      try {
        const read = await readDashboardSummaryViaRollup(
          source,
          use.file,
          groupSpec,
          fromMs,
          toMs,
          customFields,
          signal,
        );
        assertActive();
        if (!read.decoded) return null;
        return {
          use,
          decoded: read.decoded,
          byteLength: read.byteLength,
          downloaded: read.cached ? 0 : read.downloadedBytes,
        };
      } catch {
        assertActive();
        return null;
      }
    },
  );
  for (const key of groupUses.keys()) void readGroupUse(key);
  for (const group of compactGroups) {
    const resolved: GroupRead[] = [];
    for (const use of group) {
      assertActive();
      const one = await readGroupUse(use.file.key);
      if (!one) break;
      resolved.push(one);
    }
    const covers = group[0].covers;
    if (
      resolved.length < group.length ||
      !resolved.every(({ decoded }) => isSummaryUsableForFields(decoded))
    ) {
      files.push(...covers);
      listed += covers.length;
      continue;
    }
    const rows = covers.reduce((sum, file) => sum + (file.rows ?? 0), 0);
    keptRows.rows += rows;
    resolved.forEach(({ use, decoded, byteLength, downloaded }, i) => {
      aggregator.mergeSummary(decoded);
      // Not offered to `reuseMemo`, so the next run subtracts and plans these afresh.
      next?.summaries.set(use.file.key, {
        decoded,
        rows: i === 0 ? rows : 0,
        byteLength,
      });
      if (downloaded > 0) {
        keptRows.fetched++;
        keptRows.downloaded += downloaded;
      } else {
        keptRows.cached++;
        keptRows.cachedBytes += byteLength;
      }
      keptRows.bytes += byteLength;
    });
    listed += group.length;
  }
  // File rollups and incremental memos are keyed by custom schema, not card selection.
  const buildFullRollup = topK !== null && fullCards;
  const wanted = [
    ...new Set([
      ...BASE_COLUMNS,
      ...(edgeOnly ? ["edge"] : []),
      ...fields.map(
        (field) => GENERATED_VIRTUAL_CSV_COLUMNS[field] ?? field,
      ),
      ...(sourceCoverageFields.length || buildFullRollup ? ["_fla_source_fields_v1"] : []),
    ]),
  ];
  const duckdb = getDuckDBEngine();
  const scopedKeyOf = (key: string) => `${scope}:${key}`;
  const duckdbScopedKeys: string[] = [];
  const stats: FetchStats = {
    listed,
    fetched: keptRows.fetched,
    cached: keptRows.cached,
    cdnHits: 0,
    rows: keptRows.rows,
    bytes: keptRows.bytes,
    elapsedMs: 0,
    ...(summaryListing
      ? { summaryListing, summaryFiles: summaryUses.length }
      : {}),
  };
  const progress: RunProgress = {
    phase: "cache",
    cached: keptRows.cached,
    toFetch: 0,
    toDecode: 0,
    done: 0,
    downloadedBytes: keptRows.downloaded,
    cachedBytes: keptRows.cachedBytes,
  };
  let reportProgress = false;
  // Quick runs stay silent so the UI doesn't flash; downloads report at once.
  const maybeReportProgress = (force = false) => {
    if (!options.onProgress) return;
    if (force || now() - started >= 250) reportProgress = true;
    if (reportProgress) options.onProgress({ ...progress });
  };
  const runPool = async <T>(
    items: readonly T[],
    handle: (item: T) => Promise<void>,
    lanes = options.concurrency ?? FETCH_CONCURRENCY,
  ) => {
    let next = 0;
    const worker = async () => {
      while (next < items.length) {
        assertActive();
        await handle(items[next++]);
      }
    };
    await Promise.all(
      Array.from(
        {
          length: Math.min(lanes, items.length),
        },
        worker,
      ),
    );
    assertActive();
  };
  const countCached = (rawRows: number, byteLength: number) => {
    stats.cached++;
    stats.rows += rawRows;
    stats.bytes += byteLength;
    progress.cached++;
    progress.cachedBytes += byteLength;
    maybeReportProgress(false);
  };
  const countRead = (cached: boolean, byteLength: number) => {
    if (cached) progress.cachedBytes += byteLength;
    else progress.downloadedBytes += byteLength;
  };

  // Pass 1 merges everything cached summaries can answer and lists the rest, so
  // progress reports only the files that still need fetching or decoding.
  type PendingFile = {
    file: ManifestFile;
    scopedKey: string;
    local: boolean;
    /** Held in OPFS, so `openParquet` opens it without the network. */
    opfs: boolean;
    hadRollup: boolean;
    rollupMeta?: { rawRows: number; minTs: number; maxTs: number };
    summary?: SummaryUse;
    /** Its cached filtered result has rows outside the range: query clipped. */
    clipOnly?: boolean;
    /** Explicit uncovered intervals to read from this file without double-counting bundled hours. */
    clipIntervals?: readonly TimeInterval[];
  };
  const microFiles = new Set<string>();
  let microBytes = 0;
  const wallNow = options.wallNow?.() ?? Date.now();
  const isMicroCandidate = (file: ManifestFile) =>
    Boolean(source.persistFile) &&
    Number.isSafeInteger(file.size) &&
    file.size > 0 &&
    file.size <= 8 * 1024 * 1024 &&
    Date.parse(file.start) < Date.parse(file.end) &&
    Date.parse(file.end) <= Math.min(toMs, wallNow) &&
    !(
      source.fetchRange &&
      !(Date.parse(file.start) >= fromMs && Date.parse(file.end) <= toMs) &&
      Date.parse(file.end) - Date.parse(file.start) >= EDGE_PRUNE_MIN_SPAN_MS
    );
  // A filtered scan or field search reads rows of only its cards' and filters'
  // columns, so it fetches those column chunks rather than the whole file.
  const projectionColumns = dashboardScanColumns(fields, options.filters ?? [], readFields);
  const coverageProjection = projectionColumns
    ? [
        ...projectionColumns,
        ...(sourceCoverageFields.length || buildFullRollup ? ["_fla_source_fields_v1"] : []),
      ]
    : null;
  const selectiveScan = !fullCards || hasFilters || edgeOnly || searchQuery !== undefined;
  const scanColumns = source.fetchRange ? coverageProjection : null;
  const readProjected = scanColumns
    ? projectedReader(
        source,
        scanColumns,
        signal,
        undefined,
        "request",
        selectiveScan ? undefined : { preferRanges: true },
      )
    : null;
  // A file straddling the range edge (the closed hour a relative range starts
  // in) is read only in the row groups its footer says reach into the range.
  const edgeColumns = source.fetchRange
    ? (scanColumns ?? coverageProjection)
    : null;
  const readEdge = edgeColumns
    ? projectedReader(source, edgeColumns, signal, { fromMs, toMs }, "request", { preferRanges: true })
    : null;
  // A 2-minute window is one small row group: a footer round trip would only
  // delay it. Compacts span many windows, each its own row groups.
  const spansRowGroups = (file: ManifestFile) =>
    Date.parse(file.end) - Date.parse(file.start) >= EDGE_PRUNE_MIN_SPAN_MS;
  const wholeReadable = (file: ManifestFile) =>
    searchQuery === undefined &&
    Number.isSafeInteger(file.size) &&
    file.size > 0 &&
    file.size <= WHOLE_READ_MAX_BYTES;
  // A whole file the browser cache holds is read as is; a Range probe would
  // only revalidate the remote copy, which cached bytes never come from.
  const cachedWhole = (entry: PendingFile) =>
    entry.local &&
    !entry.opfs &&
    !microFiles.has(entry.file.key) &&
    wholeReadable(entry.file);
  // Cache hits need no network slot, so they run beside the network pool
  // rather than queueing behind its downloads.
  const cacheReady = (entry: PendingFile) =>
    !entry.summary &&
    (entry.opfs ||
      (entry.local && (!source.openParquet || cachedWhole(entry))));
  // A compact straddling the range start has the longest footer, range and
  // query chain, so it starts first. The open hour changes most and is read
  // next; older hours then fill in.
  const straddlesEdgeFile = (file: ManifestFile) =>
    readEdge !== null && !insideRange(file) && spansRowGroups(file);
  const compareFilesNewestFirst = (a: ManifestFile, b: ManifestFile) =>
    Number(straddlesEdgeFile(b)) - Number(straddlesEdgeFile(a)) ||
    Date.parse(b.end) - Date.parse(a.end);
  const comparePendingNewestFirst = (a: PendingFile, b: PendingFile) =>
    Number(!a.summary && straddlesEdgeFile(a.file)) -
      Number(!b.summary && straddlesEdgeFile(b.file)) ||
    Date.parse(b.file.end) - Date.parse(a.file.end);

  const createStreamingPool = <T>(
    lanes: number,
    handle: (item: T) => Promise<void>,
    compare?: (a: T, b: T) => number,
  ) => {
    const queue: T[] = [];
    let active = 0;
    let firstError: unknown = null;
    let hasError = false;
    const waiters: (() => void)[] = [];
    const notify = () => {
      if (hasError || (active === 0 && queue.length === 0)) {
        for (const wake of waiters.splice(0)) wake();
      }
    };
    const pump = () => {
      while (!hasError && active < lanes && queue.length > 0) {
        try {
          assertActive();
        } catch (error) {
          hasError = true;
          firstError = error;
          queue.length = 0;
          notify();
          return;
        }
        const item = queue.shift()!;
        active++;
        Promise.resolve()
          .then(() => handle(item))
          .then(
            () => {
              active--;
              pump();
              notify();
            },
            (error: unknown) => {
              active--;
              if (!hasError) {
                hasError = true;
                firstError = error;
                queue.length = 0;
              }
              notify();
            },
          );
      }
    };
    return {
      push(item: T) {
        if (hasError) return;
        if (compare) {
          let idx = queue.length;
          while (idx > 0 && compare(item, queue[idx - 1]) < 0) idx--;
          queue.splice(idx, 0, item);
        } else {
          queue.push(item);
        }
        pump();
      },
      pending() {
        return hasError || active > 0 || queue.length > 0;
      },
      async drain() {
        pump();
        while (!hasError && (active > 0 || queue.length > 0)) {
          await new Promise<void>((resolve) => waiters.push(resolve));
        }
        if (hasError) throw firstError;
      },
    };
  };

  const readPendingRef: { run?: (entry: PendingFile) => Promise<void> } = {};
  const streamLanes = options.concurrency ?? FETCH_CONCURRENCY;
  const cachePool = createStreamingPool<PendingFile>(
    streamLanes,
    (entry) => readPendingRef.run!(entry),
  );
  const netPool = createStreamingPool<PendingFile>(
    streamLanes,
    (entry) => readPendingRef.run!(entry),
    comparePendingNewestFirst,
  );
  let toFetch = 0;
  let toDecode = 0;
  const addPending = async (entry: Omit<PendingFile, "local" | "opfs">) => {
    assertActive();
    const inMemory = Boolean(
      entry.summary && hasCachedSummaryRollup(source, entry.file, DASHBOARD_SUMMARY_SPEC),
    );
    const local =
      inMemory ||
      Boolean(
        await source.hasFile?.(entry.file.key, {
          identity: wholeFileIdentity(source.cacheScope, entry.file),
          expectedEtag: entry.file.etag,
        }),
      );
    assertActive();
    const opfs =
      !local &&
      !entry.summary &&
      Boolean(
        source.openParquet &&
        (await source.hasPersistentFile?.(entry.file, signal, variant)),
      );
    assertActive();
    if (
      !entry.summary &&
      !local &&
      !opfs &&
      source.openParquet &&
      isMicroCandidate(entry.file) &&
      !microFiles.has(entry.file.key) &&
      microFiles.size < 128 &&
      microBytes + entry.file.size <= 8 * 1024 * 1024
    ) {
      microFiles.add(entry.file.key);
      microBytes += entry.file.size;
    }
    if (local || opfs) toDecode++;
    else toFetch++;
    progress.toFetch = toFetch;
    progress.toDecode = toDecode;
    progress.phase = "files";
    const resolved: PendingFile = { ...entry, local, opfs };
    if (cacheReady(resolved)) cachePool.push(resolved);
    else netPool.push(resolved);
  };
  const classify = async (
    file: ManifestFile,
    clipIntervals = rawClipIntervals.get(file.key),
  ) => {
    const scopedKey = scopedKeyOf(file.key);
    if (clipIntervals) {
      await addPending({
        file,
        scopedKey,
        hadRollup: false,
        clipOnly: true,
        clipIntervals,
      });
      return;
    }
    let clipOnly = false;
    if (filteredCaching) {
      const cached = await source.readFilteredResult!(filteredId(file)).catch(
        () => {
          assertActive();
          return null;
        },
      );
      assertActive();
      if (cached && isInteriorRollup(cached.data, fromMs, toMs)) {
        aggregator.mergeSummary({
          rollup: cached.data,
          truncated: cached.truncated,
          ipSketch: null,
        });
        aggregator.boundRankings();
        countCached(cached.rawRows, cached.byteLength);
        return;
      }
      clipOnly = cached !== null;
    }
    const cachedRollup = (await source.readRollup?.(file.key, variant)) ?? null;
    assertActive();
    const activeRollup = cachedRollup
      ? getEffectiveRollup(cachedRollup, edgeOnly)
      : null;

    if (hasFilters) {
      if (cachedRollup && countedFilters &&
          sourceCoverageFields.every((field) => cachedRollup.sourceFields?.includes(field))) {
        const matchClass = activeRollup
          ? classifyRollupAgainstFilters(activeRollup, filterList)
          : classifyRollupAgainstFilters(cachedRollup, filterList) === "none"
            ? "none"
            : "partial";
        if (matchClass === "none") {
          if (cachedRollup.hasBytes) aggregator.hasBytes = true;
          countCached(cachedRollup.rawRows, cachedRollup.byteLength);
          return;
        }
        if (
          matchClass === "all" &&
          activeRollup &&
          isInteriorRollup(activeRollup, fromMs, toMs)
        ) {
          aggregator.mergeRollup(activeRollup);
          countCached(cachedRollup.rawRows, cachedRollup.byteLength);
          return;
        }
      }
      const existing = lease.getFileMeta(scopedKey);
      if (existing) {
        duckdbScopedKeys.push(scopedKey);
        countCached(existing.rawRows, existing.byteLength);
        return;
      }
      await addPending({
        file,
        scopedKey,
        hadRollup: false,
        clipOnly,
        rollupMeta: cachedRollup
          ? {
              rawRows: cachedRollup.rawRows,
              minTs: cachedRollup.minTs,
              maxTs: cachedRollup.maxTs,
            }
          : undefined,
      });
      return;
    }

    if (cachedRollup && searchQuery === undefined) {
      if (activeRollup && isInteriorRollup(activeRollup, fromMs, toMs)) {
        aggregator.mergeRollup(activeRollup);
        next?.interior.set(file.key, unitMeta(activeRollup, cachedRollup));
        countCached(cachedRollup.rawRows, cachedRollup.byteLength);
        return;
      }
    }
    // DuckDB answers top values only, which cannot be subtracted later.
    if (!next) {
      const existing = lease.getFileMeta(scopedKey);
      if (existing) {
        duckdbScopedKeys.push(scopedKey);
        countCached(
          cachedRollup?.rawRows ?? existing.rawRows,
          cachedRollup?.byteLength ?? existing.byteLength,
        );
        return;
      }
    }
    await addPending({
      file,
      scopedKey,
      hadRollup: Boolean(cachedRollup),
      clipOnly,
    });
  };
  const probeLanes = options.concurrency ?? CACHE_PROBE_CONCURRENCY;
  const probeItems: (
    | { kind: "summary"; summary: SummaryUse }
    | { kind: "file"; file: ManifestFile }
  )[] = [
    ...[...summaryUses]
      .sort((a, b) => Date.parse(b.file.end) - Date.parse(a.file.end))
      .map((summary) => ({ kind: "summary" as const, summary })),
    ...[...files]
      .sort(compareFilesNewestFirst)
      .map((file) => ({ kind: "file" as const, file })),
  ];
  const finishFile = () => {
    progress.done++;
    maybeReportProgress(false);
  };

  const summaryRejections: Partial<Record<SummaryRejectionReason, number>> = {};
  const summaryRejectKinds: Partial<Record<string, number>> = {};
  const summaryRejectErrors = new Set<string>();
  const summaryKindOf = (key: string) =>
    key.includes("/day_bundle=")
      ? "day"
      : key.includes("/open_bundle=")
        ? "open"
        : key.includes("/hour_bundle=")
          ? "hour"
          : "summary";
  const recordSummaryRejection = (
    reason: SummaryRejectionReason,
    key: string,
    error?: unknown,
  ) => {
    summaryRejections[reason] = (summaryRejections[reason] ?? 0) + 1;
    const kind = summaryKindOf(key);
    summaryRejectKinds[kind] = (summaryRejectKinds[kind] ?? 0) + 1;
    if (error !== undefined) {
      summaryRejectErrors.add(error instanceof Error ? error.name || "Error" : typeof error);
    }
  };
  const classifySummaryUnusable = (
    summary: Pick<DecodedSummary, "truncated" | "sourceFields" | "missingFields">,
    allowMissingSupplement = false,
  ): SummaryRejectionReason => {
    if (!allowMissingSupplement && summary.missingFields?.some((field) => fields.includes(field))) {
      return "missing_fields";
    }
    if (searchQuery !== undefined && !sourceCoverageFields.every((field) => summary.sourceFields?.has(field))) {
      return "source_coverage";
    }
    return "truncated_fields";
  };

  const readSummary = async (summary: SummaryUse) => {
    assertActive();
    let decoded: DecodedSummary | null = null;
    let summaryBytes = 0;
    let stage: "read" | "supplement_list" | "supplement" = "read";
    let fallbackCovers = summary.covers;
    let rejectedRecorded = false;
    try {
      const tailSpec = summarySpecForCount(
        DASHBOARD_SUMMARY_SPEC,
        summaryUses.filter((u) => isUnbundledSummaryFile(u.file.key)).length,
      );
      const read = await readDashboardSummaryViaRollup(
        source,
        summary.file,
        tailSpec,
        fromMs,
        toMs,
        customFields,
        signal,
        { allowMissingCustom: canSupplementMissing },
      );
      assertActive();
      summaryBytes = read.byteLength;
      stats.bytes += summaryBytes;
      countRead(read.cached, read.cached ? summaryBytes : read.downloadedBytes);
      if (read.cached) stats.cached++;
      else stats.fetched++;
      if (isCdnHit(read.cdn)) stats.cdnHits++;
      decoded = read.decoded;
      if (!decoded) {
        recordSummaryRejection(read.rejectReason ?? "decode_null", summary.file.key);
        rejectedRecorded = true;
      } else if (isSummaryUsableForFields(decoded, canSupplementMissing)) {
        const missing = canSupplementMissing
          ? (decoded.missingFields?.filter((f) => fields.includes(f)) ?? [])
          : [];
        if (missing.length > 0) {
          const clipIv = summaryFallbackIntervals.get(summary.file.key);
          if (lazySummaryKeys.has(summary.file.key) && clipIv) {
            stage = "supplement_list";
            fallbackCovers = await ensureRawForInterval(clipIv);
            assertActive();
          }
        }
        if (missing.length > 0 && fallbackCovers.length > 0) {
          stage = "supplement";
          const clipIv = summaryFallbackIntervals.get(summary.file.key);
          const suppFrom = clipIv?.startMs ?? fromMs;
          const suppTo = clipIv?.endMs ?? toMs;
          const suppCols = [
            ...new Set([
              "timestamp",
              "sample_prob",
              ...missing.map((f) => GENERATED_VIRTUAL_CSV_COLUMNS[f] ?? f),
            ]),
          ];
          const suppAgg = new Aggregator(suppFrom, suppTo, missing);
          const reader = source.fetchRange
            ? getSupplementReader(suppCols, suppFrom, suppTo)
            : null;
          await runPool(
            fallbackCovers,
            async (cover) => {
              assertActive();
              let bytes: ArrayBuffer;
              let downloaded: number;
              let empty = false;
              if (reader) {
                const proj = await reader(cover);
                assertActive();
                const readProj = await proj.read();
                assertActive();
                downloaded = readProj.downloaded;
                empty = Boolean(proj.empty);
                bytes = readProj.bytes;
              } else {
                const lane = rawLaneForBytes(cover.size);
                const whole = await fetchLanes.run(
                  lane,
                  () => {
                    assertActive();
                    return source.fetchFile(cover.key, signal, {
                      priority: lane === "large" ? "low" : "high",
                    });
                  },
                  signal,
                );
                assertActive();
                downloaded = whole.cached ? 0 : whole.bytes.byteLength;
                if (isCdnHit(whole.cdn)) stats.cdnHits++;
                bytes = whole.bytes;
              }
              stats.listed++;
              if (downloaded > 0) stats.fetched++;
              else stats.cached++;
              stats.bytes += downloaded;
              countRead(!downloaded, downloaded || bytes.byteLength);
              if (empty) return;
              const rawDecoded = await readColumns(bytes, suppCols);
              assertActive();
              if (rawDecoded.rows && !rawDecoded.columns.has("timestamp")) {
                throw new Error("Dashboard supplement has no timestamp column");
              }
              suppAgg.add(rawDecoded.rows, rawDecoded.columns);
            },
            options.concurrency ?? FETCH_CONCURRENCY,
          );
          assertActive();
          const suppRollup = suppAgg.toRollupData();
          if (!countsEqual(suppRollup.totalRequests, decoded.rollup.totalRequests)) {
            throw new Error("Dashboard supplement does not cover the summary");
          }
          const counts = { ...decoded.rollup.counts };
          const nonNull = { ...decoded.rollup.nonNull };
          for (const f of missing) {
            if (suppRollup.counts[f]?.length) counts[f] = suppRollup.counts[f];
            else delete counts[f];
            nonNull[f] = suppRollup.nonNull[f] ?? 0;
          }
          const missingSet = new Set(missing);
          const remainingMissing =
            decoded.missingFields?.filter((f) => !missingSet.has(f)) ?? [];
          decoded = {
            ...decoded,
            rollup: { ...decoded.rollup, counts, nonNull },
            missingFields: remainingMissing.length ? remainingMissing : undefined,
          };
        }
      }
    } catch (error) {
      assertActive();
      if (stage === "supplement_list") throw error;
      const reason: SummaryRejectionReason =
        stage === "supplement"
          ? error instanceof Error && error.message === "Dashboard supplement does not cover the summary"
            ? "supplement_mismatch"
            : "supplement_error"
          : error instanceof MissingCloudFileError
            ? "missing_file"
            : "read_error";
      recordSummaryRejection(reason, summary.file.key, error);
      rejectedRecorded = true;
      decoded = null;
    }
    assertActive();
    if (decoded && isSummaryUsableForFields(decoded)) {
      aggregator.mergeSummary(decoded);
      let rows = 0;
      if (summaryFallbackIntervals.has(summary.file.key)) {
        rows = summary.file.rows ?? 0;
      } else {
        for (const file of summary.covers) rows += file.rows ?? 0;
      }
      stats.rows += rows;
      next?.summaries.set(summary.file.key, {
        decoded,
        rows,
        byteLength: summaryBytes,
      });
    } else {
      if (decoded && !rejectedRecorded) {
        recordSummaryRejection(classifySummaryUnusable(decoded), summary.file.key);
      }
      // Unreadable, retired, truncated, or another version: read its windows instead.
      const clipIv = summaryFallbackIntervals.get(summary.file.key);
      if (clipIv) usedClippedFallback = true;
      if (lazySummaryKeys.has(summary.file.key) && clipIv) {
        fallbackCovers = await ensureRawForInterval(clipIv);
        assertActive();
      }
      stats.listed += fallbackCovers.length;
      const orderedCovers = [...fallbackCovers].sort(compareFilesNewestFirst);
      for (const file of orderedCovers) {
        await classify(file, clipIv ? [clipIv] : undefined);
      }
      progress.toFetch = toFetch;
      progress.toDecode = toDecode;
    }
    finishFile();
  };

  const querySelective = (
    files: readonly ParquetAccess[],
    target: Aggregator,
    qFromMs = fromMs,
    qToMs = toMs,
  ) =>
    duckdb.queryParquetIntoAggregator(
      files,
      qFromMs,
      qToMs,
      options.filters ?? [],
      target,
      {
        edgeOnly,
        topK: null,
        allValuesFields: [ALL_VALUES_FIELD],
        signal,
        fieldSearch: searchQuery === undefined
          ? undefined : { field: fields[0], query: searchQuery },
        sourceCoverageFields,
        ...(target !== aggregator ? { captureSourceCoverageFields: cardFields } : {}),
        context: lease.readContext(),
      },
      readFields,
    );
  const queryWholeFiles = (
    batch: readonly { access: ParquetAccess; target: Aggregator }[],
  ) =>
    duckdb.queryParquetPerFile(
      batch.map(({ access, target }) => ({
        access,
        target,
        fromMs: -Infinity,
        toMs: Infinity,
      })),
      options.filters ?? [],
      { edgeOnly, topK: null, signal, context: lease.readContext(), sourceCoverageFields },
      readFields,
    );
  // DuckDB answers one query at a time and each pays a fixed cost, so files
  // that arrive while it is busy share the next query. A `target` entry wants
  // its own whole-file result; the rest merge clipped into the aggregator.
  const selectiveQueue: {
    access: ParquetAccess;
    size: number;
    target?: Aggregator;
    settle: (error?: unknown) => void;
  }[] = [];
  let selectiveBusy = false;
  const drainSelective = () => {
    if (selectiveBusy || selectiveQueue.length === 0) return;
    selectiveBusy = true;
    const perFile = Boolean(selectiveQueue[0].target);
    let count = 1;
    let bytes = selectiveQueue[0].size;
    while (
      count < Math.min(selectiveQueue.length, SELECTIVE_BATCH_FILES) &&
      Boolean(selectiveQueue[count].target) === perFile &&
      bytes + selectiveQueue[count].size <= SELECTIVE_BATCH_BYTES
    ) {
      bytes += selectiveQueue[count++].size;
    }
    const batch = selectiveQueue.splice(0, count);
    // readContext() throws synchronously once the engine is poisoned or the
    // lease is released; the batch must still settle so its files release locks.
    Promise.resolve()
      .then(() =>
        perFile
          ? queryWholeFiles(
              batch.map(({ access, target }) => ({ access, target: target! })),
            )
          : querySelective(
              batch.map((queued) => queued.access),
              aggregator,
            ),
      )
      .then(
        () => batch.forEach((queued) => queued.settle()),
        (error: unknown) => batch.forEach((queued) => queued.settle(error ?? new Error("Cloud query failed"))),
      )
      .finally(() => {
        selectiveBusy = false;
        drainSelective();
      });
  };
  const queueSelective = (
    access: ParquetAccess,
    size: number,
    target?: Aggregator,
  ) =>
    new Promise<void>((resolve, reject) => {
      selectiveQueue.push({
        access,
        size: Number.isSafeInteger(size) && size > 0 ? size : 0,
        target,
        settle: (error) => (error === undefined ? resolve() : reject(error)),
      });
      drainSelective();
    });

  let wholeHeld = 0;
  const wholeWaiters: (() => void)[] = [];
  const acquireWhole = async (size: number) => {
    while (wholeHeld > 0 && wholeHeld + size > WHOLE_READ_INFLIGHT_BYTES) {
      await new Promise<void>((resolve) => wholeWaiters.push(resolve));
      assertActive();
    }
    wholeHeld += size;
  };
  const releaseWhole = (size: number) => {
    if (size === 0) return;
    wholeHeld -= size;
    for (const wake of wholeWaiters.splice(0)) wake();
  };

  const clippedReaders = new Map<string, ReturnType<typeof projectedReader>>();
  const getClippedReader = (intervals: readonly TimeInterval[]) => {
    const key = intervals.map((iv) => `${iv.startMs}-${iv.endMs}`).join(",");
    let reader = clippedReaders.get(key);
    if (!reader) {
      reader = projectedReader(source, edgeColumns!, signal, {
        fromMs: intervals[0].startMs,
        toMs: intervals[intervals.length - 1].endMs,
        intervals,
      }, "request", { preferRanges: true });
      clippedReaders.set(key, reader);
    }
    return reader;
  };
  const readPending = async (entry: PendingFile) => {
    assertActive();
    const { file, scopedKey, hadRollup, rollupMeta } = entry;
    if (entry.summary) {
      await readSummary(entry.summary);
      return;
    }
    if (source.openParquet) {
      stats.selectiveIOUnmeasured = true;
      let downloaded = false;
      if (microFiles.has(file.key)) {
        try {
          assertActive();
          const persisted = await source.persistFile?.(file, signal, variant);
          assertActive();
          downloaded = Boolean(persisted?.downloaded);
          if (downloaded) {
            stats.bytes += file.size;
            progress.downloadedBytes += file.size;
          }
        } catch {
          assertActive();
        }
      }
      assertActive();
      let access = cachedWhole(entry)
        ? null
        : await source.openParquet(file, signal, variant);
      try {
        assertActive();
      } catch (error) {
        access?.release?.();
        throw error;
      }
      let wholeBytes = 0;
      // DuckDB-wasm reads HTTP ranges with serial synchronous XHRs, about two
      // round trips per 32 KiB for a full-card scan; project columns or fetch whole
      // in the async pool instead.
      const useEdgeReader =
        entry.clipIntervals !== undefined
          ? edgeColumns !== null
          : readEdge !== null && !insideRange(file) && spansRowGroups(file);
      const canProjectHttp =
        (readProjected !== null || useEdgeReader) &&
        Number.isSafeInteger(file.size) &&
        file.size > 0;
      if (
        access === null ||
        (access.kind === "http" && (wholeReadable(file) || canProjectHttp))
      ) {
        access?.release?.();
        // A whole file the browser already holds costs no transfer.
        const isCompactFallback =
          !selectiveScan && spansRowGroups(file) && file.size > wholeReadLimits.anyUpToBytes;
        const reader =
          entry.clipIntervals && edgeColumns && source.fetchRange
            ? getClippedReader(entry.clipIntervals)
            : useEdgeReader
              ? readEdge
              : selectiveScan || isCompactFallback
                ? readProjected
                : null;
        const projected =
          reader && (!entry.local || !wholeReadable(file))
            ? await reader(file)
            : null;
        assertActive();
        if (projected?.empty) {
          const emptyRead = await projected.read();
          assertActive();
          const footerDownloaded = emptyRead.downloaded ?? 0;
          if (footerDownloaded > 0) {
            downloaded = true;
            stats.bytes += footerDownloaded;
            progress.downloadedBytes += footerDownloaded;
          }
          if (downloaded) {
            stats.fetched++;
            if (footerDownloaded > 0) {
              progress.rangedFiles = (progress.rangedFiles ?? 0) + 1;
            }
          } else {
            stats.cached++;
            progress.cachedBytes += file.size;
          }
          finishFile();
          return;
        }
        const held = projected ? projected.bytes : file.size;
        await acquireWhole(held);
        wholeBytes = held;
        let whole: { bytes: ArrayBuffer; cached: boolean; downloaded?: number; schema?: ParquetQuerySchema | null };
        try {
          assertActive();
          whole = projected
            ? await projected.read()
            : await fetchLanes.run(
                rawLaneForBytes(file.size),
                () => {
                  assertActive();
                  return source.fetchFile(file.key, signal, {
                    transfer: true,
                    priority: rawLaneForBytes(file.size) === "large" ? "low" : "high",
                    identity: wholeFileIdentity(source.cacheScope, file),
                    expectedEtag: file.etag,
                  });
                },
                signal,
              );
          assertActive();
        } catch (error) {
          releaseWhole(wholeBytes);
          throw error;
        }
        if (!whole.cached) {
          downloaded = true;
          stats.bytes += whole.downloaded ?? whole.bytes.byteLength;
          progress.downloadedBytes += whole.downloaded ?? whole.bytes.byteLength;
        }
        access = { kind: "buffer", bytes: whole.bytes, cached: whole.cached, schema: whole.schema };
      }
      let released = false;
      try {
        const completeRollup =
          buildFullRollup &&
          !hasFilters &&
          !edgeOnly &&
          !entry.clipIntervals &&
          Boolean(source.writeRollup) &&
          Date.parse(file.start) >= fromMs &&
          Date.parse(file.end) <= toMs;
        const target = completeRollup
          ? new Aggregator(fromMs, toMs, cardFields)
          : aggregator;
        const whole =
          filteredCaching &&
          !entry.clipOnly &&
          !entry.clipIntervals &&
          insideRange(file)
            ? new Aggregator(-Infinity, Infinity, fields)
            : null;
        let filtered: FilteredFileResult | null = null;
        if (whole) {
          await queueSelective(access, file.size, whole);
          assertActive();
          filtered = {
            data: whole.toRollupData(),
            truncated: whole.truncatedFields(),
            rawRows: file.rows,
            byteLength: file.size,
          };
        }
        if (filtered && isInteriorRollup(filtered.data, fromMs, toMs)) {
          aggregator.mergeSummary({
            rollup: filtered.data,
            truncated: filtered.truncated,
            ipSketch: null,
          });
          aggregator.boundRankings();
        } else if (completeRollup) {
          await querySelective([access], target);
          assertActive();
        } else if (entry.clipIntervals) {
          for (const iv of entry.clipIntervals) {
            await querySelective([access], aggregator, iv.startMs, iv.endMs);
            assertActive();
          }
        } else {
          // Rows logged outside the file's window still need clipping.
          await queueSelective(access, file.size);
          assertActive();
        }
        released = true;
        access.release?.();
        releaseWhole(wholeBytes);
        wholeBytes = 0;
        if (completeRollup) {
          const rollup = target.toRollup(file.key, file.rows, file.size);
          const truncated = Object.entries(target.result().cards)
            .filter(([, card]) => card.approximate)
            .map(([field]) => field);
          aggregator.mergeSummary({ rollup, truncated, ipSketch: null });
          aggregator.boundRankings();
          if (truncated.length === 0 && rollup.totalRequests === file.rows) {
            assertActive();
            await source.writeRollup?.(file.key, rollup, variant);
            assertActive();
          }
        }
        if (filtered) {
          assertActive();
          await source.writeFilteredResult!(filteredId(file), filtered).catch(
            (error: unknown) => {
              assertActive();
              console.warn("fla: filtered result cache write failed", error);
            },
          );
          assertActive();
        }
        if (!next && topK !== null && searchQuery === undefined) {
          aggregator.boundRankings();
        }
        let aggregateEntries = aggregator.buckets.size;
        let aggregateBytes = aggregator.buckets.size * 96;
        for (const counts of aggregator.counts.values()) {
          aggregateEntries += counts.size;
          for (const value of counts.keys()) {
            aggregateBytes +=
              48 + (typeof value === "string" ? value.length * 2 : 8);
          }
        }
        if (aggregateEntries > 200_000 || aggregateBytes > 64 * 1024 * 1024) {
          throw new Error(
            "The selective query exceeds the browser aggregate budget; choose a shorter range or add a filter.",
          );
        }
        if (access.cached && !downloaded) {
          stats.cached++;
          progress.cachedBytes += file.size;
        } else {
          stats.fetched++;
          if (!downloaded) progress.rangedFiles = (progress.rangedFiles ?? 0) + 1;
        }
      } finally {
        if (!released) access.release?.();
        releaseWhole(wholeBytes);
      }
      finishFile();
      return;
    }
    if (hasFilters) {
      // DuckDB keeps the rows, so hand it the only copy of the bytes.
      assertActive();
      const lane = rawLaneForBytes(file.size);
      const { bytes, cached, cdn } = await fetchLanes.run(
        lane,
        () => {
          assertActive();
          return source.fetchFile(file.key, signal, {
            transfer: true,
            priority: lane === "large" ? "low" : "high",
            identity: wholeFileIdentity(source.cacheScope, file),
            expectedEtag: file.etag,
          });
        },
        signal,
      );
      assertActive();
      const meta = await lease.ingestFile(
        scopedKey,
        file.key,
        bytes,
        rollupMeta,
        signal,
      );
      assertActive();
      duckdbScopedKeys.push(scopedKey);
      stats.rows += meta.rawRows;
      stats.bytes += meta.byteLength;
      countRead(cached, meta.byteLength);
      if (cached) stats.cached++;
      else stats.fetched++;
      if (isCdnHit(cdn)) stats.cdnHits++;
      finishFile();
      return;
    }

    // Re-read rather than hold every boundary rollup through pass 1.
    assertActive();
    const cachedRollup = hadRollup
      ? ((await source.readRollup?.(file.key, variant)) ?? null)
      : null;
    assertActive();
    const lane = rawLaneForBytes(file.size);
    const { bytes, cached, cdn } = await fetchLanes.run(
      lane,
      () => {
        assertActive();
        return source.fetchFile(file.key, signal, {
          priority: lane === "large" ? "low" : "high",
          identity: wholeFileIdentity(source.cacheScope, file),
          expectedEtag: file.etag,
        });
      },
      signal,
    );
    assertActive();
    const decoded = await readColumns(bytes, wanted);
    assertActive();
    if (!decoded.columns.has("timestamp")) {
      throw new Error(`${file.key} has no timestamp column`);
    }
    if (requiredSources.size) {
      const timestamps = decoded.columns.get("timestamp")!;
      const markers = decoded.columns.get("_fla_source_fields_v1");
      let previous: unknown = Symbol();
      for (let i = 0; i < decoded.rows; i++) {
        const ts = timestampMs(timestamps[i]);
        if (ts === null || ts < fromMs || ts >= toMs) continue;
        const marker = markers?.[i];
        if (marker != null && marker === previous) continue;
        previous = marker;
        if (sourceFieldsFromRow(marker, requiredSources, (field) => decoded.columns.get(field)?.[i]).size !== requiredSources.size) {
          throw new SourceCoverageError();
        }
      }
    }
    if (entry.clipIntervals) {
      for (const iv of entry.clipIntervals) {
        const slice = new Aggregator(iv.startMs, iv.endMs, fields);
        slice.add(decoded.rows, decoded.columns);
        aggregator.mergeRollup(slice.toRollupData());
      }
    } else if (buildFullRollup) {
      let rollupToWrite: FileRollup | null = null;
      let rollupForFile = cachedRollup;
      if (!rollupForFile) {
        const fileAgg = new Aggregator(-Infinity, Infinity, cardFields);
        fileAgg.add(decoded.rows, decoded.columns, true);
        rollupForFile = fileAgg.toRollup(
          file.key,
          decoded.rows,
          bytes.byteLength,
        );
        const available = new Set(cardFields.map((field) => GENERATED_VIRTUAL_CSV_COLUMNS[field] ?? field));
        const markers = decoded.columns.get("_fla_source_fields_v1");
        const timestamps = decoded.columns.get("timestamp")!;
        let previous: unknown = Symbol();
        for (let i = 0; i < decoded.rows && available.size; i++) {
          if (timestampMs(timestamps[i]) === null || (markers?.[i] != null && markers[i] === previous)) continue;
          previous = markers?.[i];
          const covered = sourceFieldsFromRow(previous, available, (field) => decoded.columns.get(field)?.[i]);
          for (const field of available) if (!covered.has(field)) available.delete(field);
        }
        rollupForFile.sourceFields = [...available];
        if (!isRollupCompatibleWithEdgeOnly(rollupForFile, true)) {
          const edgeAgg = new Aggregator(
            -Infinity,
            Infinity,
            cardFields,
            [],
            true,
          );
          edgeAgg.add(decoded.rows, decoded.columns, false);
          rollupForFile.edgeRollup = edgeAgg.toRollupData();
          rollupForFile.edgeRollup.sourceFields = rollupForFile.sourceFields;
        }
        rollupToWrite = rollupForFile;
      } else if (
        !isRollupCompatibleWithEdgeOnly(rollupForFile, true) &&
        !rollupForFile.edgeRollup
      ) {
        const edgeAgg = new Aggregator(
          -Infinity,
          Infinity,
          cardFields,
          [],
          true,
        );
        edgeAgg.add(decoded.rows, decoded.columns, false);
        rollupForFile = {
          ...rollupForFile,
          edgeRollup: edgeAgg.toRollupData(),
        };
        rollupToWrite = rollupForFile;
      }

      const effectiveRollup = getEffectiveRollup(rollupForFile, edgeOnly);
      if (effectiveRollup && isInteriorRollup(effectiveRollup, fromMs, toMs)) {
        aggregator.mergeRollup(effectiveRollup);
        next?.interior.set(file.key, unitMeta(effectiveRollup, rollupForFile));
      } else if (next) {
        const slice = new Aggregator(fromMs, toMs, fields);
        slice.add(decoded.rows, decoded.columns);
        const data = slice.toRollupData();
        aggregator.mergeRollup(data);
        next.boundary.set(file.key, {
          data,
          rawRows: decoded.rows,
          byteLength: bytes.byteLength,
        });
      } else {
        aggregator.add(decoded.rows, decoded.columns);
      }
      if (rollupToWrite && source.writeRollup) {
        assertActive();
        void Promise.resolve(
          source.writeRollup(file.key, rollupToWrite, variant),
        ).catch(() => {});
      }
    } else {
      aggregator.add(decoded.rows, decoded.columns);
    }
    stats.rows += decoded.rows;
    stats.bytes += bytes.byteLength;
    countRead(cached, bytes.byteLength);
    if (cached) stats.cached++;
    else stats.fetched++;
    if (isCdnHit(cdn)) stats.cdnHits++;
    finishFile();
  };
  readPendingRef.run = readPending;
  await runPool(
    probeItems,
    (item) =>
      item.kind === "summary"
        ? addPending({
            file: item.summary.file,
            scopedKey: scopedKeyOf(item.summary.file.key),
            hadRollup: false,
            summary: item.summary,
          })
        : classify(item.file),
    probeLanes,
  );
  progress.toFetch = toFetch;
  progress.toDecode = toDecode;
  progress.phase = "files";
  if (toFetch + toDecode > 0) maybeReportProgress(toFetch > 0);
  while (cachePool.pending() || netPool.pending()) {
    await Promise.all([cachePool.drain(), netPool.drain()]);
  }
  progress.phase = "aggregate";
  maybeReportProgress(false);
  if (duckdbScopedKeys.length > 0) {
    await duckdb.queryIntoAggregator(
      duckdbScopedKeys,
      fromMs,
      toMs,
      options.filters ?? [],
      aggregator,
      {
        edgeOnly,
        topK,
        allValuesFields: [ALL_VALUES_FIELD],
        rankedFields: RANKED_FIELDS,
        signal,
        fieldSearch: searchQuery === undefined
          ? undefined : { field: fields[0], query: searchQuery },
        sourceCoverageFields,
        context: lease.readContext(),
      },
    );
  }
  generation.assertCurrent();
  signal?.throwIfAborted();
  if (next && !usedClippedFallback) {
    aggregator.hasBytes =
      [...next.interior.values()].some((meta) => meta.hasBytes) ||
      [...next.boundary.values()].some((slice) => slice.data.hasBytes) ||
      [...next.summaries.values()].some((kept) => kept.decoded.rollup.hasBytes);
    memos.set(scope, next);
    for (const key of memos.keys()) {
      if (memos.size <= MEMO_SCOPES) break;
      memos.delete(key);
    }
  }
  if (Object.keys(summaryRejections).length > 0) {
    stats.summaryRejections = summaryRejections;
    const formatCounts = (counts: Partial<Record<string, number>>) =>
      Object.entries(counts)
        .filter(([, count]) => typeof count === "number" && count > 0)
        .map(([k, count]) => `${k}=${count}`)
        .join(",");
    const errors = summaryRejectErrors.size ? ` errors=${[...summaryRejectErrors].join(",")}` : "";
    console.warn(
      `fla: dashboard summary rejected reasons=${formatCounts(summaryRejections)} kinds=${formatCounts(summaryRejectKinds)}${errors}`,
    );
  }
  return { aggregator, stats, started, now };
}

export async function runDashboard(
  source: FileSource,
  options: EngineOptions,
): Promise<DashboardResult> {
  const duckdb = getDuckDBEngine();
  const generation = await duckdb.beginRequest();
  generation.assertCurrent();
  options.signal?.throwIfAborted();
  const lease = duckdb.lease(columnFields(options));
  const { builtinFields } = options;
  const builtins = builtinFields
    ? CARD_FIELDS.filter((field) => builtinFields.includes(field))
    : CARD_FIELDS;
  const { aggregator, stats, started, now } = await collectAggregator(
    source,
    options,
    [...builtins, ...(options.customFields ?? []).map((field) => field.id)],
    TOP_N,
    lease,
  ).finally(() => lease.release());
  generation.assertCurrent();
  options.signal?.throwIfAborted();
  const aggregated = aggregator.result();
  // The kept aggregate's buckets change on the next refresh.
  aggregated.buckets = aggregated.buckets.map((bucket) => ({ ...bucket }));
  stats.elapsedMs = Math.round(now() - started);
  sendBeacon(source, stats);
  return { from: options.from, to: options.to, ...aggregated, stats };
}

export async function searchFieldValues(
  source: FileSource,
  options: SearchFieldOptions,
): Promise<{ value: Scalar; count: number }[]> {
  const filters = (options.filters ?? []).filter(
    (f) => f.field !== options.column,
  );
  const duckdb = getDuckDBEngine();
  const generation = await duckdb.beginRequest();
  generation.assertCurrent();
  options.signal?.throwIfAborted();
  const lease = duckdb.lease(options.customFields);
  const { aggregator } = await collectAggregator(
    source,
    {
      from: options.from,
      to: options.to,
      filters,
      edgeOnly: options.edgeOnly,
      manifest: options.manifest,
      signal: options.signal,
      concurrency: options.concurrency,
      now: options.now,
      customFields: options.customFields,
    },
    [options.column],
    null,
    lease,
    options.query,
    options.query.trim() === "" && (options.limit ?? 100) <= 500,
  ).finally(() => lease.release());
  generation.assertCurrent();
  options.signal?.throwIfAborted();
  return aggregator.searchValues(
    options.column,
    options.query,
    options.limit ?? 100,
  );
}

function sendBeacon(source: FileSource, stats: FetchStats): void {
  try {
    void Promise.resolve(
      source.beacon?.({
        files_listed: stats.listed,
        files_fetched: stats.fetched,
        files_cached: stats.cached,
        cdn_hits: stats.cdnHits,
        ...(!stats.selectiveIOUnmeasured
          ? {
              rows_scanned: stats.rows,
              bytes_scanned: stats.bytes,
            }
          : {}),
        duration_ms: stats.elapsedMs,
      }),
    ).catch(() => {});
  } catch {
  }
}

export const MAX_PAGES = 100;
