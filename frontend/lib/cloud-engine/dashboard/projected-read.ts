import { GENERATED_COLUMN_ALIAS_GROUPS, GENERATED_VIRTUAL_CSV_COLUMNS } from "../../generated/catalogMeta.generated";
import { fetchLanes, rawLaneForBytes } from "../fetch-lanes";
import { FIELD_DUCKDB_TYPES } from "./duckdb";
import type { FileSource } from "./engine";
import { assertStrongFileRevision } from "./file-errors";
import type { DashboardFilter } from "./filters";
import type { ManifestFile } from "./manifest";
import {
  assembleProjectedParquet, fetchProjectedRanges, parquetFooterIdentity, parquetQuerySchema, planParquetProjection,
  projectedSchema, readParquetFooter, readsWholeFirst, readWholeParquetFooter, shouldFallbackToWhole,
  timestampIntervalsRowGroupFilter, timestampRowGroupFilter, wholeReadLimits,
  type ParquetFooter, type ParquetProjection, type ParquetQuerySchema,
} from "./parquet-projection";
import type { BrowserFileSource } from "./sources";
import type { CustomField } from "./summaries";

const QUERY_COLUMNS = ["timestamp", "status", "cache", "resp_bytes", "edge"];
// Projected ranges are mostly a few KiB, so their round trips, not bandwidth, bound a cold load.
const RANGE_CONCURRENCY = 16;
export const WIDE_PROJECTION_MIN_COLUMNS = 16;
const VERY_WIDE_PROJECTION_MIN_COLUMNS = 25;
const WIDE_PROJECTION_MIN_OVERLAP = 0.5;
const WIDE_PROJECTION_MAX_BYTES = 32 * 1024 * 1024;

const LEGACY_PROJECTED_ALIAS_GROUPS: readonly (readonly string[])[] = [
  ["timestamp", "ts_ms"],
  ["resp_bytes", "resp_body_bytes", "resp_body_size"],
  ["content_type", "resp_header_content_type"],
  ["content_encoding", "resp_header_content_encoding"],
  ["fastly_is_shield", "is_shield", "edge", "is_edge"],
  ["is_ssl", "tls_version", "tls"],
  ["waf_action", "ngwaf_decision"],
  ["bot_verified", "verified_bot"],
  ["_bot_name", "ngwaf_bot_name", "bot_category"],
  ["tcp_rtt", "tcpi_rtt", "client_rtt_us", "client_tcpi_rtt"],
  ["ploss", "client_ploss"],
  ["cwnd", "q_cwnd", "tcpi_snd_cwnd", "client_cwnd"],
  ["rtt_var", "q_rtt_var", "tcpi_rtt_var", "client_tcpi_rttvar"],
  ["retrans", "tcpi_total_retrans", "client_tcpi_delta_retrans"],
];

const PROJECTED_COLUMN_ALIAS_GROUPS: readonly (readonly string[])[] = [
  ...GENERATED_COLUMN_ALIAS_GROUPS,
  ...LEGACY_PROJECTED_ALIAS_GROUPS,
];

const PROJECTED_COLUMN_CANONICAL = new Map<string, string>(
  PROJECTED_COLUMN_ALIAS_GROUPS.flatMap((group) =>
    group.map((alias) => [alias, group[0]] as const),
  ),
);

/**
 * Counts distinct logical columns in a projection set, collapsing mutually-aliased
 * schema names to 1 each when checking wide-projection thresholds while keeping
 * every alias in `wanted` for Parquet footer projection.
 */
export function effectiveProjectedColumnCount(columns: Iterable<string>): number {
  const canonical = new Set<string>();
  for (const column of columns) {
    canonical.add(PROJECTED_COLUMN_CANONICAL.get(column) ?? column);
  }
  return canonical.size;
}

export type ProjectionWindow = {
  fromMs: number;
  toMs: number;
  intervals?: readonly { startMs: number; endMs: number }[];
};

const DAY_COMPACT_KEY_RE = /(?:^|\/)year=\d+\/month=\d+\/day=\d+\/compact=/;

function isPartialDayCompactWindow(
  file: { key?: string; start: string; end: string },
  window?: ProjectionWindow,
): boolean {
  if (!window || !file.key || !DAY_COMPACT_KEY_RE.test(file.key)) return false;
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return false;
  return Boolean(
    (window.intervals && window.intervals.length > 1) ||
    window.fromMs > startMs ||
    window.toMs < endMs,
  );
}

/**
 * Wide projections (dashboard cards, security residual) covering most of a multi-row-group
 * compact's span coalesce past `shouldFallbackToWhole` anyway. Fetching whole-first skips
 * the 1–2 serial footer probes and shares one `fetchFile` across concurrent callers.
 * Multi-hour day-level compacts queried on partial windows/gaps must probe footers first
 * so unbundled gaps don't download whole files covering bundled hours.
 */
export function prefersWholeForWideProjection(
  file: Pick<ManifestFile, "size" | "start" | "end"> & { key?: string },
  columnCount: number,
  window?: ProjectionWindow,
): boolean {
  if (wholeReadLimits.closedHourUpToBytes <= 0) return false;
  if (columnCount < WIDE_PROJECTION_MIN_COLUMNS) return false;
  const minBytes = columnCount >= VERY_WIDE_PROJECTION_MIN_COLUMNS ? 0 : wholeReadLimits.closedHourUpToBytes;
  if (!(Number.isSafeInteger(file.size) && file.size > minBytes && file.size <= WIDE_PROJECTION_MAX_BYTES)) {
    return false;
  }
  if (!window) return true;
  if (isPartialDayCompactWindow(file, window)) return false;
  const startMs = Date.parse(file.start);
  const endMs = Date.parse(file.end);
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs <= startMs) return false;
  if (window.intervals && window.intervals.length > 0) {
    let overlapMs = 0;
    for (const iv of window.intervals) {
      const s = Math.max(startMs, iv.startMs);
      const e = Math.min(endMs, iv.endMs);
      if (e > s) overlapMs += e - s;
    }
    return overlapMs / (endMs - startMs) >= WIDE_PROJECTION_MIN_OVERLAP;
  }
  const overlapStart = Math.max(startMs, window.fromMs);
  const overlapEnd = Math.min(endMs, window.toMs);
  if (overlapEnd <= overlapStart) return false;
  return (overlapEnd - overlapStart) / (endMs - startMs) >= WIDE_PROJECTION_MIN_OVERLAP;
}

/** Canonical whole-file cache identity shared between projectedReader and range-loader. */
export function wholeFileIdentity(
  cacheScope: string | undefined,
  file: Pick<ManifestFile, "key" | "etag" | "size" | "schema_version">,
  dataset = "request",
): string {
  return JSON.stringify([cacheScope ?? "", dataset, file.key, file.etag ?? "", file.size, file.schema_version ?? ""]);
}

/**
 * The raw columns a selective dashboard query reads for these cards and
 * filters, or null when one names a column it can't type, so the caller reads
 * the whole file.
 */
export function dashboardScanColumns(
  fields: readonly string[],
  filters: readonly DashboardFilter[],
  customFields: readonly CustomField[],
): string[] | null {
  const custom = new Set(customFields.map((field) => field.id));
  const resolve = (name: string) => GENERATED_VIRTUAL_CSV_COLUMNS[name] ?? name;
  const columns = new Set([
    ...QUERY_COLUMNS,
    ...fields.map(resolve),
    ...filters.map((filter) => resolve(filter.field)),
  ]);
  for (const column of columns) {
    if (column !== "timestamp" && !Object.hasOwn(FIELD_DUCKDB_TYPES, column) && !custom.has(column)) return null;
  }
  return [...columns];
}

export type ProjectionSource = Pick<FileSource, "cacheScope" | "fetchRange"> &
  Partial<Pick<FileSource, "fetchFile" | "hasFile">> &
  Partial<Pick<BrowserFileSource, "readDerivedFile" | "writeDerivedFile">>;

/** A file's projection, sized before its column ranges are fetched. */
export type ProjectedRead = {
  /** Upper bound of the bytes `read` holds. */
  bytes: number;
  /** True when the footer proves zero row groups overlap the requested window/intervals. */
  empty?: boolean;
  /** `schema`, when the footer settles it, saves the reader describing the file. */
  read(): Promise<{ bytes: ArrayBuffer; cached: boolean; downloaded: number; schema?: ParquetQuerySchema | null }>;
};

/**
 * Reads files as standalone Parquet holding only `columns`, through footer-planned
 * byte ranges, or from one whole-file read when `readsWholeFirst` picks the file and the
 * source can fetch whole files. Footers and projections persist as derived files of the source file.
 * With `window`, row groups whose timestamp statistics lie wholly outside it are
 * left out too; the caller still clips rows to the window.
 */
export function projectedReader(
  source: ProjectionSource,
  columns: readonly string[],
  signal?: AbortSignal,
  window?: ProjectionWindow,
): (file: ManifestFile) => Promise<ProjectedRead> {
  const fetchFrom = source.fetchRange;
  if (!fetchFrom) throw new Error("Projected Cloud reads need a range-capable file source");
  const wanted = new Set(columns);
  const effectiveColumnCount = effectiveProjectedColumnCount(wanted);
  const columnsKey = [...wanted].sort();
  let slots = RANGE_CONCURRENCY;
  const waiting: (() => void)[] = [];
  const fetchRange = async (file: ManifestFile, start: number, end: number) => {
    if (slots === 0) await new Promise<void>((resolve) => waiting.push(resolve));
    else slots--;
    try {
      return await fetchLanes.run("raw", () => {
        signal?.throwIfAborted();
        return fetchFrom(file, start, end, signal, "low");
      }, signal);
    } finally {
      const next = waiting.shift();
      if (next) next();
      else slots++;
    }
  };
  return async (file) => {
    file = { ...file };
    assertStrongFileRevision(file);
    if (!(Number.isSafeInteger(file.size) && file.size > 0)) {
      throw new Error(`Cloud file listing has no size to project ${file.key}`);
    }
    const identity = ["dashboard-projection-v2", source.cacheScope ?? "", file.key, file.etag ?? "", file.size, file.schema_version ?? ""];
    const footerKey = parquetFooterIdentity(source.cacheScope, file);
    const projectionKey = (rowGroups?: number[]) =>
      JSON.stringify([...identity, "projection", ...columnsKey, ...(rowGroups ? [{ rowGroups }] : [])]);
    // Without a window the projection's identity needs no footer.
    const stored = window ? null : await source.readDerivedFile?.(file.key, projectionKey());
    if (stored) {
      return { bytes: stored.byteLength, read: async () => ({ bytes: await stored.bytes(), cached: true, downloaded: 0 }) };
    }
    const plan = (footer: ParquetFooter) => planParquetProjection(
      footer,
      wanted,
      window?.intervals && window.intervals.length > 0
        ? timestampIntervalsRowGroupFilter(footer.metadata, window.intervals)
        : window
          ? timestampRowGroupFilter(footer.metadata, window.fromMs, window.toMs)
          : undefined,
    );
    const schemaOf = (projection: ParquetProjection) => parquetQuerySchema(projectedSchema(projection));
    const keyOf = (footer: ParquetFooter, rowGroups: number[]) =>
      projectionKey(rowGroups.length < footer.metadata.row_groups.length ? rowGroups : undefined);
    const fetchFile = source.fetchFile;
    const wholeId = wholeFileIdentity(source.cacheScope, file);
    if (fetchFile && (
      (readsWholeFirst(file) && !(file.size > wholeReadLimits.anyUpToBytes && isPartialDayCompactWindow(file, window)))
      || prefersWholeForWideProjection(file, effectiveColumnCount, window)
      || Boolean(await source.hasFile?.(file.key, { identity: wholeId, expectedEtag: file.etag }))
    )) {
      return {
        bytes: file.size,
        read: async () => {
          signal?.throwIfAborted();
          const lane = rawLaneForBytes(file.size);
          const whole = await fetchLanes.run(
            lane,
            () => {
              signal?.throwIfAborted();
              return fetchFile(file.key, signal, {
                identity: wholeId,
                expectedEtag: file.etag,
                ...(lane === "large" ? { priority: "low" as const } : {}),
              });
            },
            signal,
          );
          if (whole.bytes.byteLength !== file.size) {
            throw new Error(`Whole-file read of ${file.key} returned ${whole.bytes.byteLength} bytes, not ${file.size}`);
          }
          const footer = await readWholeParquetFooter(whole.bytes);
          const projection = plan(footer);
          const bytes = assembleProjectedParquet(projection,
            await fetchProjectedRanges(projection, async (start, end) => whole.bytes.slice(start, end)));
          void source.writeDerivedFile?.(file.key, keyOf(footer, projection.rowGroups), bytes,
            JSON.stringify(projection.presentColumns));
          return {
            bytes, cached: whole.cached, downloaded: whole.cached ? 0 : whole.bytes.byteLength, schema: schemaOf(projection),
          };
        },
      };
    }
    let downloaded = 0;
    const counted = async (start: number, end: number) => {
      const part = await fetchRange(file, start, end);
      downloaded += part.byteLength;
      return part;
    };
    const cachedTail = await source.readDerivedFile?.(file.key, footerKey);
    const tailStart = cachedTail ? Number(cachedTail.meta) : NaN;
    const tail = cachedTail && Number.isSafeInteger(tailStart) && tailStart >= 0
      ? { start: tailStart, bytes: await cachedTail.bytes() } : null;
    const footer: ParquetFooter = await readParquetFooter(file.size, (start, end) =>
      tail && start >= tail.start && end <= tail.start + tail.bytes.byteLength
        ? Promise.resolve(tail.bytes.slice(start - tail.start, end - tail.start)) : counted(start, end));
    if (!tail && footer.tail) {
      void source.writeDerivedFile?.(file.key, footerKey, footer.tail.bytes, String(footer.tail.start));
    }
    const projection = plan(footer);
    if (projection.rowGroups.length === 0) {
      return {
        bytes: 0,
        empty: true,
        read: async () => ({
          bytes: new ArrayBuffer(0),
          cached: true,
          downloaded,
          schema: schemaOf(projection),
        }),
      };
    }
    const key = keyOf(footer, projection.rowGroups);
    const windowed = window ? await source.readDerivedFile?.(file.key, key) : null;
    if (windowed) {
      return {
        bytes: windowed.byteLength,
        read: async () => ({ bytes: await windowed.bytes(), cached: true, downloaded: 0, schema: schemaOf(projection) }),
      };
    }
    const plannedRangeBytes = projection.ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
    if (fetchFile && projection.ranges.length > 1 && shouldFallbackToWhole(projection, file.size, plannedRangeBytes)) {
      return {
        bytes: file.size,
        read: async () => {
          signal?.throwIfAborted();
          const lane = rawLaneForBytes(file.size);
          const whole = await fetchLanes.run(
            lane,
            () => {
              signal?.throwIfAborted();
              return fetchFile(file.key, signal, {
                identity: wholeFileIdentity(source.cacheScope, file),
                expectedEtag: file.etag,
                ...(lane === "large" ? { priority: "low" as const } : {}),
              });
            },
            signal,
          );
          if (whole.bytes.byteLength !== file.size) {
            throw new Error(`Whole-file read of ${file.key} returned ${whole.bytes.byteLength} bytes, not ${file.size}`);
          }
          const bytes = assembleProjectedParquet(
            projection,
            await fetchProjectedRanges(projection, async (start, end) => whole.bytes.slice(start, end)),
          );
          void source.writeDerivedFile?.(file.key, key, bytes, JSON.stringify(projection.presentColumns));
          return {
            bytes,
            cached: whole.cached,
            downloaded: downloaded + (whole.cached ? 0 : whole.bytes.byteLength),
            schema: schemaOf(projection),
          };
        },
      };
    }
    return {
      bytes: projection.projectedBytes,
      read: async () => {
        const bytes = assembleProjectedParquet(projection, await fetchProjectedRanges(projection, counted));
        void source.writeDerivedFile?.(file.key, key, bytes, JSON.stringify(projection.presentColumns));
        return { bytes, cached: false, downloaded, schema: schemaOf(projection) };
      },
    };
  };
}
