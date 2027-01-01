import { abortError } from "../abort";
import { parquetMetadata, type FileMetaData } from "hyparquet";
import { fetchLanes } from "../fetch-lanes";
import { joinSharedWork, type SharedWork } from "../shared-work";
import type { FileSource } from "./engine";
import { assertStrongFileRevision } from "./file-errors";
import { currentStoreMetaEpoch } from "./file-store";
import type { ManifestFile, SummaryIndex } from "./manifest";
import { readColumns, type DecodedColumns } from "./parquet";
import {
  assembleProjectedParquet, defaultFooterProbeBytes, fetchCoalescedProjectedRanges, FOOTER_PROBE_BYTES,
  parquetFooterIdentity, planCoalescedProjectedRanges, planParquetProjection, RANGE_REQUEST_COST_BYTES,
  SMALL_FOOTER_PROBE_BYTES, SOFT_MERGE_MAX_FILE_RATIO, type CoalesceOptions, type ParquetFooter,
} from "./parquet-projection";
import type { DerivedFile } from "./sources";
import {
  evictCachedFooters, isPersistableRange, readPersistentRange, readSharedParquetFooter,
  wholeFileIdentity, writePersistentRange,
} from "./projected-read";

/** Columns every summary row is keyed by; a spec reads them whatever else it names. */
const BASE_COLUMNS = ["bundle", "bucket", "field", "value", "truncated"] as const;

/** The summary groups and columns one page reads. */
export type SummarySpec = {
  /** Canonical: two specs with the same groups and columns have the same id. */
  readonly id: string;
  readonly groups: ReadonlySet<string>;
  /** Includes the base columns. */
  readonly columns: ReadonlySet<string>;
  /** Columns read only in the row groups holding one of their groups. */
  readonly only: ReadonlyMap<string, ReadonlySet<string>>;
  /** Optional per-group field allowlist so `decodeRollup` skips unneeded dimension/field rows. */
  readonly fields?: ReadonlyMap<string, ReadonlySet<string>>;
  /** Optional lower whole-file byte threshold for specs that span many files (e.g. multi-day Insights). */
  readonly wholeBelowBytes?: number;
  /** Optional groups that must exist in `flp_summary_layout` (when present) before reading data ranges. */
  readonly requiredGroups?: ReadonlySet<string>;
};

export function defineSummarySpec({ groups, columns, only = {}, fields, wholeBelowBytes, requiredGroups }: {
  groups: readonly string[];
  columns: readonly string[];
  only?: Record<string, readonly string[]>;
  fields?: Record<string, readonly string[]>;
  wholeBelowBytes?: number;
  requiredGroups?: readonly string[];
}): SummarySpec {
  const sortedOnly = Object.entries(only).map(([column, of]) => [column, [...new Set(of)].sort()] as const)
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  for (const [column] of sortedOnly) {
    if (!columns.includes(column)) throw new Error(`Summary spec limits ${column}, which it does not read`);
  }
  const sortedFields = fields
    ? Object.entries(fields)
        .map(([group, names]) => [group, [...new Set(names)].sort()] as const)
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    : [];
  const requiredSet = requiredGroups ? [...new Set(requiredGroups)].sort() : [];
  const groupSet = [...new Set(groups)].sort();
  const columnSet = [...new Set([...BASE_COLUMNS, ...columns])].sort();
  const idParts: unknown[] = [groupSet, columnSet, sortedOnly];
  if (sortedFields.length) idParts.push(sortedFields);
  else if (requiredSet.length) idParts.push([]);
  if (requiredSet.length) idParts.push(requiredSet);
  return {
    id: JSON.stringify(idParts),
    groups: new Set(groupSet),
    columns: new Set(columnSet),
    only: new Map(sortedOnly.map(([column, of]) => [column, new Set(of)])),
    ...(sortedFields.length
      ? { fields: new Map(sortedFields.map(([group, names]) => [group, new Set(names)])) }
      : {}),
    ...(wholeBelowBytes !== undefined ? { wholeBelowBytes } : {}),
    ...(requiredSet.length ? { requiredGroups: new Set(requiredSet) } : {}),
  };
}

const DEFAULT_WHOLE_BELOW_BYTES = 256 * 1024;

const effectiveWholeBelowBytes = (spec: SummarySpec): number =>
  spec.wholeBelowBytes !== undefined
    ? summaryProjectionLimits.wholeBelowBytes === DEFAULT_WHOLE_BELOW_BYTES
      ? spec.wholeBelowBytes
      : Math.min(summaryProjectionLimits.wholeBelowBytes, spec.wholeBelowBytes)
    : summaryProjectionLimits.wholeBelowBytes;

/**
 * When a projection is not worth its extra requests: files at most
 * `wholeBelowBytes` are read whole, as are files a projection would fetch
 * more than `wholeAboveShare` of. Mutable for tests.
 */
export const summaryProjectionLimits = {
  wholeBelowBytes: DEFAULT_WHOLE_BELOW_BYTES,
  wholeAboveShare: 0.6,
};

/** Caps `hour_bundle=` footer probes at `FOOTER_PROBE_BYTES` and small loose `summary=` files at `SMALL_FOOTER_PROBE_BYTES`. */
export function summaryFooterProbeBytes(fileKey: string, size: number): number {
  const isLooseSummary = fileKey.includes("/summary=") || fileKey.startsWith("summary=");
  if (isLooseSummary && size < 1024 * 1024) return SMALL_FOOTER_PROBE_BYTES;
  const isHourBundle = fileKey.includes("/hour_bundle=") || fileKey.startsWith("hour_bundle=");
  return isHourBundle
    ? Math.min(defaultFooterProbeBytes(size), FOOTER_PROBE_BYTES)
    : defaultFooterProbeBytes(size);
}

const SUMMARY_TARGET_RANGES = 1;
// Keep at 128 KiB: with targetRanges = 1, 256 KiB bridges unrelated bundle sections into multi-MB reads.
const SUMMARY_SOFT_MERGE_MAX_GAP = 128 * 1024;
const SUMMARY_FALLBACK_MIN_RANGES = 3;
const SUMMARY_FALLBACK_WHOLE_MAX_BYTES = 4 * 1024 * 1024;
const SUMMARY_LARGE_MIN_RANGES = 2;
const SUMMARY_LARGE_SOFT_MERGE_MAX_GAP = 512 * 1024;
const SUMMARY_LARGE_SOFT_MERGE_GAP_RATIO = 0.10;
const SUMMARY_LARGE_MAX_EXTRA_FILE_RATIO = 0.15;
const MAX_PERSISTENT_INS_SOURCE_BYTES = 16 * 1024;
export const MAX_SUMMARY_RANGE_CACHE_BYTES = 64 * 1024 * 1024;
const MAX_SUMMARY_RANGE_ENTRY_BYTES = 4 * 1024 * 1024;
const MAX_PERSISTED_SUMMARY_RANGES = 16;
const MAX_PERSISTED_SUMMARY_WARM_READS = 4;
const MIN_CACHED_RANGE_SAVINGS_BYTES = 32 * 1024;

type CachedRange = {
  id: string;
  fileId: string;
  start: number;
  end: number;
  bytes: ArrayBuffer;
};

type InFlightSummaryRange = SharedWork<ArrayBuffer> & {
  fileId: string;
  start: number;
  end: number;
  activeCanCache: Set<() => boolean>;
  activeCanPersist: Set<() => boolean>;
};

const summaryRangeLru = new Map<string, CachedRange>();
let summaryRangeLruBytes = 0;
const summaryRangesByFile = new Map<string, Set<CachedRange>>();
const inflightSummaryRangesByFile = new Map<string, Set<InFlightSummaryRange>>();
let summaryRangeCacheEpoch = 0;
let cachedRangeStoreEpoch = currentStoreMetaEpoch();

function clearSummaryRangeEntries(): void {
  summaryRangeCacheEpoch += 1;
  for (const flights of inflightSummaryRangesByFile.values()) {
    for (const active of flights) active.controller.abort(abortError());
  }
  inflightSummaryRangesByFile.clear();
  summaryRangeLru.clear();
  summaryRangesByFile.clear();
  summaryRangeLruBytes = 0;
}

function syncRangeCacheEpoch(): void {
  const current = currentStoreMetaEpoch();
  if (current !== cachedRangeStoreEpoch) {
    clearSummaryRangeEntries();
    cachedRangeStoreEpoch = current;
  }
}

/** Clears the in-memory summary byte-range LRU cache. */
export function resetSummaryProjectionRangeCache(): void {
  clearSummaryRangeEntries();
  cachedRangeStoreEpoch = currentStoreMetaEpoch();
}

function touchCachedRange(entry: CachedRange): void {
  summaryRangeLru.delete(entry.id);
  summaryRangeLru.set(entry.id, entry);
}

function deleteCachedRange(entry: CachedRange): void {
  if (!summaryRangeLru.delete(entry.id)) return;
  summaryRangeLruBytes -= entry.bytes.byteLength;
  const set = summaryRangesByFile.get(entry.fileId);
  if (set) {
    set.delete(entry);
    if (set.size === 0) summaryRangesByFile.delete(entry.fileId);
  }
}

function evictFileRanges(fileId: string): void {
  const set = summaryRangesByFile.get(fileId);
  if (!set) return;
  for (const entry of [...set]) deleteCachedRange(entry);
}

function findCoveringInFlightSummaryRange(
  fileId: string,
  start: number,
  end: number,
): InFlightSummaryRange | undefined {
  const flights = inflightSummaryRangesByFile.get(fileId);
  if (!flights) return undefined;
  for (const active of flights) {
    if (active.start <= start && end <= active.end && !active.settled && !active.controller.signal.aborted) {
      return active;
    }
  }
  return undefined;
}

function rememberRange(
  fileId: string,
  start: number,
  end: number,
  bytes: ArrayBuffer,
  entryStoreEpoch: number,
  entryCacheEpoch = summaryRangeCacheEpoch,
  signal?: AbortSignal,
): void {
  if (signal?.aborted || entryStoreEpoch !== currentStoreMetaEpoch()) return;
  syncRangeCacheEpoch();
  if (entryCacheEpoch !== summaryRangeCacheEpoch) return;
  const length = bytes.byteLength;
  if (length <= 0 || length !== end - start || length > MAX_SUMMARY_RANGE_ENTRY_BYTES) return;
  const id = `${fileId}\0${start}\0${end}`;
  const existing = summaryRangeLru.get(id);
  if (existing) {
    touchCachedRange(existing);
    return;
  }
  const set = summaryRangesByFile.get(fileId);
  if (set) {
    for (const candidate of [...set]) {
      if (candidate.start >= start && candidate.end <= end) {
        deleteCachedRange(candidate);
      } else if (candidate.start <= start && candidate.end >= end) {
        touchCachedRange(candidate);
        return;
      }
    }
  }
  while (summaryRangeLru.size > 0 && summaryRangeLruBytes + length > MAX_SUMMARY_RANGE_CACHE_BYTES) {
    const oldest = summaryRangeLru.values().next().value;
    if (!oldest) break;
    deleteCachedRange(oldest);
  }
  if (summaryRangeLruBytes + length > MAX_SUMMARY_RANGE_CACHE_BYTES) return;
  const entry: CachedRange = { id, fileId, start, end, bytes: bytes.slice(0) };
  summaryRangeLru.set(id, entry);
  summaryRangeLruBytes += length;
  let fileSet = summaryRangesByFile.get(fileId);
  if (!fileSet) {
    fileSet = new Set();
    summaryRangesByFile.set(fileId, fileSet);
  }
  fileSet.add(entry);
}

function planCachedRange(fileId: string, start: number, end: number): {
  parts: { start: number; end: number; entry?: CachedRange }[];
  savedBytes: number;
} {
  const entries = summaryRangesByFile.get(fileId);
  if (!entries || entries.size === 0) return { parts: [{ start, end }], savedBytes: 0 };
  const overlapping = [...entries].filter((entry) => entry.start < end && entry.end > start);
  if (overlapping.length === 0) return { parts: [{ start, end }], savedBytes: 0 };
  const parts: { start: number; end: number; entry?: CachedRange }[] = [];
  let cursor = start;
  let savedBytes = 0;
  while (cursor < end) {
    let best: CachedRange | undefined;
    for (const entry of overlapping) {
      if (entry.start <= cursor && entry.end > cursor && (!best || entry.end > best.end)) {
        best = entry;
      }
    }
    if (best) {
      const partEnd = Math.min(best.end, end);
      parts.push({ start: cursor, end: partEnd, entry: best });
      savedBytes += partEnd - cursor;
      cursor = partEnd;
      continue;
    }
    let nextStart = end;
    for (const entry of overlapping) {
      if (entry.start > cursor && entry.start < nextStart) nextStart = entry.start;
    }
    parts.push({ start: cursor, end: nextStart });
    cursor = nextStart;
  }
  return { parts, savedBytes };
}

const LAYOUT_KEY = "flp_summary_layout";
export const INS_SOURCE_META_KEY = "flp_ins_source";

const SUMMARY_INDEX_MERGE_GAP = RANGE_REQUEST_COST_BYTES;

type SummaryIndexPlan =
  | {
      kind: "ranges";
      ranges: { start: number; end: number }[];
      tailStart: number;
      footerLen: number;
      tailCoalesced: boolean;
    }
  | { kind: "whole"; tailStart: number; footerLen: number };

type ValidSummaryIndex = {
  footerLen: number;
  dataEnd: number;
  rg: Set<string>[];
  rgBytes: readonly (readonly [number, number])[];
  hasInsSource: boolean;
  cols: readonly string[] | null;
  rgCols: readonly (readonly (readonly [number, number, number])[])[] | null;
};

function parseSummaryIndex(index: SummaryIndex | undefined, fileSize: number): ValidSummaryIndex | null {
  if (!index || typeof index !== "object" || Array.isArray(index)) return null;
  if (!Number.isSafeInteger(fileSize) || fileSize < 12) return null;
  const {
    footer_len: footerLen,
    rg,
    rg_bytes: rgBytes,
    ins_source: insSource,
    cols,
    rg_cols: rgCols,
  } = index as {
    footer_len?: unknown;
    rg?: unknown;
    rg_bytes?: unknown;
    ins_source?: unknown;
    cols?: unknown;
    rg_cols?: unknown;
  };
  if (typeof footerLen !== "number" || !Number.isSafeInteger(footerLen) || footerLen <= 0 || footerLen + 12 > fileSize) {
    return null;
  }
  const dataEnd = fileSize - footerLen - 8;
  if (!Array.isArray(rg) || rg.length === 0 || !Array.isArray(rgBytes) || rgBytes.length !== rg.length) {
    return null;
  }
  if (!rg.every((groups) => Array.isArray(groups) && groups.every((g) => typeof g === "string" && g.length > 0))) {
    return null;
  }
  if (
    !rgBytes.every(
      (span) =>
        Array.isArray(span) &&
        span.length === 2 &&
        typeof span[0] === "number" &&
        typeof span[1] === "number" &&
        Number.isSafeInteger(span[0]) &&
        Number.isSafeInteger(span[1]) &&
        span[0] >= 4 &&
        span[0] < span[1] &&
        span[1] <= dataEnd,
    )
  ) {
    return null;
  }
  if (insSource !== undefined) {
    if (!Array.isArray(insSource) || !insSource.every((f) => typeof f === "string" && f.length > 0)) {
      return null;
    }
  }
  let validCols: readonly string[] | null = null;
  let validRgCols: readonly (readonly (readonly [number, number, number])[])[] | null = null;
  if (cols !== undefined || rgCols !== undefined) {
    if (
      !Array.isArray(cols) ||
      cols.length === 0 ||
      !cols.every((name) => typeof name === "string" && name.length > 0) ||
      !Array.isArray(rgCols) ||
      rgCols.length !== rg.length
    ) {
      return null;
    }
    for (let i = 0; i < rgCols.length; i++) {
      const entries = rgCols[i];
      if (!Array.isArray(entries)) return null;
      const [rgStart, rgEnd] = (rgBytes as readonly (readonly [number, number])[])[i];
      let prevEnd = rgStart;
      for (const entry of entries) {
        if (
          !Array.isArray(entry) ||
          entry.length !== 3 ||
          typeof entry[0] !== "number" ||
          typeof entry[1] !== "number" ||
          typeof entry[2] !== "number" ||
          !Number.isSafeInteger(entry[0]) ||
          !Number.isSafeInteger(entry[1]) ||
          !Number.isSafeInteger(entry[2]) ||
          entry[0] < 0 ||
          entry[0] >= cols.length ||
          entry[1] < prevEnd ||
          entry[1] >= entry[2] ||
          entry[2] > rgEnd
        ) {
          return null;
        }
        prevEnd = entry[2];
      }
    }
    validCols = cols as readonly string[];
    validRgCols = rgCols as readonly (readonly (readonly [number, number, number])[])[];
  }
  return {
    footerLen,
    dataEnd,
    rg: (rg as string[][]).map((groups) => new Set(groups)),
    rgBytes: rgBytes as readonly (readonly [number, number])[],
    hasInsSource: insSource !== undefined,
    cols: validCols,
    rgCols: validRgCols,
  };
}

function planSummaryIndexRead(
  idx: ValidSummaryIndex,
  spec: SummarySpec,
  fileSize: number,
): SummaryIndexPlan | null {
  if (spec.requiredGroups?.size) {
    for (const group of spec.requiredGroups) {
      if (group === "ins_source" && idx.hasInsSource) continue;
      if (!idx.rg.some((groups) => groups.has(group))) return null;
    }
  }
  const wanted = new Set([...spec.groups].filter((group) => group !== "dim_totals"));
  if (wanted.size > 1 && idx.hasInsSource) {
    wanted.delete("ins_source");
  }
  const keep: number[] = [];
  for (let i = 0; i < idx.rg.length; i++) {
    if (intersects(idx.rg[i], wanted)) keep.push(i);
  }
  if (!keep.length) keep.push(0);
  const rawSpans: { start: number; end: number }[] = [];
  for (const i of keep) {
    const [rgStart, rgEnd] = idx.rgBytes[i];
    const colEntries = idx.rgCols?.[i];
    if (!idx.cols || !colEntries || colEntries.length === 0) {
      rawSpans.push({ start: rgStart, end: rgEnd });
      continue;
    }
    const wantedCols = new Set([...spec.columns].filter((column) => {
      const of = spec.only.get(column);
      return !of || intersects(idx.rg[i], of);
    }));
    let cursor = rgStart;
    for (const [colIdx, s, e] of colEntries) {
      if (wantedCols.has(idx.cols[colIdx])) continue;
      if (s > cursor) rawSpans.push({ start: cursor, end: s });
      if (e > cursor) cursor = e;
    }
    if (cursor < rgEnd) rawSpans.push({ start: cursor, end: rgEnd });
  }
  if (rawSpans.length === 0) return null;
  rawSpans.sort((a, b) => a.start - b.start || a.end - b.end);
  const ranges: { start: number; end: number }[] = [{ ...rawSpans[0] }];
  for (let i = 1; i < rawSpans.length; i++) {
    const next = rawSpans[i];
    const last = ranges[ranges.length - 1];
    if (next.start - last.end <= SUMMARY_INDEX_MERGE_GAP) {
      if (next.end > last.end) last.end = next.end;
    } else {
      ranges.push({ ...next });
    }
  }
  const maxShare = summaryProjectionLimits.wholeAboveShare;
  const softRatio = Number.isFinite(maxShare) ? Math.min(maxShare, 0.6) : SOFT_MERGE_MAX_FILE_RATIO;
  const footerOverhead = idx.footerLen + 12;
  const totalBytes = ranges.reduce((sum, r) => sum + (r.end - r.start), 0);
  if (Number.isFinite(maxShare) && totalBytes + footerOverhead > maxShare * fileSize) {
    return { kind: "whole", tailStart: idx.dataEnd, footerLen: idx.footerLen };
  }
  const mergeGreedy = (
    source: readonly { start: number; end: number }[],
    maxGap: number,
    maxDataBytes: number,
  ): { ranges: { start: number; end: number }[]; totalBytes: number } => {
    const out = source.map((r) => ({ ...r }));
    let bytes = out.reduce((sum, r) => sum + (r.end - r.start), 0);
    while (out.length > 1) {
      let minIndex = 0;
      let minGap = Infinity;
      for (let i = 0; i < out.length - 1; i++) {
        const gap = out[i + 1].start - out[i].end;
        if (gap < minGap) {
          minGap = gap;
          minIndex = i;
        }
      }
      const nextBytes = bytes + minGap;
      if (minGap > maxGap || nextBytes > maxDataBytes) break;
      out[minIndex].end = out[minIndex + 1].end;
      out.splice(minIndex + 1, 1);
      bytes = nextBytes;
    }
    return { ranges: out, totalBytes: bytes };
  };
  const baseMaxDataBytes = Number.isFinite(maxShare)
    ? Math.min(Math.floor(fileSize * softRatio), Math.floor(maxShare * fileSize) - footerOverhead)
    : Math.floor(fileSize * softRatio);
  let { ranges: unified, totalBytes: unifiedDataBytes } = mergeGreedy(
    ranges,
    SUMMARY_SOFT_MERGE_MAX_GAP,
    baseMaxDataBytes,
  );
  const preLargeDataBytes = unifiedDataBytes;
  if (
    Number.isFinite(maxShare) &&
    fileSize <= SUMMARY_FALLBACK_WHOLE_MAX_BYTES &&
    unified.length >= SUMMARY_FALLBACK_MIN_RANGES
  ) {
    const fallback = mergeGreedy(unified, Infinity, baseMaxDataBytes);
    const fallbackBytes = fallback.totalBytes + footerOverhead;
    if (
      fallbackBytes <= maxShare * fileSize &&
      (fallback.ranges.length === 1 ||
        (fallback.ranges.length === 2 && fallbackBytes <= SOFT_MERGE_MAX_FILE_RATIO * fileSize))
    ) {
      unified = fallback.ranges;
      unifiedDataBytes = fallback.totalBytes;
    } else {
      return { kind: "whole", tailStart: idx.dataEnd, footerLen: idx.footerLen };
    }
  }
  const tailMaxGap =
    fileSize > SUMMARY_FALLBACK_WHOLE_MAX_BYTES
      ? Math.min(SUMMARY_LARGE_SOFT_MERGE_MAX_GAP, Math.floor(fileSize * SUMMARY_LARGE_SOFT_MERGE_GAP_RATIO))
      : SUMMARY_SOFT_MERGE_MAX_GAP;
  const tailMaxDataBytes =
    fileSize > SUMMARY_FALLBACK_WHOLE_MAX_BYTES
      ? Math.min(baseMaxDataBytes, preLargeDataBytes + Math.floor(fileSize * SUMMARY_LARGE_MAX_EXTRA_FILE_RATIO))
      : baseMaxDataBytes;
  if (
    Number.isFinite(maxShare) &&
    fileSize > SUMMARY_FALLBACK_WHOLE_MAX_BYTES &&
    unified.length >= SUMMARY_LARGE_MIN_RANGES &&
    tailMaxGap > SUMMARY_SOFT_MERGE_MAX_GAP &&
    tailMaxDataBytes > preLargeDataBytes
  ) {
    const large = mergeGreedy(unified, tailMaxGap, tailMaxDataBytes);
    if (large.ranges.length < unified.length && large.totalBytes + footerOverhead <= maxShare * fileSize) {
      unified = large.ranges;
      unifiedDataBytes = large.totalBytes;
    }
  }
  const last = unified[unified.length - 1];
  const tailGap = idx.dataEnd - last.end;
  const tailCoalesced = tailGap === 0 || (tailGap <= tailMaxGap && unifiedDataBytes + tailGap <= tailMaxDataBytes);
  if (tailCoalesced) {
    last.end = fileSize;
  }
  return { kind: "ranges", ranges: unified, tailStart: idx.dataEnd, footerLen: idx.footerLen, tailCoalesced };
}

/**
 * Exact `ins_source` coverage keys from the bundle writer's `flp_ins_source`
 * footer metadata (`{"v":1,"f":[field…]}`). Returns null when absent or
 * malformed so readers fall back to the `ins_source` row group.
 */
export function parseInsSourceMeta(
  metadata: Pick<FileMetaData, "key_value_metadata">,
): string[] | null {
  const value = metadata.key_value_metadata?.find((entry) => entry.key === INS_SOURCE_META_KEY)?.value;
  if (value === undefined) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) return null;
  const { v, f } = parsed as { v?: unknown; f?: unknown };
  if (v !== 1 || !Array.isArray(f)) return null;
  if (!f.every((field) => typeof field === "string" && field.length > 0)) return null;
  return f as string[];
}

/**
 * The groups in each row group, from the bundle writer's `flp_summary_layout`
 * (`{"v":1,"rg":[[group…]…]}`, one entry per row group; a `dim_totals` row
 * lives with the group it names). Null when absent or not that shape, which
 * readers treat as every group in every row group.
 */
export function summaryLayout(
  metadata: Pick<FileMetaData, "key_value_metadata"> & { row_groups: readonly unknown[] },
): Set<string>[] | null {
  const value = metadata.key_value_metadata?.find((entry) => entry.key === LAYOUT_KEY)?.value;
  if (value === undefined) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) return null;
  const { v, rg } = parsed as { v?: unknown; rg?: unknown };
  if (v !== 1 || !Array.isArray(rg) || rg.length !== metadata.row_groups.length) return null;
  if (!rg.every((groups) => Array.isArray(groups) && groups.every((group) => typeof group === "string"))) return null;
  return (rg as string[][]).map((groups) => new Set(groups));
}

export type SummaryProjectionSource = Pick<FileSource, "fetchFile" | "fetchRange" | "hasFile" | "cacheScope"> & {
  readDerivedFile?: (key: string, identity: string) => Promise<DerivedFile | null>;
  writeDerivedFile?: (key: string, identity: string, bytes: ArrayBuffer, meta: string) => Promise<void>;
};

export const summaryFileIdentity = (file: ManifestFile) => {
  assertStrongFileRevision(file);
  return [
    file.key, file.size,
    file.etag ? ["etag", file.etag] : ["legacy-unverified"],
    file.schema_version ?? null, file.start, file.end, file.rows, file.kind ?? null, file.sources ?? null,
  ];
};
const partsIdentity = (source: SummaryProjectionSource, file: ManifestFile, spec: SummarySpec) =>
  JSON.stringify([source.cacheScope ?? "default", ...summaryFileIdentity(file), "summary-proj-v2", spec.id]);
const wholeIdentity = (source: SummaryProjectionSource, file: ManifestFile) =>
  JSON.stringify([source.cacheScope ?? "default", ...summaryFileIdentity(file), "summary-whole-v2"]);
const summaryRangeIndexIdentity = (source: SummaryProjectionSource, file: ManifestFile) =>
  JSON.stringify([source.cacheScope ?? "default", ...summaryFileIdentity(file), "summary-range-dir-v1"]);
const insSourceRangeIdentity = (
  source: SummaryProjectionSource,
  file: ManifestFile,
  start: number,
  end: number,
) =>
  JSON.stringify([source.cacheScope ?? "default", ...summaryFileIdentity(file), "summary-ins-source-v1", start, end]);

function parsePersistedRangeDir(meta: string | undefined, fileSize: number): [number, number][] {
  if (!meta) return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(meta);
  } catch {
    return [];
  }
  if (!Array.isArray(parsed)) return [];
  const out: [number, number][] = [];
  for (const item of parsed) {
    if (
      Array.isArray(item) &&
      item.length === 2 &&
      typeof item[0] === "number" &&
      typeof item[1] === "number" &&
      Number.isSafeInteger(item[0]) &&
      Number.isSafeInteger(item[1]) &&
      item[0] >= 0 &&
      item[1] <= fileSize &&
      isPersistableRange(item[0], item[1])
    ) {
      out.push([item[0], item[1]]);
      if (out.length >= MAX_PERSISTED_SUMMARY_RANGES) break;
    }
  }
  return out;
}

function isolatedInsSourceSpan(footer: ParquetFooter): { start: number; end: number } | null {
  const { metadata, footerLength, size } = footer;
  const layout = summaryLayout(metadata);
  if (!layout) return null;
  let rgIndex = -1;
  for (let i = 0; i < layout.length; i++) {
    if (layout[i].size === 1 && layout[i].has("ins_source")) {
      if (rgIndex >= 0) return null;
      rgIndex = i;
    }
  }
  if (rgIndex < 0) return null;
  const group = metadata.row_groups[rgIndex];
  if (!group) return null;
  const dataEnd = size - footerLength - 8;
  const baseSet = new Set<string>(BASE_COLUMNS);
  const seen = new Set<string>();
  let start = Infinity;
  let end = -Infinity;
  for (const chunk of group.columns) {
    const meta = chunk.meta_data;
    if (!meta || chunk.file_path || meta.path_in_schema.length !== 1) continue;
    const name = meta.path_in_schema[0];
    if (!baseSet.has(name)) continue;
    const data = Number(meta.data_page_offset);
    const dict = meta.dictionary_page_offset === undefined ? NaN : Number(meta.dictionary_page_offset);
    const chunkOffset = dict >= 4 && dict < data ? dict : data;
    const length = Number(meta.total_compressed_size);
    if (!(chunkOffset >= 4 && length > 0 && chunkOffset + length <= dataEnd)) return null;
    seen.add(name);
    if (chunkOffset < start) start = chunkOffset;
    if (chunkOffset + length > end) end = chunkOffset + length;
  }
  if (seen.size !== baseSet.size || !(start < end) || end - start > MAX_PERSISTENT_INS_SOURCE_BYTES) {
    return null;
  }
  return { start, end };
}

/** Whether `readSummaryProjection` can serve `spec` of `file` without a network request. */
export async function hasSummaryProjection(
  source: SummaryProjectionSource,
  file: ManifestFile,
  spec: SummarySpec,
): Promise<boolean> {
  file = { ...file };
  assertStrongFileRevision(file);
  if (await source.hasFile?.(file.key, {
    identity: wholeFileIdentity(source.cacheScope, file), expectedEtag: file.etag,
  })) return true;
  if (!source.readDerivedFile) return false;
  const wholeDerivedId = wholeIdentity(source, file);
  if (!source.fetchRange || !source.writeDerivedFile || !(file.size > effectiveWholeBelowBytes(spec))) {
    return Boolean(await source.readDerivedFile(file.key, wholeDerivedId));
  }
  const [parts, derivedWhole] = await Promise.all([
    source.readDerivedFile(file.key, partsIdentity(source, file, spec)),
    source.readDerivedFile(file.key, wholeDerivedId),
  ]);
  return Boolean(parts || derivedWhole);
}

export type SummaryProjection = {
  /**
   * Standalone Parquet files that together hold every row of the spec's
   * groups (and possibly others), with at least the spec's columns: the
   * whole file, or one projection per distinct column set.
   */
  parts: ArrayBuffer[];
  whole: boolean;
  /** Served without a network request. */
  cached: boolean;
  downloadedBytes: number;
  cdn?: string | null;
};

const intersects = (a: ReadonlySet<string>, b: ReadonlySet<string>) => [...a].some((item) => b.has(item));

type Read =
  | { kind: "whole" }
  | { kind: "parts"; plans: ReturnType<typeof planParquetProjection>[]; coalesceOptions: CoalesceOptions };

function planSummary(footer: ParquetFooter, spec: SummarySpec): Read {
  const { metadata, size } = footer;
  const layout = summaryLayout(metadata);
  const wanted = new Set([...spec.groups].filter((group) => group !== "dim_totals"));
  if (wanted.size > 1 && parseInsSourceMeta(metadata) !== null) {
    wanted.delete("ins_source");
  }
  const rowGroups = metadata.row_groups.map((_, index) => index);
  const keep = layout ? rowGroups.filter((index) => intersects(layout[index], wanted)) : rowGroups;
  if (!keep.length) keep.push(0);
  const columnsOf = (index: number) => [...spec.columns].filter((column) => {
    const of = spec.only.get(column);
    return !of || !layout || intersects(layout[index], of);
  });
  const byColumns = new Map<string, number[]>();
  for (const index of keep) {
    const id = columnsOf(index).join("\0");
    byColumns.set(id, [...byColumns.get(id) ?? [], index]);
  }
  const plans = [...byColumns.values()].map((indexes) =>
    planParquetProjection(footer, new Set(columnsOf(indexes[0])), (index) => indexes.includes(index)));
  const projected = plans.reduce((sum, plan) => sum + plan.neededBytes, 0) + footer.footerLength + 12;
  const maxShare = summaryProjectionLimits.wholeAboveShare;
  const softMergeMaxFileRatio = Number.isFinite(maxShare) ? Math.min(maxShare, 0.6) : SOFT_MERGE_MAX_FILE_RATIO;
  const coalesceOptions: CoalesceOptions = {
    targetRanges: SUMMARY_TARGET_RANGES,
    softMergeMaxGap: SUMMARY_SOFT_MERGE_MAX_GAP,
    softMergeMaxFileRatio,
    smallFootprintMaxFileRatio: softMergeMaxFileRatio,
  };
  const unified = planCoalescedProjectedRanges(plans, coalesceOptions);
  const coalescedBytes = unified.reduce((sum, r) => sum + (r.end - r.start), 0) + footer.footerLength + 12;
  if (projected > maxShare * size || coalescedBytes > maxShare * size) {
    return { kind: "whole" };
  }
  if (Number.isFinite(maxShare) && size <= SUMMARY_FALLBACK_WHOLE_MAX_BYTES && unified.length >= SUMMARY_FALLBACK_MIN_RANGES) {
    const fallbackOptions: CoalesceOptions = {
      targetRanges: SUMMARY_TARGET_RANGES,
      softMergeMaxGap: Infinity,
      softMergeMaxFileRatio,
      smallFootprintMaxFileRatio: softMergeMaxFileRatio,
    };
    const fallbackUnified = planCoalescedProjectedRanges(plans, fallbackOptions);
    const fallbackBytes = fallbackUnified.reduce((sum, r) => sum + (r.end - r.start), 0) + footer.footerLength + 12;
    if (
      fallbackBytes <= maxShare * size
      && (fallbackUnified.length === 1
        || (fallbackUnified.length === 2 && fallbackBytes <= SOFT_MERGE_MAX_FILE_RATIO * size))
    ) {
      return { kind: "parts", plans, coalesceOptions: fallbackOptions };
    }
    return { kind: "whole" };
  }
  if (Number.isFinite(maxShare) && size > SUMMARY_FALLBACK_WHOLE_MAX_BYTES && unified.length >= SUMMARY_LARGE_MIN_RANGES) {
    const baseDataBytes = unified.reduce((sum, r) => sum + (r.end - r.start), 0);
    const maxDataBytes = Math.min(
      Math.floor(maxShare * size) - footer.footerLength - 12,
      baseDataBytes + Math.floor(size * SUMMARY_LARGE_MAX_EXTRA_FILE_RATIO),
    );
    const largeGap = Math.min(SUMMARY_LARGE_SOFT_MERGE_MAX_GAP, Math.floor(size * SUMMARY_LARGE_SOFT_MERGE_GAP_RATIO));
    const maxRatio = Math.min(softMergeMaxFileRatio, maxDataBytes / size);
    if (largeGap > SUMMARY_SOFT_MERGE_MAX_GAP && maxDataBytes > baseDataBytes && maxRatio > 0) {
      const largeOptions: CoalesceOptions = {
        targetRanges: SUMMARY_TARGET_RANGES,
        softMergeMaxGap: largeGap,
        softMergeMaxFileRatio: maxRatio,
        smallFootprintMaxFileRatio: maxRatio,
      };
      const largeUnified = planCoalescedProjectedRanges(plans, largeOptions);
      const largeBytes = largeUnified.reduce((sum, r) => sum + (r.end - r.start), 0) + footer.footerLength + 12;
      if (largeUnified.length < unified.length && largeBytes <= maxShare * size) {
        return { kind: "parts", plans, coalesceOptions: largeOptions };
      }
    }
  }
  return { kind: "parts", plans, coalesceOptions };
}

function splitParts(stored: ArrayBuffer, meta: string, key: string): ArrayBuffer[] {
  let lengths: unknown;
  try {
    lengths = (JSON.parse(meta) as { v?: unknown; parts?: unknown }).parts;
  } catch {
    lengths = null;
  }
  if (!Array.isArray(lengths) || !lengths.every((n) => Number.isSafeInteger(n) && n > 0)
    || lengths.reduce((sum: number, n: number) => sum + n, 0) !== stored.byteLength) {
    throw new Error(`Cached summary projection of ${key} has no part lengths`);
  }
  let offset = 0;
  return (lengths as number[]).map((length) => stored.slice(offset, (offset += length)));
}

/**
 * The parts of `file` that `spec` reads: only its columns and, when the file
 * announces a layout, only the row groups holding its groups. Small files,
 * files already cached whole, files a projection would mostly cover and
 * sources without range reads are read whole instead. A projection is cached
 * under its own identity, never as the whole file.
 */
export async function readSummaryProjection(
  source: SummaryProjectionSource,
  file: ManifestFile,
  spec: SummarySpec,
  signal?: AbortSignal,
): Promise<SummaryProjection> {
  file = { ...file };
  assertStrongFileRevision(file);
  const entryStoreEpoch = currentStoreMetaEpoch();
  const assertProjectionActive = () => {
    signal?.throwIfAborted();
    if (entryStoreEpoch !== currentStoreMetaEpoch()) {
      throw abortError();
    }
  };
  const wholeDerivedId = wholeIdentity(source, file);
  const whole = async (checkDerived = false): Promise<SummaryProjection> => {
    assertProjectionActive();
    if (checkDerived && source.readDerivedFile) {
      const [hasWhole, derivedWhole] = await Promise.all([
        source.hasFile
          ? source.hasFile(file.key, {
              identity: wholeFileIdentity(source.cacheScope, file), expectedEtag: file.etag,
            })
          : Promise.resolve(false),
        source.readDerivedFile(file.key, wholeDerivedId),
      ]);
      assertProjectionActive();
      if (!hasWhole && derivedWhole) {
        const rawWhole = await derivedWhole.bytes();
        assertProjectionActive();
        return { parts: [rawWhole], whole: true, cached: true, downloadedBytes: 0 };
      }
    }
    const { bytes, cached, cdn } = await fetchLanes.run("summary", async () => {
      assertProjectionActive();
      return source.fetchFile(file.key, signal, {
        priority: "high", identity: wholeFileIdentity(source.cacheScope, file), expectedEtag: file.etag,
      });
    });
    assertProjectionActive();
    return { parts: [bytes], whole: true, cached, downloadedBytes: cached ? 0 : bytes.byteLength, cdn };
  };
  const { fetchRange, readDerivedFile, writeDerivedFile } = source;
  if (!fetchRange || !readDerivedFile || !writeDerivedFile || !(file.size > effectiveWholeBelowBytes(spec))) {
    return whole(true);
  }
  assertProjectionActive();
  const partsId = partsIdentity(source, file, spec);
  const footerId = parquetFooterIdentity(source.cacheScope, file);
  const rangeDirId = file.etag ? summaryRangeIndexIdentity(source, file) : "";
  const validSummaryIndex = parseSummaryIndex(file.summary_index, file.size);
  const indexedPlan = validSummaryIndex ? planSummaryIndexRead(validSummaryIndex, spec, file.size) : null;
  const [hasWhole, stored, derivedWhole, cachedFooter, rangeDirEntry] = await Promise.all([
    source.hasFile ? source.hasFile(file.key, {
      identity: wholeFileIdentity(source.cacheScope, file), expectedEtag: file.etag,
    }) : Promise.resolve(false),
    readDerivedFile(file.key, partsId),
    readDerivedFile(file.key, wholeDerivedId),
    indexedPlan ? readDerivedFile(file.key, footerId) : Promise.resolve(null),
    file.etag ? readDerivedFile(file.key, rangeDirId).catch(() => null) : Promise.resolve(null),
  ]);
  assertProjectionActive();
  if (hasWhole) return whole();
  if (derivedWhole) {
    const rawWhole = await derivedWhole.bytes();
    assertProjectionActive();
    return { parts: [rawWhole], whole: true, cached: true, downloadedBytes: 0 };
  }
  if (stored) {
    const rawStored = await stored.bytes();
    assertProjectionActive();
    return { parts: splitParts(rawStored, stored.meta, file.key), whole: false, cached: true, downloadedBytes: 0 };
  }
  let downloadedBytes = 0;
  let insSpan: { start: number; end: number } | null = null;
  let insId: string | null = null;
  let allowInsSourceRead = false;
  let persistInsSource = false;
  let insSourcePersisted = false;
  let persistedRanges = file.etag ? parsePersistedRangeDir(rangeDirEntry?.meta, file.size) : [];
  let persistedRangeDirDirty = false;
  let rangeDirBatchDepth = 0;
  const flushPersistedRangeDir = () => {
    if (!persistedRangeDirDirty) return;
    persistedRangeDirDirty = false;
    if (!file.etag || entryStoreEpoch !== currentStoreMetaEpoch()) return;
    void writeDerivedFile(file.key, rangeDirId, new ArrayBuffer(0), JSON.stringify(persistedRanges)).catch(() => {});
  };
  const withRangeDirBatch = async <T>(work: () => Promise<T>): Promise<T> => {
    rangeDirBatchDepth += 1;
    try {
      return await work();
    } finally {
      rangeDirBatchDepth -= 1;
      if (rangeDirBatchDepth === 0) flushPersistedRangeDir();
    }
  };
  const persistedLoads = new Map<string, Promise<ArrayBuffer | null>>();
  const recordPersistedRange = (rangeStart: number, rangeEnd: number, bytes: ArrayBuffer) => {
    if (
      !file.etag ||
      !isPersistableRange(rangeStart, rangeEnd) ||
      bytes.byteLength !== rangeEnd - rangeStart ||
      entryStoreEpoch !== currentStoreMetaEpoch()
    ) {
      return;
    }
    void writePersistentRange(source.cacheScope, writeDerivedFile, file, rangeStart, rangeEnd, bytes)?.catch?.(() => {});
    const next = persistedRanges.filter(([s, e]) => !(s >= rangeStart && e <= rangeEnd));
    next.push([rangeStart, rangeEnd]);
    persistedRanges = next.length > MAX_PERSISTED_SUMMARY_RANGES
      ? next.slice(next.length - MAX_PERSISTED_SUMMARY_RANGES)
      : next;
    persistedRangeDirDirty = true;
    if (rangeDirBatchDepth === 0) flushPersistedRangeDir();
  };
  const loadPersistedRange = (pStart: number, pEnd: number, cacheEpoch: number): Promise<ArrayBuffer | null> => {
    const key = `${pStart}\0${pEnd}`;
    const existing = persistedLoads.get(key);
    if (existing) return existing;
    const load = readPersistentRange(source.cacheScope, readDerivedFile, file, pStart, pEnd, signal)
      .then((bytes) => {
        if (!bytes) {
          persistedRanges = persistedRanges.filter(([s, e]) => !(s === pStart && e === pEnd));
          return null;
        }
        rememberRange(footerId, pStart, pEnd, bytes, entryStoreEpoch, cacheEpoch, signal);
        return bytes;
      })
      .catch((error: unknown) => {
        if (signal?.aborted) throw error;
        return null;
      });
    persistedLoads.set(key, load);
    return load;
  };
  const warmPersistedRanges = async (start: number, end: number, cacheEpoch: number): Promise<void> => {
    if (!file.etag || persistedRanges.length === 0) return;
    let bestCover: [number, number] | null = null;
    for (const span of persistedRanges) {
      if (span[0] <= start && end <= span[1]) {
        if (!bestCover || (span[1] - span[0]) < (bestCover[1] - bestCover[0])) {
          bestCover = span;
        }
      }
    }
    if (bestCover) {
      await loadPersistedRange(bestCover[0], bestCover[1], cacheEpoch);
      return;
    }
    const candidates = persistedRanges
      .map((span) => ({ span, overlap: Math.min(span[1], end) - Math.max(span[0], start) }))
      .filter((item) => item.overlap >= MIN_CACHED_RANGE_SAVINGS_BYTES)
      .sort((a, b) => b.overlap - a.overlap)
      .slice(0, MAX_PERSISTED_SUMMARY_WARM_READS);
    if (candidates.length === 0) return;
    await Promise.all(candidates.map(({ span }) => loadPersistedRange(span[0], span[1], cacheEpoch)));
  };
  const read = async (start: number, end: number, persistResult = true): Promise<ArrayBuffer> => {
    assertProjectionActive();
    const maybePersistInsSource = (rangeStart: number, rangeEnd: number, bytes: ArrayBuffer) => {
      if (
        persistInsSource &&
        insSpan &&
        insId &&
        !insSourcePersisted &&
        bytes.byteLength === rangeEnd - rangeStart &&
        rangeStart <= insSpan.start &&
        rangeEnd >= insSpan.end &&
        !signal?.aborted &&
        entryStoreEpoch === currentStoreMetaEpoch()
      ) {
        insSourcePersisted = true;
        const insSlice = bytes.slice(insSpan.start - rangeStart, insSpan.end - rangeStart);
        void writeDerivedFile(file.key, insId, insSlice, "ins-source-v1").catch(() => {});
      }
    };
    const fetchUncached = async (
      rangeStart: number,
      rangeEnd: number,
      cacheResult: boolean,
      persist: boolean,
    ): Promise<ArrayBuffer> => {
      assertProjectionActive();
      if (!file.etag) {
        const bytes = await fetchLanes.run("summary", async () => {
          assertProjectionActive();
          return fetchRange(file, rangeStart, rangeEnd, signal, "high");
        });
        assertProjectionActive();
        downloadedBytes += bytes.byteLength;
        maybePersistInsSource(rangeStart, rangeEnd, bytes);
        return bytes;
      }
      syncRangeCacheEpoch();
      const startCacheEpoch = summaryRangeCacheEpoch;
      const canCacheWaiter = () =>
        cacheResult && !signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch() && startCacheEpoch === summaryRangeCacheEpoch;
      const canPersistWaiter = () =>
        persist && !signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch() && startCacheEpoch === summaryRangeCacheEpoch;
      const covering = findCoveringInFlightSummaryRange(footerId, rangeStart, rangeEnd);
      if (covering) {
        covering.activeCanCache.add(canCacheWaiter);
        covering.activeCanPersist.add(canPersistWaiter);
        const sharedBytes = await joinSharedWork(covering, signal, {
          abortedSignal: "leave",
          settleWithoutSignal: !signal,
          onLeave: () => {
            covering.activeCanCache.delete(canCacheWaiter);
            covering.activeCanPersist.delete(canPersistWaiter);
          },
        });
        assertProjectionActive();
        const bytes = rangeStart === covering.start && rangeEnd === covering.end
          ? sharedBytes
          : sharedBytes.slice(rangeStart - covering.start, rangeEnd - covering.start);
        maybePersistInsSource(rangeStart, rangeEnd, bytes);
        return bytes;
      }
      const controller = new AbortController();
      const activeCanCache = new Set<() => boolean>([canCacheWaiter]);
      const activeCanPersist = new Set<() => boolean>([canPersistWaiter]);
      const created: InFlightSummaryRange = {
        fileId: footerId,
        start: rangeStart,
        end: rangeEnd,
        controller,
        waiters: 0,
        settled: false,
        activeCanCache,
        activeCanPersist,
        promise: undefined as unknown as Promise<ArrayBuffer>,
      };
      created.promise = fetchLanes.run("summary", async () => {
        if (controller.signal.aborted || entryStoreEpoch !== currentStoreMetaEpoch() || startCacheEpoch !== summaryRangeCacheEpoch) {
          throw abortError();
        }
        let bytes: ArrayBuffer;
        try {
          bytes = await fetchRange(file, rangeStart, rangeEnd, controller.signal, "high");
        } catch (error) {
          if (!controller.signal.aborted && entryStoreEpoch === currentStoreMetaEpoch()) {
            evictFileRanges(footerId);
          }
          throw error;
        }
        if (controller.signal.aborted || entryStoreEpoch !== currentStoreMetaEpoch() || startCacheEpoch !== summaryRangeCacheEpoch) {
          throw abortError();
        }
        if ([...activeCanCache].some((fn) => fn())) {
          rememberRange(footerId, rangeStart, rangeEnd, bytes, entryStoreEpoch, startCacheEpoch, controller.signal);
        }
        if ([...activeCanPersist].some((fn) => fn())) {
          recordPersistedRange(rangeStart, rangeEnd, bytes);
        }
        return bytes;
      }, controller.signal).finally(() => {
        created.settled = true;
        const set = inflightSummaryRangesByFile.get(footerId);
        if (set) {
          set.delete(created);
          if (set.size === 0) inflightSummaryRangesByFile.delete(footerId);
        }
      });
      let flights = inflightSummaryRangesByFile.get(footerId);
      if (!flights) {
        flights = new Set();
        inflightSummaryRangesByFile.set(footerId, flights);
      }
      flights.add(created);
      const sharedBytes = await joinSharedWork(created, signal, {
        abortedSignal: "leave",
        settleWithoutSignal: !signal,
        onLeave: () => {
          created.activeCanCache.delete(canCacheWaiter);
          created.activeCanPersist.delete(canPersistWaiter);
        },
      });
      assertProjectionActive();
      downloadedBytes += sharedBytes.byteLength;
      maybePersistInsSource(rangeStart, rangeEnd, sharedBytes);
      return sharedBytes;
    };
    // Untracked revisions without a strong ETag bypass the shared byte-range cache.
    if (!file.etag) return fetchUncached(start, end, false, false);
    syncRangeCacheEpoch();
    const length = end - start;
    let { parts, savedBytes } = planCachedRange(footerId, start, end);
    if (parts.length === 1 && parts[0].entry) {
      touchCachedRange(parts[0].entry);
      return parts[0].entry.bytes.slice(start - parts[0].entry.start, end - parts[0].entry.start);
    }
    if (allowInsSourceRead && insSpan && insId && start >= insSpan.start && end <= insSpan.end) {
      const cachedIns = await readDerivedFile(file.key, insId).catch(() => null);
      assertProjectionActive();
      if (cachedIns && cachedIns.byteLength === insSpan.end - insSpan.start) {
        const rawIns = await cachedIns.bytes().catch(() => null);
        assertProjectionActive();
        if (rawIns && rawIns.byteLength === insSpan.end - insSpan.start) {
          insSourcePersisted = true;
          rememberRange(footerId, insSpan.start, insSpan.end, rawIns, entryStoreEpoch, summaryRangeCacheEpoch, signal);
          return rawIns.slice(start - insSpan.start, end - insSpan.start);
        }
      }
    }
    if (persistedRanges.length > 0) {
      await warmPersistedRanges(start, end, summaryRangeCacheEpoch);
      assertProjectionActive();
      ({ parts, savedBytes } = planCachedRange(footerId, start, end));
      if (parts.length === 1 && parts[0].entry) {
        touchCachedRange(parts[0].entry);
        return parts[0].entry.bytes.slice(start - parts[0].entry.start, end - parts[0].entry.start);
      }
    }
    if (parts.length === 1 && !parts[0].entry) {
      return fetchUncached(start, end, true, persistResult);
    }
    const missCount = parts.reduce((count, part) => count + (part.entry ? 0 : 1), 0);
    if (missCount > 1 && savedBytes < MIN_CACHED_RANGE_SAVINGS_BYTES) {
      return fetchUncached(start, end, true, persistResult);
    }
    const stitchCacheable = length <= MAX_SUMMARY_RANGE_ENTRY_BYTES && parts.every(
      (part) => !part.entry || (part.entry.start >= start && part.entry.end <= end),
    );
    const snapshots = parts.map((part) => {
      if (!part.entry) return null;
      touchCachedRange(part.entry);
      return part.entry.bytes.slice(part.start - part.entry.start, part.end - part.entry.start);
    });
    const resolved = await withRangeDirBatch(() => Promise.all(parts.map(async (part, index) => {
      const snap = snapshots[index];
      if (snap) return snap;
      const buf = await fetchUncached(part.start, part.end, !stitchCacheable, persistResult && !stitchCacheable);
      const expected = part.end - part.start;
      if (buf.byteLength !== expected) {
        if (!signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch()) {
          evictFileRanges(footerId);
        }
        throw new Error(`Range read of ${file.key} [${part.start}, ${part.end}) returned ${buf.byteLength} bytes, not ${expected}`);
      }
      return buf;
    })));
    assertProjectionActive();
    const out = new Uint8Array(length);
    for (let i = 0; i < parts.length; i++) {
      out.set(new Uint8Array(resolved[i]), parts[i].start - start);
    }
    if (stitchCacheable) {
      rememberRange(footerId, start, end, out.buffer, entryStoreEpoch, summaryRangeCacheEpoch, signal);
      if (persistResult && !signal?.aborted) recordPersistedRange(start, end, out.buffer);
    }
    return out.buffer;
  };
  let footer: ParquetFooter | null = null;
  let preloadedRanges: { start: number; end: number; bytes: ArrayBuffer }[] | null = null;
  let wholeFromIndex: ArrayBuffer | null = null;
  const cachedFooterStart = cachedFooter ? Number(cachedFooter.meta) : NaN;
  const hasUsableCachedFooter =
    cachedFooter !== null &&
    Number.isSafeInteger(cachedFooterStart) &&
    cachedFooterStart >= 0 &&
    cachedFooterStart < file.size &&
    cachedFooter.byteLength === file.size - cachedFooterStart;
  if (indexedPlan?.kind === "whole" && !hasUsableCachedFooter) {
    const fullBuf = await fetchLanes.run("summary", async () => {
      assertProjectionActive();
      return fetchRange(file, 0, file.size, signal, "high");
    });
    assertProjectionActive();
    downloadedBytes += fullBuf.byteLength;
    if (fullBuf.byteLength === file.size && file.size >= indexedPlan.footerLen + 12) {
      const footerBuf = fullBuf.slice(indexedPlan.tailStart);
      const view = new DataView(footerBuf);
      if (
        footerBuf.byteLength === indexedPlan.footerLen + 8 &&
        view.getUint32(footerBuf.byteLength - 4, true) === 0x31524150 &&
        view.getUint32(footerBuf.byteLength - 8, true) === indexedPlan.footerLen
      ) {
        try {
          const metadata = parquetMetadata(footerBuf, { geoparquet: false });
          footer = {
            metadata,
            footerLength: indexedPlan.footerLen,
            size: file.size,
            tail: { start: indexedPlan.tailStart, bytes: footerBuf },
          };
          wholeFromIndex = fullBuf;
          if (!signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch()) {
            void writeDerivedFile(file.key, footerId, footerBuf, String(indexedPlan.tailStart)).catch(() => {});
          }
        } catch {
          footer = null;
          wholeFromIndex = null;
        }
      }
    }
  } else if (indexedPlan?.kind === "ranges" && !hasUsableCachedFooter) {
    const tailCoalesced = indexedPlan.tailCoalesced;
    const [rangeBufs, separateFooterBuf] = await withRangeDirBatch(() => Promise.all([
      Promise.all(indexedPlan.ranges.map((range) => read(range.start, range.end))),
      tailCoalesced
        ? Promise.resolve(null)
        : fetchLanes.run("summary", async () => {
            assertProjectionActive();
            return fetchRange(file, indexedPlan.tailStart, file.size, signal, "high");
          }),
    ]));
    assertProjectionActive();
    const lastRange = indexedPlan.ranges[indexedPlan.ranges.length - 1];
    const lastBuf = rangeBufs[rangeBufs.length - 1];
    const footerBuf = tailCoalesced
      ? lastBuf && lastBuf.byteLength === lastRange.end - lastRange.start
        ? lastBuf.slice(indexedPlan.tailStart - lastRange.start)
        : new ArrayBuffer(0)
      : separateFooterBuf!;
    if (!tailCoalesced) {
      downloadedBytes += footerBuf.byteLength;
    }
    if (footerBuf.byteLength === indexedPlan.footerLen + 8) {
      const view = new DataView(footerBuf);
      if (
        view.getUint32(footerBuf.byteLength - 4, true) === 0x31524150 &&
        view.getUint32(footerBuf.byteLength - 8, true) === indexedPlan.footerLen
      ) {
        try {
          const metadata = parquetMetadata(footerBuf, { geoparquet: false });
          footer = {
            metadata,
            footerLength: indexedPlan.footerLen,
            size: file.size,
            tail: { start: indexedPlan.tailStart, bytes: footerBuf },
          };
          if (!signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch()) {
            void writeDerivedFile(file.key, footerId, footerBuf, String(indexedPlan.tailStart)).catch(() => {});
          }
          if (indexedPlan.ranges.every((range, i) => rangeBufs[i].byteLength === range.end - range.start)) {
            preloadedRanges = indexedPlan.ranges.map((range, i) => ({
              start: range.start,
              end: tailCoalesced && i === indexedPlan.ranges.length - 1
                ? indexedPlan.tailStart
                : range.end,
              bytes: tailCoalesced && i === indexedPlan.ranges.length - 1
                ? rangeBufs[i].slice(0, indexedPlan.tailStart - range.start)
                : rangeBufs[i],
            }));
          }
        } catch {
          footer = null;
          preloadedRanges = null;
        }
      }
    }
  }
  if (!footer) {
    const footerProbeBytes = summaryFooterProbeBytes(file.key, file.size);
    const shared = await readSharedParquetFooter({
      fileKey: file.key,
      size: file.size,
      footerKey: footerId,
      readDerivedFile,
      writeDerivedFile,
      fetchRange: (start, end, sharedSignal) =>
        fetchLanes.run("summary", async () => {
          if (entryStoreEpoch !== currentStoreMetaEpoch()) throw abortError();
          sharedSignal.throwIfAborted();
          let bytes: ArrayBuffer;
          try {
            bytes = await fetchRange(file, start, end, sharedSignal, "high");
          } catch (error) {
            if (file.etag && !sharedSignal.aborted && entryStoreEpoch === currentStoreMetaEpoch()) {
              evictFileRanges(footerId);
              evictCachedFooters(file.key);
            }
            throw error;
          }
          if (entryStoreEpoch !== currentStoreMetaEpoch()) throw abortError();
          sharedSignal.throwIfAborted();
          downloadedBytes += bytes.byteLength;
          return bytes;
        }, sharedSignal),
      signal,
      canPersist: () => !signal?.aborted && entryStoreEpoch === currentStoreMetaEpoch(),
      cacheInMemory: Boolean(file.etag),
      probeBytes: footerProbeBytes,
      knownFooterLen: file.footer_len ?? validSummaryIndex?.footerLen,
    });
    footer = shared.footer;
  }
  assertProjectionActive();
  const insSourceMeta = parseInsSourceMeta(footer.metadata);
  if (spec.requiredGroups?.size) {
    const layout = summaryLayout(footer.metadata);
    if (layout !== null) {
      for (const group of spec.requiredGroups) {
        if (group === "ins_source" && insSourceMeta !== null) continue;
        if (!layout.some((rg) => rg.has(group))) {
          return { parts: [], whole: false, cached: false, downloadedBytes: 0 };
        }
      }
    }
  }
  const plan = planSummary(footer, spec);
  if (plan.kind === "whole") {
    let full: ArrayBuffer;
    if (wholeFromIndex) {
      full = wholeFromIndex;
    } else {
      const knownTail = footer.tail;
      if (!knownTail) return whole();
      if (knownTail.start === 0) {
        full = knownTail.bytes;
      } else {
        const fullHead = preloadedRanges?.find((pr) => pr.start === 0 && pr.end === knownTail.start);
        const head = fullHead ? fullHead.bytes : await read(0, knownTail.start, false);
        assertProjectionActive();
        const combined = new Uint8Array(head.byteLength + knownTail.bytes.byteLength);
        combined.set(new Uint8Array(head), 0);
        combined.set(new Uint8Array(knownTail.bytes), head.byteLength);
        full = combined.buffer;
      }
    }
    void writeDerivedFile(file.key, wholeDerivedId, full, "whole").catch(() => {});
    return { parts: [full], whole: true, cached: downloadedBytes === 0, downloadedBytes };
  }
  if (file.etag && spec.groups.has("ins_source") && insSourceMeta === null) {
    insSpan = isolatedInsSourceSpan(footer);
    if (insSpan) {
      insId = insSourceRangeIdentity(source, file, insSpan.start, insSpan.end);
      const unified = planCoalescedProjectedRanges(plan.plans, plan.coalesceOptions);
      allowInsSourceRead = unified.length >= 2;
      persistInsSource = true;
    }
  }
  const canUsePreloaded =
    preloadedRanges !== null &&
    plan.plans.every((projection) =>
      projection.chunks.every((chunk) =>
        preloadedRanges!.some(
          (pr) => pr.start <= chunk.start && chunk.start + chunk.length <= pr.end,
        ),
      ),
    );
  const parts = wholeFromIndex
    ? (await fetchCoalescedProjectedRanges(
        plan.plans,
        async (s, e) => wholeFromIndex!.slice(s, e),
        plan.coalesceOptions,
      )).map((rangeBytes, index) => assembleProjectedParquet(plan.plans[index], rangeBytes))
    : canUsePreloaded
      ? plan.plans.map((projection) =>
          assembleProjectedParquet(
            { ...projection, ranges: preloadedRanges!.map(({ start, end }) => ({ start, end })) },
            preloadedRanges!.map((pr) => pr.bytes),
          ),
        )
      : (await withRangeDirBatch(() => fetchCoalescedProjectedRanges(plan.plans, read, plan.coalesceOptions))).map(
          (rangeBytes, index) => assembleProjectedParquet(plan.plans[index], rangeBytes),
        );
  if (
    canUsePreloaded &&
    preloadedRanges &&
    persistInsSource &&
    insSpan &&
    insId &&
    !insSourcePersisted &&
    !signal?.aborted &&
    entryStoreEpoch === currentStoreMetaEpoch()
  ) {
    const insContainer = preloadedRanges.find(
      (pr) => pr.start <= insSpan!.start && pr.end >= insSpan!.end,
    );
    if (insContainer) {
      insSourcePersisted = true;
      const insSlice = insContainer.bytes.slice(
        insSpan.start - insContainer.start,
        insSpan.end - insContainer.start,
      );
      void writeDerivedFile(file.key, insId, insSlice, "ins-source-v1").catch(() => {});
    }
  }
  assertProjectionActive();
  const joined = new Uint8Array(parts.reduce((sum, part) => sum + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    joined.set(new Uint8Array(part), offset);
    offset += part.byteLength;
  }
  assertProjectionActive();
  void writeDerivedFile(file.key, partsId, joined.buffer,
    JSON.stringify({ v: 1, parts: parts.map((part) => part.byteLength) })).catch(() => {});
  return { parts, whole: false, cached: downloadedBytes === 0, downloadedBytes };
}

function mergeDecodedParts(
  decoded: readonly DecodedColumns[],
  wanted: readonly string[],
): DecodedColumns {
  if (decoded.length === 0) return { rows: 0, columns: new Map() };
  if (decoded.length === 1) return decoded[0];
  const rows = decoded.reduce((sum, part) => sum + part.rows, 0);
  const columns = new Map<string, ArrayLike<unknown>>();
  for (const name of wanted) {
    if (!decoded.some((part) => part.columns.has(name))) continue;
    const out: unknown[] = new Array(rows);
    let offset = 0;
    for (const part of decoded) {
      const data = part.columns.get(name);
      if (data) for (let i = 0; i < part.rows; i++) out[offset + i] = data[i];
      offset += part.rows;
    }
    columns.set(name, out);
  }
  return { rows, columns };
}

async function readSummaryPart(
  part: ArrayBuffer,
  wanted: readonly string[],
  utf8: boolean,
  spec: SummarySpec | undefined,
  parsedMetadata?: FileMetaData,
  binaryColumns?: ReadonlySet<string>,
): Promise<DecodedColumns> {
  const binaryOpt = binaryColumns ? { binaryColumns } : undefined;
  if (!spec) {
    const options =
      parsedMetadata || binaryOpt
        ? { ...(parsedMetadata ? { metadata: parsedMetadata } : {}), ...binaryOpt }
        : undefined;
    return readColumns(part, wanted, utf8, options);
  }
  const metadata = parsedMetadata ?? parquetMetadata(part);
  const layout = summaryLayout(metadata);
  if (!layout) return readColumns(part, wanted, utf8, { metadata, ...binaryOpt });
  const wantedGroups = new Set([...spec.groups].filter((group) => group !== "dim_totals"));
  const keep: number[] = [];
  for (let i = 0; i < metadata.row_groups.length; i++) {
    if (intersects(layout[i], wantedGroups)) keep.push(i);
  }
  if (!keep.length && metadata.row_groups.length > 0) keep.push(0);
  if (!keep.length) return { rows: 0, columns: new Map() };

  // Group adjacent row groups in strictly ascending order so requested columns align row-for-row.
  const runs: { cols: string[]; rowGroups: number[]; rows: number }[] = [];
  let prevKey: string | null = null;
  for (const index of keep) {
    const cols = wanted.filter((column) => {
      const of = spec.only.get(column);
      return !of || intersects(layout[index], of);
    });
    const key = cols.join("\0");
    const rgRows = Number(metadata.row_groups[index].num_rows);
    if (key === prevKey && runs.length > 0) {
      const last = runs[runs.length - 1];
      last.rowGroups.push(index);
      last.rows += rgRows;
    } else {
      runs.push({ cols, rowGroups: [index], rows: rgRows });
      prevKey = key;
    }
  }
  if (runs.length === 1) {
    const onlyRun = runs[0];
    if (!onlyRun.cols.length) return { rows: onlyRun.rows, columns: new Map() };
    return readColumns(part, onlyRun.cols, utf8, { metadata, rowGroups: onlyRun.rowGroups, ...binaryOpt });
  }
  const segments = await Promise.all(
    runs.map((run) =>
      run.cols.length
        ? readColumns(part, run.cols, utf8, { metadata, rowGroups: run.rowGroups, ...binaryOpt })
        : Promise.resolve<DecodedColumns>({ rows: run.rows, columns: new Map() }),
    ),
  );
  return mergeDecodedParts(segments, wanted);
}

/**
 * `wanted` columns across `parts`, rows in part order. A column one part
 * lacks reads as undefined for that part's rows. When `spec` is supplied and a
 * part carries `flp_summary_layout`, only the row groups and per-group columns
 * needed by `spec` are decoded. With `binaryColumns`, plain BYTE_ARRAY columns
 * in that set remain raw bytes in the same single Parquet read.
 */
export async function readSummaryColumns(
  parts: readonly ArrayBuffer[],
  wanted: readonly string[],
  utf8 = true,
  spec?: SummarySpec,
  metadatas?: readonly FileMetaData[],
  binaryColumns?: ReadonlySet<string>,
): Promise<DecodedColumns> {
  if (!wanted.length || !parts.length) return { rows: 0, columns: new Map() };
  const decoded = await Promise.all(
    parts.map((part, i) => readSummaryPart(part, wanted, utf8, spec, metadatas?.[i], binaryColumns)),
  );
  return mergeDecodedParts(decoded, wanted);
}
