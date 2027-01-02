import type { DecodedColumns } from "../dashboard/parquet";
import type {
  StorageBillingInterval,
  StorageBillingIntervalKind,
  StorageBillingSummary,
} from "../usage/storageBilling";
import type { LogsStats } from "./kinds";
import { hivePartitionStartMs } from "../parquet-key";

const DAY_MS = 86_400_000;

export const INGEST_LIFECYCLE_COLUMNS = [
  "timestamp",
  "dataset",
  "raw_key",
  "raw_size",
  "raw_bytes",
  "rows",
  "status",
  "state_version",
  "output_keys_json",
  "raw_deleted",
  "raw_deleted_at",
] as const;

export interface IngestConvertedEntry {
  timestamp: number;
  status: "converted" | "split";
  raw_size: number;
  raw_bytes?: number;
  rows: number;
  /** Files summed into this entry; absent for one file. */
  count?: number;
  /** Seconds of the minute at `timestamp` that had a file, as two 32-bit masks. */
  seconds?: [number, number];
}

export interface IngestOutput {
  key: string;
  bytes: number;
  createdAt: number;
}

export interface RawLifecycleState {
  dataset: "raw_request" | "raw_rum" | "ops";
  earliestTs: number | null;
  sawNonDeleted: boolean;
  knownSize: number | undefined;
  /** Raw files summed into this state; absent for one file. */
  count?: number;
  latest: {
    deleted: boolean;
    deletedAt: number | null;
    rowAt: number;
    version: number;
  };
}

export interface IngestLifecycleFold {
  rowCount: number;
  minTs: number;
  maxTs: number;
  lifecycles: Map<string, RawLifecycleState>;
  outputs: Map<string, { createdAt: number; shares: Map<string, number> }>;
  deletedParquetKeys: Set<string>;
  deletedParquetAt?: Map<string, number>;
  seenDeletedJson: Set<string>;
  convertedFiles: IngestConvertedEntry[];
}

export interface IngestLifecycleResult {
  intervals: StorageBillingInterval[];
  intervalCount?: number;
  recentDeletedIds?: string[];
  deletedBytesByDataset: Record<string, number>;
  recentDeletedBytesByDataset?: Record<string, number>;
  currentDeletedBytesByDataset?: Record<string, number>;
  billingSummary?: StorageBillingSummary;
  outputs: IngestOutput[];
  deletedParquetKeys: string[];
  convertedFiles?: IngestConvertedEntry[];
  bytes: number;
  complete: boolean;
  provenance: "cloud:ingest_files" | "cloud:ingest_files_incomplete";
  liveTruncated?: boolean;
  stats?: LogsStats;
}

export function createIngestLifecycleFold(): IngestLifecycleFold {
  return {
    rowCount: 0,
    minTs: Infinity,
    maxTs: -Infinity,
    lifecycles: new Map(),
    outputs: new Map(),
    deletedParquetKeys: new Set(),
    deletedParquetAt: new Map(),
    seenDeletedJson: new Set(),
    convertedFiles: [],
  };
}

function parquetDatasetOf(key: string): "pq_ops" | "pq_rum" | "pq_request" {
  if (key.includes("processed/ops/") || key.includes("meta/")) return "pq_ops";
  if (key.includes("processed/rum/")) return "pq_rum";
  return "pq_request";
}

function recordDeletedParquetAt(fold: IngestLifecycleFold, key: string, ts: number | null): void {
  if (ts === null) return;
  if (!fold.deletedParquetAt) fold.deletedParquetAt = new Map();
  const prev = fold.deletedParquetAt.get(key);
  if (prev === undefined || ts < prev) fold.deletedParquetAt.set(key, ts);
}

function rawDatasetOf(datasetVal: unknown): "raw_request" | "raw_rum" | "ops" {
  if (datasetVal === "rum") return "raw_rum";
  if (datasetVal === "ops") return "ops";
  return "raw_request";
}

function parseTimestampMsValue(raw: unknown): number | null {
  if (raw === null || raw === undefined || raw === "") return null;
  if (typeof raw === "number") return Number.isFinite(raw) ? raw : null;
  if (typeof raw === "bigint") {
    const n = Number(raw);
    return Number.isFinite(n) ? n : null;
  }
  if (raw instanceof Date) {
    const ms = raw.getTime();
    return Number.isFinite(ms) ? ms : null;
  }
  const numeric = Number(raw);
  if (Number.isFinite(numeric)) return numeric;
  if (typeof raw === "string") {
    const parsed = Date.parse(raw);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

function parseNumericValue(raw: unknown): number {
  if (raw === null || raw === undefined) return NaN;
  if (typeof raw === "number") return raw;
  if (typeof raw === "bigint") return Number(raw);
  return Number(raw);
}

// Reserved share key holding delete-record fallback bytes until a creation row arrives.
const DELETED_FALLBACK_SHARE_KEY = "\0del";

// Converted rows carry one input's proportional share, not the entire output size.
function addOutputShare(
  fold: IngestLifecycleFold,
  key: string,
  rawKey: string,
  bytes: number,
  createdAt: number,
): void {
  const output = fold.outputs.get(key);
  if (!output) {
    fold.outputs.set(key, { createdAt, shares: new Map([[rawKey, bytes]]) });
    return;
  }
  output.createdAt = Math.min(output.createdAt, createdAt);
  if (rawKey === DELETED_FALLBACK_SHARE_KEY) {
    if (output.shares.size === 0) output.shares.set(rawKey, bytes);
    return;
  }
  output.shares.delete(DELETED_FALLBACK_SHARE_KEY);
  if (!output.shares.has(rawKey)) output.shares.set(rawKey, bytes);
}

function foldSingleRecord(
  fold: IngestLifecycleFold,
  rawTs: unknown,
  datasetVal: unknown,
  rawKeyVal: unknown,
  rawSizeVal: unknown,
  statusVal: unknown,
  stateVersionVal: unknown,
  outputKeysJsonVal: unknown,
  rawDeletedVal: unknown,
  rawDeletedAtVal: unknown,
  fromMs?: number,
  toMs?: number,
  rawBytesVal?: unknown,
  rowsVal?: unknown,
): void {
  const ts = parseTimestampMsValue(rawTs);
  if (fromMs !== undefined && toMs !== undefined) {
    if (ts === null || ts < fromMs || ts >= toMs) return;
  }
  if (ts !== null) {
    if (ts < fold.minTs) fold.minTs = ts;
    if (ts > fold.maxTs) fold.maxTs = ts;
  }
  const size = parseNumericValue(rawSizeVal);
  const validSize = Number.isFinite(size) && size >= 0 ? size : undefined;
  // A raw-delete row repeats the file's `converted` status.
  if (ts !== null && rawDeletedVal !== true && (statusVal === "converted" || statusVal === "split")) {
    const rawBytes = parseNumericValue(rawBytesVal);
    const validRawBytes = Number.isFinite(rawBytes) && rawBytes >= 0 ? rawBytes : undefined;
    const rowsNum = parseNumericValue(rowsVal);
    fold.convertedFiles.push({
      timestamp: ts,
      status: statusVal,
      raw_size: validSize ?? 0,
      ...(validRawBytes !== undefined ? { raw_bytes: validRawBytes } : {}),
      rows: Number.isFinite(rowsNum) && rowsNum >= 0 ? rowsNum : 0,
    });
  }

  const rawKey = typeof rawKeyVal === "string" ? rawKeyVal : "";
  if (
    (statusVal === "converted" || statusVal === "compacted") &&
    typeof outputKeysJsonVal === "string" &&
    outputKeysJsonVal.length > 2
  ) {
    if (ts !== null) {
      let written: unknown = [];
      try {
        written = JSON.parse(outputKeysJsonVal);
      } catch {
        written = [];
      }
      if (Array.isArray(written)) {
        for (let j = 0; j < written.length; j++) {
          const output = written[j];
          const key = typeof output?.key === "string" ? output.key : "";
          const bytes = Number(output?.bytes);
          if (!key || !Number.isFinite(bytes) || bytes < 0) continue;
          addOutputShare(fold, key, statusVal === "compacted" ? "" : rawKey, bytes, ts);
        }
      }
    }
  } else if (
    statusVal === "parquet_deleted" &&
    typeof outputKeysJsonVal === "string" &&
    outputKeysJsonVal.length > 2
  ) {
    if (!fold.seenDeletedJson.has(outputKeysJsonVal)) {
      fold.seenDeletedJson.add(outputKeysJsonVal);
      let deleted: unknown = [];
      try {
        deleted = JSON.parse(outputKeysJsonVal);
      } catch {
        deleted = [];
      }
      if (Array.isArray(deleted)) {
        for (let j = 0; j < deleted.length; j++) {
          const entry = deleted[j];
          const key =
            typeof entry === "string"
              ? entry
              : typeof entry?.key === "string"
                ? entry.key
                : "";
          if (key) {
            fold.deletedParquetKeys.add(key);
            recordDeletedParquetAt(fold, key, ts);
            if (entry && typeof entry === "object") {
              const bytes = Number((entry as { bytes?: unknown }).bytes);
              const entryCreatedAt = parseTimestampMsValue(
                (entry as { created_at?: unknown }).created_at,
              );
              if (
                Number.isFinite(bytes) &&
                bytes >= 0 &&
                entryCreatedAt !== null &&
                !fold.outputs.has(key)
              ) {
                addOutputShare(fold, key, DELETED_FALLBACK_SHARE_KEY, bytes, entryCreatedAt);
              }
            }
          }
        }
      }
    }
  }

  if (!rawKey) return;

  const deletedAt = parseTimestampMsValue(rawDeletedAtVal);
  const rowAt = deletedAt ?? ts ?? 0;
  const version =
    stateVersionVal === null || stateVersionVal === undefined
      ? 0
      : parseNumericValue(stateVersionVal);
  const validVersion = Number.isFinite(version) ? version : 0;
  const deleted = rawDeletedVal === true;

  const existing = fold.lifecycles.get(rawKey);
  if (!existing) {
    fold.lifecycles.set(rawKey, {
      dataset: rawDatasetOf(datasetVal),
      earliestTs: ts,
      sawNonDeleted: !deleted,
      knownSize: validSize,
      latest: {
        deleted,
        deletedAt,
        rowAt,
        version: validVersion,
      },
    });
    return;
  }

  if (datasetVal === "rum") existing.dataset = "raw_rum";
  else if (datasetVal === "ops") existing.dataset = "ops";
  if (ts !== null && (existing.earliestTs === null || ts < existing.earliestTs)) {
    existing.earliestTs = ts;
  }
  if (!deleted) {
    existing.sawNonDeleted = true;
  }
  if (existing.knownSize === undefined && validSize !== undefined) {
    existing.knownSize = validSize;
  }
  if (
    validVersion > existing.latest.version ||
    (validVersion === existing.latest.version && rowAt > existing.latest.rowAt)
  ) {
    existing.latest = {
      deleted,
      deletedAt,
      rowAt,
      version: validVersion,
    };
  }
}

export function foldIngestColumns(
  fold: IngestLifecycleFold,
  decoded: DecodedColumns,
  fromMs?: number,
  toMs?: number,
): void {
  const n = decoded.rows;
  fold.rowCount += n;
  if (n === 0) return;
  const cols = decoded.columns;
  const tsCol = cols.get("timestamp");
  const datasetCol = cols.get("dataset");
  const rawKeyCol = cols.get("raw_key");
  const rawSizeCol = cols.get("raw_size");
  const rawBytesCol = cols.get("raw_bytes");
  const rowsCol = cols.get("rows");
  const statusCol = cols.get("status");
  const versionCol = cols.get("state_version");
  const outputJsonCol = cols.get("output_keys_json");
  const deletedCol = cols.get("raw_deleted");
  const deletedAtCol = cols.get("raw_deleted_at");

  for (let i = 0; i < n; i++) {
    foldSingleRecord(
      fold,
      tsCol ? tsCol[i] : undefined,
      datasetCol?.[i],
      rawKeyCol ? rawKeyCol[i] : undefined,
      rawSizeCol ? rawSizeCol[i] : undefined,
      statusCol ? statusCol[i] : undefined,
      versionCol ? versionCol[i] : undefined,
      outputJsonCol ? outputJsonCol[i] : undefined,
      deletedCol ? deletedCol[i] : undefined,
      deletedAtCol ? deletedAtCol[i] : undefined,
      fromMs,
      toMs,
      rawBytesCol ? rawBytesCol[i] : undefined,
      rowsCol ? rowsCol[i] : undefined,
    );
  }
}

export function foldIngestRows(
  fold: IngestLifecycleFold,
  rows: readonly Record<string, unknown>[],
  fromMs?: number,
  toMs?: number,
): void {
  fold.rowCount += rows.length;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    foldSingleRecord(
      fold,
      row.timestamp,
      row.dataset,
      row.raw_key,
      row.raw_size,
      row.status,
      row.state_version,
      row.output_keys_json,
      row.raw_deleted,
      row.raw_deleted_at,
      fromMs,
      toMs,
      row.raw_bytes,
      row.rows,
    );
  }
}

export function mergeIngestLifecycleFold(
  target: IngestLifecycleFold,
  source: IngestLifecycleFold,
): void {
  target.rowCount += source.rowCount;
  if (source.minTs < target.minTs) target.minTs = source.minTs;
  if (source.maxTs > target.maxTs) target.maxTs = source.maxTs;
  for (const [key, output] of source.outputs) {
    for (const [rawKey, bytes] of output.shares) {
      addOutputShare(target, key, rawKey, bytes, output.createdAt);
    }
  }
  for (const key of source.deletedParquetKeys) {
    target.deletedParquetKeys.add(key);
  }
  if (source.deletedParquetAt) {
    for (const [key, deletedAt] of source.deletedParquetAt) {
      recordDeletedParquetAt(target, key, deletedAt);
    }
  }
  for (let i = 0; i < source.convertedFiles.length; i++) {
    target.convertedFiles.push(source.convertedFiles[i]);
  }
  for (const [rawKey, src] of source.lifecycles) {
    const existing = target.lifecycles.get(rawKey);
    if (!existing) {
      target.lifecycles.set(rawKey, {
        dataset: src.dataset,
        earliestTs: src.earliestTs,
        sawNonDeleted: src.sawNonDeleted,
        knownSize: src.knownSize,
        ...(src.count !== undefined ? { count: src.count } : {}),
        latest: { ...src.latest },
      });
      continue;
    }
    if (src.dataset === "raw_rum" || src.dataset === "ops") existing.dataset = src.dataset;
    if (
      src.earliestTs !== null &&
      (existing.earliestTs === null || src.earliestTs < existing.earliestTs)
    ) {
      existing.earliestTs = src.earliestTs;
    }
    if (src.sawNonDeleted) {
      existing.sawNonDeleted = true;
    }
    if (existing.knownSize === undefined && src.knownSize !== undefined) {
      existing.knownSize = src.knownSize;
    }
    if (
      src.latest.version > existing.latest.version ||
      (src.latest.version === existing.latest.version &&
        src.latest.rowAt > existing.latest.rowAt)
    ) {
      existing.latest = { ...src.latest };
    }
  }
}

export function finalizeIngestLifecycle(
  fold: IngestLifecycleFold,
  options: {
    minimumBilledDays?: number;
    liveTruncated?: boolean;
    stats?: LogsStats;
    omitIntervals?: boolean;
    billingWindow?: { fromMs: number; toMs: number };
    referenceMs?: number;
    outputsFromMs?: number | null;
    deletedSinceMs?: number | null;
  } = {},
): IngestLifecycleResult {
  const minimumBilledDays = options.minimumBilledDays ?? 30;
  const minWindowMs = minimumBilledDays * DAY_MS;
  const omitIntervals = options.omitIntervals === true;
  const billingWindow =
    options.billingWindow &&
    Number.isFinite(options.billingWindow.fromMs) &&
    Number.isFinite(options.billingWindow.toMs) &&
    options.billingWindow.toMs >= options.billingWindow.fromMs
      ? options.billingWindow
      : null;
  const recentDeletedCutoff =
    typeof options.deletedSinceMs === "number" && Number.isFinite(options.deletedSinceMs)
      ? options.deletedSinceMs
      : typeof options.outputsFromMs === "number" && Number.isFinite(options.outputsFromMs)
        ? options.outputsFromMs
        : null;
  const intervals: StorageBillingInterval[] = [];
  const recentDeletedIds: string[] = [];
  const deletedBytesByDataset: Record<string, number> = {};
  const recentDeletedBytesByDataset: Record<string, number> = {};
  const currentDeletedBytesByDataset: Record<string, number> = {};
  const referenceMs = options.referenceMs ?? billingWindow?.toMs;
  let intervalCount = 0;
  let bytes = 0;
  let complete = options.liveTruncated !== true;
  let deletedGbHours = 0;
  let minimumBilledGbHours = 0;
  let summaryComplete = true;
  const summaryProvenance = new Set<string>();

  for (const [rawKey, entry] of fold.lifecycles) {
    if (!entry.latest.deleted) continue;
    const deletedAt = entry.latest.deletedAt ?? entry.latest.rowAt;
    if (entry.knownSize === undefined) {
      complete = false;
      continue;
    }
    const { earliestTs } = entry;
    const hasCreationEvidence = earliestTs !== null && (entry.sawNonDeleted || earliestTs < deletedAt);
    const createdAt = hasCreationEvidence ? earliestTs : deletedAt;
    const minFloor = createdAt + minWindowMs;
    const billedUntil = Math.max(deletedAt, minFloor);
    const kind: StorageBillingIntervalKind =
      billedUntil > deletedAt ? "minimum_billed" : "deleted";
    const intervalComplete = hasCreationEvidence && options.liveTruncated !== true;
    if (!intervalComplete) {
      complete = false;
    }
    bytes += entry.knownSize;
    intervalCount += entry.count ?? 1;
    const { dataset } = entry;
    deletedBytesByDataset[dataset] = (deletedBytesByDataset[dataset] ?? 0) + entry.knownSize;
    if (referenceMs !== undefined && deletedAt <= referenceMs) {
      // FOS reports deletions even when the object's minimum term has already expired.
      if (deletedAt > referenceMs - minWindowMs) {
        recentDeletedBytesByDataset[dataset] = (recentDeletedBytesByDataset[dataset] ?? 0) + entry.knownSize;
      }
      if (billedUntil > referenceMs) {
        currentDeletedBytesByDataset[dataset] = (currentDeletedBytesByDataset[dataset] ?? 0) + entry.knownSize;
      }
    }
    const id = `${dataset}:${rawKey}`;
    if (omitIntervals) {
      if (recentDeletedCutoff === null || deletedAt >= recentDeletedCutoff) {
        recentDeletedIds.push(id);
      }
      if (billingWindow && billingWindow.toMs > billingWindow.fromMs) {
        const overlapMs = Math.max(
          0,
          Math.min(billedUntil, billingWindow.toMs) - Math.max(createdAt, billingWindow.fromMs),
        );
        if (overlapMs > 0) {
          const intervalBytes =
            Number.isFinite(entry.knownSize) && entry.knownSize > 0 ? entry.knownSize : 0;
          const gbHours = (intervalBytes / 1_000_000_000) * (overlapMs / 3_600_000);
          if (kind === "deleted") {
            deletedGbHours += gbHours;
          } else {
            minimumBilledGbHours += gbHours;
          }
          if (!intervalComplete) {
            summaryComplete = false;
          }
          summaryProvenance.add("cloud:ingest_files");
        }
      }
      continue;
    }
    intervals.push({
      id,
      dataset,
      kind,
      bytes: entry.knownSize,
      createdAt: hasCreationEvidence ? createdAt : null,
      deletedAt,
      billedFrom: createdAt,
      billedUntil,
      complete: intervalComplete,
      provenance: "cloud:ingest_files",
    });
  }

  for (const key of fold.deletedParquetKeys) {
    const output = fold.outputs.get(key);
    const deletedAt = fold.deletedParquetAt?.get(key);
    if (!output || deletedAt === undefined) continue;
    let outputBytes = 0;
    for (const share of output.shares.values()) outputBytes += share;
    if (!Number.isFinite(outputBytes) || outputBytes < 0) continue;
    const dataset = parquetDatasetOf(key);
    const createdAt = output.createdAt;
    const minFloor = createdAt + minWindowMs;
    const billedUntil = Math.max(deletedAt, minFloor);
    const kind: StorageBillingIntervalKind =
      billedUntil > deletedAt ? "minimum_billed" : "deleted";
    const intervalComplete = options.liveTruncated !== true;
    intervalCount += 1;
    deletedBytesByDataset[dataset] = (deletedBytesByDataset[dataset] ?? 0) + outputBytes;
    if (referenceMs !== undefined && deletedAt <= referenceMs) {
      if (deletedAt > referenceMs - minWindowMs) {
        recentDeletedBytesByDataset[dataset] = (recentDeletedBytesByDataset[dataset] ?? 0) + outputBytes;
      }
      if (billedUntil > referenceMs) {
        currentDeletedBytesByDataset[dataset] = (currentDeletedBytesByDataset[dataset] ?? 0) + outputBytes;
      }
    }
    const id = `${dataset}:${key}`;
    if (omitIntervals) {
      if (recentDeletedCutoff === null || deletedAt >= recentDeletedCutoff) {
        recentDeletedIds.push(id);
      }
      if (billingWindow && billingWindow.toMs > billingWindow.fromMs) {
        const overlapMs = Math.max(
          0,
          Math.min(billedUntil, billingWindow.toMs) - Math.max(createdAt, billingWindow.fromMs),
        );
        if (overlapMs > 0) {
          const gbHours = (outputBytes / 1_000_000_000) * (overlapMs / 3_600_000);
          if (kind === "deleted") {
            deletedGbHours += gbHours;
          } else {
            minimumBilledGbHours += gbHours;
          }
          if (!intervalComplete) {
            summaryComplete = false;
          }
          summaryProvenance.add("cloud:ingest_files");
        }
      }
      continue;
    }
    intervals.push({
      id,
      dataset,
      kind,
      bytes: outputBytes,
      createdAt,
      deletedAt,
      billedFrom: createdAt,
      billedUntil,
      complete: intervalComplete,
      provenance: "cloud:ingest_files",
    });
  }

  const outputsFilterMs =
    omitIntervals && typeof options.outputsFromMs === "number" && Number.isFinite(options.outputsFromMs)
      ? options.outputsFromMs
      : null;
  const outputs: IngestOutput[] = [];
  for (const [key, { createdAt, shares }] of fold.outputs) {
    if (outputsFilterMs === null || createdAt >= outputsFilterMs) {
      let total = 0;
      for (const share of shares.values()) total += share;
      outputs.push({ key, bytes: total, createdAt });
    }
  }

  return {
    intervals,
    deletedBytesByDataset,
    ...(referenceMs !== undefined ? { recentDeletedBytesByDataset, currentDeletedBytesByDataset } : {}),
    ...(omitIntervals
      ? {
          intervalCount,
          recentDeletedIds,
          ...(billingWindow
            ? {
                billingSummary: {
                  liveGbHours: 0,
                  deletedGbHours,
                  minimumBilledGbHours,
                  totalGbHours: deletedGbHours + minimumBilledGbHours,
                  complete: summaryComplete,
                  provenance: Array.from(summaryProvenance).sort(),
                },
              }
            : {}),
        }
      : {}),
    outputs,
    deletedParquetKeys: [...fold.deletedParquetKeys],
    convertedFiles: fold.convertedFiles,
    bytes,
    complete,
    provenance: complete
      ? "cloud:ingest_files"
      : "cloud:ingest_files_incomplete",
    ...(options.liveTruncated !== undefined
      ? { liveTruncated: options.liveTruncated }
      : {}),
    ...(options.stats ? { stats: options.stats } : {}),
  };
}

type SerializedIngestFold = {
  v: 5;
  r: number;
  min: number | null;
  max: number | null;
  l: [string, number | null, 0 | 1, number | null, 0 | 1, number | null, number, number, 0 | 1 | 2, number | null][];
  o: [string, number, [string, number][]][];
  d: string[];
  da: [string, number][];
  c: [number, 0 | 1, number, number | null, number, number | null, [number, number] | null][];
};

const INGEST_DAY_FOLD_VERSION = 2;

type SerializedIngestDayFold = {
  v: typeof INGEST_DAY_FOLD_VERSION;
  sig: string;
  fold: SerializedIngestFold;
};

function toSerializedIngestFold(fold: IngestLifecycleFold): SerializedIngestFold {
  return {
    v: 5,
    r: fold.rowCount,
    min: Number.isFinite(fold.minTs) ? fold.minTs : null,
    max: Number.isFinite(fold.maxTs) ? fold.maxTs : null,
    l: [...fold.lifecycles].map(([key, state]) => [
      key,
      state.earliestTs,
      state.sawNonDeleted ? 1 : 0,
      state.knownSize ?? null,
      state.latest.deleted ? 1 : 0,
      state.latest.deletedAt,
      state.latest.rowAt,
      state.latest.version,
      state.dataset === "raw_rum" ? 1 : state.dataset === "ops" ? 2 : 0,
      state.count ?? null,
    ]),
    o: [...fold.outputs].map(([key, output]) => [key, output.createdAt, [...output.shares]]),
    d: [...fold.deletedParquetKeys],
    da: fold.deletedParquetAt ? [...fold.deletedParquetAt] : [],
    c: fold.convertedFiles.map((f) => [
      f.timestamp,
      f.status === "split" ? 1 : 0,
      f.raw_size,
      f.raw_bytes ?? null,
      f.rows,
      f.count ?? null,
      f.seconds ?? null,
    ]),
  };
}

function encodeJsonBytes(payload: unknown): ArrayBuffer {
  const bytes = new TextEncoder().encode(JSON.stringify(payload));
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
}

export function serializeIngestLifecycleFold(fold: IngestLifecycleFold): ArrayBuffer {
  return encodeJsonBytes(toSerializedIngestFold(fold));
}

function fromSerializedIngestFold(raw: SerializedIngestFold): IngestLifecycleFold | null {
  if (
    !raw ||
    raw.v !== 5 ||
    typeof raw.r !== "number" ||
    !Array.isArray(raw.l) ||
    !Array.isArray(raw.o) ||
    !Array.isArray(raw.d) ||
    !Array.isArray(raw.da) ||
    !Array.isArray(raw.c)
  ) {
    return null;
  }
  const fold = createIngestLifecycleFold();
  fold.rowCount = raw.r;
  fold.minTs = typeof raw.min === "number" ? raw.min : Infinity;
  fold.maxTs = typeof raw.max === "number" ? raw.max : -Infinity;
  for (let i = 0; i < raw.l.length; i++) {
    const item = raw.l[i];
    if (
      !Array.isArray(item) ||
      item.length !== 10 ||
      typeof item[0] !== "string" ||
      (item[1] !== null && typeof item[1] !== "number") ||
      (item[2] !== 0 && item[2] !== 1) ||
      (item[3] !== null && typeof item[3] !== "number") ||
      (item[4] !== 0 && item[4] !== 1) ||
      (item[5] !== null && typeof item[5] !== "number") ||
      typeof item[6] !== "number" ||
      typeof item[7] !== "number" ||
      (item[8] !== 0 && item[8] !== 1 && item[8] !== 2) ||
      (item[9] !== null && typeof item[9] !== "number")
    ) {
      return null;
    }
    const [key, earliestTs, sawNonDeleted, knownSize, deleted, deletedAt, rowAt, version] = item;
    const count = item[9];
    fold.lifecycles.set(key, {
      dataset: item[8] === 1 ? "raw_rum" : item[8] === 2 ? "ops" : "raw_request",
      earliestTs,
      sawNonDeleted: sawNonDeleted === 1,
      knownSize: knownSize === null ? undefined : knownSize,
      ...(count !== null ? { count } : {}),
      latest: {
        deleted: deleted === 1,
        deletedAt,
        rowAt,
        version,
      },
    });
  }
  for (let i = 0; i < raw.o.length; i++) {
    const item = raw.o[i];
    if (
      !Array.isArray(item) ||
      item.length !== 3 ||
      typeof item[0] !== "string" ||
      typeof item[1] !== "number" ||
      !Array.isArray(item[2]) ||
      item[2].some((share) => !Array.isArray(share) || share.length !== 2 ||
        typeof share[0] !== "string" || typeof share[1] !== "number")
    ) {
      return null;
    }
    const [key, createdAt, shares] = item;
    fold.outputs.set(key, { createdAt, shares: new Map(shares) });
  }
  for (let i = 0; i < raw.d.length; i++) {
    if (typeof raw.d[i] !== "string") return null;
    fold.deletedParquetKeys.add(raw.d[i]);
  }
  for (let i = 0; i < raw.da.length; i++) {
    const entry = raw.da[i];
    if (!Array.isArray(entry) || entry.length !== 2 || typeof entry[0] !== "string" || typeof entry[1] !== "number") {
      return null;
    }
    recordDeletedParquetAt(fold, entry[0], entry[1]);
  }
  for (let i = 0; i < raw.c.length; i++) {
    const item = raw.c[i];
    if (
      !Array.isArray(item) ||
      item.length !== 7 ||
      typeof item[0] !== "number" ||
      (item[1] !== 0 && item[1] !== 1) ||
      typeof item[2] !== "number" ||
      (item[3] !== null && typeof item[3] !== "number") ||
      typeof item[4] !== "number" ||
      (item[5] !== null && typeof item[5] !== "number") ||
      (item[6] !== null && !Array.isArray(item[6]))
    ) {
      return null;
    }
    const [timestamp, statusCode, raw_size, raw_bytes, rows, count, seconds] = item;
    fold.convertedFiles.push({
      timestamp,
      status: statusCode === 1 ? "split" : "converted",
      raw_size,
      ...(raw_bytes !== null ? { raw_bytes } : {}),
      rows,
      ...(count !== null ? { count } : {}),
      ...(seconds !== null ? { seconds } : {}),
    });
  }
  return fold;
}

export function deserializeIngestLifecycleFold(bytes: ArrayBuffer): IngestLifecycleFold | null {
  let raw: SerializedIngestFold;
  try {
    raw = JSON.parse(new TextDecoder().decode(bytes)) as SerializedIngestFold;
  } catch {
    return null;
  }
  return fromSerializedIngestFold(raw);
}

export function serializeIngestDayFold(sig: string, fold: IngestLifecycleFold): ArrayBuffer {
  const payload: SerializedIngestDayFold = {
    v: INGEST_DAY_FOLD_VERSION,
    sig,
    fold: toSerializedIngestFold(fold),
  };
  return encodeJsonBytes(payload);
}

export function deserializeIngestDayFold(
  bytes: ArrayBuffer,
  expectedSig: string,
): IngestLifecycleFold | null {
  let raw: SerializedIngestDayFold;
  try {
    raw = JSON.parse(new TextDecoder().decode(bytes)) as SerializedIngestDayFold;
  } catch {
    return null;
  }
  if (!raw || raw.v !== INGEST_DAY_FOLD_VERSION || raw.sig !== expectedSig) {
    return null;
  }
  return fromSerializedIngestFold(raw.fold);
}

export const FOS_DELETION_COLUMNS = [
  "timestamp",
  "op",
  "dataset",
  "caller",
  "bytes_deleted",
  "bytes_deleted_complete",
  "sample_key",
] as const;

export interface FosDeletionEntry {
  timestamp: number;
  op: "DELETE" | "DELETE_OBJECTS";
  dataset: string;
  caller: string;
  bytes_deleted: number;
  bytes_deleted_complete?: boolean;
  created_at?: number;
}

export const isRetentionOrDeleteData = (caller: string): boolean => /cron:(retention|delete_data)$/.test(caller);

/**
 * Retention and Delete Data remove objects long after they were written, so billing them from deletion would
 * charge the 30-day minimum twice; the deleted key's date partition says when they were created.
 */
export function deletedKeyCreatedAt(caller: unknown, sampleKey: unknown): number | undefined {
  if (typeof caller !== "string" || !isRetentionOrDeleteData(caller) || typeof sampleKey !== "string") {
    return undefined;
  }
  return hivePartitionStartMs(sampleKey) ?? undefined;
}

export interface FosDeletionsFold {
  rowCount: number;
  minTs: number;
  maxTs: number;
  rows: FosDeletionEntry[];
}

export function createFosDeletionsFold(): FosDeletionsFold {
  return {
    rowCount: 0,
    minTs: Infinity,
    maxTs: -Infinity,
    rows: [],
  };
}

function foldSingleFosDeletion(
  fold: FosDeletionsFold,
  rawTs: unknown,
  opVal: unknown,
  datasetVal: unknown,
  callerVal: unknown,
  bytesDeletedVal: unknown,
  completeVal: unknown,
  sampleKeyVal: unknown,
  fromMs?: number,
  toMs?: number,
): void {
  const ts = parseTimestampMsValue(rawTs);
  if (fromMs !== undefined && toMs !== undefined) {
    if (ts === null || ts < fromMs || ts >= toMs) return;
  }
  if (ts !== null) {
    if (ts < fold.minTs) fold.minTs = ts;
    if (ts > fold.maxTs) fold.maxTs = ts;
  }
  if (opVal !== "DELETE" && opVal !== "DELETE_OBJECTS") return;
  if (ts === null) return;
  const parsedBytes = parseNumericValue(bytesDeletedVal);
  const createdAt = deletedKeyCreatedAt(callerVal, sampleKeyVal);
  fold.rows.push({
    timestamp: ts,
    op: opVal,
    dataset: typeof datasetVal === "string" ? datasetVal : "",
    caller: typeof callerVal === "string" ? callerVal : "unknown",
    bytes_deleted: Number.isFinite(parsedBytes) ? parsedBytes : 0,
    ...(typeof completeVal === "boolean" ? { bytes_deleted_complete: completeVal } : {}),
    ...(createdAt === undefined ? {} : { created_at: createdAt }),
  });
}

export function foldFosDeletionColumns(
  fold: FosDeletionsFold,
  decoded: DecodedColumns,
  fromMs?: number,
  toMs?: number,
): void {
  const n = decoded.rows;
  fold.rowCount += n;
  if (n === 0) return;
  const cols = decoded.columns;
  const opCol = cols.get("op");
  if (!opCol) return;
  const tsCol = cols.get("timestamp");
  const datasetCol = cols.get("dataset");
  const callerCol = cols.get("caller");
  const bytesDeletedCol = cols.get("bytes_deleted");
  const completeCol = cols.get("bytes_deleted_complete");
  const sampleKeyCol = cols.get("sample_key");

  for (let i = 0; i < n; i++) {
    foldSingleFosDeletion(
      fold,
      tsCol ? tsCol[i] : undefined,
      opCol ? opCol[i] : undefined,
      datasetCol ? datasetCol[i] : undefined,
      callerCol?.[i],
      bytesDeletedCol ? bytesDeletedCol[i] : undefined,
      completeCol ? completeCol[i] : undefined,
      sampleKeyCol?.[i],
      fromMs,
      toMs,
    );
  }
}

export function foldFosDeletionRows(
  fold: FosDeletionsFold,
  rows: readonly Record<string, unknown>[],
  fromMs?: number,
  toMs?: number,
): void {
  fold.rowCount += rows.length;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    foldSingleFosDeletion(
      fold,
      row.timestamp,
      row.op,
      row.dataset,
      row.caller,
      row.bytes_deleted,
      row.bytes_deleted_complete,
      row.sample_key,
      fromMs,
      toMs,
    );
  }
}

export function mergeFosDeletionsFold(target: FosDeletionsFold, part: FosDeletionsFold): void {
  target.rowCount += part.rowCount;
  if (part.minTs < target.minTs) target.minTs = part.minTs;
  if (part.maxTs > target.maxTs) target.maxTs = part.maxTs;
  for (let i = 0; i < part.rows.length; i++) {
    target.rows.push(part.rows[i]);
  }
}

type SerializedFosDeletionsFold = {
  v: 3;
  r: number;
  min: number | null;
  max: number | null;
  d: [number, "DELETE" | "DELETE_OBJECTS", string, number, -1 | 0 | 1, string, number | null][];
};

export function serializeFosDeletionsFold(fold: FosDeletionsFold): ArrayBuffer {
  const payload: SerializedFosDeletionsFold = {
    v: 3,
    r: fold.rowCount,
    min: Number.isFinite(fold.minTs) ? fold.minTs : null,
    max: Number.isFinite(fold.maxTs) ? fold.maxTs : null,
    d: fold.rows.map((row) => [
      row.timestamp,
      row.op,
      row.dataset,
      row.bytes_deleted,
      row.bytes_deleted_complete === undefined ? -1 : row.bytes_deleted_complete ? 1 : 0,
      row.caller,
      row.created_at ?? null,
    ]),
  };
  const bytes = new TextEncoder().encode(JSON.stringify(payload));
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
}

export function deserializeFosDeletionsFold(bytes: ArrayBuffer): FosDeletionsFold | null {
  let raw: SerializedFosDeletionsFold;
  try {
    raw = JSON.parse(new TextDecoder().decode(bytes)) as SerializedFosDeletionsFold;
  } catch {
    return null;
  }
  if (!raw || raw.v !== 3 || typeof raw.r !== "number" || !Array.isArray(raw.d)) {
    return null;
  }
  const fold = createFosDeletionsFold();
  fold.rowCount = raw.r;
  fold.minTs = typeof raw.min === "number" ? raw.min : Infinity;
  fold.maxTs = typeof raw.max === "number" ? raw.max : -Infinity;
  for (let i = 0; i < raw.d.length; i++) {
    const [timestamp, op, dataset, bytesDeleted, completeFlag, caller, createdAt] = raw.d[i];
    if (op !== "DELETE" && op !== "DELETE_OBJECTS") continue;
    fold.rows.push({
      timestamp,
      op,
      dataset,
      caller,
      bytes_deleted: bytesDeleted,
      ...(completeFlag === 1
        ? { bytes_deleted_complete: true }
        : completeFlag === 0
          ? { bytes_deleted_complete: false }
          : {}),
      ...(typeof createdAt === "number" ? { created_at: createdAt } : {}),
    });
  }
  return fold;
}
