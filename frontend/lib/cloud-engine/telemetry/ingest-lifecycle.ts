import type { DecodedColumns } from "../dashboard/parquet";
import type {
  StorageBillingInterval,
  StorageBillingIntervalKind,
  StorageBillingSummary,
} from "../usage/storageBilling";
import type { LogsStats } from "./kinds";

const DAY_MS = 86_400_000;

export const INGEST_LIFECYCLE_COLUMNS = [
  "timestamp",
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
}

export interface IngestOutput {
  key: string;
  bytes: number;
  createdAt: number;
}

export interface RawLifecycleState {
  earliestTs: number | null;
  sawNonDeleted: boolean;
  knownSize: number | undefined;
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
  outputs: Map<string, IngestOutput>;
  deletedParquetKeys: Set<string>;
  seenOutputJson: Set<string>;
  seenDeletedJson: Set<string>;
  convertedFiles: IngestConvertedEntry[];
}

export interface IngestLifecycleResult {
  intervals: StorageBillingInterval[];
  intervalCount?: number;
  recentDeletedIds?: string[];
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
    seenOutputJson: new Set(),
    seenDeletedJson: new Set(),
    convertedFiles: [],
  };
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

function foldSingleRecord(
  fold: IngestLifecycleFold,
  rawTs: unknown,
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
  if (ts !== null && (statusVal === "converted" || statusVal === "split")) {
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

  if (
    (statusVal === "converted" || statusVal === "compacted") &&
    typeof outputKeysJsonVal === "string" &&
    outputKeysJsonVal.length > 2
  ) {
    if (ts !== null && !fold.seenOutputJson.has(outputKeysJsonVal)) {
      fold.seenOutputJson.add(outputKeysJsonVal);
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
          if (!key || !Number.isFinite(bytes) || fold.outputs.has(key)) continue;
          fold.outputs.set(key, { key, bytes, createdAt: ts });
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
          if (key) fold.deletedParquetKeys.add(key);
        }
      }
    }
  }

  const rawKey = typeof rawKeyVal === "string" ? rawKeyVal : "";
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
    const existing = target.outputs.get(key);
    if (!existing) {
      target.outputs.set(key, output);
    } else if (output.createdAt < existing.createdAt) {
      target.outputs.set(key, { ...existing, createdAt: output.createdAt });
    }
  }
  for (const key of source.deletedParquetKeys) {
    target.deletedParquetKeys.add(key);
  }
  for (let i = 0; i < source.convertedFiles.length; i++) {
    target.convertedFiles.push(source.convertedFiles[i]);
  }
  for (const [rawKey, src] of source.lifecycles) {
    const existing = target.lifecycles.get(rawKey);
    if (!existing) {
      target.lifecycles.set(rawKey, {
        earliestTs: src.earliestTs,
        sawNonDeleted: src.sawNonDeleted,
        knownSize: src.knownSize,
        latest: { ...src.latest },
      });
      continue;
    }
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
    const hasCreationEvidence =
      entry.sawNonDeleted ||
      (entry.earliestTs !== null && entry.earliestTs < deletedAt);
    const createdAt = entry.earliestTs ?? deletedAt;
    const minFloor = createdAt + minWindowMs;
    const billedUntil = Math.max(deletedAt, minFloor);
    const kind: StorageBillingIntervalKind =
      billedUntil > deletedAt ? "minimum_billed" : "deleted";
    const intervalComplete = hasCreationEvidence && options.liveTruncated !== true;
    if (!intervalComplete) {
      complete = false;
    }
    bytes += entry.knownSize;
    intervalCount += 1;
    const id = `raw_request:${rawKey}`;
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
      dataset: "raw_request",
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

  const outputsFilterMs =
    omitIntervals && typeof options.outputsFromMs === "number" && Number.isFinite(options.outputsFromMs)
      ? options.outputsFromMs
      : null;
  const outputs: IngestOutput[] = [];
  for (const output of fold.outputs.values()) {
    if (outputsFilterMs === null || output.createdAt > outputsFilterMs) {
      outputs.push(output);
    }
  }

  return {
    intervals,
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
  v: 2;
  r: number;
  min: number | null;
  max: number | null;
  l: [string, number | null, 0 | 1, number | null, 0 | 1, number | null, number, number][];
  o: [string, number, number][];
  d: string[];
  c: [number, 0 | 1, number, number | null, number][];
};

export function serializeIngestLifecycleFold(fold: IngestLifecycleFold): ArrayBuffer {
  const payload: SerializedIngestFold = {
    v: 2,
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
    ]),
    o: [...fold.outputs.values()].map((o) => [o.key, o.bytes, o.createdAt]),
    d: [...fold.deletedParquetKeys],
    c: fold.convertedFiles.map((f) => [
      f.timestamp,
      f.status === "split" ? 1 : 0,
      f.raw_size,
      f.raw_bytes ?? null,
      f.rows,
    ]),
  };
  const bytes = new TextEncoder().encode(JSON.stringify(payload));
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
}

export function deserializeIngestLifecycleFold(bytes: ArrayBuffer): IngestLifecycleFold | null {
  let raw: SerializedIngestFold;
  try {
    raw = JSON.parse(new TextDecoder().decode(bytes)) as SerializedIngestFold;
  } catch {
    return null;
  }
  if (
    !raw ||
    raw.v !== 2 ||
    typeof raw.r !== "number" ||
    !Array.isArray(raw.l) ||
    !Array.isArray(raw.o) ||
    !Array.isArray(raw.d) ||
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
      item.length !== 8 ||
      typeof item[0] !== "string" ||
      typeof item[1] !== "number" ||
      (item[2] !== 0 && item[2] !== 1) ||
      (item[3] !== null && typeof item[3] !== "number") ||
      (item[4] !== 0 && item[4] !== 1) ||
      (item[5] !== null && typeof item[5] !== "number") ||
      typeof item[6] !== "number" ||
      typeof item[7] !== "number"
    ) {
      return null;
    }
    const [key, earliestTs, sawNonDeleted, knownSize, deleted, deletedAt, rowAt, version] = item;
    fold.lifecycles.set(key, {
      earliestTs,
      sawNonDeleted: sawNonDeleted === 1,
      knownSize: knownSize === null ? undefined : knownSize,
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
      typeof item[2] !== "number"
    ) {
      return null;
    }
    const [key, size, createdAt] = item;
    fold.outputs.set(key, { key, bytes: size, createdAt });
  }
  for (let i = 0; i < raw.d.length; i++) {
    if (typeof raw.d[i] !== "string") return null;
    fold.deletedParquetKeys.add(raw.d[i]);
  }
  for (let i = 0; i < raw.c.length; i++) {
    const item = raw.c[i];
    if (
      !Array.isArray(item) ||
      item.length !== 5 ||
      typeof item[0] !== "number" ||
      (item[1] !== 0 && item[1] !== 1) ||
      typeof item[2] !== "number" ||
      (item[3] !== null && typeof item[3] !== "number") ||
      typeof item[4] !== "number"
    ) {
      return null;
    }
    const [timestamp, statusCode, raw_size, raw_bytes, rows] = item;
    fold.convertedFiles.push({
      timestamp,
      status: statusCode === 1 ? "split" : "converted",
      raw_size,
      ...(raw_bytes !== null ? { raw_bytes } : {}),
      rows,
    });
  }
  return fold;
}

export const FOS_DELETION_COLUMNS = [
  "timestamp",
  "op",
  "dataset",
  "bytes_deleted",
  "bytes_deleted_complete",
] as const;

export interface FosDeletionEntry {
  timestamp: number;
  op: "DELETE" | "DELETE_OBJECTS";
  dataset: string;
  bytes_deleted: number;
  bytes_deleted_complete?: boolean;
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
  bytesDeletedVal: unknown,
  completeVal: unknown,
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
  fold.rows.push({
    timestamp: ts,
    op: opVal,
    dataset: typeof datasetVal === "string" ? datasetVal : "",
    bytes_deleted: Number.isFinite(parsedBytes) ? parsedBytes : 0,
    ...(typeof completeVal === "boolean" ? { bytes_deleted_complete: completeVal } : {}),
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
  const bytesDeletedCol = cols.get("bytes_deleted");
  const completeCol = cols.get("bytes_deleted_complete");

  for (let i = 0; i < n; i++) {
    foldSingleFosDeletion(
      fold,
      tsCol ? tsCol[i] : undefined,
      opCol ? opCol[i] : undefined,
      datasetCol ? datasetCol[i] : undefined,
      bytesDeletedCol ? bytesDeletedCol[i] : undefined,
      completeCol ? completeCol[i] : undefined,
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
      row.bytes_deleted,
      row.bytes_deleted_complete,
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
  v: 1;
  r: number;
  min: number | null;
  max: number | null;
  d: [number, "DELETE" | "DELETE_OBJECTS", string, number, -1 | 0 | 1][];
};

export function serializeFosDeletionsFold(fold: FosDeletionsFold): ArrayBuffer {
  const payload: SerializedFosDeletionsFold = {
    v: 1,
    r: fold.rowCount,
    min: Number.isFinite(fold.minTs) ? fold.minTs : null,
    max: Number.isFinite(fold.maxTs) ? fold.maxTs : null,
    d: fold.rows.map((row) => [
      row.timestamp,
      row.op,
      row.dataset,
      row.bytes_deleted,
      row.bytes_deleted_complete === undefined ? -1 : row.bytes_deleted_complete ? 1 : 0,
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
  if (!raw || raw.v !== 1 || typeof raw.r !== "number" || !Array.isArray(raw.d)) {
    return null;
  }
  const fold = createFosDeletionsFold();
  fold.rowCount = raw.r;
  fold.minTs = typeof raw.min === "number" ? raw.min : Infinity;
  fold.maxTs = typeof raw.max === "number" ? raw.max : -Infinity;
  for (let i = 0; i < raw.d.length; i++) {
    const [timestamp, op, dataset, bytesDeleted, completeFlag] = raw.d[i];
    if (op !== "DELETE" && op !== "DELETE_OBJECTS") continue;
    fold.rows.push({
      timestamp,
      op,
      dataset,
      bytes_deleted: bytesDeleted,
      ...(completeFlag === 1
        ? { bytes_deleted_complete: true }
        : completeFlag === 0
          ? { bytes_deleted_complete: false }
          : {}),
    });
  }
  return fold;
}
