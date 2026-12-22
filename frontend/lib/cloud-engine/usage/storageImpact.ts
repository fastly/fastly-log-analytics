import { isRetentionOrDeleteData } from "../telemetry/ingest-lifecycle";
import type { StorageBillingInterval } from "./storageBilling";
import type { FosUsageRow, IngestOutput } from "./summary";

/** The Storage Impact card's rows, read the way High-Scale reads them. */
export interface StorageImpactBreakdown {
  /** Raw request logs deleted after ingest inside the minimum-billing window (still billed). */
  requestLogBytes: number;
  /** Raw RUM logs deleted after ingest inside the minimum-billing window (still billed). */
  rumLogBytes: number;
  /** Live processed Parquet kept for retention, Cloud's counterpart of the High-Scale archive. */
  processedRequestBytes: number;
  processedRumBytes: number;
  processedObjects: number;
  processedRequestObjects: number;
  /** Parquet compaction deleted inside the window and still billed. */
  compactionDeletedBytes: number;
  /** Parquet retention expired or Delete Data removed inside the window and still billed. */
  retentionDeletedBytes: number;
  /**
   * False when the service keeps raw logs (`delete_after` off): the raw files are then live objects and the
   * request and RUM log bytes above are what is kept, not deleted-but-billed.
   */
  rawLogsDeleted: boolean;
}

const PROCESSED = new Set(["pq_request", "pq_rum"]);

function isDeletion(row: FosUsageRow): boolean {
  return (row.op === "DELETE_OBJECTS" || row.op === "DELETE") && row.bytes_deleted > 0;
}

export function storageImpactBreakdown(input: {
  live: StorageBillingInterval[];
  /** Exact raw log deletions from `ingest_files`. */
  ingestDeleted: StorageBillingInterval[];
  deletedBytesByDataset?: Record<string, number>;
  recentDeletedBytesByDataset?: Record<string, number>;
  fosRows: FosUsageRow[];
  window: { from: number; to: number };
}): StorageImpactBreakdown {
  const processed = input.live.filter((interval) => PROCESSED.has(interval.dataset));
  // The window is one minimum billing term long, so a file created before it is no longer billed.
  const deletions = input.fosRows.filter(
    (row) => isDeletion(row) && row.timestamp > input.window.from && row.timestamp <= input.window.to &&
      (row.created_at === undefined || row.created_at > input.window.from),
  );
  const sum = (rows: FosUsageRow[]) => rows.reduce((total, row) => total + row.bytes_deleted, 0);
  const liveBytes = (dataset: string) =>
    input.live.filter((interval) => interval.dataset === dataset).reduce((total, interval) => total + interval.bytes, 0);
  const rawDeletions = deletions.filter((row) => row.dataset.startsWith("raw_"));
  // With deletion on, raw files are live only until ingest picks them up; kept raw outweighs what was deleted.
  // Delete Data removes raw files either way, so its deletions say nothing about that setting.
  const liveRaw = liveBytes("raw_request") + liveBytes("raw_rum");
  const exact = input.deletedBytesByDataset ?? rawDeletionBytes(input.ingestDeleted, input.window);
  const recent = input.recentDeletedBytesByDataset ?? (input.ingestDeleted.length
    ? rawDeletionBytes(input.ingestDeleted, { ...input.window, includeExpired: true })
    : exact);
  const rawLogsDeleted = Object.keys(recent).length > 0 ||
    rawDeletions.some((row) => !row.caller.endsWith("cron:delete_data")) || liveRaw === 0;
  const rawBytes = (dataset: string) => {
    if (!rawLogsDeleted) return liveBytes(dataset);
    const reported = sum(rawDeletions.filter((row) => row.dataset === dataset));
    return (exact[dataset] ?? 0) + Math.max(0, reported - (recent[dataset] ?? 0));
  };
  return {
    requestLogBytes: rawBytes("raw_request"),
    rumLogBytes: rawBytes("raw_rum"),
    processedRequestBytes: processed
      .filter((interval) => interval.dataset === "pq_request")
      .reduce((total, interval) => total + interval.bytes, 0),
    processedRumBytes: processed
      .filter((interval) => interval.dataset === "pq_rum")
      .reduce((total, interval) => total + interval.bytes, 0),
    processedObjects: processed.length,
    processedRequestObjects: processed.filter((interval) => interval.dataset === "pq_request").length,
    compactionDeletedBytes: sum(
      deletions.filter((row) => PROCESSED.has(row.dataset) && row.caller.includes("compact")),
    ),
    retentionDeletedBytes: sum(
      deletions.filter(
        (row) => isRetentionOrDeleteData(row.caller) && !(rawLogsDeleted && row.dataset.startsWith("raw_")),
      ),
    ),
    rawLogsDeleted,
  };
}

export function rawDeletionBytes(
  intervals: StorageBillingInterval[],
  window?: { from: number; to: number; includeExpired?: boolean },
): Record<string, number> {
  const bytes: Record<string, number> = {};
  for (const { dataset, bytes: size, deletedAt, createdAt, billedUntil } of intervals) {
    if (window && (deletedAt == null || deletedAt <= window.from || deletedAt > window.to)) continue;
    if (window && !window.includeExpired && createdAt != null && billedUntil <= window.to) continue;
    bytes[dataset] = (bytes[dataset] ?? 0) + size;
  }
  return bytes;
}

/**
 * Live intervals for Parquet files ingest or compaction wrote after the inventory snapshot
 * started and that the snapshot doesn't already hold (nor were subsequently deleted), so live
 * storage stays current between the 6-hourly snapshots.
 */
export function liveSinceSnapshot(
  outputs: IngestOutput[],
  snapshot: StorageBillingInterval[],
  requestedAt: number | null,
  now: number,
  deletedKeys?: ReadonlySet<string>,
): StorageBillingInterval[] {
  const held = new Set(snapshot.map((interval) => interval.id));
  return outputs.flatMap((output) => {
    if (deletedKeys?.has(output.key)) return [];
    const dataset = output.key.includes("processed/rum/") ? "pq_rum" : "pq_request";
    const id = `${dataset}:${output.key}`;
    if (held.has(id) || (requestedAt !== null && output.createdAt < requestedAt)) return [];
    return [{
      id,
      dataset,
      kind: "live" as const,
      bytes: output.bytes,
      createdAt: output.createdAt,
      deletedAt: null,
      billedFrom: output.createdAt,
      billedUntil: now,
      complete: true,
      provenance: "cloud:ingest_outputs",
    }];
  });
}
