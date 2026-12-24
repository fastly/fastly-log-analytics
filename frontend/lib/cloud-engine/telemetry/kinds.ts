export const OPS_KINDS = [
  "cron_runs",
  "cron_ticks",
  "ingest_files",
  "fos_usage",
  "admin_audit",
  "api_telemetry",
  "platform_errors",
  "storage_inventory",
] as const;


export type OpsKind = (typeof OPS_KINDS)[number];

export function parseTimestampMs(raw: unknown): number | null {
  if (raw === null || raw === undefined || raw === "") return null;
  const numeric = Number(raw);
  if (Number.isFinite(numeric)) return numeric;
  if (typeof raw === "string") {
    const parsed = Date.parse(raw);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

export function snapshotRequestedAtMs(snapshotId: string): number | null {
  const match = /^snap-(\d+)(?:-|$)/.exec(snapshotId);
  if (!match) return null;
  const sec = Number(match[1]);
  return Number.isFinite(sec) && sec > 0 ? sec * 1000 : null;
}

/**
 * Kinds whose unflushed rows sit in the KV outbox. Their default live read stops at the
 * request's backend-call budget and drops the oldest sources (truncated, whatever the range);
 * the `source-v1` cursor pages through every source instead.
 */
export const OUTBOX_KINDS = [
  "cron_runs",
  "ingest_files",
  "storage_inventory",
] as const satisfies readonly OpsKind[];

export type LogRow = Record<string, unknown> & {
  timestamp: number;
  event_id: string;
};

export type LiveStatus = {
  logq_depth?: number;
  logq_oldest_age_s?: number | null;
  dropped?: number;
};

export type LogsStats = {
  listed: number;
  read: number;
  cached: number;
  cdnHits: number;
  skippedCovered: number;
  ignoredCompact: number;
  evicted: number;
  liveRows: number;
};

export type LogsResult = {
  kind: OpsKind;
  from: string;
  to: string;
  rows: LogRow[];
  oldestLiveMs: number | null;
  liveTruncated?: boolean;
  liveTruncationReasons?: string[];
  status: LiveStatus | null;
  stats: LogsStats;
};

export type LogsRange = { from: string; to: string };
