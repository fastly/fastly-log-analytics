import {
  DEFAULT_SETTINGS,
  LIST_RATES,
  selectFosUsage,
  servedByCdn,
  type UsageInput,
} from "./summary";

export type UsageBucketBy = "hour" | "day";

export interface UsagePoint {
  t: number;
  classA: number;
  classB: number;
  usd: number;
  kvClassA: number;
  kvClassB: number;
  kvUsd: number;
  bytesOut: number;
  /** Customer CDN requests from cdnRequestsByHour; zero when unavailable. */
  requests: number;
  /** Internal Compute API / cron invocation count (never plotted as customer CDN requests). */
  computeRequests: number;
  /** Raw request and RUM log lines ingested, not the rows they decode into. */
  logLines: number;
}

const STEP_MS: Record<UsageBucketBy, number> = {
  hour: 3_600_000,
  day: 86_400_000,
};

const floorTo = (ms: number, by: UsageBucketBy) =>
  Math.floor(ms / STEP_MS[by]) * STEP_MS[by];

export function bucketStarts(
  from: number,
  to: number,
  by: UsageBucketBy,
): number[] {
  const starts: number[] = [];
  for (let t = floorTo(from, by); t <= to; t += STEP_MS[by]) starts.push(t);
  return starts;
}

export function bucketUsage(
  rows: Pick<UsageInput["rows"], "fos_usage" | "api_telemetry"> &
    Partial<Pick<UsageInput["rows"], "cron_runs">>,
  range: { from: number; to: number; by: UsageBucketBy },
  cdnBandwidthByHour?: Array<{ t: number; bytes: number }>,
  kvByHour?: Array<{ t: number; classA: number; classB: number }>,
  kvRates: { classAPerMillion: number; classBPerMillion: number } = {
    classAPerMillion: LIST_RATES.kv_class_a_rate_per_million,
    classBPerMillion: LIST_RATES.kv_class_b_rate_per_million,
  },
  cdnRequestsByHour?: Array<{ t: number; requests: number }>,
  fosUsage = selectFosUsage(rows, DEFAULT_SETTINGS).rows,
): UsagePoint[] {
  const points = new Map<number, UsagePoint>(
    bucketStarts(range.from, range.to, range.by).map((t) => [
      t,
      {
        t,
        classA: 0,
        classB: 0,
        usd: 0,
        kvClassA: 0,
        kvClassB: 0,
        kvUsd: 0,
        bytesOut: 0,
        requests: 0,
        computeRequests: 0,
        logLines: 0,
      },
    ]),
  );
  const useCdnBw = cdnBandwidthByHour !== undefined;
  // Platform Metrics reports whole hours, even when the selected range starts mid-hour.
  const overlapsHour = (t: number) =>
    Math.max(t, range.from) < Math.min(t + STEP_MS.hour, range.to);
  const inRange = (t: number) => t >= range.from && t <= range.to;
  for (const row of fosUsage) {
    const point = points.get(floorTo(row.timestamp, range.by));
    if (!point || !inRange(row.timestamp)) continue;
    if (row.op_class === "A") point.classA += row.op_count;
    else if (row.op_class === "B") point.classB += row.op_count;
    point.usd += row.est_cost_usd;
    if (!useCdnBw && servedByCdn(row)) point.bytesOut += row.bytes_out;
  }
  if (useCdnBw && cdnBandwidthByHour) {
    for (const bucket of cdnBandwidthByHour) {
      if (!overlapsHour(bucket.t)) continue;
      const point = points.get(floorTo(bucket.t, range.by));
      if (point) point.bytesOut += bucket.bytes;
    }
  }
  if (kvByHour) {
    for (const bucket of kvByHour) {
      if (!overlapsHour(bucket.t)) continue;
      const point = points.get(floorTo(bucket.t, range.by));
      if (point) {
        point.kvClassA += bucket.classA;
        point.kvClassB += bucket.classB;
        point.kvUsd +=
          (bucket.classA / 1e6) * kvRates.classAPerMillion +
          (bucket.classB / 1e6) * kvRates.classBPerMillion;
      }
    }
  }
  if (cdnRequestsByHour) {
    for (const bucket of cdnRequestsByHour) {
      if (!overlapsHour(bucket.t)) continue;
      const point = points.get(floorTo(bucket.t, range.by));
      if (point) point.requests += bucket.requests;
    }
  }
  for (const row of rows.api_telemetry) {
    if (row.source !== "compute_api" || !inRange(row.timestamp)) continue;
    const point = points.get(floorTo(row.timestamp, range.by));
    if (point) point.computeRequests += row.files_fetched || 1;
  }
  const deriveRequestsFromCrons = rows.api_telemetry.length === 0;
  for (const run of rows.cron_runs ?? []) {
    if (!inRange(run.started_at)) continue;
    const point = points.get(floorTo(run.started_at, range.by));
    if (point) {
      if (run.cron_kind === "request_ingest" || run.cron_kind === "rum_ingest") {
        point.logLines += run.lines_read ?? 0;
      }
      if (deriveRequestsFromCrons) {
        point.computeRequests +=
          1 + (run.worker_executions ?? 0) + (run.idle_ticks ?? 0);
      }
    }
  }
  return [...points.values()];
}
