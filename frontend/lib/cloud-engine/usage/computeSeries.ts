/** One hour (or day) of Fastly-billed Compute on the app and worker services. */
export interface ComputePoint {
  time: string;
  app_requests: number;
  worker_requests: number;
  app_vcpu_ms: number;
  worker_vcpu_ms: number;
  billed_ms: number;
  /** Cloud's session-scoring Compute service, when scoring is enabled. */
  scorer_requests?: number;
  scorer_vcpu_ms?: number;
}

/**
 * `/api/usage/compute`: Fastly Platform Metrics Compute figures for the page range. Cloud reports
 * its app and worker services; High-Scale reports its session-scoring service (`scope: "scorer"`),
 * in the `app_*` fields, with that service's KV Store operations.
 */
export type ComputeUsageResponse =
  | {
      source: "fastly";
      scope?: "scorer" | null;
      requests: number;
      vcpu_ms: number;
      billed_ms: number;
      bandwidth_bytes?: number | null;
      kv_class_a?: number;
      kv_class_b?: number;
      /** Cloud's session scorer, billed apart from the app and worker totals above. */
      scorer_requests?: number;
      scorer_vcpu_ms?: number;
      app_requests: number;
      worker_requests: number;
      app_vcpu_ms: number;
      worker_vcpu_ms: number;
      covered_from: string | null;
      covered_to: string | null;
      /** Hourly, only for hours Platform Metrics returned. */
      data: ComputePoint[];
    }
  | {
      /** High-Scale without Platform Metrics: the scorer's requests counted from its own logs. */
      source: "logged";
      scope: "scorer";
      reason: string;
      /** Logging sample rate (percent) the count was scaled by. */
      sample_rate: number | null;
      requests: number;
      covered_from: string | null;
      covered_to: string | null;
      data: ComputePoint[];
    }
  | { source: "unavailable"; reason: string; scope?: "scorer" | null }
  | { source: "not_applicable"; data: ComputePoint[]; reason?: string | null };

const DAY_MS = 86_400_000;

/** Sums hourly points into UTC days, the same day boundaries as the other usage charts. */
export function rollupComputeByDay(
  points: readonly ComputePoint[],
): ComputePoint[] {
  const days = new Map<number, ComputePoint>();
  for (const point of points) {
    const t = Math.floor(Date.parse(point.time) / DAY_MS) * DAY_MS;
    const day = days.get(t) ?? {
      time: new Date(t).toISOString(),
      app_requests: 0,
      worker_requests: 0,
      app_vcpu_ms: 0,
      worker_vcpu_ms: 0,
      billed_ms: 0,
    };
    day.app_requests += point.app_requests;
    day.worker_requests += point.worker_requests;
    day.app_vcpu_ms += point.app_vcpu_ms;
    day.worker_vcpu_ms += point.worker_vcpu_ms;
    day.billed_ms += point.billed_ms;
    if (point.scorer_requests != null) day.scorer_requests = (day.scorer_requests ?? 0) + point.scorer_requests;
    if (point.scorer_vcpu_ms != null) day.scorer_vcpu_ms = (day.scorer_vcpu_ms ?? 0) + point.scorer_vcpu_ms;
    days.set(t, day);
  }
  return [...days.entries()].sort(([a], [b]) => a - b).map(([, day]) => day);
}
