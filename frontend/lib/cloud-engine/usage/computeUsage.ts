import { dashboardCacheIdentity } from "../dashboard/sources";
import { createSharedRequests } from "../shared-request";
import { activeOpsUser } from "../telemetry/sources";
import type { ComputeUsageResponse } from "./computeSeries";
import {
  buildUsageAvailability,
  extractSafeUsageReason,
  type UsageAvailability,
} from "./endpoints";
import { fetchComputeBilling, type ComputeBilling } from "./summary";

/** The compute-billing route rejects spans over 31 days. */
const MAX_SPAN_MS = 31 * 86_400_000;

const sharedBilling = createSharedRequests<ComputeBilling>();

// A /usage load reads the same range's Platform Metrics totals for the Compute charts and the
// Incurred Cost lines; reuse a settled answer briefly so the page makes one Stats fan-out.
const BILLING_TTL_MS = 15_000;
const settledBilling = new Map<string, { at: number; value: ComputeBilling }>();
let billingCacheEpoch = 0;

export function currentBillingCacheEpoch(): number {
  return billingCacheEpoch;
}

export function resetComputeBillingCache(): void {
  billingCacheEpoch += 1;
  settledBilling.clear();
}

/** Ranges ending at "now" differ by milliseconds between the page's requests. */
const billingKey = (
  range: { from: number; to: number },
  scope: "full" | "compute",
  serviceId?: string,
) =>
  JSON.stringify([
    billingCacheEpoch,
    dashboardCacheIdentity(),
    activeOpsUser(),
    scope,
    serviceId ?? "",
    Math.floor(range.from / 60_000),
    Math.floor(range.to / 60_000),
  ]);

export type ComputeBillingResult =
  | { billing: ComputeBilling; status: "ok" | "partial"; reason: string | null; unavailable_reason: null }
  | { billing: null; status: "unavailable"; reason: string; unavailable_reason: string };

export type CloudComputeUsageResponse = ComputeUsageResponse & {
  availability: UsageAvailability;
};

function billingResultFor(billing: ComputeBilling): ComputeBillingResult {
  if (billing.status === "partial") {
    return {
      billing,
      status: "partial",
      reason: "platform_metrics_partial",
      unavailable_reason: null,
    };
  }
  return { billing, status: "ok", reason: null, unavailable_reason: null };
}

async function readBilling(
  range: { from: number; to: number },
  signal: AbortSignal | undefined,
  fetchBilling: typeof fetchComputeBilling,
  scope: "full" | "compute",
  serviceId?: string,
): Promise<ComputeBillingResult> {
  if (!(range.to > range.from)) {
    return { billing: null, status: "unavailable", reason: "invalid_range", unavailable_reason: "invalid_range" };
  }
  if (range.to - range.from > MAX_SPAN_MS) {
    return { billing: null, status: "unavailable", reason: "range_over_31_days", unavailable_reason: "range_over_31_days" };
  }
  const startEpoch = billingCacheEpoch;
  const key = billingKey(range, scope, serviceId);
  const now = Date.now();
  for (const [k, entry] of settledBilling) {
    if (now - entry.at >= BILLING_TTL_MS) settledBilling.delete(k);
  }
  const cached = settledBilling.get(key);
  if (cached) return billingResultFor(cached.value);
  try {
    const billing = await sharedBilling(
      key,
      (shared) =>
        serviceId
          ? fetchBilling(range, shared, serviceId)
          : fetchBilling(range, shared),
      { signal },
    );
    if (startEpoch === billingCacheEpoch) {
      settledBilling.set(key, { at: Date.now(), value: billing });
    }
    return billingResultFor(billing);
  } catch (err) {
    const reason = extractSafeUsageReason(err, "stats_unavailable");
    return { billing: null, status: "unavailable", reason, unavailable_reason: reason };
  }
}

/** Fastly Platform Metrics totals for the range with structured availability metadata. */
export async function usageComputeBillingWithStatus(
  range: { from: number; to: number },
  signal?: AbortSignal,
  fetchBilling: typeof fetchComputeBilling = fetchComputeBilling,
  serviceId?: string,
): Promise<ComputeBillingResult> {
  const scope = fetchBilling === fetchComputeBilling ? "full" : "compute";
  return readBilling(range, signal, fetchBilling, scope, serviceId);
}

/** Fastly Platform Metrics totals for the range, or null when they can't be read for it. */
export async function usageComputeBilling(
  range: { from: number; to: number },
  signal?: AbortSignal,
  serviceId?: string,
): Promise<ComputeBilling | null> {
  return (await readBilling(range, signal, fetchComputeBilling, "full", serviceId)).billing;
}

const iso = (ms: number | null) =>
  ms === null ? null : new Date(ms).toISOString();

export async function computeUsage(
  range: { from: number; to: number },
  signal?: AbortSignal,
  fetchBilling: typeof fetchComputeBilling = fetchComputeBilling,
  serviceId?: string,
): Promise<CloudComputeUsageResponse> {
  // The adapter's custom reader uses the shared /usage/platform app+worker payload. Keep that
  // cache separate from the full /usage/compute-billing contract used by current-storage.
  const scope = fetchBilling === fetchComputeBilling ? "full" : "compute";
  const read = await readBilling(range, signal, fetchBilling, scope, serviceId);
  if (!read.billing) {
    return {
      source: "unavailable",
      reason: read.reason,
      availability: buildUsageAvailability({
        complete: false,
        reason: read.reason,
        provenance: [],
        unavailable: true,
      }),
    };
  }
  const { billing } = read;
  const partial = billing.status === "partial" || Boolean(billing.scorerUnavailable);
  const partialReason = partial
    ? billing.scorerUnavailable ??
      (billing.reason && billing.reason !== "platform_metrics_empty"
        ? billing.reason
        : "platform_metrics_partial")
    : null;
  const app = billing.byRole?.app ?? { requests: 0, vcpuMs: 0 };
  const worker = billing.byRole?.worker ?? { requests: 0, vcpuMs: 0 };
  return {
    source: "fastly",
    requests: billing.requests,
    vcpu_ms: billing.executionTimeMs,
    billed_ms: billing.billedTimeMs,
    app_requests: app.requests,
    worker_requests: worker.requests,
    app_vcpu_ms: app.vcpuMs,
    worker_vcpu_ms: worker.vcpuMs,
    ...(billing.scorer && { scorer_requests: billing.scorer.requests, scorer_vcpu_ms: billing.scorer.vcpuMs }),
    covered_from: iso(billing.coveredFrom),
    covered_to: iso(billing.coveredTo),
    data: (billing.computeByHour ?? []).map((hour) => ({
      time: new Date(hour.t).toISOString(),
      app_requests: hour.appRequests,
      worker_requests: hour.workerRequests,
      app_vcpu_ms: hour.appVcpuMs,
      worker_vcpu_ms: hour.workerVcpuMs,
      billed_ms: hour.billedMs,
      ...(hour.scorerRequests != null && { scorer_requests: hour.scorerRequests }),
      ...(hour.scorerVcpuMs != null && { scorer_vcpu_ms: hour.scorerVcpuMs }),
    })),
    availability: buildUsageAvailability({
      complete: !partial,
      reason: partialReason,
      provenance: ["fastly:platform-metrics"],
      unavailable: false,
    }),
  };
}
