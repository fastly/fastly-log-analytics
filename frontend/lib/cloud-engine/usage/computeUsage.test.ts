import { afterEach, describe, expect, it, vi } from "vitest";
import { computeUsage, resetComputeBillingCache, usageComputeBillingWithStatus } from "./computeUsage";
import { rollupComputeByDay, type ComputePoint } from "./computeSeries";
import type { ComputeBilling } from "./summary";

const HOUR = 3_600_000;
const from = Date.parse("2026-11-10T00:00:00Z");

const billing = (over: Partial<ComputeBilling> = {}): ComputeBilling => ({
  requests: 34,
  executionTimeMs: 340,
  billedTimeMs: 3_400,
  coveredFrom: from,
  coveredTo: from + 2 * HOUR,
  computeBandwidthBytes: 0,
  cdnRequests: 9_000,
  kvClassA: 0,
  kvClassB: 0,
  secrets: null,
  byRole: {
    app: { requests: 30, vcpuMs: 300 },
    worker: { requests: 4, vcpuMs: 40 },
    front: { requests: 9_000, vcpuMs: 0 },
  },
  computeByHour: [
    {
      t: from,
      appRequests: 10,
      workerRequests: 0,
      appVcpuMs: 100,
      workerVcpuMs: 0,
      billedMs: 1_000,
    },
    {
      t: from + HOUR,
      appRequests: 20,
      workerRequests: 4,
      appVcpuMs: 200,
      workerVcpuMs: 40,
      billedMs: 2_400,
    },
  ],
  ...over,
});

describe("computeUsage", () => {
  afterEach(() => resetComputeBillingCache());

  it("shares one Stats read between the page's requests for the same range", async () => {
    const fetchBilling = vi.fn(async () => billing());
    const to = from + 3 * HOUR;

    await Promise.all([
      computeUsage({ from, to }, undefined, fetchBilling),
      computeUsage({ from, to }, undefined, fetchBilling),
    ]);
    await computeUsage({ from: from + 5, to: to + 5 }, undefined, fetchBilling);
    expect(fetchBilling).toHaveBeenCalledTimes(1);

    await computeUsage({ from, to: to + HOUR }, undefined, fetchBilling);
    expect(fetchBilling).toHaveBeenCalledTimes(2);
  });

  it("reports Fastly's app and worker totals with one hourly point per covered hour", async () => {
    const fetchBilling = vi.fn(async () => billing());
    const to = from + 3 * HOUR;

    const result = await computeUsage({ from, to }, undefined, fetchBilling);

    expect(fetchBilling).toHaveBeenCalledWith({ from, to }, expect.any(AbortSignal));
    expect(result).toEqual({
      source: "fastly",
      requests: 34,
      vcpu_ms: 340,
      billed_ms: 3_400,
      app_requests: 30,
      worker_requests: 4,
      app_vcpu_ms: 300,
      worker_vcpu_ms: 40,
      covered_from: "2026-11-10T00:00:00.000Z",
      covered_to: "2026-11-10T02:00:00.000Z",
      data: [
        {
          time: "2026-11-10T00:00:00.000Z",
          app_requests: 10,
          worker_requests: 0,
          app_vcpu_ms: 100,
          worker_vcpu_ms: 0,
          billed_ms: 1_000,
        },
        {
          time: "2026-11-10T01:00:00.000Z",
          app_requests: 20,
          worker_requests: 4,
          app_vcpu_ms: 200,
          worker_vcpu_ms: 40,
          billed_ms: 2_400,
        },
      ],
      availability: {
        status: "ok",
        complete: true,
        reason: null,
        provenance: ["fastly:platform-metrics"],
      },
    });
  });

  it("reports the session scorer's hourly requests and vCPU beside app and worker", async () => {
    const fetchBilling = vi.fn(async () =>
      billing({
        scorer: { requests: 70, vcpuMs: 700, bandwidthBytes: 0, billedMs: 0, kvClassA: 0, kvClassB: 9, coveredFrom: from, coveredTo: from + 2 * HOUR },
        computeByHour: [
          { t: from, appRequests: 10, workerRequests: 0, appVcpuMs: 100, workerVcpuMs: 0, billedMs: 1_000, scorerRequests: 30, scorerVcpuMs: 300 },
          { t: from + HOUR, appRequests: 20, workerRequests: 4, appVcpuMs: 200, workerVcpuMs: 40, billedMs: 2_400, scorerRequests: 40, scorerVcpuMs: 400 },
        ],
      }),
    );

    const result = await computeUsage({ from, to: from + 3 * HOUR }, undefined, fetchBilling);

    expect(result).toMatchObject({ source: "fastly", requests: 34, scorer_requests: 70, scorer_vcpu_ms: 700 });
    if (result.source !== "fastly") throw new Error("expected fastly");
    expect(result.data.map((p) => [p.scorer_requests, p.scorer_vcpu_ms])).toEqual([
      [30, 300],
      [40, 400],
    ]);
    expect(rollupComputeByDay(result.data)[0]).toMatchObject({ scorer_requests: 70, scorer_vcpu_ms: 700 });
  });

  it("does not read Platform Metrics for a range longer than its 31-day limit", async () => {
    const fetchBilling = vi.fn(async () => billing());

    const result = await computeUsage(
      { from, to: from + 32 * 24 * HOUR },
      undefined,
      fetchBilling,
    );

    expect(result).toEqual({
      source: "unavailable",
      reason: "range_over_31_days",
      availability: {
        status: "unavailable",
        complete: false,
        reason: "range_over_31_days",
        provenance: [],
      },
    });
    expect(fetchBilling).not.toHaveBeenCalled();
  });

  it("preserves the backend error reason instead of collapsing it to stats_unavailable", async () => {
    const fetchBilling = vi.fn(async () => {
      throw new Error("platform_metrics_empty");
    });

    expect(
      await computeUsage({ from, to: from + HOUR }, undefined, fetchBilling),
    ).toEqual({
      source: "unavailable",
      reason: "platform_metrics_empty",
      availability: {
        status: "unavailable",
        complete: false,
        reason: "platform_metrics_empty",
        provenance: [],
      },
    });

    const withStatus = await usageComputeBillingWithStatus(
      { from, to: from + HOUR },
      undefined,
      fetchBilling,
    );
    expect(withStatus).toEqual({
      billing: null,
      status: "unavailable",
      reason: "platform_metrics_empty",
      unavailable_reason: "platform_metrics_empty",
    });
  });

  it("preserves structured status and reason for >31d ranges and falls back cleanly on unstructured errors", async () => {
    const overRange = await usageComputeBillingWithStatus(
      { from, to: from + 32 * 24 * HOUR },
      undefined,
      vi.fn(async () => billing()),
    );
    expect(overRange).toEqual({
      billing: null,
      status: "unavailable",
      reason: "range_over_31_days",
      unavailable_reason: "range_over_31_days",
    });

    const unstructured = await computeUsage(
      { from, to: from + HOUR },
      undefined,
      vi.fn(async () => {
        throw new Error("Failed to fetch token=secret-value");
      }),
    );
    expect(unstructured).toEqual({
      source: "unavailable",
      reason: "stats_unavailable",
      availability: {
        status: "unavailable",
        complete: false,
        reason: "stats_unavailable",
        provenance: [],
      },
    });
  });

  it("emits partial availability when Rust billing status is partial or scorer is unavailable", async () => {
    const partialScorer = vi.fn(async () =>
      billing({ status: "partial", scorerUnavailable: "platform_metrics_403" }),
    );
    const scorerResult = await computeUsage({ from, to: from + HOUR }, undefined, partialScorer);
    expect(scorerResult.availability).toEqual({
      status: "partial",
      complete: false,
      reason: "platform_metrics_403",
      provenance: ["fastly:platform-metrics"],
    });
    const scorerStatus = await usageComputeBillingWithStatus({ from, to: from + HOUR }, undefined, partialScorer);
    expect(scorerStatus).toMatchObject({
      status: "partial",
      reason: "platform_metrics_partial",
      unavailable_reason: null,
    });

    resetComputeBillingCache();
    const partialGeneric = vi.fn(async () => billing({ status: "partial" }));
    const genericResult = await computeUsage({ from, to: from + HOUR }, undefined, partialGeneric);
    expect(genericResult.availability).toEqual({
      status: "partial",
      complete: false,
      reason: "platform_metrics_partial",
      provenance: ["fastly:platform-metrics"],
    });
  });

  it("reports Platform Metrics as unavailable with its code when the read fails", async () => {
    const fetchBilling = vi.fn(async () => {
      throw new Error("compute_billing_unavailable");
    });

    expect(
      await computeUsage({ from, to: from + HOUR }, undefined, fetchBilling),
    ).toEqual({
      source: "unavailable",
      reason: "compute_billing_unavailable",
      availability: {
        status: "unavailable",
        complete: false,
        reason: "compute_billing_unavailable",
        provenance: [],
      },
    });
  });
});

describe("rollupComputeByDay", () => {
  const point = (time: string, n: number): ComputePoint => ({
    time,
    app_requests: n,
    worker_requests: 2 * n,
    app_vcpu_ms: 10 * n,
    worker_vcpu_ms: 20 * n,
    billed_ms: 100 * n,
  });

  it("sums hours into UTC days and adds no day Platform Metrics did not cover", () => {
    expect(
      rollupComputeByDay([
        point("2026-11-10T00:00:00.000Z", 1),
        point("2026-11-10T23:00:00.000Z", 2),
        point("2026-11-12T05:00:00.000Z", 4),
      ]),
    ).toEqual([
      { ...point("2026-11-10T00:00:00.000Z", 3) },
      { ...point("2026-11-12T00:00:00.000Z", 4) },
    ]);
  });
});
