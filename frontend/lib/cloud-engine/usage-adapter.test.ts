// @vitest-environment node
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  dispatchCloudUsageRequest,
  resetUsageEndpointsCache,
  type UsageAdapterDeps,
} from "./usage-adapter";
import * as telemetryClient from "./telemetry/client";
import * as rumWire from "./rum-wire";
import * as computeUsageModule from "./usage/computeUsage";
import * as estimatePrefill from "./usage/estimatePrefill";
import { fixtureUsageInput } from "./usage/fixtures";
import * as usageSummary from "./usage/summary";

function makeDeps(): UsageAdapterDeps {
  return {
    assertAdapterEpoch: () => {},
    decodeUriStrict: (raw) => decodeURIComponent(raw),
    isAdapterAbortError: (err) =>
      err instanceof Error && err.name === "AbortError",
    jsonResponse: (body, _request, _debug, status = 200, streamedArray) => {
      if (streamedArray && body && typeof body === "object") {
        return Response.json(
          { ...(body as Record<string, unknown>), [streamedArray.field]: [...streamedArray.values] },
          { status },
        );
      }
      return Response.json(body, { status });
    },
    chunkedScans: new WeakMap(),
    runChunkedPlan: async () => {},
  };
}

describe("usage-adapter", () => {
  const from = Date.parse("2026-11-10T00:00:00.000Z");
  const to = from + 2 * 3_600_000;
  const qs = `start_time=${encodeURIComponent(new Date(from).toISOString())}&end_time=${encodeURIComponent(new Date(to).toISOString())}&by=hour`;

  beforeEach(() => {
    resetUsageEndpointsCache();
    computeUsageModule.resetComputeBillingCache();
    const input = {
      ...fixtureUsageInput,
      rows: { ...fixtureUsageInput.rows, fos_usage: [] },
    };
    const summary = usageSummary.summarizeUsage(input);
    vi.spyOn(usageSummary, "fetchUsageSettings").mockResolvedValue(input.settings);
    vi.spyOn(usageSummary, "fetchUsageSummary").mockResolvedValue({
      ...summary,
      input,
      summary,
      lines: [],
      totalUsd: 0,
    });
    vi.spyOn(usageSummary, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });
    vi.spyOn(usageSummary, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-1",
      observedAt: from,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usageSummary, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [],
      bytes: 0,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    vi.spyOn(telemetryClient, "prefetchLive").mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    resetUsageEndpointsCache();
    computeUsageModule.resetComputeBillingCache();
  });

  it("propagates billing unavailability reason via usageComputeBillingWithStatus without colliding in endpoint cache", async () => {
    const withStatusSpy = vi
      .spyOn(computeUsageModule, "usageComputeBillingWithStatus")
      .mockResolvedValueOnce({
        billing: null,
        status: "unavailable",
        reason: "http_502",
        unavailable_reason: "http_502",
      })
      .mockResolvedValueOnce({
        billing: null,
        status: "unavailable",
        reason: "range_over_31_days",
        unavailable_reason: "range_over_31_days",
      })
      .mockResolvedValueOnce({
        billing: null,
        status: "unavailable",
        reason: "http_503",
        unavailable_reason: "http_503",
      });

    const deps = makeDeps();
    const bw1 = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/bandwidth?${qs}`),
      "/api/usage/bandwidth",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await bw1!.json()).toMatchObject({
      complete: false,
      reason: "http_502",
    });

    const bw2 = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/bandwidth?${qs}`),
      "/api/usage/bandwidth",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await bw2!.json()).toMatchObject({
      complete: false,
      reason: "range_over_31_days",
    });

    const activity = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/log-activity?${qs}`),
      "/api/usage/log-activity",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await activity!.json()).toMatchObject({
      reason: "http_503",
    });

    expect(withStatusSpy).toHaveBeenCalledTimes(3);
    expect(withStatusSpy).toHaveBeenNthCalledWith(
      1,
      { from, to },
      expect.any(AbortSignal),
      undefined,
      undefined,
    );
  });

  it("forwards serviceId as the 4th argument to usageComputeBillingWithStatus and preserves non-null billing behavior", async () => {
    const withStatusSpy = vi
      .spyOn(computeUsageModule, "usageComputeBillingWithStatus")
      .mockResolvedValue({
        billing: {
          requests: 10,
          executionTimeMs: 100,
          billedTimeMs: 1000,
          coveredFrom: from,
          coveredTo: to,
          cdnBandwidthBytes: 2048,
          cdnBandwidthByHour: [{ t: from, bytes: 2048 }],
          computeBandwidthBytes: 0,
          cdnRequests: 4,
          cdnRequestsByHour: [{ t: from, requests: 4 }],
          kvClassA: 0,
          kvClassB: 0,
          secrets: 0,
        },
        status: "ok",
        reason: null,
        unavailable_reason: null,
      });

    const deps = makeDeps();
    const svcQs = `${qs}&service_id=svc-123`;
    const bw = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/bandwidth?${svcQs}`),
      "/api/usage/bandwidth",
      new URLSearchParams(svcQs),
      "GET",
      undefined,
      0,
      deps,
    );
    const body = await bw!.json();
    expect(body).toMatchObject({
      complete: true,
      total_bytes: 2048,
      total_requests: 4,
    });
    expect(body.reason).toBeUndefined();
    expect(withStatusSpy).toHaveBeenCalledWith(
      { from, to },
      expect.any(AbortSignal),
      undefined,
      "svc-123",
    );
  });

  it("coalesces concurrent storageBillingIntervals calls and keeps shared work alive when one waiter aborts", async () => {
    vi.spyOn(computeUsageModule, "usageComputeBillingWithStatus").mockResolvedValue({
      billing: null,
      status: "unavailable",
      reason: "stats_unavailable",
      unavailable_reason: "stats_unavailable",
    });

    let releaseIngest!: () => void;
    const ingestGate = new Promise<void>((resolve) => {
      releaseIngest = resolve;
    });
    let ingestAborted = false;
    const invSpy = vi.mocked(usageSummary.fetchCloudStorageInventory);
    const fosSpy = vi.mocked(usageSummary.fetchUsageKindWithCoverage);
    const ingestSpy = vi
      .mocked(usageSummary.fetchIngestDeletedIntervals)
      .mockImplementation(async (_range, _id, _read, opts) => {
        opts?.signal?.addEventListener(
          "abort",
          () => {
            ingestAborted = true;
          },
          { once: true },
        );
        await ingestGate;
        return {
          outputs: [],
          intervals: [
            {
              id: "raw_request:raw/a.zst",
              dataset: "raw_request",
              kind: "minimum_billed",
              bytes: 1200,
              createdAt: from,
              deletedAt: from + 1000,
              billedFrom: from,
              billedUntil: from + 30 * 86_400_000,
              complete: true,
              provenance: "cloud:ingest_files",
            },
          ],
          bytes: 1200,
          complete: true,
          provenance: "cloud:ingest_files",
        };
      });

    const deps = makeDeps();
    const ac1 = new AbortController();
    const ac2 = new AbortController();
    const p1 = dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/current-storage?${qs}`, { signal: ac1.signal }),
      "/api/usage/current-storage",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    const p2 = dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/current-storage?${qs}`, { signal: ac2.signal }),
      "/api/usage/current-storage",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    await new Promise((r) => setTimeout(r, 10));
    ac1.abort();
    await expect(p1).rejects.toThrow();
    expect(ingestAborted).toBe(false);
    releaseIngest();
    const res2 = await p2;
    expect(await res2!.json()).toMatchObject({
      deleted_bytes: 1200,
      storage_billing_complete: true,
    });
    expect(invSpy).toHaveBeenCalledTimes(1);
    expect(fosSpy).toHaveBeenCalledTimes(1);
    expect(ingestSpy).toHaveBeenCalledTimes(1);
    expect(telemetryClient.prefetchLive).toHaveBeenCalledTimes(1);
  });

  it("prefetches ingest_files/live alongside inventoryRead, ignores prefetch errors, and aborts prefetch on inventory failure, parent abort, or non-default min_billed_days", async () => {
    vi.spyOn(computeUsageModule, "usageComputeBillingWithStatus").mockResolvedValue({
      billing: null,
      status: "unavailable",
      reason: "stats_unavailable",
      unavailable_reason: "stats_unavailable",
    });

    const expectedPrefetchFromMs = from - fixtureUsageInput.settings.min_billed_days * 86_400_000;
    let releaseInventory!: () => void;
    const inventoryGate = new Promise<void>((resolve) => {
      releaseInventory = resolve;
    });
    vi.mocked(usageSummary.fetchCloudStorageInventory).mockImplementationOnce(async () => {
      await inventoryGate;
      return {
        intervals: [],
        complete: true,
        snapshotId: "snap-1",
        observedAt: from,
        provenance: "cloud:inventory",
      };
    });
    let prefetchSignal: AbortSignal | undefined;
    const prefetchSpy = vi
      .mocked(telemetryClient.prefetchLive)
      .mockImplementationOnce(async (_kind, _fromMs, opts) => {
        prefetchSignal = opts?.signal;
        throw new Error("transient prefetch error");
      });

    const deps = makeDeps();
    const resPromise = dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/current-storage?${qs}`),
      "/api/usage/current-storage",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    await Promise.resolve();
    expect(prefetchSpy).toHaveBeenCalledTimes(1);
    expect(prefetchSpy).toHaveBeenCalledWith("ingest_files", expectedPrefetchFromMs, {
      user: expect.any(String),
      role: expect.any(String),
      signal: expect.any(AbortSignal),
    });
    expect(usageSummary.fetchIngestDeletedIntervals).not.toHaveBeenCalled();
    releaseInventory();
    const res = await resPromise;
    expect(res!.status).toBe(200);
    expect(usageSummary.fetchIngestDeletedIntervals).toHaveBeenCalledTimes(1);
    expect(prefetchSignal?.aborted).toBe(false);

    // Non-default min_billed_days aborts speculative prefetch cleanly.
    let nonDefaultPrefetchSignal: AbortSignal | undefined;
    prefetchSpy.mockImplementationOnce(async (_kind, _fromMs, opts) => {
      nonDefaultPrefetchSignal = opts?.signal;
      await new Promise(() => {});
    });
    vi.mocked(usageSummary.fetchUsageSettings).mockResolvedValueOnce({
      ...fixtureUsageInput.settings,
      min_billed_days: 7,
    });
    const resNonDefault = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/current-storage?${qs}`),
      "/api/usage/current-storage",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(resNonDefault!.status).toBe(200);
    expect(nonDefaultPrefetchSignal?.aborted).toBe(true);

    // Inventory failure aborts speculative prefetch cleanly.
    let failInvPrefetchSignal: AbortSignal | undefined;
    prefetchSpy.mockImplementationOnce(async (_kind, _fromMs, opts) => {
      failInvPrefetchSignal = opts?.signal;
      await new Promise(() => {});
    });
    vi.mocked(usageSummary.fetchCloudStorageInventory).mockRejectedValueOnce(new Error("inventory boom"));
    await expect(
      dispatchCloudUsageRequest(
        new Request(`http://localhost/api/usage/current-storage?${qs}`),
        "/api/usage/current-storage",
        new URLSearchParams(qs),
        "GET",
        undefined,
        0,
        deps,
      ),
    ).rejects.toThrow("inventory boom");
    expect(failInvPrefetchSignal?.aborted).toBe(true);

    // Parent abort aborts speculative prefetch cleanly.
    let parentAbortPrefetchSignal: AbortSignal | undefined;
    prefetchSpy.mockImplementationOnce(async (_kind, _fromMs, opts) => {
      parentAbortPrefetchSignal = opts?.signal;
      await new Promise(() => {});
    });
    vi.mocked(usageSummary.fetchCloudStorageInventory).mockImplementationOnce(async (opts) => {
      await new Promise<void>((_resolve, reject) => {
        opts?.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")), { once: true });
      });
      throw new Error("unreachable");
    });
    const ac = new AbortController();
    const abortedPromise = dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/current-storage?${qs}`, { signal: ac.signal }),
      "/api/usage/current-storage",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    await new Promise((r) => setTimeout(r, 5));
    ac.abort();
    await expect(abortedPromise).rejects.toThrow();
    expect(parentAbortPrefetchSignal?.aborted).toBe(true);
  });

  it("emits availability on rum-breakdown and preserves safe reason on prefill fallback", async () => {
    vi.spyOn(rumWire, "cloudRumUsage").mockResolvedValueOnce({
      data: [{ date: "2026-11-10", beacon_count: 5, estimated_class_a_ops: 5, estimated_cost_usd: 0.000013 }],
      total_beacons: 5,
      total_estimated_class_a: 5,
      total_estimated_cost_usd: 0.000013,
      class_a_rate_per_1k: 0.0025,
      average_beacons_per_day: 5,
      note: "ok",
    });

    const deps = makeDeps();
    const rumRes = await dispatchCloudUsageRequest(
      new Request(`http://localhost/api/usage/rum-breakdown?${qs}`),
      "/api/usage/rum-breakdown",
      new URLSearchParams(qs),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await rumRes!.json()).toMatchObject({
      total_beacons: 5,
      availability: {
        status: "ok",
        complete: true,
        reason: null,
        provenance: ["cloud:rum_parquet"],
      },
    });

    vi.mocked(usageSummary.fetchUsageSettings).mockRejectedValueOnce(new Error("Request failed (503)"));
    const ratesRes = await dispatchCloudUsageRequest(
      new Request("http://localhost/api/usage/prefill/rates"),
      "/api/usage/prefill/rates",
      new URLSearchParams(),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await ratesRes!.json()).toMatchObject({
      reason: "http_503",
    });

    vi.spyOn(estimatePrefill, "fetchEstimatePrefill").mockRejectedValueOnce(
      new Error("boom token=secret-value"),
    );
    const prefillRes = await dispatchCloudUsageRequest(
      new Request("http://localhost/api/usage/prefill"),
      "/api/usage/prefill",
      new URLSearchParams(),
      "GET",
      undefined,
      0,
      deps,
    );
    expect(await prefillRes!.json()).toMatchObject({
      reason: "prefill_unavailable",
    });
  });
});
