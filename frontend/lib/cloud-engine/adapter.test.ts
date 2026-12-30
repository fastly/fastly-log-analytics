import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { GENERATED_CLOUD_WIRE_SLOTS } from "../generated/catalogMeta.generated";
import { cloudStreamFetch, handleCloudAnalyticalRequest, resetCloudPlatformBundleCache } from "./adapter";
import popLocations from "../../../catalog_data/pop_locations.json";
import { ORIGIN_SCAN_COLUMNS, setOriginSqlExecutor } from "./origin";
import { PERFORMANCE_SCAN_COLUMNS, setPerformanceEngineClient } from "./performance";
import { securityScanColumns, setSecurityEngineClient } from "./security";
import { getDuckDBEngine, type DuckDBReadContext } from "./dashboard/duckdb";
import * as usage from "./usage/summary";
import * as usageEndpoints from "./usage/endpoints";
import * as storageBilling from "./usage/storageBilling";
import { fixtureUsageInput } from "./usage/fixtures";
import { resetComputeBillingCache } from "./usage/computeUsage";
import * as ops from "./telemetry/client";
import { CloudBudgetError, ensureCloudRange } from "./range-loader";
import { cloudActiveLogFieldIds } from "./active-log-fields";
import { CACHE_COLLAPSE_COLUMNS, insightScanColumns } from "./insight-scans";
import { networkScanColumns } from "./network";
import { VALUE_SCAN_COLUMNS } from "./value";
import { ASSETS_SCAN_COLUMNS } from "./assets";
import { SESSIONS_SCAN_COLUMNS } from "./sessions";
import { computeHourSourceDigest } from "./sessions-segments";
import { setCloudModeRuntime } from "./mode";
import { networkFromRollup } from "./network-rollup";
import { originFromRollup } from "./origin-rollup";
import { performanceFromRollup } from "./performance-rollup";
import { insightsBaselineFromRollup, insightsFromRollup } from "./insights-rollup";
import { INSIGHTS_RESIDUAL, POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE } from "./insights-residual";
import { securityFromRollup } from "./security-rollup";
import { emptyAgg, mergeRollups } from "./dashboard/rollup-query";
import { Histogram } from "./dashboard/histogram";
import { resetCloudMetadataCache } from "./metadata-cache";
import { SCORING_CORE_COLUMNS } from "./scoring-reads";
import { rumWaterfallColumns } from "./rum-wire";
import { useSessionRoleStore } from "@/stores/filterStore";

vi.mock("./range-loader", async (importOriginal) => ({
  ...await importOriginal<typeof import("./range-loader")>(),
  ensureCloudRange: vi.fn(async () => getDuckDBEngine().readContext()),
}));

vi.mock("./active-log-fields", () => ({ cloudActiveLogFieldIds: vi.fn(async () => new Set<string>()) }));

vi.mock("./network-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./network-rollup")>(),
  networkFromRollup: vi.fn(async () => null),
}));

vi.mock("./origin-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./origin-rollup")>(),
  originFromRollup: vi.fn(async () => null),
}));

vi.mock("./performance-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./performance-rollup")>(),
  performanceFromRollup: vi.fn(async () => null),
}));

vi.mock("./security-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./security-rollup")>(),
  securityFromRollup: vi.fn(async () => null),
}));

vi.mock("./insights-rollup", async (importOriginal) => ({
  ...await importOriginal<typeof import("./insights-rollup")>(),
  insightsBaselineFromRollup: vi.fn(async () => null),
  insightsFromRollup: vi.fn(async () => null),
}));

describe("adapter.ts domain route dispatching", () => {
  it("passes the selected backfill window to Cloud as epoch seconds and rejects invalid dates", async () => {
    const post = (query: string) => handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/admin/ingest-logs?${query}`, { method: "POST" }),
    );
    vi.mocked(fetch).mockResolvedValueOnce(Response.json({ backfill: { started_at: 123, status: "running" } }));
    const result = await post("start_time=2026-11-01T03:00:00.800Z&end_time=2026-11-02T02:00:00-01:00");
    expect(result?.status).toBe(200);
    expect(await result!.json()).toMatchObject({ run_id: "cloud-backfill-123", status: "running" });
    expect(fetch).toHaveBeenCalledWith(expect.stringMatching(/\/api\/admin\/logs\/backfill$/), expect.objectContaining({
      method: "POST",
      body: JSON.stringify({ from_ts: Date.UTC(2026, 10, 1, 3) / 1000, to_ts: Date.UTC(2026, 10, 2, 3) / 1000 }),
    }));
    vi.mocked(fetch).mockClear();
    expect((await post("start_time=bad"))?.status).toBe(400);
    expect(fetch).not.toHaveBeenCalled();
    vi.mocked(fetch).mockResolvedValueOnce(Response.json({ error: "backfill_in_progress" }, { status: 409 }));
    await expect(post("start_time=2026-11-01T03:00:00Z")).rejects.toMatchObject({
      status: 409, message: "A backfill scan is already running.",
    });
  });

  it("streams Cloud backfill progress until that job completes, separately from manual ticks", async () => {
    vi.useFakeTimers();
    try {
      const status = (status: string, scanned: number) =>
        Response.json({ backfill: { started_at: 123, status, scanned, planned: 3 } });
      vi.mocked(fetch)
        .mockResolvedValueOnce(status("running", 2))
        .mockResolvedValueOnce(status("complete", 3));
      const response = await cloudStreamFetch("/api/cron-runs/cloud-backfill-123/stream");
      const reader = response.body!.getReader();
      const first = new TextDecoder().decode((await reader.read()).value);
      expect(first).toContain('"status":"running"');
      expect(first).not.toContain('"type":"done"');
      await vi.advanceTimersByTimeAsync(10_000);
      let rest = "";
      for (;;) {
        const chunk = await reader.read();
        if (chunk.done) break;
        rest += new TextDecoder().decode(chunk.value);
      }
      expect(rest).toContain('"type":"done"');
      expect(fetch).toHaveBeenCalledTimes(2);
      const tick = await cloudStreamFetch("/api/cron-runs/cloud-tick/stream");
      expect(await tick.text()).toContain("Triggered ingest tick");
    } finally {
      vi.useRealTimers();
    }
  });

  it("never reports completion for a replacement backfill", async () => {
    vi.mocked(fetch).mockResolvedValueOnce(Response.json({ backfill: { started_at: 124, status: "complete" } }));
    const response = await cloudStreamFetch("/api/cron-runs/cloud-backfill-123/stream");
    const body = await response.text();
    expect(body).toContain('"type":"error"');
    expect(body).not.toContain('"type":"done"');
  });

  it("serves the canonical POP dataset read-only in Cloud", async () => {
    const response = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/admin/pop-locations"),
    );
    expect(response?.status).toBe(200);
    const body = await response?.json();
    expect(body).toMatchObject({
      source: "bundled_fastly_pop_coordinates",
      version: "2026-11",
      refresh_supported: false,
      read_only: true,
    });
    expect(body.pops).toHaveLength(Object.keys(popLocations).length);
    expect(body.pops.find((pop: { code: string }) => pop.code === "SJC")).toMatchObject({
      code: "SJC",
      coordinates: {
        latitude: popLocations.SJC[0],
        longitude: popLocations.SJC[1],
      },
    });
  });

  it.each(["analytics", "live-events"])("returns an explicit client error for unsupported RUM %s filters", async (route) => {
    const filters = JSON.stringify({ unknown_field: { mode: "include", values: ["offline-value"] } });
    const response = await handleCloudAnalyticalRequest(new Request(
      `http://localhost/api/services/svc-1/rum/${route}?start_time=2026-11-01T00:00:00Z&end_time=2026-11-02T00:00:00Z&filters=${encodeURIComponent(filters)}`,
    ));
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      detail: { error: "rum_filters_unsupported", message: "Unsupported RUM filter" },
    });
  });

  beforeEach(() => {
    vi.stubGlobal("fetch", vi.fn().mockImplementation(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/scoring/status")) return Response.json({ enabled: false });
      if (url.includes("/api/services")) {
        return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true }, scoring: { enabled: false } }] });
      }
      return Response.json({ latest_log_at: "2026-11-06T00:00:00Z" });
    }));
    setOriginSqlExecutor({
      tableName: "requests",
      getColumns: async () => new Set(["ottfb", "ost", "edge", "pop", "oip", "url", "host"]),
      query: async () => [],
    });
    setPerformanceEngineClient({
      getAvailableColumns: async () => new Set(["url", "asn", "ttl", "elapsed", "ottfb", "ottlb", "cache"]),
      query: async () => [],
    });
    setSecurityEngineClient({
      getAvailableColumns: async () => new Set(["ja3", "ja4", "ua", "ip", "rtt_min", "tcp_rtt", "lat", "lon", "pop", "country"]),
      query: async () => [],
    });
    const engine = getDuckDBEngine();
    vi.spyOn(engine, "executeSql").mockResolvedValue([]);
    vi.spyOn(engine, "getPresentColumns").mockResolvedValue(
      new Set(["status", "url", "ip", "ja4", "tcp_rtt", "edge", "edge_sid", "cmcd_sid"]),
    );
  });

  afterEach(() => {
    setOriginSqlExecutor(null);
    setPerformanceEngineClient(null);
    setSecurityEngineClient(null);
    resetComputeBillingCache();
    resetCloudPlatformBundleCache();
    resetCloudMetadataCache();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("preserves historical usage bounds and requested hourly buckets", async () => {
    const from = Date.parse("2026-10-30T12:00:00Z");
    const to = from + 2 * 3_600_000;
    const input = {
      ...fixtureUsageInput,
      now: to,
      rows: {
        fos_usage: [0, 1].map((hour) => ({
          ...fixtureUsageInput.rows.fos_usage[0],
          timestamp: from + hour * 3_600_000 + 1000,
          op_count: 1,
        })),
        api_telemetry: [],
        cron_runs: [],
        cron_ticks: [],
      },
    };
    const summary = usage.summarizeUsage(input);
    const fetchSummary = vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input, summary, lines: [], totalUsd: 0,
    });
    const params = new URLSearchParams({
      start: new Date(from).toISOString(),
      end: new Date(to).toISOString(),
      by: "hour",
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/operations?${params}`),
    );

    expect(fetchSummary).toHaveBeenCalledWith(
      expect.objectContaining({ from, to }),
    );
    expect(await response!.json()).toMatchObject({
      total_class_a: 2,
      data: expect.arrayContaining([
        expect.objectContaining({ date: "2026-10-30T12:00:00.000Z", class_a: 1 }),
        expect.objectContaining({ date: "2026-10-30T13:00:00.000Z", class_a: 1 }),
      ]),
    });
  });

  it("answers /api/usage/compute from Platform Metrics without reading the usage logs", async () => {
    const from = Date.parse("2026-11-10T00:00:00Z");
    const to = from + 2 * 3_600_000;
    const fetchSummary = vi.spyOn(usage, "fetchUsageSummary");
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(Response.json({
      services: [
        {
          role: "app",
          compute_requests: 3,
          compute_requests_buckets: [{ start_time: from / 1000, compute_requests: 3 }],
          compute_execution_time_ms: 30,
          compute_execution_time_ms_buckets: [{ start_time: from / 1000, compute_execution_time_ms: 30 }],
          compute_request_time_billed_ms: 300,
          compute_request_time_billed_ms_buckets: [
            { start_time: from / 1000, compute_request_time_billed_ms: 300 },
          ],
          bandwidth: 0,
          kv_store_class_a_operations: 0,
          kv_store_class_b_operations: 0,
        },
        {
          role: "worker",
          compute_requests: 2,
          compute_requests_buckets: [{ start_time: from / 1000, compute_requests: 2 }],
          compute_execution_time_ms: 20,
          compute_execution_time_ms_buckets: [{ start_time: from / 1000, compute_execution_time_ms: 20 }],
          compute_request_time_billed_ms: 200,
          compute_request_time_billed_ms_buckets: [
            { start_time: from / 1000, compute_request_time_billed_ms: 200 },
          ],
          bandwidth: 0,
          kv_store_class_a_operations: 0,
          kv_store_class_b_operations: 0,
        },
      ],
    })));
    const params = new URLSearchParams({
      start_time: new Date(from).toISOString(),
      end_time: new Date(to).toISOString(),
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/compute?${params}`),
    );

    expect(fetchSummary).not.toHaveBeenCalled();
    expect(await response!.json()).toMatchObject({
      source: "fastly",
      requests: 5,
      vcpu_ms: 50,
      data: [{ time: "2026-11-10T00:00:00.000Z", app_requests: 3, worker_requests: 2 }],
    });
  });

  describe("Incurred Cost lines on /api/usage/current-storage", () => {
    const from = Date.parse("2026-11-10T00:00:00Z");
    const stats = {
      requests: 5, executionTimeMs: 50, billedTimeMs: 500, coveredFrom: from, coveredTo: from + 3_600_000,
      computeBandwidthBytes: 0, cdnRequests: null, kvClassA: 7, kvClassB: 0, secrets: 3,
      byRole: { app: { requests: 3, vcpuMs: 30 }, worker: { requests: 2, vcpuMs: 20 } },
      computeByHour: [],
    };
    const load = async (path: string, rangeMs: number) => {
      const params = new URLSearchParams({
        start_time: new Date(from).toISOString(),
        end_time: new Date(from + rangeMs).toISOString(),
      });
      const response = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}?${params}`));
      return response!.json();
    };
    const line = (body: { seven_line_table: Array<{ id: string }> }, id: string) =>
      body.seven_line_table.find((l) => l.id === id);
    beforeEach(() => {
      vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
      const summary = usage.summarizeUsage(fixtureUsageInput);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input: fixtureUsageInput, summary, lines: [], totalUsd: 0,
      });
      vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
        rows: [],
        complete: true,
      });
      vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
        intervals: [],
        complete: true,
        snapshotId: "snap-1",
        observedAt: from,
        provenance: "cloud:inventory",
      });
      vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
        outputs: [],
        intervals: [],
        bytes: 0,
        complete: true,
        provenance: "cloud:ingest_files",
      });
    });

    it("returns identical complete incurred billing for both concurrent read orderings", async () => {
      const incurredResults: unknown[] = [];
      for (const ordering of ["compute-first", "storage-first"] as const) {
        resetComputeBillingCache();
        resetCloudPlatformBundleCache();
        const fullBilling = {
          services: [
            {
              role: "app",
              compute_requests: 5,
              compute_requests_buckets: [{ start_time: from / 1000, compute_requests: 3 }],
              compute_execution_time_ms: 50,
              compute_execution_time_ms_buckets: [
                { start_time: from / 1000, compute_execution_time_ms: 50 },
              ],
              compute_request_time_billed_ms: 500,
              compute_request_time_billed_ms_buckets: [
                { start_time: from / 1000, compute_request_time_billed_ms: 500 },
              ],
              bandwidth: 0,
              kv_store_class_a_operations: 0,
              kv_store_class_b_operations: 0,
            },
            {
              role: "front",
              requests: 9,
              bandwidth: 2_000,
              kv_store_class_a_operations: 7,
              kv_store_class_b_operations: 8,
              bandwidth_buckets: [{ start_time: from / 1000, bandwidth: 2_000 }],
            },
          ],
          secret_store: { secrets: 3 },
        };
        const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
          const path = String(input);
          if (path.includes("/api/admin/usage/compute-billing")) {
            return Response.json(fullBilling);
          }
          throw new Error(`unexpected fetch: ${path}`);
        });
        vi.stubGlobal("fetch", fetchMock);
        const params = new URLSearchParams({
          start_time: new Date(from).toISOString(),
          end_time: new Date(from + 2 * 3_600_000).toISOString(),
          from: String(from),
          to: String(from + 2 * 3_600_000),
        });
        const compute = () => handleCloudAnalyticalRequest(
          new Request(`http://localhost/api/usage/compute?${params}`),
        );
        const storage = () => handleCloudAnalyticalRequest(
          new Request(`http://localhost/api/usage/current-storage?${params}`),
        );
        const computePromise = ordering === "compute-first" ? compute() : null;
        const storagePromise = storage();
        const [computeResponse, storageResponse] = await Promise.all([
          computePromise ?? compute(),
          storagePromise,
        ]);
        const storageBody = await storageResponse!.json();
        const computeBody = await computeResponse!.json();
        expect(computeBody).toMatchObject({ source: "fastly", requests: 5, vcpu_ms: 50 });
        expect(line(storageBody, "compute")).toMatchObject({ source: "fastly" });
        expect(line(storageBody, "delivery")).toMatchObject({
          source: "fastly",
          detail: expect.stringContaining("front reqs"),
        });
        expect(line(storageBody, "kv")).toMatchObject({
          source: "fastly",
          detail: expect.stringContaining("A 7 · B 8"),
        });
        expect(line(storageBody, "secrets")).toMatchObject({
          source: "fastly",
          detail: "3 secrets × 0.1 days",
        });
        expect(fetchMock.mock.calls.filter(([input]) =>
          String(input).includes("/api/admin/usage/compute-billing"))).toHaveLength(1);
        incurredResults.push(storageBody.seven_line_table);
      }
      expect(incurredResults[1]).toEqual(incurredResults[0]);
    });

    it("prices Compute, KV and secrets from Platform Metrics, shared with the Compute charts' read", async () => {
      const fetchBilling = vi.spyOn(usage, "fetchComputeBilling").mockResolvedValue(stats);

      await load("/api/usage/compute", 2 * 3_600_000);
      const body = await load("/api/usage/current-storage", 2 * 3_600_000);

      expect(fetchBilling).toHaveBeenCalledTimes(1);
      expect(line(body, "compute")).toMatchObject({ source: "fastly", detail: "5 reqs · 50 vCPU ms" });
      expect(line(body, "kv")).toMatchObject({ source: "fastly" });
      expect(line(body, "secrets")).toMatchObject({ source: "fastly", detail: "3 secrets × 0.1 days" });
    });

    it("falls back to the logged lines when Platform Metrics fails", async () => {
      vi.spyOn(usage, "fetchComputeBilling").mockRejectedValue(new Error("stats down"));

      const body = await load("/api/usage/current-storage", 2 * 3_600_000);

      expect(line(body, "compute")).toMatchObject({ source: "logged" });
      expect(line(body, "kv")).toMatchObject({ source: "none" });
    });

    it("falls back to the logged lines without a Stats read for ranges over 31 days", async () => {
      const fetchBilling = vi.spyOn(usage, "fetchComputeBilling").mockResolvedValue(stats);

      const body = await load("/api/usage/current-storage", 32 * 86_400_000);

      expect(fetchBilling).not.toHaveBeenCalled();
      expect(line(body, "compute")).toMatchObject({ source: "logged" });
    });
  });

  it.each([
    [31, 9_000 * 21 * 24 + 2_000 * 24 + 500 / 2],
    [1 / 24, 2_000 + 500 / 2],
  ])("reads minimum billing history before the start of a %s-day current period", async (rangeDays, byteHours) => {
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    const deletion = (ageDays: number, bytes: number) => ({
      ...fixtureUsageInput.rows.fos_usage[0], op: "DELETE_OBJECTS", timestamp: now - ageDays * 86_400_000,
      bytes_in: 0, bytes_deleted: bytes, bytes_deleted_complete: true,
    });
    const fosUsage = [deletion(40, 9_000), deletion(1, 2_000), deletion(1 / 48, 500)];
    const periodFrom = now - rangeDays * 86_400_000;
    const input = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: {
        ...fixtureUsageInput.rows,
        fos_usage: fosUsage.filter((row) => row.timestamp >= periodFrom),
      },
    };
    const summary = usage.summarizeUsage(input);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({ ...summary, input, summary, lines: [], totalUsd: 0 });
    const fetchKind = vi
      .spyOn(usage, "fetchUsageKindWithCoverage")
      .mockResolvedValue({ rows: fosUsage.filter((row) => row.timestamp < periodFrom), complete: true });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-1",
      observedAt: now,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [],
      bytes: 0,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    const params = new URLSearchParams({
      start: new Date(now - rangeDays * 86_400_000).toISOString(),
      end: new Date(now).toISOString(),
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );

    const body = await response!.json();
    expect(body.deleted_billed_gb_hours).toBeCloseTo(byteHours / 1e9, 12);
    expect(body).toMatchObject({
      deleted_bytes: 2_500,
      deleted_bytes_complete: false,
      deleted_bytes_provenance: "fos_usage_exact",
      storage_billing_complete: false,
    });
    const range = { from: now - (30 + rangeDays) * 86_400_000, to: now };
    expect(fetchKind).toHaveBeenCalledTimes(1);
    expect(fetchKind.mock.calls[0][1]).toEqual({ from: range.from, to: periodFrom });
    expect(vi.mocked(usage.fetchIngestDeletedIntervals).mock.calls[0][0]).toEqual(range);
  });

  it.each(["0", "1"])("retains unmatched FOS deletions and excludes expired exact bytes (intervals=%s)", async (include) => {
    const now = fixtureUsageInput.now;
    const day = 86_400_000;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const currentFosRows = [400, 1500].map((bytes_deleted) => ({
      ...fixtureUsageInput.rows.fos_usage[0], op: "DELETE_OBJECTS" as const, dataset: "raw_request",
      timestamp: now - day, bytes_deleted, bytes_deleted_complete: true,
    }));
    const currentInput = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: {
        ...fixtureUsageInput.rows,
        fos_usage: currentFosRows,
      },
    };
    const summary = usage.summarizeUsage(currentInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input: currentInput, summary, lines: [], totalUsd: 0,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [], complete: true, snapshotId: "snap-1", observedAt: now, provenance: "cloud:inventory",
    });
    const readIngest = usage.fetchIngestDeletedIntervals;
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation((range, identity, _, options) =>
      readIngest(range, identity, async () => ({ rows: [
        { timestamp: now - 31 * day, raw_key: "old", raw_size: 3000 },
        { timestamp: now - 30 * day, raw_key: "old", raw_deleted: true },
        { timestamp: now - 35 * day, raw_key: "expired", raw_size: 1000 },
        { timestamp: now - day, raw_key: "expired", raw_deleted: true },
        { timestamp: now - 2 * day, raw_key: "recent", raw_size: 700 },
        { timestamp: now - day, raw_key: "recent", raw_deleted: true },
      ] }), options),
    );
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });
    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?days=31&include_intervals=${include}`),
    );
    const body = await response!.json();
    expect(body).toMatchObject({
      regular_log_bytes: 900, deleted_bytes: 900, deleted_bytes_complete: false, storage_billing_complete: false,
    });
    expect(body.deleted_billed_gb_hours).toBeCloseTo((1000 * 30 + 200) * 24 / 1e9, 12);
    expect(body.minimum_billed_gb_hours).toBeCloseTo((3000 * 30 + 700 * 2) * 24 / 1e9, 12);
    expect(body.total_billed_gb_hours).toBeCloseTo((3000 * 30 + 1000 * 30 + 700 * 2 + 200) * 24 / 1e9, 12);
    if (include === "1") {
      expect(body.storage_intervals).toContainEqual(expect.objectContaining({ provenance: "cloud:fos_usage", bytes: 200 }));
    }
  });

  it("leaves expired files older than the minimum billing term out of the deleted-but-billed bytes", async () => {
    const now = fixtureUsageInput.now;
    const day = 86_400_000;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const expired = [[1_000, 45], [60, 7]].map(([bytes_deleted, age]) => ({
      ...fixtureUsageInput.rows.fos_usage[0], op: "DELETE_OBJECTS" as const, dataset: "pq_request",
      caller: "cron:retention", timestamp: now - day, created_at: now - age * day, bytes_deleted,
      bytes_deleted_complete: true,
    }));
    const input = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: { ...fixtureUsageInput.rows, fos_usage: expired },
    };
    const summary = usage.summarizeUsage(input);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({ ...summary, input, summary, lines: [], totalUsd: 0 });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [], complete: true, snapshotId: "snap-1", observedAt: now, provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [], deletedParquetKeys: new Set(), intervals: [], bytes: 0, complete: true,
      provenance: "cloud:ingest_files",
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: true });

    const response = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage?days=31"),
    );

    expect(await response!.json()).toMatchObject({ deleted_bytes: 60, archive_expired_bytes: 60 });
  });

  it("marks legacy deletion usage as incomplete instead of proving a measured zero", async () => {
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    const legacyDelete = {
      ...fixtureUsageInput.rows.fos_usage[0],
      op: "DELETE_OBJECTS",
      timestamp: now - 60_000,
      bytes_in: 0,
      bytes_deleted: 0,
    };
    const input = {
      ...fixtureUsageInput,
      rows: { ...fixtureUsageInput.rows, fos_usage: [legacyDelete] },
    };
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...usage.summarizeUsage(input),
      input,
      summary: usage.summarizeUsage(input),
      lines: [],
      totalUsd: 0,
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [legacyDelete],
      complete: true,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: false,
      snapshotId: null,
      observedAt: null,
      provenance: "cloud:inventory_incomplete",
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [],
      bytes: 0,
      complete: false,
      provenance: "cloud:ingest_files_incomplete",
    });

    const response = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage"),
    );

    expect(await response!.json()).toMatchObject({
      deleted_bytes: 0,
      deleted_bytes_complete: false,
      deleted_bytes_provenance: "fos_usage_incomplete",
      storage_billing_complete: false,
    });
  });

  it("starts inventory and 30-day deletion reads alongside the range summary", async () => {
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const input = { ...fixtureUsageInput, rows: { ...fixtureUsageInput.rows, fos_usage: [] } };
    const summary = usage.summarizeUsage(input);
    let summaryDone = false;
    vi.spyOn(usage, "fetchUsageSummary").mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      summaryDone = true;
      return { ...summary, input, summary, lines: [], totalUsd: 0 };
    });
    const startedEarly: string[] = [];
    vi.spyOn(usage, "fetchCloudStorageInventory").mockImplementation(async () => {
      if (!summaryDone) startedEarly.push("storage_inventory");
      return {
        intervals: [],
        complete: true,
        snapshotId: "snap-1",
        observedAt: now,
        provenance: "cloud:inventory",
      };
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockImplementation(async () => {
      if (!summaryDone) startedEarly.push("fos_usage");
      return { rows: [], complete: false };
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation(async () => {
      if (!summaryDone) startedEarly.push("ingest_files");
      return {
        outputs: [],
        intervals: [
          {
            id: "raw_request:raw/a.zst",
            dataset: "raw_request",
            kind: "minimum_billed",
            bytes: 6_000,
            createdAt: now - 3_600_000,
            deletedAt: now - 1_800_000,
            billedFrom: now - 3_600_000,
            billedUntil: now - 3_600_000 + 30 * 86_400_000,
            complete: true,
            provenance: "cloud:ingest_files",
          },
        ],
        bytes: 6_000,
        complete: true,
        provenance: "cloud:ingest_files",
      };
    });
    const params = new URLSearchParams({
      start: new Date(now - 3_600_000).toISOString(),
      end: new Date(now).toISOString(),
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );

    expect(await response!.json()).toMatchObject({
      deleted_bytes: 6_000,
      deleted_bytes_complete: true,
      deleted_bytes_provenance: "ingest_files_exact",
      storage_billing_complete: true,
    });
    expect(startedEarly.sort()).toEqual(["fos_usage", "ingest_files", "storage_inventory"]);
  });

  it.each(["1", "0"])("keeps mid-inventory Parquet and replaces raw RUM billing estimates (intervals=%s)", async (include) => {
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const rumFosRows = [{
      ...fixtureUsageInput.rows.fos_usage[0], op: "DELETE" as const, dataset: "raw_rum",
      timestamp: now - 5000, bytes_deleted: 700, bytes_deleted_complete: true,
    }];
    const rumInput = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: { ...fixtureUsageInput.rows, fos_usage: rumFosRows },
    };
    const summary = usage.summarizeUsage(rumInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input: rumInput, summary, lines: [], totalUsd: 0,
    });
    const requestedAt = now - 3_600_000;
    const snapshot_id = `snap-${requestedAt / 1000}-abcd`;
    const inventory = await usage.fetchCloudStorageInventory({
      now,
      read: async () => ({ rows: [
        { snapshot_id, timestamp: requestedAt + 100, dataset: "raw_rum", key: "rum.gz", size: 700, last_modified: requestedAt },
        { snapshot_id, timestamp: now - 60_000, complete: true },
      ] }),
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue(inventory);
    const readIngest = usage.fetchIngestDeletedIntervals;
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation((range, identity, _, options) =>
      readIngest(range, identity, async () => ({ rows: [
        { timestamp: requestedAt, raw_key: "rum.gz", dataset: "rum", raw_size: 700, status: "converted",
          output_keys_json: JSON.stringify([{ key: "processed/rum/new.parquet", bytes: 123 }]) },
        { timestamp: now - 5000, raw_key: "rum.gz", dataset: "rum", raw_deleted: true, raw_deleted_at: now - 5000 },
      ] }), options),
    );
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });
    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?include_intervals=${include}`),
    );
    expect(await response!.json()).toMatchObject({
      live_files: 1, live_bytes: 123, processed_rum_bytes: 123, deleted_bytes: 700,
      regular_log_bytes: 0, rum_bytes: 700, storage_billing_complete: true,
    });
  });

  it("prefers exact ingest_files intervals over aggregate fos_usage raw_request deletions without double counting", async () => {
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const exactFosRows = [{
      ...fixtureUsageInput.rows.fos_usage[0],
      op: "DELETE_OBJECTS" as const,
      dataset: "raw_request",
      timestamp: now - 60_000,
      bytes_in: 0,
      bytes_deleted: 700,
      bytes_deleted_complete: true,
    }];
    const exactInput = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: { ...fixtureUsageInput.rows, fos_usage: exactFosRows },
    };
    const summary = usage.summarizeUsage(exactInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input: exactInput, summary, lines: [], totalUsd: 0,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-1",
      observedAt: now,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [
        {
          id: "raw_request:raw/a.zst",
          dataset: "raw_request",
          kind: "minimum_billed",
          bytes: 700,
          createdAt: now - 3_600_000,
          deletedAt: now - 60_000,
          billedFrom: now - 3_600_000,
          billedUntil: now - 3_600_000 + 30 * 86_400_000,
          complete: true,
          provenance: "cloud:ingest_files",
        },
      ],
      bytes: 700,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    const params = new URLSearchParams({
      start: new Date(now - 3_600_000).toISOString(),
      end: new Date(now).toISOString(),
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );
    const body = await response!.json();

    expect(body).toMatchObject({
      deleted_bytes: 700,
      deleted_bytes_complete: true,
      deleted_bytes_provenance: "ingest_files_exact",
      storage_billing_complete: true,
    });
    expect(body.storage_intervals).toHaveLength(1);

    const compactParams = new URLSearchParams(params);
    compactParams.set("include_intervals", "0");
    const compactResponse = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${compactParams}`),
    );
    const compactBody = await compactResponse!.json();
    expect(compactBody).toMatchObject({
      deleted_bytes: 700,
      deleted_bytes_complete: true,
      deleted_bytes_provenance: "ingest_files_exact",
      storage_billing_complete: true,
      total_billed_gb_hours: body.total_billed_gb_hours,
      live_bytes: body.live_bytes,
    });
    expect("storage_intervals" in compactBody).toBe(false);

    const stringifyWithoutWholeIntervals = JSON.stringify;
    const wholePayloadGuard = vi.spyOn(JSON, "stringify").mockImplementation((value, ...rest) => {
      if (value && typeof value === "object" && "storage_intervals" in (value as Record<string, unknown>)) {
        throw new RangeError("whole interval payload is too large");
      }
      return stringifyWithoutWholeIntervals(value, ...(rest as [never, never]));
    });
    const streamedResponse = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );
    const streamedBody = await streamedResponse!.json();
    expect(streamedBody).toEqual(body);
    wholePayloadGuard.mockRestore();

    const origStringify = JSON.stringify;
    let threwOnce = false;
    vi.spyOn(JSON, "stringify").mockImplementation((value, ...rest) => {
      if (
        !threwOnce &&
        value &&
        typeof value === "object" &&
        (value as Record<string, unknown>).id === "raw_request:raw/a.zst"
      ) {
        threwOnce = true;
        throw new RangeError("Invalid string length");
      }
      return origStringify(value, ...(rest as [never, never]));
    });
    const failingResponse = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );
    await expect(failingResponse!.json()).rejects.toThrow("Invalid string length");
    expect(threwOnce).toBe(true);
  });

  it("streams every requested storage interval across bounded JSON chunks", async () => {
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const input = { ...fixtureUsageInput, rows: { ...fixtureUsageInput.rows, fos_usage: [] } };
    const summary = usage.summarizeUsage(input);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input, summary, lines: [], totalUsd: 0,
    });
    const intervals = Array.from({ length: 257 }, (_, index) => ({
      id: `raw_request:raw/${index}.zst`,
      dataset: "raw_request",
      kind: "minimum_billed" as const,
      bytes: index + 1,
      createdAt: now - 3_600_000,
      deletedAt: now - 60_000,
      billedFrom: now - 3_600_000,
      billedUntil: now + 86_400_000,
      complete: true,
      provenance: "cloud:ingest_files",
    }));
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [], complete: true, snapshotId: "snap-1", observedAt: now,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: true });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [], intervals, bytes: 33153, complete: true, provenance: "cloud:ingest_files",
    });
    const params = new URLSearchParams({
      start: new Date(now - 3_600_000).toISOString(),
      end: new Date(now).toISOString(),
    });
    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );
    const reader = response!.body!.getReader();
    const decoder = new TextDecoder();
    const chunks: string[] = [];
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(decoder.decode(value, { stream: true }));
    }
    expect(chunks.length).toBeGreaterThan(1);
    const parsed = JSON.parse(chunks.join(""));
    expect(parsed.storage_intervals.map((interval: { id: string }) => interval.id))
      .toEqual(intervals.map((interval) => interval.id));
  });

  it("subtracts deleted Parquet keys from snapshotLive and includes compaction outputs in liveSinceSnapshot", async () => {
    const now = fixtureUsageInput.now;
    const observedAt = now - 3_600_000;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const compactFosRows = [{
      ...fixtureUsageInput.rows.fos_usage[0],
      op: "DELETE_OBJECTS" as const,
      dataset: "pq_request",
      caller: "worker:request_compact",
      timestamp: now - 1_800_000,
      bytes_in: 0,
      bytes_deleted: 400,
      bytes_deleted_complete: true,
    }];
    const compactInput = {
      ...fixtureUsageInput,
      telemetryCoverage: { fos_usage: true },
      rows: { ...fixtureUsageInput.rows, fos_usage: compactFosRows },
    };
    const summary = usage.summarizeUsage(compactInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input: compactInput, summary, lines: [], totalUsd: 0,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [
        {
          id: "pq_request:processed/request/window=1.parquet",
          dataset: "pq_request",
          kind: "live",
          bytes: 400,
          createdAt: observedAt - 3_600_000,
          deletedAt: null,
          billedFrom: observedAt - 3_600_000,
          billedUntil: now,
          complete: true,
          provenance: "cloud:inventory",
        },
        {
          id: "pq_request:processed/request/kept.parquet",
          dataset: "pq_request",
          kind: "live",
          bytes: 500,
          createdAt: observedAt - 3_600_000,
          deletedAt: null,
          billedFrom: observedAt - 3_600_000,
          billedUntil: now,
          complete: true,
          provenance: "cloud:inventory",
        },
      ],
      complete: true,
      snapshotId: "snap-1",
      observedAt,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [
        {
          key: "processed/request/compact=1.parquet",
          bytes: 350,
          createdAt: now - 1_800_000,
        },
      ],
      deletedParquetKeys: new Set(["processed/request/window=1.parquet"]),
      intervals: [],
      bytes: 0,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    const params = new URLSearchParams({
      start: new Date(now - 3_600_000).toISOString(),
      end: new Date(now).toISOString(),
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/current-storage?${params}`),
    );
    const body = await response!.json();

    const liveIds = body.storage_intervals
      .filter((i: { kind: string }) => i.kind === "live")
      .map((i: { id: string }) => i.id);
    expect(liveIds).toEqual([
      "pq_request:processed/request/kept.parquet",
      "pq_request:processed/request/compact=1.parquet",
    ]);
    expect(body).toMatchObject({
      live_bytes: 850,
      processed_request_bytes: 850,
      processed_objects: 2,
      compaction_deleted_bytes: 400,
    });
  });

  it("uses exact ingest_files deletion intervals even when fos_usage coverage is incomplete", async () => {
    const now = fixtureUsageInput.now;
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...usage.summarizeUsage(fixtureUsageInput),
      input: { ...fixtureUsageInput, rows: { ...fixtureUsageInput.rows, fos_usage: [] } },
      summary: usage.summarizeUsage(fixtureUsageInput),
      lines: [],
      totalUsd: 0,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-1",
      observedAt: now,
      provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: false,
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [
        {
          id: "raw_request:raw/b.zst",
          dataset: "raw_request",
          kind: "minimum_billed",
          bytes: 6_000,
          createdAt: now - 3_600_000,
          deletedAt: now - 1_800_000,
          billedFrom: now - 3_600_000,
          billedUntil: now - 3_600_000 + 30 * 86_400_000,
          complete: true,
          provenance: "cloud:ingest_files",
        },
      ],
      bytes: 6_000,
      complete: true,
      provenance: "cloud:ingest_files",
    });

    const response = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage"),
    );

    expect(await response!.json()).toMatchObject({
      deleted_bytes: 6_000,
      deleted_bytes_complete: true,
      deleted_bytes_provenance: "ingest_files_exact",
    });
  });

  describe("local lifecycle storage billing on /api/usage/current-storage", () => {
    const BYTES_PER_GB = 1_000_000_000;
    const hour = 3_600_000;
    const from = Date.parse("2026-11-22T12:00:00.000Z");
    const to = from + 2 * hour;

    it("combines live inventory and exact deletion intervals without double counting and calls calculateStorageBilling once", async () => {
      vi.spyOn(Date, "now").mockReturnValue(to);
      vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
      const input = {
        ...fixtureUsageInput,
        telemetryCoverage: { fos_usage: true },
        rows: { ...fixtureUsageInput.rows, fos_usage: [] },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
        rows: [],
        complete: true,
      });
      vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
        intervals: [
          {
            id: "pq_request:processed/request/live.parquet",
            dataset: "pq_request",
            kind: "live",
            bytes: BYTES_PER_GB,
            createdAt: from - 2 * hour,
            deletedAt: null,
            billedFrom: from - 2 * hour,
            billedUntil: to,
            complete: true,
            provenance: "cloud:inventory",
          },
          // Also present in ingest_files as deleted; must not be double counted.
          {
            id: "raw_request:raw/request/deleted.zst",
            dataset: "raw_request",
            kind: "live",
            bytes: 2 * BYTES_PER_GB,
            createdAt: from - hour,
            deletedAt: null,
            billedFrom: from - hour,
            billedUntil: to,
            complete: true,
            provenance: "cloud:inventory",
          },
        ],
        complete: true,
        snapshotId: "snap-42",
        observedAt: from,
        provenance: "cloud:inventory",
      });
      vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
        outputs: [],
        intervals: [
          {
            id: "raw_request:raw/request/deleted.zst",
            dataset: "raw_request",
            kind: "minimum_billed",
            bytes: 2 * BYTES_PER_GB,
            createdAt: from - hour,
            deletedAt: from,
            billedFrom: from - hour,
            billedUntil: from + hour,
            complete: true,
            provenance: "cloud:ingest_files",
          },
        ],
        bytes: 2 * BYTES_PER_GB,
        complete: true,
        provenance: "cloud:ingest_files",
      });
      const calcSpy = vi.spyOn(storageBilling, "calculateStorageBilling");
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
      });

      const response = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/current-storage?${params}`),
      );
      const body = await response!.json();

      expect(calcSpy).toHaveBeenCalledTimes(1);
      expect(body).toMatchObject({
        storage_billing_complete: true,
        storage_billing_provenance: ["cloud:ingest_files", "cloud:inventory"],
        live_billed_gb_hours: 2,
        deleted_billed_gb_hours: 0,
        minimum_billed_gb_hours: 2,
        total_billed_gb_hours: 4,
        observed_at: new Date(from).toISOString(),
      });
      expect(body.storage_intervals).toHaveLength(2);
    });

    it("preserves storage_billing_complete: false when FOS aggregate deletions are the only deletion evidence", async () => {
      vi.spyOn(Date, "now").mockReturnValue(to);
      vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
      const input = {
        ...fixtureUsageInput,
        telemetryCoverage: { fos_usage: true },
        rows: {
          ...fixtureUsageInput.rows,
          fos_usage: [
            {
              ...fixtureUsageInput.rows.fos_usage[0],
              op: "DELETE_OBJECTS" as const,
              dataset: "pq_request",
              timestamp: from,
              bytes_in: 0,
              bytes_deleted: BYTES_PER_GB,
              bytes_deleted_complete: true,
            },
          ],
        },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
        intervals: [
          {
            id: "pq_request:processed/request/live.parquet",
            dataset: "pq_request",
            kind: "live",
            bytes: BYTES_PER_GB,
            createdAt: from - hour,
            deletedAt: null,
            billedFrom: from - hour,
            billedUntil: to,
            complete: true,
            provenance: "cloud:inventory",
          },
        ],
        complete: true,
        snapshotId: "snap-42",
        observedAt: from,
        provenance: "cloud:inventory",
      });
      vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
        outputs: [],
        intervals: [],
        bytes: 0,
        complete: true,
        provenance: "cloud:ingest_files",
      });
      vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
        rows: [],
        complete: true,
      });
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
      });

      const response = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/current-storage?${params}`),
      );
      const body = await response!.json();

      expect(body.storage_billing_complete).toBe(false);
      expect(body.storage_billing_provenance).toContain("cloud:fos_usage");
      expect(body.live_billed_gb_hours).toBe(2);
      expect(body.deleted_billed_gb_hours).toBe(2);
      expect(body.total_billed_gb_hours).toBe(4);
    });

    it("bills retention-expired files from their creation date, not for 30 days after deletion", async () => {
      vi.spyOn(Date, "now").mockReturnValue(to);
      vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
      const deletion = {
        ...fixtureUsageInput.rows.fos_usage[0],
        op: "DELETE_OBJECTS" as const,
        dataset: "pq_request",
        timestamp: from + hour / 2,
        bytes_in: 0,
        bytes_deleted: BYTES_PER_GB,
        bytes_deleted_complete: true,
      };
      const input = {
        ...fixtureUsageInput,
        telemetryCoverage: { fos_usage: true },
        rows: {
          ...fixtureUsageInput.rows,
          fos_usage: [
            { ...deletion, caller: "cron:retention", created_at: from - 40 * 24 * hour },
            { ...deletion, caller: "cron:retention", bytes_deleted: 2 * BYTES_PER_GB, created_at: from - 24 * hour },
            { ...deletion, caller: "worker:request_compact", timestamp: from },
          ],
        },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: true });
      vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
        intervals: [],
        complete: true,
        snapshotId: "snap-42",
        observedAt: from,
        provenance: "cloud:inventory",
      });
      vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
        outputs: [],
        intervals: [],
        bytes: 0,
        complete: true,
        provenance: "cloud:ingest_files",
      });
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
      });

      const response = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/current-storage?${params}`),
      );

      // 40-day-old file: live until deleted (0.5 GB-h), no longer billed. Day-old file: minimum billed (4 GB-h).
      // Compaction without a creation date: billed from deletion (2 GB-h).
      expect(await response!.json()).toMatchObject({
        deleted_billed_gb_hours: 2.5,
        minimum_billed_gb_hours: 4,
        total_billed_gb_hours: 6.5,
        deleted_bytes: 3 * BYTES_PER_GB,
      });
    });

    it("passes bounded deletedParquetSinceMs when inventory observedAt is available", async () => {
      vi.spyOn(Date, "now").mockReturnValue(to);
      vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
      const input = {
        ...fixtureUsageInput,
        telemetryCoverage: { fos_usage: true },
        rows: { ...fixtureUsageInput.rows, fos_usage: [] },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: true });
      vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
        intervals: [],
        complete: true,
        snapshotId: "snap-42",
        observedAt: from,
        provenance: "cloud:inventory",
      });
      const ingestSpy = vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
        outputs: [],
        intervals: [],
        bytes: 0,
        complete: true,
        provenance: "cloud:ingest_files",
      });
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
      });

      await handleCloudAnalyticalRequest(new Request(`http://localhost/api/usage/current-storage?${params}`));
      expect(ingestSpy).toHaveBeenCalledWith(
        expect.anything(),
        expect.anything(),
        undefined,
        expect.objectContaining({
          outputsFromMs: from,
          deletedParquetSinceMs: from - 3_600_000,
        }),
      );
    });
  });

  describe("usage operations normalized contract", () => {
    it("returns local source, completeness, provenance, and buckets matching the High-Scale fixture", async () => {
      const from = Date.parse("2026-11-22T12:00:00.000Z");
      const to = Date.parse("2026-11-22T12:59:59.000Z");
      const input = {
        ...fixtureUsageInput,
        now: to,
        days: 1,
        telemetryCoverage: { fos_usage: true },
        rows: {
          fos_usage: [
            {
              ...fixtureUsageInput.rows.fos_usage[0],
              timestamp: Date.parse("2026-11-22T12:15:00.000Z"),
              op: "PUT",
              op_class: "A" as const,
              op_count: 7,
              bytes_in: 4096,
              bytes_out: 0,
              bytes_deleted: 0,
            },
          ],
          api_telemetry: [],
          cron_runs: [],
          cron_ticks: [],
        },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
        by: "hour",
      });

      const response = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/operations?${params}`),
      );
      const body = await response!.json();

      expect(body).toMatchObject({
        source: "local",
        complete: true,
        provenance: ["fos_usage"],
        granularity: "hour",
        note: "Measured from this service's local Object Storage operation ledger.",
        fos_fields_found: ["fos_usage.class_a", "fos_usage.class_b"],
        total_class_a: 7,
        total_class_b: 0,
        data: [
          expect.objectContaining({
            date: "2026-11-22T12:00:00.000Z",
            class_a: 7,
            class_b: 0,
          }),
        ],
      });
    });

    it("marks /api/usage/operations incomplete when fos_usage telemetry coverage is incomplete", async () => {
      const from = Date.parse("2026-11-22T12:00:00.000Z");
      const to = Date.parse("2026-11-22T12:59:59.000Z");
      const input = {
        ...fixtureUsageInput,
        now: to,
        days: 1,
        telemetryCoverage: { fos_usage: false },
        rows: {
          fos_usage: [],
          api_telemetry: [],
          cron_runs: [],
          cron_ticks: [],
        },
      };
      const summary = usage.summarizeUsage(input);
      vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
        ...summary, input, summary, lines: [], totalUsd: 0,
      });
      const params = new URLSearchParams({
        start: new Date(from).toISOString(),
        end: new Date(to).toISOString(),
        by: "day",
      });

      const response = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/operations?${params}`),
      );

      expect(await response!.json()).toMatchObject({
        source: "local",
        complete: false,
        provenance: ["fos_usage"],
        granularity: "day",
        note: "Local Object Storage operation ledger is incomplete or disabled for this range.",
        fos_fields_found: [],
        total_class_a: 0,
        total_class_b: 0,
      });
    });
  });

  const mockAuditRows = (rows: Array<Record<string, unknown>>) =>
    vi.spyOn(ops, "queryOpsLogs").mockResolvedValue({
      kind: "admin_audit", from: "", to: "", rows: rows as never, oldestLiveMs: null, status: null,
      stats: {
        listed: 0, read: 0, cached: 0, cdnHits: 0, skippedCovered: 0,
        ignoredCompact: 0, evicted: 0, liveRows: rows.length,
      },
    });
  const auth = { domain: "auth", source: "auth_archive" };
  const controlPlane = { domain: "control_plane", source: "svc_outbox" };

  it("returns filtered Cloud share audit rows with parseable timestamps and requested limits", async () => {
    const since = Date.parse("2026-01-01T00:00:00Z");
    const until = since + 1500;
    const rows = [
      { ...auth, timestamp: since + 2000, actor: "admin-user", action: "login", target: "admin-user", ip: "198.51.100.1" },
      { ...auth, timestamp: since + 1200, actor: "admin-user", action: "login", target: "admin-user", ip: "198.51.100.7" },
      { ...auth, timestamp: since + 1000, actor: "admin-user", action: "login", target: "admin-user", ip: "198.51.100.8" },
      { ...auth, timestamp: since + 900, actor: "other-user", action: "login", target: "other-user", ip: "198.51.100.9" },
      ...Array.from({ length: 250 }, (_, index) => index % 2
        ? { ...controlPlane, timestamp: since + 800, actor: "clock", action: "job.completed", job_id: `job-${index}` }
        : { ...auth, timestamp: since + 800, actor: "anonymous", action: "login_challenge", target: `c-${index}`, ip: "198.51.100.2" }),
      ...Array.from({ length: 250 }, (_, index) => ({
        ...auth, timestamp: since + 500 - index, actor: "other-user", action: "login", target: "other-user",
      })),
    ];
    const queryLogs = mockAuditRows(rows);
    const params = new URLSearchParams({
      since: new Date(since).toISOString(),
      until: new Date(until).toISOString(),
      event_type: "LOGIN_SUCCESS", email: "admin", limit: "1",
    });

    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/admin/share/audit-logs?${params}`),
    );

    expect(await response!.json()).toEqual({
      audit_logs: [{
        id: 1, timestamp: "2026-01-01T00:00:01.200Z", event_type: "LOGIN_SUCCESS",
        email: "admin-user", ip_address: "198.51.100.7", details: "",
      }],
    });
    expect(queryLogs).toHaveBeenCalledWith(
      "admin_audit",
      { from: new Date(since).toISOString(), to: new Date(until + 1).toISOString() },
      expect.objectContaining({ signal: expect.anything() }),
    );
    const defaultResponse = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/admin/share/audit-logs?since=${new Date(since).toISOString()}&until=${new Date(until).toISOString()}`),
    );
    const defaultRows = (await defaultResponse!.json()).audit_logs as Array<{ event_type: string; ip_address: string }>;
    expect(defaultRows).toHaveLength(200);
    expect(new Set(defaultRows.map((r) => r.event_type))).toEqual(new Set(["LOGIN_SUCCESS"]));
    expect(defaultRows.at(-1)!.ip_address).toBe("-");
  });

  it("keeps only invite, accept, login and access events in the Cloud share audit under share event names", async () => {
    const at = Date.parse("2026-01-01T00:00:00Z");
    const ip = "203.0.113.4";
    const rows = [
      { ...auth, actor: "owner-id", action: "invite_created", target: "inv-1", ip },
      { ...auth, actor: "owner-id", action: "invite_revoked", target: "inv-2", ip },
      { ...auth, actor: "analyst-id", action: "user_registered", target: "analyst-id", ip },
      { ...auth, actor: "analyst-id", action: "login", target: "analyst-id", ip },
      { ...auth, actor: "anonymous", action: "authentication_failure", target: "login_verify", ip },
      { ...auth, actor: "owner-id", action: "role_changed", target: "analyst-id", ip },
      { ...auth, actor: "owner-id", action: "credential_revoked", target: "analyst-id", ip },
      { ...auth, actor: "owner-id", action: "user_revoked", target: "analyst-id", ip },
      { ...auth, actor: "setup", action: "setup_grant", target: "setup", ip },
      { actor: "owner-id", action: "invite_created", target: "inv-legacy" },
      ...[
        "login_challenge", "login_attempt", "registration_challenge", "registration_attempt",
        "challenge_rate", "setup_generation", "setup_closed", "setup_failure",
        "usage_logging_updated", "quarantine_purged",
      ].map((action) => ({ ...auth, actor: "anonymous", action, target: "x", ip })),
      ...["job.started", "job.completed", "endpoint.claimed", "bucket.checked", "config.updated", "data_reset.requested"]
        .map((action) => ({ ...controlPlane, actor: "clock", action, job_id: "job-1" })),
      { domain: "control_plane", actor: "clock", action: "invite_created", target: "inv-3" },
    ].map((row, index) => ({ ...row, timestamp: at - index }));
    mockAuditRows(rows);
    const query = (extra: Record<string, string> = {}) => handleCloudAnalyticalRequest(new Request(
      `http://localhost/api/admin/share/audit-logs?${new URLSearchParams({
        since: new Date(at - 1000).toISOString(), until: new Date(at).toISOString(), ...extra,
      })}`,
    ));

    const body = await (await query())!.json() as {
      audit_logs: Array<{ event_type: string; email: string; ip_address: string; details: string }>;
    };

    expect(body.audit_logs.map(({ event_type, email, ip_address, details }) => [event_type, email, ip_address, details]))
      .toEqual([
        ["INVITE_CREATE", "owner-id", ip, "inv-1"],
        ["INVITE_REVOKE", "owner-id", ip, "inv-2"],
        ["INVITE_CLAIMED", "analyst-id", ip, ""],
        ["LOGIN_SUCCESS", "analyst-id", ip, ""],
        ["LOGIN_FAIL", "anonymous", ip, "login_verify"],
        ["ROLE_CHANGED", "owner-id", ip, "analyst-id"],
        ["CREDENTIAL_REVOKED", "owner-id", ip, "analyst-id"],
        ["USER_REVOKED", "owner-id", ip, "analyst-id"],
        ["OWNER_SETUP", "setup", ip, ""],
        ["INVITE_CREATE", "owner-id", "-", "inv-legacy"],
      ]);
    const invites = await (await query({ event_type: "INVITE_CREATE" }))!.json() as typeof body;
    expect(invites.audit_logs.map((r) => r.details)).toEqual(["inv-1", "inv-legacy"]);
  });

  it.each([
    ["limit=0", 422],
    ["limit=2001", 422],
    ["since=not-a-date", 400],
  ])("rejects invalid Audit query %s before reading logs", async (query, status) => {
    const queryLogs = vi.spyOn(ops, "queryOpsLogs");
    const response = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/admin/share/audit-logs?${query}`),
    );
    expect(response!.status).toBe(status);
    expect(queryLogs).not.toHaveBeenCalled();
  });

  it("throws incomplete-history error when /api/admin/share/audit-logs liveTruncated is true", async () => {
    vi.spyOn(ops, "queryOpsLogs").mockResolvedValueOnce({ rows: [], liveTruncated: true } as unknown as Awaited<ReturnType<typeof ops.queryOpsLogs>>);
    await expect(
      handleCloudAnalyticalRequest(
        new Request("http://localhost/api/admin/share/audit-logs?since=2026-01-01T00:00:00Z&until=2026-01-31T00:00:00Z"),
      ),
    ).rejects.toThrow("Cloud audit-log history is incomplete; choose a smaller range");
  });

  it("dispatches /api/origin/* routes through handleOriginRequest", async () => {
    const aggRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/origin/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["summary"] }),
      }),
    );
    expect(aggRes).not.toBeNull();
    expect(aggRes!.status).toBe(200);
    const aggJson = await aggRes!.json();
    expect(aggJson).toHaveProperty("summary");
  });

  it("dispatches /api/performance/aggregates through handlePerformanceRequest", async () => {
    const res = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/performance/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["top_urls", "waterfall"] }),
      }),
    );
    expect(res).not.toBeNull();
    expect(res!.status).toBe(200);
    const json = await res!.json();
    expect(json).toHaveProperty("top_urls");
    expect(json).toHaveProperty("waterfall");
  });

  describe("/api/query range loading", () => {
    const MiB = 1024 * 1024;
    const windows: string[][] = [];
    const reads: { release: ReturnType<typeof vi.fn> }[] = [];
    const fakeRead = (rows: number) => {
      const read = {
        assertCurrent: () => {},
        release: vi.fn(),
        executeSql: async () => Array.from({ length: rows }, (_, i) => ({ status: 200, i })),
      };
      reads.push(read);
      return read as unknown as DuckDBReadContext;
    };
    const rangeOf = (recent: number) => vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
      windows.push([String(from), String(to)]);
      const hours = (Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000;
      if (hours > 6) throw new CloudBudgetError("over", { unit: "bytes", needed: 129 * MiB, limit: 64 * MiB });
      return fakeRead(hours <= 1.01 ? recent : 100);
    });
    const query = (sql: string) => handleCloudAnalyticalRequest(new Request("http://localhost/api/query", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ sql, max_rows: 1000 }),
    }));
    beforeEach(() => { windows.length = 0; reads.length = 0; });

    it("answers the default SELECT * LIMIT 100 over 24h from the newest hour within the budget", async () => {
      rangeOf(100);
      const res = await query("SELECT * FROM logs LIMIT 100");
      expect(res?.status).toBe(200);
      expect((await res!.json()).row_count).toBe(100);
      expect(windows).toEqual([["2026-11-05T23:00:00.000Z", "2026-11-06T00:00:00.001Z"]]);
    });

    it("widens the newest window until the LIMIT is met and releases every read", async () => {
      rangeOf(10);
      const res = await query("SELECT *\nFROM logs\nWHERE status >= 500\nORDER BY timestamp DESC\nLIMIT 100");
      expect(res?.status).toBe(200);
      expect((await res!.json()).row_count).toBe(100);
      expect(windows).toEqual([
        ["2026-11-05T23:00:00.000Z", "2026-11-06T00:00:00.001Z"],
        ["2026-11-05T20:00:00.000Z", "2026-11-06T00:00:00.001Z"],
      ]);
      expect(reads.map((read) => read.release.mock.calls.length)).toEqual([1, 1]);
    });

    it("projects an aggregate over the full range to the columns it reads", async () => {
      vi.mocked(ensureCloudRange).mockImplementationOnce(async (from, to, _signal, _kinds, options) => {
        windows.push([String(from), String(to), ...options?.projection?.columns ?? []]);
        return fakeRead(2);
      });
      const res = await query("SELECT status, count(*) AS requests FROM logs GROUP BY status ORDER BY requests DESC");
      expect(res?.status).toBe(200);
      expect(windows).toEqual([["2026-11-05T00:00:00.000Z", "2026-11-06T00:00:00.001Z", "timestamp", "status"]]);
    });

    it("says what an over-budget query needs and how to narrow it", async () => {
      vi.mocked(ensureCloudRange).mockRejectedValue(
        new CloudBudgetError("over", { unit: "bytes", needed: 200 * MiB, limit: 64 * MiB }));
      const res = await query("SELECT status, count(*) AS requests FROM logs GROUP BY status");
      expect(res?.status).toBe(413);
      const queryBudgetMsg =
        "Cloud query over this time range needs 200.0 MiB of log data " +
        "(columns: timestamp, status) but the browser scan budget is 64.0 MiB; choose a shorter time range or select fewer columns";
      expect((await res!.json()).detail).toEqual({
        error: "cloud_scan_budget_exceeded",
        message: queryBudgetMsg,
        messages: [queryBudgetMsg],
      });
    });

    it("compiles and dispatches POST /api/query/pipe without chunked fallback on budget error", async () => {
      const sqlSeen: string[] = [];
      const datasetsSeen: string[][] = [];
      vi.mocked(ensureCloudRange).mockReset().mockImplementationOnce(async (_from, _to, _signal, datasets) => {
        datasetsSeen.push([...(datasets ?? [])]);
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          executeSql: async (sql: string) => {
            sqlSeen.push(sql);
            return Array.from({ length: 5 }, () => ({ status: 503 }));
          },
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/query/pipe", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ pipe: "where status >= 500 | limit 5", max_rows: 100 }),
        }));
        expect(res?.status).toBe(200);
        expect(datasetsSeen).toEqual([["request"]]);
        expect(sqlSeen.some((sql) => sql.includes("status >= 500"))).toBe(true);
        expect((await res!.json()).row_count).toBe(5);

        vi.mocked(ensureCloudRange).mockReset().mockRejectedValue(
          new CloudBudgetError("over", { unit: "bytes", needed: 200 * MiB, limit: 64 * MiB }),
        );
        const overRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/query/pipe", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ pipe: "where status >= 500 | limit 5", max_rows: 100 }),
        }));
        expect(overRes?.status).toBe(413);
        expect(ensureCloudRange).toHaveBeenCalledTimes(1);
      } finally {
        vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      }
    });

    it.each(["client_vitals", "client_errors"] as const)(
      "routes dataset %s to rum with no projection and no chunked fallback on budget error",
      async (dataset) => {
        const calls: { datasets: string[]; columns: readonly string[] | undefined }[] = [];
        vi.mocked(ensureCloudRange).mockReset().mockImplementationOnce(async (_from, _to, _signal, datasets, options) => {
          calls.push({ datasets: [...(datasets ?? [])], columns: options?.projection?.columns });
          return fakeRead(5);
        });
        try {
          const okRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/query", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ sql: `SELECT * FROM ${dataset} LIMIT 5`, dataset, max_rows: 100 }),
          }));
          expect(okRes?.status).toBe(200);
          expect(calls).toEqual([{ datasets: ["rum"], columns: undefined }]);
          expect((await okRes!.json()).row_count).toBe(5);

          vi.mocked(ensureCloudRange).mockReset().mockRejectedValue(
            new CloudBudgetError("over", { unit: "bytes", needed: 200 * MiB, limit: 64 * MiB }),
          );
          const overRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/query/pipe", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ pipe: "limit 5", dataset, max_rows: 100 }),
          }));
          expect(overRes?.status).toBe(413);
          expect(ensureCloudRange).toHaveBeenCalledTimes(1);
          expect((await overRes!.json()).detail.message).toContain("every column");
        } finally {
          vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
        }
      },
    );
  });

  describe("/api/sessions range loading", () => {
    const end = Date.parse("2026-11-06T00:00:00Z");
    const loads: { from: string; to: string; columns: readonly string[] | undefined; release: ReturnType<typeof vi.fn> }[] = [];
    const rangeOf = (sessionsIn: (hours: number) => number, columns: readonly string[] = SESSIONS_SCAN_COLUMNS) =>
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        const count = Math.min(100, sessionsIn((end - Date.parse(String(from))) / 3_600_000));
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set(count ? ["timestamp", "ts_ms", ...columns] : []),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => /page_keys/.test(sql)
            ? [{ i: 0, ua: "curl/8", unique_urls: 3 }]
            : Array.from({ length: count }, (_, i) => ({
              ip: `192.0.2.${i}`, ja4: "t13d", session_start: end - (i + 1) * 60_000, session_end: end - i * 60_000,
              req_count: 2, reqs_4xx: 0, reqs_5xx: 0, ua: null, unique_urls: 0,
            })),
        } as unknown as DuckDBReadContext;
      });
    const list = (body: Record<string, unknown> = {}) => handleCloudAnalyticalRequest(new Request("http://localhost/api/sessions", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z", page: 1, limit: 100,
        sort_by: "session_start", sort_dir: "desc", ...body }),
    }));
    beforeEach(() => { loads.length = 0; });
    afterEach(() => { vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext()); });

    it("loads a 24h newest-first page 1 from the last 45 minutes without ua or url, then only the page's span", async () => {
      rangeOf(() => 100);
      const res = await list();
      expect(res?.status).toBe(200);
      const body = await res!.json() as { sessions: { ua: string | null; unique_urls: number }[] };
      expect(body.sessions).toHaveLength(100);
      expect(body.sessions[0]).toMatchObject({ ua: "curl/8", unique_urls: 2 });
      expect(loads.map(({ from, to }) => [from, to])).toEqual([
        ["2026-11-05T23:15:00.000Z", "2026-11-06T00:00:00Z"],
        ["2026-11-05T22:20:00.000Z", "2026-11-06T00:00:00.001Z"],
      ]);
      expect(loads[0].columns).toEqual(SESSIONS_SCAN_COLUMNS.filter((column) => column !== "ua" && column !== "url" && column !== "tcp_rtt"));
      expect(loads[1].columns).toEqual(expect.arrayContaining(["ip", "ja4", "ua", "url", "tcp_rtt"]));
      expect(loads[1].columns).not.toContain("resp_bytes");
      expect(loads.map((load) => load.release.mock.calls.length)).toEqual([1, 1]);
    });

    it("widens to older files until the page fills and releases every read", async () => {
      rangeOf((hours) => hours <= 1 ? 0 : 100);
      expect((await list())?.status).toBe(200);
      expect(loads.map(({ from }) => from)).toEqual([
        "2026-11-05T23:15:00.000Z", "2026-11-05T22:30:00.000Z", "2026-11-05T22:20:00.000Z",
      ]);
      expect(loads.map((load) => load.release.mock.calls.length)).toEqual([1, 1, 1]);
    });

    it("derives session column flags from active_log_field_ids rather than Parquet columns", async () => {
      rangeOf((hours) => hours <= 1 ? 0 : 100, SESSIONS_SCAN_COLUMNS);
      vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["ja4"]));
      const body = await (await list())!.json() as { has_rtt: boolean; has_ja4: boolean };
      expect(body).toMatchObject({ has_rtt: false, has_ja4: true });
    });

    it("streams chunked across the full range when a selective filter widens past a single-read budget", async () => {
      const message = "Cloud query range needs 80.0 MiB but the browser scan budget is 64.0 MiB; choose a shorter time range";
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        const spanHours = (Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000;
        if (spanHours > 1) {
          throw new CloudBudgetError(message, { unit: "bytes", needed: 80 * 1024 * 1024, limit: 64 * 1024 * 1024 });
        }
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set<string>(),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => [],
        } as unknown as DuckDBReadContext;
      });
      const res = await list({ flagged_only: true });
      expect(res?.status).toBe(200);
      const body = await res!.json();
      expect(body.sessions).toEqual([]);
      expect(body.total_scope).toBe("full");
      expect(body).not.toHaveProperty("raw_window");
      expect(loads[0].from).toBe("2026-11-05T23:15:00.000Z");
      expect(loads.some((load) => load.from === "2026-11-05T00:00:00Z")).toBe(true);
      for (const load of loads) {
        if (load.release.mock.calls.length > 0) expect(load.release).toHaveBeenCalledTimes(1);
      }
    });

    it("still refuses when even the smallest chunk is over budget", async () => {
      rangeOf(() => { throw new CloudBudgetError("over", { unit: "files", needed: 300, limit: 256 }); });
      expect((await list())?.status).toBe(413);
      expect(loads.length).toBeGreaterThanOrEqual(1);
    });

    it("routes inner DuckDB OOM on /api/sessions through the bounded 16 MiB -> 8 MiB retry ladder with initialSplit", async () => {
      const prevRole = useSessionRoleStore.getState().role;
      useSessionRoleStore.getState().setRole("admin");
      const seenAttempts: Array<{
        from: string;
        to: string;
        maxBytes: number | undefined;
        projMaxBytes: number | undefined;
        isEnrich: boolean;
      }> = [];
      let emittedRow = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        const isEnrich = options?.projection?.columns?.includes("ua") === true;
        seenAttempts.push({
          from: String(from),
          to: String(to),
          maxBytes: options?.maxBytes,
          projMaxBytes: options?.projection?.maxBytes,
          isEnrich,
        });
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set(["timestamp", "ts_ms", ...SESSIONS_SCAN_COLUMNS]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => {
            if (isEnrich && /page_keys/.test(sql)) return [{ i: 0, ua: "curl/8", unique_urls: 3 }];
            if (options?.maxBytes !== 8 * 1024 * 1024) {
              throw new Error("Out of Memory Error: could not allocate block of size 262144");
            }
            if (emittedRow) return [];
            emittedRow = true;
            return [{
              ip: "192.0.2.10",
              ja4: "t13d",
              sid: 1,
              start_t: end - 60_000,
              end_t: end - 1_000,
              req_count: 2,
              streaming_reqs: 0,
              edge_sid: null,
              edge_count: 2,
              shield_count: 0,
              asn: null,
              country: "US",
              reqs_4xx: 0,
              reqs_5xx: 0,
              status_known: 2,
              total_bytes: 512,
            }];
          },
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await list();
        expect(res?.status).toBe(200);
        const body = await res!.json() as {
          total_scope: string;
          sessions: Array<Record<string, unknown>>;
        };
        expect(body.total_scope).toBe("full");
        expect(body.sessions).toHaveLength(1);
        expect(body.sessions[0]).toMatchObject({ ip: "192.0.2.10", ua: "curl/8", unique_urls: 2 });
        const afterInitial = seenAttempts.slice(1);
        expect(afterInitial.length).toBeGreaterThanOrEqual(2);
        expect(afterInitial.every((a) => a.maxBytes !== undefined && a.maxBytes <= 16 * 1024 * 1024)).toBe(true);
        const retry16 = afterInitial.filter((a) => a.maxBytes === 16 * 1024 * 1024 && !a.isEnrich);
        expect(retry16.length).toBeGreaterThanOrEqual(1);
        expect(Date.parse(retry16[0].to) - Date.parse(retry16[0].from)).toBe(12 * 3_600_000);
        const retry8 = afterInitial.filter((a) => a.maxBytes === 8 * 1024 * 1024 && !a.isEnrich);
        expect(retry8.length).toBeGreaterThanOrEqual(1);
        const enrich = afterInitial.filter((a) => a.isEnrich);
        expect(enrich.length).toBeGreaterThanOrEqual(1);
        expect(enrich.every((a) => a.maxBytes === 8 * 1024 * 1024 && a.projMaxBytes === 8 * 1024 * 1024)).toBe(true);
      } finally {
        useSessionRoleStore.getState().setRole(prevRole);
      }
    });

    it("retries /api/sessions through the outer DuckDB OOM loop while preserving sessionScans via copySessionScan", async () => {
      const prevRole = useSessionRoleStore.getState().role;
      useSessionRoleStore.getState().setRole("admin");
      const seenMaxBytes: Array<number | undefined> = [];
      const outerChunkMaxBytes: Array<number | undefined> = [];
      const outerChunkSql: string[] = [];
      const enrichCalls: Array<{
        columns: readonly string[] | undefined;
        maxBytes: number | undefined;
        projMaxBytes: number | undefined;
      }> = [];
      let emittedOuterRow = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        seenMaxBytes.push(options?.maxBytes);
        const isEnrich = options?.projection?.columns?.includes("ua") === true;
        const isOuterRetry = options?.maxBytes === 16 * 1024 * 1024;
        if (isEnrich) {
          enrichCalls.push({
            columns: options?.projection?.columns,
            maxBytes: options?.maxBytes,
            projMaxBytes: options?.projection?.maxBytes,
          });
        }
        if (isOuterRetry) outerChunkMaxBytes.push(options?.maxBytes);
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set(["timestamp", "ts_ms", ...SESSIONS_SCAN_COLUMNS]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => {
            if (isEnrich && /page_keys/.test(sql)) {
              return [{ i: 0, ua: "curl/8", unique_urls: 3 }];
            }
            if (!isOuterRetry) {
              throw new Error("Out of Memory Error: could not allocate block of size 262144");
            }
            outerChunkSql.push(sql);
            if (emittedOuterRow) return [];
            emittedOuterRow = true;
            return [{
              ip: "192.0.2.20",
              ja4: "t13d",
              sid: 1,
              start_t: end - 60_000,
              end_t: end - 1_000,
              req_count: 2,
              streaming_reqs: 0,
              edge_sid: null,
              edge_count: 2,
              shield_count: 0,
              asn: null,
              country: "US",
              reqs_4xx: 0,
              reqs_5xx: 0,
              status_known: 2,
              total_bytes: 512,
            }];
          },
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await list();
        expect(res?.status).toBe(200);
        const body = await res!.json() as {
          total_scope: string;
          sessions: Array<Record<string, unknown>>;
        };
        expect(body.total_scope).toBe("full");
        expect(seenMaxBytes.slice(1).every((cap) => cap === 16 * 1024 * 1024)).toBe(true);
        expect(outerChunkMaxBytes.length).toBeGreaterThanOrEqual(1);
        expect(outerChunkMaxBytes.every((cap) => cap === 16 * 1024 * 1024)).toBe(true);
        expect(outerChunkSql.length).toBeGreaterThanOrEqual(1);
        expect(outerChunkSql[0]).not.toMatch(/"ua"|"url"/);
        expect(enrichCalls.length).toBeGreaterThanOrEqual(1);
        expect(enrichCalls[0].columns).toEqual(expect.arrayContaining(["ua", "url"]));
        expect(enrichCalls[0].maxBytes).toBe(16 * 1024 * 1024);
        expect(enrichCalls[0].projMaxBytes).toBe(16 * 1024 * 1024);
        expect(body.sessions[0]).toMatchObject({ ip: "192.0.2.20", ua: "curl/8", unique_urls: 2 });
      } finally {
        useSessionRoleStore.getState().setRole(prevRole);
      }
    });

    it("skips unsplit session_segments path when chunkPlan is set on OOM retry", async () => {
      const prevRole = useSessionRoleStore.getState().role;
      useSessionRoleStore.getState().setRole("admin");
      const segHourStart = Date.parse("2026-11-05T00:00:00Z");
      const segHourEnd = segHourStart + 3_600_000;
      const segHourS = Math.floor(segHourStart / 1_000);
      const reqFiles = [{
        key: "processed/request/year=2026/month=11/day=05/hour=00/h0.parquet",
        start: new Date(segHourStart).toISOString(),
        end: new Date(segHourEnd).toISOString(),
        size: 1024,
        rows: 2,
      }];
      const fullDigest = await computeHourSourceDigest(reqFiles);
      const segKey = `processed/request/session_segments/year=2026/month=11/day=05/hour=00/seg-${fullDigest.slice(0, 16)}-n1.parquet`;
      const bytes = (value: string) => Uint8Array.from(new TextEncoder().encode(value));
      const segBytes = parquetWriteBuffer({
        kvMetadata: [
          { key: "flp_session_segments", value: "1" },
          { key: "flp_session_segments_hour", value: String(segHourS) },
          { key: "flp_session_segments_source_digest", value: fullDigest },
          { key: "flp_session_segments_has_ja4", value: "1" },
          { key: "flp_session_segments_has_edge", value: "1" },
          { key: "flp_session_segments_has_status", value: "1" },
        ],
        columnData: [
          { name: "ip", type: "STRING", data: [bytes("192.0.2.30")] },
          { name: "ja4", type: "STRING", data: [bytes("t13d")] },
          { name: "first_ts", type: "INT64", data: [BigInt(segHourStart + 60_000)] },
          { name: "last_ts", type: "INT64", data: [BigInt(segHourStart + 120_000)] },
          { name: "req_count", type: "INT64", data: [BigInt(2)] },
          { name: "streaming_reqs", type: "INT64", data: [BigInt(0)] },
          { name: "edge_sid_max", type: "STRING", data: [null] },
          { name: "edge_count", type: "INT64", data: [BigInt(2)] },
          { name: "shield_count", type: "INT64", data: [BigInt(0)] },
          { name: "asn_min", type: "INT64", data: [null] },
          { name: "country_min", type: "STRING", data: [bytes("US")] },
          { name: "obs_4xx", type: "INT64", data: [BigInt(0)] },
          { name: "obs_5xx", type: "INT64", data: [BigInt(0)] },
          { name: "status_known", type: "INT64", data: [BigInt(2)] },
          { name: "total_bytes", type: "INT64", data: [BigInt(512)] },
          { name: "ua_min", type: "STRING", data: [bytes("curl/8")] },
        ],
      });
      let segmentManifestFetches = 0;
      let retryStarted = false;
      let segmentManifestFetchesOnRetry = 0;
      vi.stubGlobal("fetch", vi.fn().mockImplementation(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.includes("/api/files?") && url.includes("dataset=session_segments")) {
          segmentManifestFetches += 1;
          if (retryStarted) segmentManifestFetchesOnRetry += 1;
          return Response.json({
            files: [{
              key: segKey,
              start: new Date(segHourStart).toISOString(),
              end: new Date(segHourEnd).toISOString(),
              size: segBytes.byteLength,
              rows: 1,
              hour: segHourS,
              digest16: fullDigest.slice(0, 16),
            }],
            complete: true,
          });
        }
        if (url.includes("/api/files?") && url.includes("dataset=request")) {
          return Response.json({ files: reqFiles, complete: true });
        }
        if (url.includes("seg-")) {
          return new Response(segBytes, {
            status: 200,
            headers: { "content-type": "application/octet-stream", etag: '"seg-1"' },
          });
        }
        if (url.includes("/api/services")) {
          return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true }, scoring: { enabled: false } }] });
        }
        return Response.json({ latest_log_at: "2026-11-06T00:00:00Z" });
      }));
      const seenRanges: Array<{ from: string; to: string; maxBytes: number | undefined; isEnrich: boolean }> = [];
      let emittedRetryRow = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        const isEnrich = options?.projection?.columns?.includes("ua") === true;
        if (options?.maxBytes === 16 * 1024 * 1024) retryStarted = true;
        seenRanges.push({ from: String(from), to: String(to), maxBytes: options?.maxBytes, isEnrich });
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set(["timestamp", "ts_ms", ...SESSIONS_SCAN_COLUMNS]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => {
            if (options?.maxBytes !== 16 * 1024 * 1024) {
              throw new Error("Out of Memory Error: could not allocate block of size 262144");
            }
            if (isEnrich && /page_keys/.test(sql)) {
              return [{ i: 0, ua: "curl/8", unique_urls: 2 }];
            }
            if (emittedRetryRow) return [];
            emittedRetryRow = true;
            return [{
              ip: "192.0.2.30",
              ja4: "t13d",
              sid: 1,
              start_t: segHourStart + 60_000,
              end_t: segHourStart + 120_000,
              req_count: 2,
              streaming_reqs: 0,
              edge_sid: null,
              edge_count: 2,
              shield_count: 0,
              asn: null,
              country: "US",
              reqs_4xx: 0,
              reqs_5xx: 0,
              status_known: 2,
              total_bytes: 512,
            }];
          },
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await list();
        expect(res?.status).toBe(200);
        const body = await res!.json() as { sessions: Array<Record<string, unknown>> };
        expect(segmentManifestFetches).toBe(2);
        expect(segmentManifestFetchesOnRetry).toBe(0);
        const retryCalls = seenRanges.filter((r) => !r.isEnrich && r.maxBytes === 16 * 1024 * 1024);
        expect(retryCalls.length).toBeGreaterThanOrEqual(1);
        expect(Date.parse(retryCalls[0].to) - Date.parse(retryCalls[0].from)).toBe(12 * 3_600_000);
        expect(body.sessions[0]).toMatchObject({ ip: "192.0.2.30", ua: "curl/8", unique_urls: 2 });
      } finally {
        useSessionRoleStore.getState().setRole(prevRole);
      }
    });

    it("propagates lowered chunkPlan byte cap and OOM initialSplit into enrichSessionsPage", async () => {
      const prevRole = useSessionRoleStore.getState().role;
      useSessionRoleStore.getState().setRole("admin");
      const runCase = async (mode: "oom-split" | "budget-short-span" | "oom-short-span") => {
        const spanMs = mode === "oom-split" ? 180_000 : 30_000;
        const enrichSeen: Array<{
          fromMs: number;
          toMs: number;
          maxBytes: number | undefined;
          projMaxBytes: number | undefined;
          fileKeys: ReadonlySet<string> | undefined;
        }> = [];
        const emittedPass1Caps = new Set<number>();
        let enrichPrimaryFailed = false;
        vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
          const release = vi.fn();
          const isEnrich = options?.projection?.columns?.includes("ua") === true;
          const fromMs = Date.parse(String(from));
          const toMs = Date.parse(String(to));
          if (isEnrich) {
            enrichSeen.push({
              fromMs,
              toMs,
              maxBytes: options?.maxBytes,
              projMaxBytes: options?.projection?.maxBytes,
              fileKeys: options?.fileKeys,
            });
            if (mode === "budget-short-span" && !options?.fileKeys) {
              throw new CloudBudgetError(
                "over 16 MiB",
                { unit: "bytes", needed: 20 * 1024 * 1024, limit: 16 * 1024 * 1024 },
                [
                  { from: String(from), to: String(to), fileKeys: new Set(["f1.parquet"]) },
                  { from: String(from), to: String(to), fileKeys: new Set(["f2.parquet"]) },
                ],
              );
            }
          }
          return {
            assertCurrent: () => {},
            release,
            getPresentColumns: async () => new Set(["timestamp", "ts_ms", ...SESSIONS_SCAN_COLUMNS]),
            getCustomColumnTypes: () => new Map(),
            executeSql: async (sql: string) => {
              if (!isEnrich) {
                if (options?.maxBytes !== 16 * 1024 * 1024 && options?.maxBytes !== 8 * 1024 * 1024) {
                  throw new Error("Out of Memory Error: could not allocate block of size 262144");
                }
                if (emittedPass1Caps.has(options.maxBytes)) return [];
                emittedPass1Caps.add(options.maxBytes);
                return [{
                  ip: "192.0.2.40",
                  ja4: "t13d",
                  sid: 1,
                  start_t: end - spanMs - 1_000,
                  end_t: end - 1_000,
                  req_count: 2,
                  streaming_reqs: 0,
                  edge_sid: null,
                  edge_count: 2,
                  shield_count: 0,
                  asn: null,
                  country: "US",
                  reqs_4xx: 0,
                  reqs_5xx: 0,
                  status_known: 2,
                  total_bytes: 512,
                }];
              }
              if (mode === "oom-split" && !enrichPrimaryFailed) {
                enrichPrimaryFailed = true;
                throw new Error("Out of Memory Error: could not allocate block of size 262144");
              }
              if (mode === "oom-short-span" && options?.maxBytes === 16 * 1024 * 1024) {
                throw new Error("Out of Memory Error: could not allocate block of size 262144");
              }
              if (/AS ua/.test(sql) && !/unique_urls/.test(sql)) return [{ i: 0, ua: "curl/8" }];
              if (/HASH\(r\."url"\)/.test(sql)) return [{ i: 0, h: 101 }, { i: 0, h: 202 }];
              if (/AS rtt/.test(sql)) return [{ i: 0, rtt: 40_000, c: 1 }, { i: 0, rtt: 60_000, c: 1 }];
              return [{ i: 0, ua: "curl/8", unique_urls: 2, median_rtt_ms: 50 }];
            },
          } as unknown as DuckDBReadContext;
        });
        const res = await list();
        return { res, enrichSeen };
      };
      try {
        // (a) OOM in enrichSessionsPage on >60s span splits under 16 MiB cap.
        const splitCase = await runCase("oom-split");
        expect(splitCase.res?.status).toBe(200);
        expect((await splitCase.res!.json()).sessions[0]).toMatchObject({
          ip: "192.0.2.40",
          ua: "curl/8",
          unique_urls: 2,
          median_rtt_ms: 50,
        });
        expect(splitCase.enrichSeen.length).toBe(3);
        expect(splitCase.enrichSeen.every((c) => c.maxBytes === 16 * 1024 * 1024 && c.projMaxBytes === 16 * 1024 * 1024)).toBe(true);
        const fullSpan = splitCase.enrichSeen[0].toMs - splitCase.enrichSeen[0].fromMs;
        expect(splitCase.enrichSeen[1].toMs - splitCase.enrichSeen[1].fromMs).toBeLessThan(fullSpan);
        expect(splitCase.enrichSeen[2].toMs - splitCase.enrichSeen[2].fromMs).toBeLessThan(fullSpan);

        // (b) CloudBudgetError in enrichSessionsPage on <=60s span uses packed fileKeys under 16 MiB without initialSplit abort.
        const budgetCase = await runCase("budget-short-span");
        expect(budgetCase.res?.status).toBe(200);
        expect((await budgetCase.res!.json()).sessions[0]).toMatchObject({
          ip: "192.0.2.40",
          ua: "curl/8",
          unique_urls: 2,
          median_rtt_ms: 50,
        });
        expect(budgetCase.enrichSeen.every((c) => c.maxBytes === 16 * 1024 * 1024 && c.projMaxBytes === 16 * 1024 * 1024)).toBe(true);
        expect(budgetCase.enrichSeen.filter((c) => c.fileKeys).map((c) => [...c.fileKeys!][0])).toEqual([
          "f1.parquet",
          "f2.parquet",
        ]);

        // (c) OOM in enrichSessionsPage on <=60s span rethrows OOM so adapter.ts drops 16 MiB -> 8 MiB.
        const shortOomCase = await runCase("oom-short-span");
        expect(shortOomCase.res?.status).toBe(200);
        expect((await shortOomCase.res!.json()).sessions[0]).toMatchObject({
          ip: "192.0.2.40",
          ua: "curl/8",
          unique_urls: 2,
          median_rtt_ms: 50,
        });
        expect(shortOomCase.enrichSeen.some((c) => c.maxBytes === 16 * 1024 * 1024)).toBe(true);
        expect(shortOomCase.enrichSeen.some((c) => c.maxBytes === 8 * 1024 * 1024 && c.projMaxBytes === 8 * 1024 * 1024)).toBe(true);
      } finally {
        useSessionRoleStore.getState().setRole(prevRole);
      }
    });

    it("stops chunked newest-first /api/sessions early with loaded_slice scope and sets preferRanges", async () => {
      const chunkStart = Date.parse("2026-11-05T00:00:00Z");
      const chunkEnd = Date.parse("2026-11-06T00:00:00Z");
      const chunkSizeMs = 3_600_000;
      const seenPreferRanges: Array<boolean | undefined> = [];
      const seenWholeCap: Array<number | undefined> = [];
      const seenChunks: string[] = [];
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _kinds, options) => {
        const release = vi.fn();
        loads.push({ from: String(from), to: String(to), columns: options?.projection?.columns, release });
        seenPreferRanges.push(options?.projection?.preferRanges);
        seenWholeCap.push(options?.projection?.preferWholeUpToBytes);
        const fromMs = Date.parse(String(from));
        const toMs = Date.parse(String(to));
        if (!options?.fileKeys && !options?.projection?.columns?.includes("ua")) {
          throw new CloudBudgetError(
            "over budget",
            { unit: "bytes", needed: 80 * 1024 * 1024, limit: 64 * 1024 * 1024 },
            Array.from({ length: 24 }, (_, i) => ({
              from: new Date(chunkStart + i * chunkSizeMs).toISOString(),
              to: new Date(chunkStart + (i + 1) * chunkSizeMs).toISOString(),
              fileKeys: new Set([`f-${i}.parquet`]),
            })),
          );
        }
        if (options?.fileKeys) seenChunks.push(String(from));
        return {
          assertCurrent: () => {},
          release,
          getPresentColumns: async () => new Set(["timestamp", "ts_ms", ...SESSIONS_SCAN_COLUMNS]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => {
            if (/page_keys/.test(sql)) return [{ i: 0, ua: "curl/8", unique_urls: 1 }];
            if (fromMs < chunkEnd - 2 * chunkSizeMs) return [];
            return Array.from({ length: 60 }, (_, i) => ({
              ip: `192.0.2.${fromMs === chunkEnd - chunkSizeMs ? i : i + 100}`,
              ja4: "t13d",
              sid: i + 1,
              start_t: toMs - (i + 1) * 20_000,
              end_t: toMs - (i + 1) * 20_000,
              req_count: 1,
              streaming_reqs: 0,
              edge_sid: null,
              edge_count: 1,
              shield_count: 0,
              asn: null,
              country: "US",
              reqs_4xx: 0,
              reqs_5xx: 0,
              status_known: 1,
              total_bytes: 128,
            }));
          },
        } as unknown as DuckDBReadContext;
      });
      const res = await list();
      expect(res?.status).toBe(200);
      const body = await res!.json() as {
        total_scope: string;
        sessions: Array<Record<string, unknown>>;
      };
      expect(body.total_scope).toBe("loaded_slice");
      expect(body.sessions).toHaveLength(100);
      expect(seenChunks).toEqual(["2026-11-05T23:00:00.000Z", "2026-11-05T22:00:00.000Z"]);
      expect(seenPreferRanges.every((flag) => flag === true)).toBe(true);
      expect(seenWholeCap.every((cap) => cap === undefined)).toBe(true);
    });
  });

  it("answers a range over budget down to its newest hour with a terminal 413 instead of a retryable failure", async () => {
    const message = "Cloud query range exceeds the browser scan budget; choose a smaller range";
    vi.mocked(ensureCloudRange).mockRejectedValue(new CloudBudgetError(message));
    try {
      const res = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/performance/aggregates", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ sections: ["waterfall"] }),
        }),
      );
      expect(res?.status).toBe(413);
      expect(await res?.json()).toEqual({
        detail: {
          error: "cloud_scan_budget_exceeded",
          message,
          messages: [message],
        },
      });
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("keeps an over-budget speculative prefetch out of the page's query results but reports the requested window", async () => {
    setCloudModeRuntime(true);
    const states: string[] = [];
    const listener = (event: Event) => states.push((event as CustomEvent<{ state: string }>).detail.state);
    window.addEventListener("fla:cloud-query", listener);
    const request = (headers: Record<string, string>) => new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 720 }),
    });
    try {
      vi.mocked(ensureCloudRange).mockRejectedValueOnce(new CloudBudgetError("over budget"));
      expect((await handleCloudAnalyticalRequest(request({ "x-fla-cloud-prefetch": "1" })))?.status).toBe(413);
      expect(states).toEqual([]);
      vi.mocked(ensureCloudRange).mockRejectedValue(new CloudBudgetError("over budget"));
      expect((await handleCloudAnalyticalRequest(request({})))?.status).toBe(413);
      expect(states).toEqual(["pending", "error"]);
    } finally {
      vi.mocked(ensureCloudRange).mockReset();
      vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
      window.removeEventListener("fla:cloud-query", listener);
      setCloudModeRuntime(false);
    }
  });

  it("reports an over-budget Insights scan instead of comparing against a shorter baseline than selected", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(new CloudBudgetError("over budget"));
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 720, filters: {}, end_time: "2026-11-06T00:00:00Z" }),
    }));
    expect(res?.status).toBe(413);
    const starts = vi.mocked(ensureCloudRange).mock.calls.map(([start]) => start);
    expect(starts).toEqual([new Date(Date.parse("2026-11-06T00:00:00Z") - 744 * 3_600_000).toISOString()]);
  });

  it("reports other over-budget scans the same way", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(ensureCloudRange).mockRejectedValueOnce(new CloudBudgetError("over budget"));
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights/cache-collapse-detail", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ url: "/a", window_size_hrs: 24, baseline_hours: 168 }),
    }));
    expect(res?.status).toBe(413);
    expect(vi.mocked(ensureCloudRange)).toHaveBeenCalledTimes(1);
  });

  it("loads Insights scans as column projections, with a smaller own budget for prefetches", async () => {
    const options = async (path: string, init: RequestInit = {}) => {
      vi.mocked(ensureCloudRange).mockClear();
      const res = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, init));
      expect(res).not.toBeNull();
      return vi.mocked(ensureCloudRange).mock.calls[0]?.[4];
    };
    const post = (body: Record<string, unknown>, headers: Record<string, string> = {}) => ({
      method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body),
    });
    const insights = await options("/api/insights", post({
      window_size_hrs: 24, baseline_hours: 168, filters: { host: { mode: "include", values: ["example.com"] } },
    }));
    expect(insights?.projection?.columns).toEqual(expect.arrayContaining(["url", "status", "transport", "host"]));
    expect(insights?.projection?.maxBytes).toBeUndefined();
    expect(await options("/api/insight-availability")).toBeUndefined();
    expect(vi.mocked(cloudActiveLogFieldIds)).toHaveBeenCalled();
    const collapseOptions = await options("/api/insights/cache-collapse-detail", post({ url: "/a", window_size_hrs: 24, baseline_hours: 168 }));
    expect(collapseOptions?.projection?.columns).toEqual([...CACHE_COLLAPSE_COLUMNS]);
    expect(collapseOptions?.projection?.filters).toEqual([{ field: "url", mode: "include", values: ["/a"] }]);
    expect((await options("/api/insights", post({ window_size_hrs: 24, baseline_hours: 720 }, { "x-fla-cloud-prefetch": "1" })))
      ?.projection?.maxBytes).toBe(32 * 1024 * 1024);
    expect((await options("/api/security/aggregates", post({ sections: ["summary"] })))?.projection)
      .toEqual({ columns: securityScanColumns(undefined, ["summary"]) });
  });

  it("loads each /network scan as its own sections' column projection, plus filtered fields", async () => {
    const options = async (path: string, init: RequestInit = {}) => {
      vi.mocked(ensureCloudRange).mockClear();
      const res = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, init));
      expect(res).not.toBeNull();
      return vi.mocked(ensureCloudRange).mock.calls[0]?.[4];
    };
    const post = (body: Record<string, unknown>) => ({
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
    });
    const columns = (path: string, body: Record<string, unknown> = {}) => ({ columns: networkScanColumns(path, body) });
    expect((await options("/api/network-health", post({ sections: ["summary"] })))?.projection)
      .toEqual(columns("/api/network-health", { sections: ["summary"] }));
    expect((await options("/api/network-quality", post({})))?.projection).toEqual(columns("/api/network-quality"));
    const transport = (await options("/api/network/bundle", post({ sections: ["transport"] })))?.projection;
    expect(transport).toEqual(columns("/api/network/bundle", { sections: ["transport"] }));
    expect(transport?.columns).not.toContain("city");
    expect((await options("/api/network/bundle", post({ sections: ["pop_health"] })))?.projection)
      .toEqual(columns("/api/network/bundle", { sections: ["pop_health"] }));
    expect((await options("/api/network/bundle", post({})))?.projection?.columns?.toSorted())
      .toEqual(columns("/api/network/bundle", {}).columns?.toSorted());
    expect((await options("/api/network-health", post({
      sections: ["summary"], filters: { host: { mode: "include", values: ["example.com"] } },
    })))?.projection?.columns).toEqual([...columns("/api/network-health", { sections: ["summary"] }).columns!, "host"]);
  });

  it("short-circuits /api/network-health shielding_analysis before downloading Parquet files when edge_only or fields are missing", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    for (const endpoint of ["/api/network-health", "/api/network/bundle"]) {
      const edgeOnlyRes = await handleCloudAnalyticalRequest(new Request(`http://localhost${endpoint}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["shielding_analysis"], edge_only: true }),
      }));
      expect(edgeOnlyRes?.status).toBe(200);
      expect(await edgeOnlyRes!.json()).toEqual({
        available: true,
        shielding_analysis: { has_data: false, edge_only: true, rows: [], total_routes: 0, truncated: false },
      });
    }
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge", "rid", "pop", "ttfb"]));
    const missingFieldsRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["shielding_analysis"], edge_only: false }),
    }));
    expect(missingFieldsRes?.status).toBe(200);
    expect(await missingFieldsRes!.json()).toEqual({
      available: true,
      shielding_analysis: { has_data: false, requires_fields: ["prid"], rows: [], total_routes: 0, truncated: false },
    });
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge", "rid", "prid", "pop", "ottfb"]));
    const presentRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["shielding_analysis"], edge_only: false }),
    }));
    expect(presentRes?.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    const phase1Opts = vi.mocked(ensureCloudRange).mock.calls[0]?.[4];
    expect(phase1Opts?.projection?.requireAnyColumns).toEqual(["prid"]);
    expect(phase1Opts?.projection?.columns).toContain("rid");

    // Non-empty Phase 1 triggers narrowed Phase 2 with identical unified projection columns on unfiltered scans.
    vi.mocked(ensureCloudRange).mockReset();
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["edge", "rid", "prid", "pop", "ottfb"]));
    const phase2From = "2026-11-05T10:00:00.000Z";
    const phase2To = "2026-11-06T00:00:00.000Z";
    const tShield = Date.parse("2026-11-05T20:00:00.000Z");
    vi.mocked(ensureCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, opts) => {
      const cols = opts?.projection?.columns ?? [];
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set(cols),
        getCustomColumnTypes: () => new Map(),
        forEachRow: async (sql: string, visit: (row: Record<string, unknown>) => void) => {
          if (sql.includes('"edge" = false')) {
            visit({ prid: "r-1", pop: "LHR", ottfb_us: 40_000, ts_ms: tShield });
          } else if (sql.includes('"edge" = true')) {
            visit({ rid: "r-1", pop: "IAD", ottfb_us: 100_000 });
          }
        },
      } as unknown as DuckDBReadContext;
    });
    const joinReq = () =>
      handleCloudAnalyticalRequest(
        new Request("http://localhost/api/network-health", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            sections: ["shielding_analysis"],
            start_time: phase2From,
            end_time: phase2To,
            edge_only: false,
          }),
        }),
      );
    const joinedRes = await joinReq();
    expect(joinedRes?.status).toBe(200);
    expect(await joinedRes!.json()).toMatchObject({
      available: true,
      shielding_analysis: {
        has_data: true,
        total_routes: 1,
        truncated: false,
        rows: [expect.objectContaining({ edge_pop: "IAD", shield_pop: "LHR", requests: 1, p50_ms: 60 })],
      },
    });
    expect(ensureCloudRange).toHaveBeenCalledTimes(2);
    expect(vi.mocked(ensureCloudRange).mock.calls[1]?.[0]).toBe(new Date(tShield - 600_000).toISOString());
    expect(vi.mocked(ensureCloudRange).mock.calls[1]?.[1]).toBe(new Date(tShield + 600_000).toISOString());
    expect(vi.mocked(ensureCloudRange).mock.calls[1]?.[4]?.projection?.columns).toContain("rid");
    expect([...(vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection?.columns ?? [])].sort())
      .toEqual([...(vi.mocked(ensureCloudRange).mock.calls[1]?.[4]?.projection?.columns ?? [])].sort());

    // Second identical unfiltered call hits the generation-keyed shielding cache without touching ensureCloudRange.
    const cachedRes = await joinReq();
    expect(cachedRes?.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(2);
    resetCloudMetadataCache();
    await joinReq();
    expect(ensureCloudRange).toHaveBeenCalledTimes(4);
    vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
  });

  it("joins uncovered shields to neighboring certified edges and ranks only after merging histograms", async ({ onTestFinished }) => {
    onTestFinished(() => { vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext()); });
    const start = Date.parse("2026-11-05T10:00:00Z");
    const end = start + 86_400_000;
    const iso = (ms: number) => new Date(ms).toISOString();
    const intervals = [{ startMs: start, endMs: start + 60_000 }, { startMs: end - 60_000, endMs: end }];
    const hist = new Histogram();
    hist.add(10_000, 2);
    vi.mocked(networkFromRollup).mockResolvedValueOnce({
      shielding_partial: true, intervals,
      routes: [[JSON.stringify(["IAD", "LHR"]), 2, hist.toBytes()], [JSON.stringify(["EWR", "DFW"]), 3, null]],
    } as never);
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge", "rid", "prid", "pop", "ottfb"]));
    const scans: [string, string, string][] = [];
    vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _datasets, opts) => {
      const cols = opts?.projection?.columns ?? [];
      const shield = Boolean(opts?.projection?.requireAnyColumns?.includes("prid"));
      const first = Date.parse(from) < start + 3_600_000;
      const ts = first ? start + 59_000 : end - 59_000;
      const id = first ? "a" : "b";
      scans.push([shield ? "shield" : "edge", from, to]);
      return {
        assertCurrent: () => {}, release: vi.fn(), getPresentColumns: async () => new Set(cols),
        getCustomColumnTypes: () => new Map(),
        forEachRow: async (sql: string, visit: (row: Record<string, unknown>) => void) => {
          expect(sql).toContain(`ts_ms >= ${Date.parse(from)}`);
          expect(sql).toContain(`ts_ms < ${Date.parse(to)}`);
          if (shield) visit({ prid: id, pop: "LHR", ottfb_us: 10_000, ts_ms: ts });
          else visit({ rid: id, pop: "IAD", ottfb_us: 110_000 });
        },
      } as unknown as DuckDBReadContext;
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["shielding_analysis"], start_time: iso(start), end_time: iso(end), top_n: 1, edge_only: false }),
    }));
    expect(scans).toEqual([
      ["shield", iso(start), iso(start + 60_000)], ["shield", iso(end - 60_000), iso(end)],
      ["edge", iso(start), iso(start + 659_000)], ["edge", iso(end - 659_000), iso(end)],
    ]);
    const result = (await response!.json()).shielding_analysis;
    expect(result).toMatchObject({
      has_data: true, total_routes: 2, truncated: true,
      rows: [{ edge_pop: "IAD", shield_pop: "LHR", requests: 4 }],
    });
    expect(result.rows[0].p95_ms).toBeGreaterThan(95);
    expect(result.rows[0].p50_ms).toBeLessThan(95);

    vi.mocked(networkFromRollup).mockResolvedValueOnce({
      shielding_partial: true, intervals,
      routes: [[JSON.stringify(["IAD", "LHR"]), 5, hist.toBytes()]],
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge", "rid", "prid", "pop", "ottfb"]));
    const updated = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["shielding_analysis"], start_time: iso(start), end_time: iso(end), top_n: 1, edge_only: false }),
    }));
    expect((await updated!.json()).shielding_analysis.rows[0].requests).toBe(7);
  });

  it("uses the raw median when a negative residual falls into the same histogram bucket as zero", async ({ onTestFinished }) => {
    onTestFinished(() => { vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext()); });
    const start = Date.parse("2026-11-01T09:00:00Z");
    const hist = new Histogram();
    hist.add(0, 2);
    vi.mocked(networkFromRollup).mockResolvedValueOnce({
      shielding_partial: true,
      intervals: [{ startMs: start, endMs: start + 60_000 }],
      routes: [[JSON.stringify(["IAD", "LHR"]), 2, hist.toBytes()]],
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge", "rid", "prid", "pop", "ottfb"]));
    vi.mocked(ensureCloudRange).mockImplementation(async (_from, to, _signal, _datasets, opts) => {
      const cols = opts?.projection?.columns ?? [];
      return {
        assertCurrent: () => {}, release: vi.fn(), getPresentColumns: async () => new Set(cols),
        getCustomColumnTypes: () => new Map(),
        forEachRow: async (sql: string, visit: (row: Record<string, unknown>) => void) => {
          for (const [i, id] of ["a", "b", "c"].entries()) {
            const ts = start + i * 60_000;
            if (ts >= Date.parse(to)) break;
            if (sql.includes('"edge" = false')) visit({ prid: id, pop: "LHR", ottfb_us: 1_100_000, ts_ms: ts });
            else visit({ rid: id, pop: "IAD", ottfb_us: i === 0 ? 100_000 : 1_100_000 });
          }
        },
      } as unknown as DuckDBReadContext;
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["shielding_analysis"], edge_only: false,
        start_time: new Date(start).toISOString(), end_time: new Date(start + 180_000).toISOString() }),
    }));
    expect((await response!.json()).shielding_analysis.rows).toMatchObject([{ requests: 3, p50_ms: 0 }]);
  });

  it("says which /network scan is over budget, the columns it reads and how to narrow it", async () => {
    vi.mocked(ensureCloudRange).mockRejectedValue(
      new CloudBudgetError("over", { unit: "bytes", needed: 80 * 1024 * 1024, limit: 64 * 1024 * 1024 }));
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network/bundle", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["transport"], start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z" }),
    }));
    expect(res?.status).toBe(413);
    const netTransportMsg =
      "Cloud /network transport over this time range needs 80.0 MiB of log data " +
      `(columns: ${networkScanColumns("/api/network/bundle", { sections: ["transport"] })!.join(", ")}) ` +
      "but the browser scan budget is 64.0 MiB; choose a shorter time range";
    expect((await res!.json()).detail).toEqual({
      error: "cloud_scan_budget_exceeded",
      message: netTransportMsg,
      messages: [netTransportMsg],
    });
    vi.mocked(ensureCloudRange).mockRejectedValue(new CloudBudgetError("over", { unit: "files", needed: 300, limit: 256 }));
    const files = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-quality", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({}),
    }));
    vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    const netQualityMsg =
      "Cloud /network quality over this time range needs 300 files of log data " +
      "but the browser scan budget is 256 files; choose a shorter time range";
    expect((await files!.json()).detail).toEqual({
      error: "cloud_scan_budget_exceeded",
      message: netQualityMsg,
      messages: [netQualityMsg],
    });
  });

  describe("raw scans over the browser budget", () => {
    const MiB = 1024 * 1024;
    const windows: string[][] = [];
    const sql: string[] = [];
    const overAbove = (hours: number) => vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
      windows.push([String(from), String(to)]);
      if ((Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000 > hours) {
        throw new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB });
      }
      return getDuckDBEngine().readContext();
    });
    const origin = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/origin/aggregates", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({
        sections: ["summary", "slow_urls"], filters: { status: { mode: "include", values: ["200"] } },
        start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z",
      }),
    }));
    beforeEach(() => {
      windows.length = 0;
      sql.length = 0;
      setOriginSqlExecutor({
        tableName: "requests",
        getColumns: async () => new Set(["ts_ms", "ottfb", "ost", "status", "url"]),
        query: async (text) => { sql.push(text); return []; },
      });
    });
    afterEach(() => { vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext()); });

    it("streams in bounded chunks over the full selected range with eviction between chunks and no raw_window", async () => {
      const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned");
      const chunkSql: string[] = [];
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
        windows.push([String(from), String(to)]);
        if ((Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000 > 6) {
          throw new CloudBudgetError("over", { unit: "bytes", needed: 100 * MiB, limit: 64 * MiB });
        }
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "ottfb", "ost", "status", "url"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (text: string) => { chunkSql.push(text); return []; },
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await origin();
        expect(res?.status).toBe(200);
        expect(windows[0]).toEqual(["2026-11-05T00:00:00Z", "2026-11-06T00:00:00Z"]);
        const succeeded = windows.slice(1).filter(([from, to]) => (Date.parse(to) - Date.parse(from)) / 3_600_000 <= 6);
        expect(succeeded.length).toBeGreaterThanOrEqual(4);
        expect(succeeded[0][0]).toBe("2026-11-05T00:00:00Z");
        expect(succeeded.at(-1)?.[1]).toBe("2026-11-06T00:00:00Z");
        expect(await res!.json()).not.toHaveProperty("raw_window");
        expect(evictSpy).toHaveBeenCalledTimes(succeeded.length);
        expect(chunkSql.length).toBeGreaterThan(0);
      } finally {
        evictSpy.mockRestore();
      }
    });

    it("answers the whole range in a single pass when it fits", async () => {
      overAbove(48);
      const res = await origin();
      expect(windows).toHaveLength(1);
      expect(await res!.json()).not.toHaveProperty("raw_window");
    });

    it("still refuses with 413 when even minimum-sized chunks stay over budget", async () => {
      overAbove(0);
      const res = await origin();
      expect(res?.status).toBe(413);
      expect(windows.length).toBeGreaterThan(1);
    });

    const overFilesAboveMinutes = (minutes: number) => vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
      windows.push([String(from), String(to)]);
      if ((Date.parse(String(to)) - Date.parse(String(from))) / 60_000 > minutes) {
        throw new CloudBudgetError("over", { unit: "files", needed: 300, limit: 256 });
      }
      return getDuckDBEngine().readContext();
    });

    it("splits into sub-hour chunks for filtered /api/value/summary when 1h hits the file budget", async () => {
      overFilesAboveMinutes(15);
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/value/summary", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          sections: ["overview", "caching"],
          filters: { country: { mode: "include", values: ["US"] } },
          start_time: "2026-11-05T23:00:00Z",
          end_time: "2026-11-06T00:00:00Z",
        }),
      }));
      expect(res?.status).toBe(200);
      const body = await res!.json();
      expect(body).not.toHaveProperty("raw_window");
      expect(windows.filter(([f, t]) => (Date.parse(t) - Date.parse(f)) / 60_000 <= 15).length).toBeGreaterThanOrEqual(4);
    });

    it("splits through sub-5m and 1m chunks on file budget for /api/sessions and refuses with 413 if even 1m is over", async () => {
      const sessions = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/sessions", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          sort_by: "unique_urls",
          start_time: "2026-11-05T23:45:00Z",
          end_time: "2026-11-06T00:00:00Z",
        }),
      }));

      overFilesAboveMinutes(5);
      const res5m = await sessions();
      expect(res5m?.status).toBe(200);
      expect(await res5m!.json()).not.toHaveProperty("raw_window");
      expect(windows.some(([f, t]) => (Date.parse(t) - Date.parse(f)) / 60_000 <= 5)).toBe(true);

      windows.length = 0;
      overFilesAboveMinutes(1);
      const res1m = await sessions();
      expect(res1m?.status).toBe(200);
      expect(await res1m!.json()).not.toHaveProperty("raw_window");
      expect(windows.some(([f, t]) => (Date.parse(t) - Date.parse(f)) / 60_000 <= 1)).toBe(true);

      windows.length = 0;
      overFilesAboveMinutes(0);
      const res413 = await sessions();
      expect(res413?.status).toBe(413);
    });

    it("budgets /origin projections like other projected scans", async () => {
      vi.mocked(ensureCloudRange).mockClear();
      await origin();
      expect(vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection?.maxBytes).toBeUndefined();
    });

    const host = { host: { mode: "include", values: ["example.com"] } };
    it.each([
      ["POST", "/api/performance/aggregates", { sections: ["waterfall", "top_urls"], filters: host }],
      ["POST", "/api/performance/aggregates", { sections: ["waterfall"] }],
      ["POST", "/api/security/aggregates", { filters: host }],
      ["POST", "/api/security/bundle", {}],
      ["POST", "/api/security/threat-intel", {}],
      ["POST", "/api/network/bundle", { sections: ["transport"], filters: host }],
      ["POST", "/api/network/bundle", { sections: ["pop_health"], filters: host }],
      ["POST", "/api/value/summary", { filters: host }],
      ["POST", "/api/assets/aggregates", { filters: host }],
      ["POST", "/api/cmcd/aggregates", { filters: host }],
      ["POST", "/api/services/svc-1/rum/analytics", {}],
      ["POST", "/api/sessions", { sort_by: "unique_urls" }],
      ["GET", "/api/services/svc-1/scoring/analytics", null],
    ] as const)("streams %s %s across bounded chunks over the full range rather than narrowing or refusing", async (method, path, body) => {
      overAbove(6);
      if (path.includes("/scoring/")) {
        vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(new Set(["edge_score"]))
          .mockResolvedValueOnce(new Set(["edge_score"]));
      }
      const res = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, body ? {
        method, headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({ start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z", ...body }),
      } : { method, headers: { "x-service-id": "svc-1" } }));
      expect(res?.status).toBe(200);
      expect(windows[0]?.[0]).toMatch(/^2026-11-05T00:00:00(?:\.000)?Z$/);
      expect(windows.length).toBeGreaterThan(1);
      expect(await res!.json()).not.toHaveProperty("raw_window");
    });

    it("scans filtered /performance across all bounded chunks covering the full range", async () => {
      const perfSql: string[] = [];
      setPerformanceEngineClient({
        getAvailableColumns: async () => new Set(["ts_ms", "url", "asn", "ttl", "elapsed", "ottfb", "ottlb", "cache", "host"]),
        query: async (text) => { perfSql.push(text); return []; },
      });
      overAbove(6);
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/performance/aggregates", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["waterfall"], filters: host,
          start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z" }),
      }));
      expect(res?.status).toBe(200);
      expect(await res!.json()).not.toHaveProperty("raw_window");
      expect(perfSql.length).toBeGreaterThanOrEqual(4);
      for (const text of perfSql) {
        expect(text).toContain(`"ts_ms" >= ${Date.parse("2026-11-05T00:00:00Z")}`);
      }
    });

    it("keeps refusing a /network residual, which merges into a summary answer over the whole range", async () => {
      overAbove(5);
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["summary"], network_residual: true,
          start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z" }),
      }));
      expect(res?.status).toBe(413);
      expect(windows).toHaveLength(1);
    });

    it("falls back to bounded chunked streaming when an unchunked filtered /api/security/aggregates scan hits DuckDB OOM", async () => {
      setSecurityEngineClient(null);
      const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned");
      const firstRelease = vi.fn();
      const firstAssert = vi.fn();
      const maxBytesSeen: Array<number | undefined> = [];
      let fullPassExpired = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _datasets, options) => {
        windows.push([String(from), String(to)]);
        maxBytesSeen.push(options?.projection?.maxBytes);
        const spanHours = (Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000;
        if (spanHours >= 24) {
          return {
            assertCurrent: () => {
              firstAssert();
              if (fullPassExpired) throw new Error("Cloud analytical read generation expired");
            },
            release: firstRelease,
            getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
            getCustomColumnTypes: () => new Map(),
            forEachRow: async () => {
              fullPassExpired = true;
              throw new Error("Out of Memory Error: failed to allocate data of size 4.0 KiB (244.1 MiB/244.1 MiB used)");
            },
          } as unknown as DuckDBReadContext;
        }
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
          getCustomColumnTypes: () => new Map(),
          forEachRow: async () => {},
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/security/aggregates", {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": "svc-1" },
          body: JSON.stringify({
            filters: { status: { mode: "include", values: ["200"] } },
            sections: ["bot_efficiency"],
            start_time: "2026-11-05T00:00:00Z",
            end_time: "2026-11-06T00:00:00Z",
          }),
        }));
        expect(res?.status).toBe(200);
        expect(await res!.json()).toMatchObject({ bot_efficiency: [] });
        expect(firstRelease).toHaveBeenCalledTimes(1);
        expect(windows.length).toBeGreaterThan(1);
        expect(windows.slice(1).every(([f, t]) => (Date.parse(t) - Date.parse(f)) / 3_600_000 <= 12)).toBe(true);
        expect(maxBytesSeen.slice(1).every((cap) => cap === 16 * 1024 * 1024)).toBe(true);
        expect(evictSpy.mock.calls.length).toBeGreaterThanOrEqual(2);
      } finally {
        evictSpy.mockRestore();
      }
    });

    it("steps down an already-chunked /api/security/aggregates scan from 64 MiB to 16 MiB and 8 MiB on DuckDB OOM", async () => {
      setSecurityEngineClient(null);
      const evictSpy = vi.spyOn(getDuckDBEngine(), "evictUnpinned");
      const maxBytesSeen: Array<[number | undefined, number | undefined]> = [];
      let expired64 = false;
      let expired16 = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (from, to, _signal, _datasets, options) => {
        windows.push([String(from), String(to)]);
        const cap = options?.maxBytes;
        const projCap = options?.projection?.maxBytes;
        maxBytesSeen.push([cap, projCap]);
        if (options?.fileKeys === undefined && cap === undefined && projCap === undefined) {
          throw new CloudBudgetError(
            "over",
            { unit: "bytes", needed: 120 * 1024 * 1024, limit: 64 * 1024 * 1024 },
            [
              {
                from: "2026-11-05T00:00:00Z",
                to: "2026-11-05T12:00:00Z",
                fileKeys: new Set(["f1", "f2"]),
              },
              {
                from: "2026-11-05T12:00:00Z",
                to: "2026-11-06T00:00:00Z",
                fileKeys: new Set(["f3", "f4"]),
              },
            ],
          );
        }
        const effectiveCap = Math.min(cap ?? 64 * 1024 * 1024, projCap ?? 64 * 1024 * 1024);
        if (effectiveCap > 16 * 1024 * 1024) {
          return {
            assertCurrent: () => {
              if (expired64) throw new Error("Cloud analytical read generation expired");
            },
            release: vi.fn(),
            getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
            getCustomColumnTypes: () => new Map(),
            forEachRow: async () => {
              expired64 = true;
              throw new Error("Out of Memory Error: could not allocate block of size 256.0 KiB (244.1 MiB/244.1 MiB used)");
            },
          } as unknown as DuckDBReadContext;
        }
        if (effectiveCap > 8 * 1024 * 1024) {
          return {
            assertCurrent: () => {
              if (expired16) throw new Error("Cloud analytical read generation expired");
            },
            release: vi.fn(),
            getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
            getCustomColumnTypes: () => new Map(),
            forEachRow: async () => {
              expired16 = true;
              throw new Error("Out of Memory Error: could not allocate block of size 256.0 KiB (244.1 MiB/244.1 MiB used)");
            },
          } as unknown as DuckDBReadContext;
        }
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
          getCustomColumnTypes: () => new Map(),
          forEachRow: async () => {},
        } as unknown as DuckDBReadContext;
      });
      try {
        const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/security/aggregates", {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": "svc-1" },
          body: JSON.stringify({
            filters: { status: { mode: "include", values: ["200"] } },
            sections: ["bot_efficiency"],
            start_time: "2026-11-05T00:00:00Z",
            end_time: "2026-11-06T00:00:00Z",
          }),
        }));
        expect(res?.status).toBe(200);
        expect(await res!.json()).toMatchObject({ bot_efficiency: [] });
        expect(maxBytesSeen.some(([c, p]) => c === 16 * 1024 * 1024 && p === 16 * 1024 * 1024)).toBe(true);
        expect(maxBytesSeen.some(([c, p]) => c === 8 * 1024 * 1024 && p === 8 * 1024 * 1024)).toBe(true);
      } finally {
        evictSpy.mockRestore();
      }
    });

    it("rethrows after exhausting bounded 16 MiB and 8 MiB chunked OOM retries", async () => {
      setSecurityEngineClient(null);
      const caps: number[] = [];
      vi.mocked(ensureCloudRange).mockImplementation(async (_from, _to, _signal, _datasets, options) => {
        if (options?.fileKeys === undefined && options?.maxBytes === undefined && options?.projection?.maxBytes === undefined) {
          throw new CloudBudgetError(
            "over",
            { unit: "bytes", needed: 120 * 1024 * 1024, limit: 64 * 1024 * 1024 },
            [
              { from: "2026-11-05T00:00:00Z", to: "2026-11-05T12:00:00Z", fileKeys: new Set(["f1"]) },
              { from: "2026-11-05T12:00:00Z", to: "2026-11-06T00:00:00Z", fileKeys: new Set(["f2"]) },
            ],
          );
        }
        caps.push(Math.min(options?.maxBytes ?? 64 * 1024 * 1024, options?.projection?.maxBytes ?? 64 * 1024 * 1024));
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "status", "ip", "ua", "referer", "resp_bytes"]),
          getCustomColumnTypes: () => new Map(),
          forEachRow: async () => {
            throw new Error("Out of Memory Error: could not allocate block of size 256.0 KiB");
          },
        } as unknown as DuckDBReadContext;
      });
      await expect(handleCloudAnalyticalRequest(new Request("http://localhost/api/security/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({
          filters: { status: { mode: "include", values: ["200"] } },
          sections: ["bot_efficiency"],
          start_time: "2026-11-05T00:00:00Z",
          end_time: "2026-11-06T00:00:00Z",
        }),
      }))).rejects.toThrow("Out of Memory Error");
      expect(caps).toEqual([64 * 1024 * 1024, 16 * 1024 * 1024, 8 * 1024 * 1024]);
    });
  });

  it("answers unfiltered /network reads from summaries before any raw scan, over the scan's range and service", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(networkFromRollup).mockClear().mockResolvedValueOnce({ served: "rollup" } as never);
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ sections: ["summary", "heatmap"], bucket_seconds: 900 }),
    }));
    expect(await res!.json()).toEqual({ served: "rollup" });
    expect(ensureCloudRange).not.toHaveBeenCalled();
    const [path, params, source] = vi.mocked(networkFromRollup).mock.calls[0];
    expect(path).toBe("/api/network-health");
    expect(params).toMatchObject({
      sections: ["summary", "heatmap"], bucket_seconds: 900, service_id: "svc-1",
      start_time: "2026-11-05T00:00:00.000Z", end_time: "2026-11-06T00:00:00Z",
    });
    expect(source.cacheScope).toContain("svc-1");

    vi.mocked(networkFromRollup).mockClear().mockResolvedValueOnce({ served: "bundle" } as never);
    const bundle = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network/bundle", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["summary", "pop_health"] }),
    }));
    expect(await bundle!.json()).toEqual({ served: "bundle" });
    expect(vi.mocked(networkFromRollup).mock.calls[0][0]).toBe("/api/network/bundle");
    expect(ensureCloudRange).not.toHaveBeenCalled();

    // Deleted P5-1 routes & GET /api/network/bundle return 501 unsupported
    for (const req of [
      new Request("http://localhost/api/network/pop-health"),
      new Request("http://localhost/api/network/bundle"),
      new Request("http://localhost/api/origin/timeseries", { method: "POST", body: JSON.stringify({}) }),
      new Request("http://localhost/api/origin/slow-urls", { method: "POST", body: JSON.stringify({}) }),
      new Request("http://localhost/api/query/schema"),
      new Request("http://localhost/api/query/schema/svc-1"),
    ]) {
      const unsupported = await handleCloudAnalyticalRequest(req);
      expect(unsupported?.status, req.url).toBe(501);
    }

    vi.mocked(networkFromRollup).mockClear().mockResolvedValueOnce({ served: "transport" } as never);
    const transport = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network/bundle", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["transport"] }),
    }));
    expect(await transport!.json()).toEqual({ served: "transport" });
    expect(vi.mocked(networkFromRollup).mock.calls[0][1]).toMatchObject({ sections: ["transport"] });
    expect(ensureCloudRange).not.toHaveBeenCalled();
  });

  it("reads raw only for the quality parts a summary answer lacked, over the summaries' range, and merges them in", async () => {
    const residual = {
      quality_parts: ["throughput", "asn_client"], quality_asns: [13335],
      start_time: "2026-11-05T01:00:00.000Z", end_time: "2026-11-05T23:00:00.000Z",
    };
    const answer = {
      summary: { total_requests: 5, avg_throughput_mbps: 0 }, by_region: [{ value: "VA" }],
      by_asn: [{ asn: 13335, avg_rttvar_ms: 9, avg_ploss_pct: 9 }],
    };
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(networkFromRollup).mockClear().mockResolvedValueOnce({ network_partial: true, answer, residual } as never);
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/network-quality", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ region_country: "US", filters: {} }),
    }));
    expect(res!.status).toBe(200);
    expect(networkFromRollup).toHaveBeenCalledTimes(1);
    const [from, to, , , options] = vi.mocked(ensureCloudRange).mock.calls[0];
    expect([from, to]).toEqual([residual.start_time, residual.end_time]);
    expect(options?.projection?.columns).toEqual(networkScanColumns("/api/network-quality", residual));
    expect(options?.projection?.columns).not.toContain("ttfb");
    expect(options?.projection?.columns).not.toContain("country");
    expect(await res!.json()).toEqual({
      ...answer, by_asn: [{ asn: 13335, avg_rttvar_ms: 0, avg_ploss_pct: 0 }],
    });
  });

  it("falls back to the raw /network scan when summaries can't answer or fail, but not when aborted", async () => {
    const health = (init: RequestInit = {}) => handleCloudAnalyticalRequest(new Request("http://localhost/api/network-health", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["summary"] }), ...init,
    }));
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(networkFromRollup).mockClear().mockResolvedValueOnce(null);
    expect((await health())!.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);

    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(networkFromRollup).mockClear().mockRejectedValueOnce(new Error("truncated bundle"));
    expect((await health())!.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("reading raw Parquet"), expect.any(Error));

    const controller = new AbortController();
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(networkFromRollup).mockClear().mockImplementationOnce(async () => {
      controller.abort();
      throw controller.signal.reason;
    });
    await expect(health({ signal: controller.signal })).rejects.toBeDefined();
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(networkFromRollup).mockClear();
    await health({ body: JSON.stringify({ sections: ["summary"], filter_pop: "IAD" }) });
    expect(networkFromRollup).not.toHaveBeenCalled();
  });

  it("answers unfiltered /origin and /performance sections from summaries before any raw scan, over the scan's range and service", async () => {
    const post = (path: string, body: Record<string, unknown>) => handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify(body),
    }));
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(originFromRollup).mockClear().mockResolvedValueOnce({ served: "origin" } as never);
    const pageSections = ["summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"];
    const origin = await post("/api/origin/aggregates", {
      sections: pageSections, filters: {}, timeseries_metric: "ttfb", bucket_minutes: 60, split_by_leg: false,
    });
    expect(await origin!.json()).toEqual({ served: "origin" });
    const [path, params, source] = vi.mocked(originFromRollup).mock.calls[0];
    expect(path).toBe("/api/origin/aggregates");
    expect(params).toMatchObject({
      sections: pageSections, service_id: "svc-1",
      start_time: "2026-11-05T00:00:00.000Z", end_time: "2026-11-06T00:00:00Z",
    });
    expect(source.cacheScope).toContain("svc-1");

    vi.mocked(performanceFromRollup).mockClear().mockResolvedValueOnce({ served: "performance" } as never);
    const perf = await post("/api/performance/aggregates", {
      sections: ["waterfall"], start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T18:00:00Z",
    });
    expect(await perf!.json()).toEqual({ served: "performance" });
    expect(vi.mocked(performanceFromRollup).mock.calls[0][1])
      .toMatchObject({ start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T18:00:00Z" });
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(performanceFromRollup).mockClear().mockResolvedValueOnce({ served: "rankings" } as never);
    const perfPage = { sections: ["ttl_dist", "waterfall", "top_urls", "top_asns"], sort_by: "p95", filters: {} };
    expect(await (await post("/api/performance/aggregates", perfPage))!.json()).toEqual({ served: "rankings" });
    expect(vi.mocked(performanceFromRollup).mock.calls[0][1]).toMatchObject(perfPage);
    expect(ensureCloudRange).not.toHaveBeenCalled();
  });

  it("answers unfiltered /security sections and threat intel from summaries before any raw scan, masked as the raw scan masks", async () => {
    const prevRole = useSessionRoleStore.getState().role;
    useSessionRoleStore.getState().setRole("analyst");
    try {
      const post = (path: string, body: Record<string, unknown>) => handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify(body),
      }));
      const range = { start_time: "2026-11-05T12:00:00Z", end_time: "2026-11-05T18:00:00Z" };
      vi.mocked(ensureCloudRange).mockClear();
      vi.mocked(securityFromRollup).mockClear().mockResolvedValue({ served: "security" } as never);
      for (const path of ["/api/security/aggregates", "/api/security/bundle"]) {
        const res = await post(path, { sections: ["tls_fingerprints", "ipv6_adoption"], filters: {}, ...range });
        expect(await res!.json()).toEqual({ served: "security" });
      }
      const [path, params, source] = vi.mocked(securityFromRollup).mock.calls[0];
      expect(path).toBe("/api/security/aggregates");
      expect(params).toMatchObject({ sections: ["tls_fingerprints", "ipv6_adoption"], service_id: "svc-1", ...range });
      expect(source.cacheScope).toContain("svc-1");
      expect(ensureCloudRange).not.toHaveBeenCalled();

      vi.mocked(securityFromRollup).mockClear();
      const intel = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/security/threat-intel?start_time=${range.start_time}&end_time=${range.end_time}`,
        { headers: { "x-service-id": "svc-1" } },
      ));
      expect(await intel!.json()).toEqual({ served: "security" });
      expect(vi.mocked(securityFromRollup).mock.calls[0].slice(0, 2))
        .toEqual(["/api/security/threat-intel", { ...range, service_id: "svc-1", mask_ips: false }]);

      vi.mocked(securityFromRollup).mockClear().mockResolvedValue(null);
      await handleCloudAnalyticalRequest(new Request("http://localhost/api/security/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json", "x-mask-ips": "1" },
        body: JSON.stringify({ sections: ["wellknown_bots", "proxies"], ...range }),
      }));
      expect(vi.mocked(securityFromRollup).mock.calls[0][1]).toMatchObject({ mask_ips: true });
      expect(ensureCloudRange).toHaveBeenCalledTimes(1);
      vi.mocked(securityFromRollup).mockClear();
      await post("/api/security/aggregates", { sections: ["proxy_dist"], filters: { pop: { mode: "include", values: ["IAD"] } }, ...range });
      expect(securityFromRollup).not.toHaveBeenCalled();
      expect(ensureCloudRange).toHaveBeenCalledTimes(2);
    } finally {
      vi.mocked(securityFromRollup).mockReset().mockResolvedValue(null);
      useSessionRoleStore.getState().setRole(prevRole);
    }
  });

  it("falls back to the raw /origin and /performance scans when summaries can't answer or fail, but not when aborted", async () => {
    const origin = (init: RequestInit = {}) => handleCloudAnalyticalRequest(new Request("http://localhost/api/origin/aggregates", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ sections: ["ip_health"] }), ...init,
    }));
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(originFromRollup).mockClear().mockResolvedValueOnce(null);
    expect((await origin())!.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);

    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(performanceFromRollup).mockClear().mockRejectedValueOnce(new Error("truncated bundle"));
    const perf = await handleCloudAnalyticalRequest(new Request("http://localhost/api/performance/aggregates", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ sections: ["ttl_dist"] }),
    }));
    expect(perf!.status).toBe(200);
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("reading raw Parquet"), expect.any(Error));

    const controller = new AbortController();
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(originFromRollup).mockClear().mockImplementationOnce(async () => {
      controller.abort();
      throw controller.signal.reason;
    });
    await expect(origin({ signal: controller.signal })).rejects.toBeDefined();
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(originFromRollup).mockClear();
    await origin({ body: JSON.stringify({ sections: ["ip_health"], filters: { pop: { mode: "include", values: ["IAD"] } } }) });
    expect(originFromRollup).not.toHaveBeenCalled();
  });

  it("serves unfiltered /api/insights directly from v3 summaries without downloading raw Parquet", async () => {
    const fakeResponse = {
      insights: [{ id: "error_spikes", title: "Error Spikes", description: "", category: "origin",
        severity: "clean", summary: "No issues", items: [] }],
      window_start: "2026-11-05T00:00:00.000Z",
      window_end: "2026-11-07T00:00:00.000Z",
      baseline_start: "2026-10-29T00:00:00.000Z",
      baseline_end: "2026-11-05T00:00:00.000Z",
      computed_at: "2026-11-06T00:00:00.000Z",
      window_hours: 24,
      baseline_hours: 168,
      window_total_requests: 100,
      rollup: {
        data_from: "2026-10-29T00:00:00.000Z",
        data_through: "2026-11-06T00:00:00.000Z",
        approximate: [],
        lower_bound: [],
      },
      deferred_detectors: ["credential_enumeration", "content_discovery"],
      unsupported_detectors: [],
      unavailable_detectors: [],
    };
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear();
    vi.mocked(insightsFromRollup).mockClear().mockResolvedValueOnce(fakeResponse as never);

    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {} }),
    }));
    expect(res?.status).toBe(200);
    expect(await res!.json()).toEqual(fakeResponse);
    expect(ensureCloudRange).not.toHaveBeenCalled();
    expect(insightsBaselineFromRollup).not.toHaveBeenCalled();

    vi.mocked(insightsFromRollup).mockClear();
    const followUp = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: "2026-11-07T00:00:00Z", detectors: ["credential_enumeration"] }),
    }));
    expect(followUp?.status).toBe(200);
    expect(insightsFromRollup).not.toHaveBeenCalled();
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toEqual({
      columns: insightScanColumns([], ["credential_enumeration"]),
    });
  });

  it("starts cloudActiveLogFieldIds concurrently with /api/log-extents in cloudInsightsRollup", async () => {
    resetCloudMetadataCache();
    let releaseExtents!: (res: Response) => void;
    const extentsGate = new Promise<Response>((resolve) => {
      releaseExtents = resolve;
    });
    const origFetch = globalThis.fetch;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (String(input).includes("/api/log-extents")) {
        return extentsGate;
      }
      return origFetch(input, init);
    }));
    vi.mocked(cloudActiveLogFieldIds).mockClear().mockResolvedValueOnce(new Set(["status", "url"]));
    vi.mocked(insightsFromRollup).mockClear().mockResolvedValueOnce({
      insights: [],
      window_start: "2026-11-05T00:00:00.000Z",
      window_end: "2026-11-06T00:00:00.000Z",
      baseline_start: "2026-10-29T00:00:00.000Z",
      baseline_end: "2026-11-05T00:00:00.000Z",
      computed_at: "2026-11-06T00:00:00.000Z",
      window_hours: 24,
      baseline_hours: 168,
      window_total_requests: 0,
      rollup: { data_from: "2026-10-29T00:00:00.000Z", data_through: "2026-11-06T00:00:00.000Z", approximate: [], lower_bound: [] },
      deferred_detectors: [],
      unsupported_detectors: [],
      unavailable_detectors: [],
    } as never);

    const pending = handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-parallel" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {} }),
    }));

    await new Promise((r) => setTimeout(r, 10));
    expect(cloudActiveLogFieldIds).toHaveBeenCalledTimes(1);

    releaseExtents(Response.json({
      earliest_log_at: "2026-10-20T00:00:00Z",
      latest_log_at: "2026-11-06T00:00:00Z",
    }));
    const res = await pending;
    expect(res?.status).toBe(200);
  });

  it("prewarms the rollup worker before awaiting /api/log-extents and skips /api/log-extents when both bounds are provided", async () => {
    resetCloudMetadataCache();
    const dashboardClient = await import("./dashboard/client");
    const prewarmSpy = vi.spyOn(dashboardClient as { prewarmRollupWorker: () => void }, "prewarmRollupWorker");
    let releaseExtents!: (res: Response) => void;
    const extentsGate = new Promise<Response>((resolve) => {
      releaseExtents = resolve;
    });
    const origFetch = globalThis.fetch;
    let extentsCalls = 0;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const target = String(input);
      if (target.includes("/api/log-extents")) {
        extentsCalls += 1;
        return extentsGate;
      }
      if (target.includes("/api/log-fields/catalog")) {
        return Response.json({ groups: [], fields: [] });
      }
      if (target.includes("/api/services")) {
        return Response.json({ services: [{ service_id: "svc-warm", active_log_field_ids: ["status", "url"] }] });
      }
      return origFetch(input, init);
    }));
    vi.mocked(cloudActiveLogFieldIds).mockClear().mockResolvedValue(new Set(["status", "url"]));
    const fakeRollup = {
      insights: [],
      window_start: "2026-11-05T00:00:00.000Z",
      window_end: "2026-11-06T00:00:00.000Z",
      baseline_start: "2026-10-29T00:00:00.000Z",
      baseline_end: "2026-11-05T00:00:00.000Z",
      computed_at: "2026-11-06T00:00:00.000Z",
      window_hours: 24,
      baseline_hours: 168,
      window_total_requests: 0,
      rollup: { data_from: "2026-10-29T00:00:00.000Z", data_through: "2026-11-06T00:00:00.000Z", approximate: [], lower_bound: [] },
      deferred_detectors: [],
      unsupported_detectors: [],
      unavailable_detectors: [],
    } as never;
    vi.mocked(insightsFromRollup).mockClear().mockResolvedValueOnce(fakeRollup).mockResolvedValueOnce(fakeRollup);

    try {
      const pending = handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-warm" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {} }),
      }));
      await new Promise((r) => setTimeout(r, 10));
      expect(prewarmSpy).toHaveBeenCalledTimes(1);
      expect(extentsCalls).toBe(1);

      releaseExtents(Response.json({
        earliest_log_at: "2026-10-20T00:00:00Z",
        latest_log_at: "2026-11-06T00:00:00Z",
      }));
      expect((await pending)?.status).toBe(200);

      resetCloudMetadataCache();
      extentsCalls = 0;
      const boundedRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-warm" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: "2026-11-06T00:00:00Z",
          earliest_log_at: "2026-10-20T00:00:00Z",
        }),
      }));
      expect(boundedRes?.status).toBe(200);
      expect(extentsCalls).toBe(0);

      // Raw fallback path (summaries return null) must also skip /api/log-extents when both bounds are provided.
      resetCloudMetadataCache();
      extentsCalls = 0;
      vi.mocked(insightsFromRollup).mockClear().mockResolvedValueOnce(null);
      vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce(null);
      const rawBoundedRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-warm" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: "2026-11-06T00:00:00Z",
          earliest_log_at: "2026-10-20T00:00:00Z",
        }),
      }));
      expect(rawBoundedRes?.status).toBe(200);
      expect(extentsCalls).toBe(0);
    } finally {
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
      vi.mocked(insightsFromRollup).mockReset().mockResolvedValue(null);
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
      prewarmSpy.mockRestore();
    }
  });

  it("reads only the Insights window raw when summaries answer its unfiltered baseline", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const iso = (ms: number) => new Date(ms).toISOString();
    const insights = async (headers: Record<string, string> = {}) => {
      vi.mocked(ensureCloudRange).mockClear();
      vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce({
        rollup: mergeRollups([]), dataFromMs: end - 192 * hour, dataThroughMs: end - 25 * hour,
      });
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1", ...headers },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {} }),
      }));
      expect(res?.status).toBe(200);
      return { json: await res!.json() as { rollup?: unknown }, range: vi.mocked(ensureCloudRange).mock.calls };
    };

    const served = await insights();
    expect(served.json.rollup).toMatchObject({ data_from: iso(end - 192 * hour), data_through: iso(end - 25 * hour) });
    expect(served.range).toHaveLength(1);
    expect(served.range[0].slice(0, 2)).toEqual([iso(end - 24 * hour), "2026-11-06T00:00:00Z"]);
    const [body, filters, source] = vi.mocked(insightsBaselineFromRollup).mock.calls[0];
    expect(body).toMatchObject({ window_size_hrs: 24, baseline_hours: 168, clamp_end: "2026-11-06T00:00:00Z" });
    expect(filters).toEqual([]);
    expect(source.cacheScope).toContain("svc-1");

    const prefetch = await insights({ "x-fla-cloud-prefetch": "1" });
    expect(prefetch.range[0][0]).toBe(iso(end - 24 * hour));
    expect(prefetch.range[0][4]?.projection?.maxBytes).toBeGreaterThan(0);
  });

  it("falls back to the raw Insights baseline when summaries can't answer or fail, but not when aborted", async () => {
    const insights = (init: RequestInit = {}) => handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {} }), ...init,
    }));
    const rawStart = new Date(Date.parse("2026-11-06T00:00:00Z") - 192 * 3_600_000).toISOString();
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce(null);
    const unserved = await insights();
    expect(await unserved!.json()).not.toHaveProperty("rollup");
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([start]) => start)).toEqual([rawStart]);

    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear().mockRejectedValueOnce(new Error("truncated bundle"));
    expect((await insights())!.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([start]) => start)).toEqual([rawStart]);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("reading raw Parquet"), expect.any(Error));

    const controller = new AbortController();
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear().mockImplementationOnce(async () => {
      controller.abort();
      throw controller.signal.reason;
    });
    await expect(insights({ signal: controller.signal })).rejects.toBeDefined();
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(insightsBaselineFromRollup).mockClear();
    await insights({ body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168,
      filters: { country: { mode: "include", values: ["US"] } } }) });
    expect(vi.mocked(insightsBaselineFromRollup).mock.calls[0]?.[1]).not.toEqual([]);
  });

  it("short-circuits summary baseline lookup and keeps the selected baseline for UI deferred follow-ups", async () => {
    const end = "2026-11-06T00:00:00Z";
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear();

    const winRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-service-id": "svc-1",
        "x-fla-insights-followup": "1",
      },
      body: JSON.stringify({
        window_size_hrs: 24,
        baseline_hours: 168,
        filters: {},
        end_time: end,
        detectors: ["repeated_patterns", "impossible_distance"],
      }),
    }));
    expect(winRes?.status).toBe(200);
    expect(insightsBaselineFromRollup).not.toHaveBeenCalled();
    expect(vi.mocked(ensureCloudRange).mock.calls[0][0]).toBe(new Date(Date.parse(end) - 24 * 3_600_000).toISOString());
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toMatchObject({
      maxBytes: 16 * 1024 * 1024,
      maxFiles: 256,
    });

    vi.mocked(ensureCloudRange).mockClear();
    const mixedRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-service-id": "svc-1",
        "x-fla-insights-followup": "1",
      },
      body: JSON.stringify({
        window_size_hrs: 24,
        baseline_hours: 168,
        filters: {},
        end_time: end,
        detectors: ["asn_metro_performance", "repeated_patterns"],
      }),
    }));
    expect(mixedRes?.status).toBe(200);
    expect(insightsBaselineFromRollup).toHaveBeenCalledOnce();
    expect(vi.mocked(ensureCloudRange).mock.calls[0][0]).toBe(new Date(Date.parse(end) - 192 * 3_600_000).toISOString());
    expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection).toMatchObject({
      maxBytes: 16 * 1024 * 1024,
      maxFiles: 256,
    });
  });

  it("reads a deferred-detector follow-up raw under its own projection, splitting it by scan over the selected baseline when over budget", async () => {
    const detectors = ["error_spikes", "pop_latency_regression"];
    const followUp = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: "2026-11-06T00:00:00Z", detectors }),
    }));
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear();
    expect((await followUp())?.status).toBe(200);
    const [[start, end, , , options]] = vi.mocked(ensureCloudRange).mock.calls;
    expect([start, end]).toEqual([new Date(Date.parse("2026-11-06T00:00:00Z") - 192 * 3_600_000).toISOString(),
      "2026-11-06T00:00:00Z"]);
    expect(options?.projection?.columns).toEqual(insightScanColumns([], detectors));
    expect(options?.projection?.columns).not.toContain("referer");

    const budget = new CloudBudgetError("over budget", { unit: "bytes", needed: 34 << 20, limit: 16 << 20 });
    vi.mocked(ensureCloudRange).mockClear().mockRejectedValueOnce(budget).mockRejectedValueOnce(budget);
    const split = await (await followUp())!.json() as { baseline_hours: number; unevaluated_detectors: unknown[] };
    expect(split.baseline_hours).toBe(168);
    expect(split.unevaluated_detectors).toEqual([]);
    const from = new Date(Date.parse("2026-11-06T00:00:00Z") - 192 * 3_600_000).toISOString();
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([start]) => start)).toEqual([from, from, from, from]);
  });

  it("reads an IP-detector follow-up's baseline from ins_ip summaries, so only the window loads raw", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const iso = (ms: number) => new Date(ms).toISOString();
    const detectors = ["credential_enumeration", "content_discovery"];
    const followUp = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {}, end_time: iso(end), detectors }),
    }));
    const bits = new Uint8Array(32);
    bits[31] = 128;
    for (const field of ["ip", "url", "status", "sample_prob"] as const) {
      const slot = GENERATED_CLOUD_WIRE_SLOTS[field];
      bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    }
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const residual = INSIGHTS_RESIDUAL.accumulate(end - 192 * hour, end - 24 * hour);
    const bytes = (value: string) => Uint8Array.from(new TextEncoder().encode(value));
    await residual.add(parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(end - 48 * hour)] },
        { name: "ip", type: "STRING", data: [bytes("192.0.2.1")] },
        { name: "url", type: "STRING", data: [bytes("/login")] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "sample_prob", type: "DOUBLE", data: [1] },
        { name: "_fla_source_fields_v1", type: "STRING", data: [bytes(marker)] },
      ],
    }));
    const withIp = residual.finish();
    expect(withIp.present?.has(POSITIVE_STATUS_COVERAGE)).toBe(true);
    expect(withIp.present?.has(UNSAMPLED_INSIGHT_COVERAGE)).toBe(true);
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce({
      rollup: withIp, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    const res = await followUp();
    expect(res?.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([from]) => from)).toEqual([iso(end - 24 * hour)]);
    expect((await res!.json() as { deferred_detectors?: string[] }).deferred_detectors).toEqual([]);

    vi.mocked(ensureCloudRange).mockClear();
    const uncertified = { ...withIp, present: new Set([...withIp.present!].filter((value) => value !== POSITIVE_STATUS_COVERAGE)) };
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce({
      rollup: uncertified, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    expect((await followUp())?.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([from]) => from)).toEqual([iso(end - 192 * hour)]);

    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce({
      rollup: mergeRollups([]), dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    expect((await followUp())?.status).toBe(200);
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([from]) => from)).toEqual([iso(end - 192 * hour)]);
  });

  it.each(["truncated", "legacy", "missing truncation evidence"])(
    "reports low-and-slow as over budget when its %s baseline cannot be merged safely",
    async (kind) => {
      const hour = 3_600_000;
      const end = Date.parse("2026-11-06T00:00:00Z");
      const rollup = mergeRollups([]);
      rollup.present = new Set([
        "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp", UNSAMPLED_INSIGHT_COVERAGE,
      ]);
      if (kind === "legacy") {
        rollup.uncutGroups = new Set(["ins_ip/ip_ls"]);
        rollup.present.delete("ins_source/url");
      }
      if (kind === "truncated") rollup.truncated.add("ins_ip/ip_ls");
      rollup.groups = new Map([["ins_ip", new Map([["ip_ls", new Map()]])]]);
      vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
        rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
      });
      vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (from) => {
        if (Date.parse(from) < end - 24 * hour) {
          throw new CloudBudgetError("raw baseline exceeds budget", {
            unit: "bytes", needed: 30 * 1024 * 1024, limit: 16 * 1024 * 1024,
          });
        }
        return getDuckDBEngine().readContext();
      });
      try {
        const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
          body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
            end_time: new Date(end).toISOString(), detectors: ["low_and_slow"] }),
        }));
        const result = await response!.json();
        expect(result.unevaluated_detectors).toEqual([{
          id: "low_and_slow", reason: "scan_budget", unit: "bytes",
          needed: 30 * 1024 * 1024, limit: 16 * 1024 * 1024,
        }]);
      } finally {
        vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      }
    },
  );

  it("uses an uncut empty low-and-slow baseline without scanning raw history", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const rollup = mergeRollups([]);
    rollup.uncutGroups = new Set(["ins_ip/ip_ls"]);
    rollup.present = new Set([
      "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp", UNSAMPLED_INSIGHT_COVERAGE,
    ]);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (from) => {
      if (Date.parse(from) < end - 24 * hour) {
        throw new CloudBudgetError("raw baseline exceeds budget", {
          unit: "bytes", needed: 30 * 1024 * 1024, limit: 16 * 1024 * 1024,
        });
      }
      return getDuckDBEngine().readContext();
    });
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: new Date(end).toISOString(), detectors: ["low_and_slow"] }),
      }));
      const result = await response!.json();
      expect(result.unevaluated_detectors ?? []).toEqual([]);
      expect(vi.mocked(ensureCloudRange).mock.calls.map(([from]) => from))
        .toEqual([new Date(end - 24 * hour).toISOString()]);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it.each(["disjoint", "overlap-fits", "overlap-exact-budget", "overlap-over-budget", "overlap-aggregate-over-budget",
    "window-only-over-budget", "overlap-file-budget",
    "overlap-sampled", "multi-fits", "multi-over-budget",
    "split-fits", "split-partial-next", "split-over-budget", "split-over-budget-next", "headerless-fingerprint-split"])(
    "handles %s low-and-slow window and baseline IPs within the budget",
    async (scenario) => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const headerless = scenario === "headerless-fingerprint-split";
    const split = scenario.startsWith("split-") || headerless;
    const multi = split || scenario.startsWith("multi-");
    const overBudget = scenario.includes("over-budget");
    const next = scenario.endsWith("-next");
    const rollup = mergeRollups([]);
    rollup.uncutGroups = new Set(["ins_ip/ip_ls"]);
    rollup.present = new Set([
      "ins_ip/ip_ls", "ins_source/ip", "ins_source/url", "ins_source/timestamp", UNSAMPLED_INSIGHT_COVERAGE,
    ]);
    rollup.groups = new Map([["ins_ip", new Map([["ip_ls", new Map([
      ["192.0.2.1", { ...emptyAgg(), requests: 3 }],
    ])]])]]);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValue({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    const bits = new Uint8Array(32);
    bits[31] = 128;
    for (const field of ["timestamp", "ip", "url", "oretries", "ja4"] as const) {
      const slot = GENERATED_CLOUD_WIRE_SLOTS[field];
      bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    }
    if (scenario === "overlap-sampled") {
      const slot = GENERATED_CLOUD_WIRE_SLOTS.sample_prob;
      bits[Math.floor(slot / 8)] |= 1 << (slot % 8);
    }
    const marker = `${[...bits].map((byte) => byte.toString(16).padStart(2, "0")).join("")}:`;
    const engine = getDuckDBEngine();
    let rawHistory = false;
    const read = {
      ...engine.readContext(),
      getPresentColumns: async () => new Set(["timestamp", "ip", "url", "oretries"]),
      executeSql: async (sql: string) => {
        if (sql.includes("GROUPING SETS")) return [
          {
            summary_row: 1, marker: null, is_window: null,
            observed_requests: 6, requests: 6, baseline_observed_requests: rawHistory ? 3 : 0,
            baseline_requests: rawHistory ? 3 : 0, first_ms: rawHistory ? end - 48 * hour : null,
            window_min_sample_prob: scenario === "overlap-sampled" ? 0.5 : 1,
          },
          {
            summary_row: 0, marker, is_window: true,
            null_probs: scenario === "overlap-sampled" ? 0 : 6,
            non_null_probs: scenario === "overlap-sampled" ? 6 : 0, invalid_probs: 0, invalid_statuses: 0,
            invalid_ja3: 0, valid_ja3: 0, valid_ja4: 0, filtered_count: 0,
          },
          ...(rawHistory ? [{
            summary_row: 0, marker, is_window: false,
            null_probs: 3, non_null_probs: 0, invalid_probs: 0, invalid_statuses: 0,
            invalid_ja3: 0, valid_ja3: 0, valid_ja4: 0, filtered_count: 0,
          }] : []),
        ];
        if (sql.includes("AS observed_requests")) return [{
          observed_requests: 6, requests: 6, baseline_observed_requests: rawHistory ? 3 : 0,
          baseline_requests: rawHistory ? 3 : 0, first_ms: rawHistory ? end - 48 * hour : null,
          window_min_sample_prob: scenario === "overlap-sampled" ? 0.5 : 1,
        }];
        if (sql.includes("GROUP BY 1, 2 LIMIT 257")) return [{
          marker, is_window: true, null_probs: scenario === "overlap-sampled" ? 0 : 6,
          non_null_probs: scenario === "overlap-sampled" ? 6 : 0, invalid_probs: 0, invalid_statuses: 0,
        }, ...(rawHistory ? [{
          marker, is_window: false, null_probs: 3, non_null_probs: 0, invalid_probs: 0, invalid_statuses: 0,
        }] : [])];
        if (sql.includes("AS ls_hits")) return [{
          ip: scenario === "disjoint" ? "192.0.2.2" : "192.0.2.1",
          ls_hits: rawHistory ? 9 : 6, ls_distinct: 3, ls_min_sec: end / 1000 - 2000, ls_max_sec: end / 1000 - 1000,
        }];
        if (sql.includes("AS oret_w_cnt")) return rawHistory ? [] : [{
          url: "/retry", oret_w_cnt: 6, oret_w_avg: 2, oret_w_max: 3,
        }];
        return [];
      },
    } as DuckDBReadContext;
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["timestamp", "ip", "url", "oretries", "ja4"]));
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (from, _to, _signal, _datasets, options) => {
      rawHistory = Date.parse(from) < end - 24 * hour;
      const columns = options?.projection?.columns ?? [];
      const originScan = columns.includes("oretries");
      if (rawHistory && scenario === "overlap-file-budget") {
        throw new CloudBudgetError("too many files", { unit: "files", needed: 400, limit: 300 });
      }
      if (split && originScan && columns.includes("ip")) {
        throw new CloudBudgetError("combined scan exceeds budget", {
          unit: "bytes", needed: 30 * 1024 * 1024, limit: 16 * 1024 * 1024,
        });
      }
      const needed = rawHistory ? (split ? (headerless ? 13 : scenario === "split-fits" ? 11
        : scenario === "split-partial-next" ? (columns.includes("tcp_rtt") ? 5 : 7) : 12)
        : scenario === "overlap-fits" || scenario === "multi-fits" ? 8
          : scenario === "overlap-exact-budget" ? 15
          : scenario === "overlap-aggregate-over-budget" || scenario === "window-only-over-budget" ? 16 : 30)
        : originScan && split ? 4 : 1;
      if (rawHistory && (options?.projection?.maxBytes ?? 1024 * 1024 * 1024) < needed * 1024 * 1024) {
        throw new CloudBudgetError("raw baseline exceeds budget", {
          unit: "bytes", needed: needed * 1024 * 1024, limit: options?.projection?.maxBytes ?? 16 * 1024 * 1024,
        });
      }
      options?.projection?.onMeasured?.(needed * 1024 * 1024);
      return read;
    });
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1",
          ...(headerless ? {} : scenario === "window-only-over-budget" ? { "x-fla-insights-window-only": "1" }
            : { "x-fla-insights-followup": "1" }) },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: new Date(end).toISOString(),
          detectors: headerless ? ["botnet_grouping", "origin_retries"]
            : multi ? ["low_and_slow", "origin_retries", ...(next ? ["asn_metro_performance"] : [])] : ["low_and_slow"] }),
      }));
      const result = await response!.json();
      if (headerless) {
        expect(result.insights.find((card: { id: string }) => card.id === "origin_retries"))
          .toMatchObject({ severity: "warning", items: [{ label: "/retry", current_val: 2 }] });
        expect(result.unevaluated_detectors).toContainEqual({
          id: "botnet_grouping", reason: "scan_budget", unit: "bytes",
          needed: 13 * 1024 * 1024, limit: 12 * 1024 * 1024,
        });
        expect(vi.mocked(ensureCloudRange).mock.calls.at(-1)?.[4]?.projection?.maxBytes).toBe(12 * 1024 * 1024);
        return;
      }
      const low = result.insights.find((card: { id: string }) => card.id === "low_and_slow");
      if (scenario === "overlap-sampled") {
        expect(result.unevaluated_detectors).toEqual([{ id: "low_and_slow", reason: "sampling" }]);
        expect(low).toMatchObject({ placeholder: false, items: [] });
      } else if (scenario === "overlap-file-budget") {
        expect(result.unevaluated_detectors).toEqual([{
          id: "low_and_slow", reason: "scan_budget", unit: "files", needed: 400, limit: 300,
        }]);
        expect(low).toMatchObject({ placeholder: false, items: [] });

        // Multiple 192h raw-only detectors sharing the over-limit file count short-circuit after the first unit === "files" failure.
        vi.mocked(ensureCloudRange).mockClear();
        const batchRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
          method: "POST",
          headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
          body: JSON.stringify({
            window_size_hrs: 24,
            baseline_hours: 168,
            filters: {},
            end_time: new Date(end).toISOString(),
            detectors: ["orphaned_deep_crawl", "session_harvesting", "connection_abuse"],
          }),
        }));
        const batchJson = await batchRes!.json();
        expect(batchJson.unevaluated_detectors).toHaveLength(3);
        expect(batchJson.unevaluated_detectors).toEqual(expect.arrayContaining([
          { id: "orphaned_deep_crawl", reason: "scan_budget", unit: "files", needed: 400, limit: 300 },
          { id: "session_harvesting", reason: "scan_budget", unit: "files", needed: 400, limit: 300 },
          { id: "connection_abuse", reason: "scan_budget", unit: "files", needed: 400, limit: 300 },
        ]));
        expect(vi.mocked(ensureCloudRange)).toHaveBeenCalledTimes(1);
      } else if (overBudget) {
        expect(result.unevaluated_detectors).toEqual([{
          id: "low_and_slow", reason: "scan_budget", unit: "bytes",
          needed: (split ? 12 : scenario === "overlap-aggregate-over-budget" || scenario === "window-only-over-budget" ? 16 : 30) * 1024 * 1024,
          limit: (split ? 11 : 15) * 1024 * 1024,
        }, ...(next ? [{
          id: "asn_metro_performance", reason: "scan_budget", unit: "bytes",
          needed: 12 * 1024 * 1024, limit: 11 * 1024 * 1024,
        }] : [])]);
        expect(low).toMatchObject({ id: "low_and_slow", placeholder: false, items: [] });
      } else {
        expect(low).toMatchObject({
          id: "low_and_slow", severity: "warning", items: [{ label: "192.0.2.xxx", current_val: 3 }],
        });
        expect(result.unevaluated_detectors ?? []).toEqual(scenario === "split-partial-next" ? [{
          id: "asn_metro_performance", reason: "scan_budget", unit: "bytes",
          needed: 5 * 1024 * 1024, limit: 4 * 1024 * 1024,
        }] : []);
      }
      if (multi) {
        expect(result.insights.find((card: { id: string }) => card.id === "origin_retries"))
          .toMatchObject({ severity: "warning", items: [{ label: "/retry", current_val: 2 }] });
      }
      const calls = vi.mocked(ensureCloudRange).mock.calls;
      const rawCalls = calls.filter(([from]) => Date.parse(from) < end - 24 * hour);
      expect(rawCalls).toHaveLength(
        scenario === "disjoint" || scenario === "overlap-sampled" ? 0 : next ? 3 : 1,
      );
      if (split) {
        const lowRaw = rawCalls.filter(([, , , , options]) => options?.projection?.columns.includes("ip"));
        expect(lowRaw.at(-1)?.[4]?.projection?.maxBytes).toBe(11 * 1024 * 1024);
        if (next) {
          expect(rawCalls.at(-1)?.[4]?.projection?.maxBytes)
            .toBe((scenario === "split-partial-next" ? 4 : 11) * 1024 * 1024);
        }
        if (scenario === "multi-fits") {
          expect(rawCalls[0][4]?.projection?.columns).not.toContain("oretries");
        }
      }
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
    }
    },
  );

  it.each([
    ["botnet_grouping", true], ["botnet_grouping", false],
    ["residential_fingerprint_dispersion", true], ["residential_fingerprint_dispersion", false],
  ] as const)(
    "loads a bounded raw baseline for %s (follow-up header: %s)", async (detector, followUpHeader) => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const iso = (ms: number) => new Date(ms).toISOString();
    const rollup = mergeRollups([]);
    rollup.present = new Set([
      "ins_ip/rfd_ja3", "ins_source/ja3", "ins_source/ip", "ins_source/asn",
      "ins_source/p_type", "ins_source/timestamp",
    ]);
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["ja4", "ja3", "ip", "asn", "p_type", "timestamp"]));
    const followUp = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1",
        ...(followUpHeader ? { "x-fla-insights-followup": "1" } : {}) },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: iso(end), detectors: [detector] }),
    }));
    try {
      vi.mocked(ensureCloudRange).mockClear();
      vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
        rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
      });
      expect((await followUp())?.status).toBe(200);
      expect(vi.mocked(ensureCloudRange).mock.calls[0][0]).toBe(iso(end - 192 * hour));

      rollup.present.add("ins_ip/rfd_ja4");
      rollup.present.add("ins_source/ja4");
      rollup.present.add("all_fields_ip/ja4");
      vi.mocked(ensureCloudRange).mockClear();
      vi.mocked(insightsBaselineFromRollup).mockResolvedValueOnce({
        rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
      });
      expect((await followUp())?.status).toBe(200);
      expect(vi.mocked(ensureCloudRange).mock.calls[0][0]).toBe(iso(end - 192 * hour));
      expect(vi.mocked(ensureCloudRange).mock.calls[0][4]?.projection?.maxBytes).toBe(16 * 1024 * 1024);
    } finally {
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
    }
  });

  it("uses baseline summary coverage for formerly deferred detectors instead of scanning the baseline raw", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const rollup = mergeRollups([]);
    rollup.present = new Set(["ins_lat/asn_metro", "ins_source/asn", "ins_source/metro", "ins_source/tcp_rtt", "ins_source/country"]);
    rollup.groups = new Map([["ins_lat", new Map([["asn_metro", new Map()]])]]);
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValueOnce({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    vi.mocked(ensureCloudRange).mockClear().mockImplementationOnce(async (from) => {
      if (Date.parse(from) < end - 24 * hour) {
        throw new CloudBudgetError("raw baseline exceeds budget", {
          unit: "bytes", needed: 288 * 1024 * 1024, limit: 16 * 1024 * 1024,
        });
      }
      return getDuckDBEngine().readContext();
    });
    const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST",
      headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: new Date(end).toISOString(), detectors: ["asn_metro_performance"] }),
    }));
    expect(response?.status).toBe(200);
    const json = await response!.json();
    expect(json.deferred_detectors).toEqual([]);
    expect(vi.mocked(ensureCloudRange).mock.calls.map(([from]) => from))
      .toEqual([new Date(end - 24 * hour).toISOString()]);
  });

  it("reuses the baseline loaded during prepareInsightsScan when insightsFollowUpOverBudget splits an over-budget follow-up", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const rollup = mergeRollups([]);
    rollup.present = new Set(["ins_lat/asn_metro", "ins_source/asn", "ins_source/metro", "ins_source/tcp_rtt", "ins_source/country"]);
    rollup.groups = new Map([["ins_lat", new Map([["asn_metro", new Map()]])]]);
    vi.mocked(insightsBaselineFromRollup).mockClear().mockResolvedValue({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    vi.mocked(ensureCloudRange).mockClear()
      .mockRejectedValueOnce(new CloudBudgetError("initial batch exceeds budget", {
        unit: "bytes", needed: 32 * 1024 * 1024, limit: 16 * 1024 * 1024,
      }))
      .mockImplementation(async () => getDuckDBEngine().readContext());
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: new Date(end).toISOString(),
          detectors: ["asn_metro_performance", "origin_retries"],
        }),
      }));
      expect(response?.status).toBe(200);
      expect(insightsBaselineFromRollup).toHaveBeenCalledTimes(1);
    } finally {
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("splits window-only follow-ups by scan so an expensive fingerprint scan does not block URL detectors", async () => {
    const mib = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      if (options?.projection?.columns.includes("ja4")) {
        throw new CloudBudgetError("fingerprint scan exceeds budget", { unit: "bytes", needed: 30 * mib, limit: 16 * mib });
      }
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["timestamp", "url", "oretries", "ja4", "ip", "ua"]));
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors: ["origin_retries", "repeated_patterns_fp"] }),
      }));
      const json = await response!.json();
      expect(json.insights.find((card: { id: string }) => card.id === "origin_retries").not_evaluated).toBeUndefined();
      expect(json.unevaluated_detectors).toEqual([{
        id: "repeated_patterns_fp", reason: "scan_budget", unit: "bytes", needed: 30 * mib, limit: 16 * mib,
      }]);
      expect(vi.mocked(ensureCloudRange).mock.calls.every(([from]) => from === "2026-11-05T00:00:00.000Z")).toBe(true);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("reports each split scan's own requirement even when no detector fits", async () => {
    const mib = 1024 * 1024;
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      const columns = options?.projection?.columns ?? [];
      const needed = columns.includes("url") && columns.includes("tcp_rtt") ? 288 : columns.includes("url") ? 30 : 20;
      throw new CloudBudgetError("scan exceeds budget", { unit: "bytes", needed: needed * mib, limit: 16 * mib });
    });
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors: ["low_and_slow", "asn_metro_performance"] }),
      }));
      const json = await response!.json();
      expect(json.unevaluated_detectors).toEqual(expect.arrayContaining([
        { id: "low_and_slow", reason: "scan_budget", unit: "bytes", needed: 30 * mib, limit: 16 * mib },
        { id: "asn_metro_performance", reason: "scan_budget", unit: "bytes", needed: 20 * mib, limit: 16 * mib },
      ]));
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("retries a follow-up's window without the wider columns when they exceed the budget", async () => {
    const detectors = ["credential_enumeration"];
    vi.mocked(ensureCloudRange).mockClear()
      .mockRejectedValueOnce(new CloudBudgetError("over", { unit: "bytes", needed: 90 << 20, limit: 64 << 20 }));
    const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: "2026-11-06T00:00:00Z", detectors }),
    }));
    expect(res?.status).toBe(200);
    const calls = vi.mocked(ensureCloudRange).mock.calls;
    expect(calls).toHaveLength(2);
    expect(calls[0][4]?.projection?.wider).toBeDefined();
    expect(calls[1][0]).toBe(calls[0][0]);
    expect(calls[1][4]?.projection).toEqual({
      columns: insightScanColumns([], detectors),
    });
  });

  it("coalesces window-only scans and isolates raw-only detectors so summary-backed siblings do not hit 192h raw scans", async () => {
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const mib = 1024 * 1024;
    const rollup = mergeRollups([]);
    rollup.present = new Set([
      "ins_ip/ip", "ins_ip/ip_win", "ins_url/url", "urls/url", "ins_lat/metro_dr",
      "ins_source/url", "ins_source/ip", "ins_source/status", "ins_source/metro",
      "ins_source/delivery_rate", "ins_source/timestamp",
      POSITIVE_STATUS_COVERAGE, UNSAMPLED_INSIGHT_COVERAGE,
    ]);
    rollup.groups = new Map([
      ["ins_ip", new Map([["ip", new Map()], ["ip_win", new Map()]])],
      ["ins_url", new Map([["url", new Map()]])],
      ["urls", new Map([["url", new Map()]])],
      ["ins_lat", new Map([["metro_dr", new Map()]])],
    ]);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValue({
      rollup, dataFromMs: end - 192 * hour, dataThroughMs: end - 24 * hour,
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set([
      "timestamp", "ip", "url", "status", "oretries", "ua", "ja4", "req_header_bytes",
      "resp_bytes", "resp_header_content_encoding", "server_region", "elapsed", "metro", "delivery_rate",
    ]));
    const recordedCalls: Array<{ isRawHistory: boolean; columns: readonly string[]; maxFiles?: number }> = [];
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (from, _to, _signal, _datasets, options) => {
      const isRawHistory = Date.parse(from) < end - 24 * hour;
      const columns = options?.projection?.columns ?? [];
      recordedCalls.push({ isRawHistory, columns, maxFiles: options?.projection?.maxFiles });
      // Initial combined batch hits budget (like real Cloud > 16 MiB)
      if (isRawHistory && columns.includes("oretries") && columns.includes("req_header_bytes")) {
        throw new CloudBudgetError("combined exceeds budget", { unit: "bytes", needed: 48 * mib, limit: 16 * mib });
      }
      options?.projection?.onMeasured?.(2 * mib);
      return getDuckDBEngine().readContext();
    });
    try {
      const response = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: new Date(end).toISOString(),
          detectors: [
            "origin_retries", "repeated_patterns", "repeated_patterns_fp",
            "credential_enumeration", "content_discovery", "new_probe_urls", "metro_delivery_degradation",
            "request_size_anomaly", "payload_compression_regression", "region_latency",
          ],
        }),
      }));
      expect(response?.status).toBe(200);
      const result = await response!.json() as { unevaluated_detectors?: unknown[]; insights: Array<{ id: string }> };
      expect(result.unevaluated_detectors ?? []).toEqual([]);

      // Combined window-only scan runs 1 ensureCloudRange for all 3 windowOnly detectors instead of 3 separate scans.
      const windowOnlyCombined = recordedCalls.filter(
        (c) => !c.isRawHistory && c.columns.includes("oretries") && c.columns.includes("ja4"),
      );
      expect(windowOnlyCombined).toHaveLength(1);

      // Summary-backed detectors (credential_enumeration, content_discovery, new_probe_urls, metro_delivery_degradation)
      // must NOT trigger 192h raw history scans (only the 3 raw_only detectors scan 192h).
      const rawHistoryCalls = recordedCalls.filter(
        (c) => c.isRawHistory && !(c.columns.includes("oretries") && c.columns.includes("req_header_bytes")),
      );
      expect(rawHistoryCalls.length).toBeGreaterThan(0);
      for (const call of rawHistoryCalls) {
        expect(call.columns).not.toContain("metro");
        expect(call.columns).not.toContain("delivery_rate");
        expect(call.maxFiles).toBe(256);
      }
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
    }
  });

  it("marks follow-up detectors not evaluated, rather than failing the page, when even their window exceeds the budget", async () => {
    const detectors = ["credential_enumeration", "content_discovery"];
    const followUp = () => handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
      method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
      body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
        end_time: "2026-11-06T00:00:00Z", detectors }),
    }));
    const detail = { unit: "bytes" as const, needed: 90 << 20, limit: 64 << 20 };
    vi.mocked(ensureCloudRange).mockClear().mockRejectedValue(new CloudBudgetError("over", detail));
    try {
      const res = await followUp();
      expect(res?.status).toBe(200);
      const json = await res!.json() as {
        insights: { id: string; severity: string; summary: string; placeholder?: boolean; not_evaluated?: unknown }[];
        unevaluated_detectors: unknown[];
        window_end: string;
      };
      expect(json.window_end).toBe("2026-11-06T00:00:00.000Z");
      expect(json.insights.map((card) => card.id)).toEqual(detectors);
      for (const card of json.insights) {
        expect(card).toMatchObject({ severity: "info", placeholder: false,
          not_evaluated: { reason: "scan_budget", ...detail } });
        expect(card.summary).toMatch(/^Not evaluated: .*90\.0 MiB.*64\.0 MiB/);
      }
      expect(json.unevaluated_detectors).toEqual(detectors.map((id) => ({ id, reason: "scan_budget", ...detail })));
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }

    vi.mocked(ensureCloudRange).mockClear().mockRejectedValueOnce(new Error("listing failed"));
    await expect(followUp()).rejects.toThrow("listing failed");
    vi.mocked(ensureCloudRange).mockClear().mockRejectedValue(new CloudBudgetError("over", detail));
    try {
      const full = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST", headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: { country: { mode: "include", values: ["US"] } } }),
      }));
      expect(full?.status).toBe(413);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("evaluates window-only follow-up detectors over the window alone when the baseline range exceeds the budget", async () => {
    const detectors = ["tail_latency", "crawler_disparity"];
    const hour = 3_600_000;
    const end = Date.parse("2026-11-06T00:00:00Z");
    const windowStartIso = new Date(end - 24 * hour).toISOString();
    const detail = { unit: "bytes" as const, needed: 90 << 20, limit: 64 << 20 };
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (from) => {
      if (from !== windowStartIso) throw new CloudBudgetError("over", detail);
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValueOnce(
      new Set(["timestamp", "url", "status", "elapsed", "ua", "referer", "ip", "resp_bytes"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: "2026-11-06T00:00:00Z",
          detectors,
        }),
      }));
      expect(res?.status).toBe(200);
      const json = await res!.json() as {
        insights: { id: string; severity: string; not_evaluated?: unknown }[];
        unevaluated_detectors: { id: string; reason: string }[];
      };
      expect(json.insights.map((c) => c.id)).toEqual(["tail_latency", "crawler_disparity"]);
      const tail = json.insights.find((c) => c.id === "tail_latency")!;
      const crawler = json.insights.find((c) => c.id === "crawler_disparity")!;
      expect(tail.not_evaluated).toBeUndefined();
      expect(crawler.not_evaluated).toEqual({ reason: "scan_budget", ...detail });
      expect(json.unevaluated_detectors).toEqual([{ id: "crawler_disparity", reason: "scan_budget", ...detail }]);
      expect(vi.mocked(ensureCloudRange).mock.calls.some(([from]) => from === windowStartIso)).toBe(true);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("splits an over-budget follow-up by scan so one heavy scan does not leave the others unevaluated", async () => {
    const detectors = ["low_and_slow", "crawler_disparity", "stale_browser_version"];
    const detail = { unit: "bytes" as const, needed: 34 << 20, limit: 16 << 20 };
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      if (options?.projection?.columns.includes("url")) throw new CloudBudgetError("over", detail);
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "url", "ua", "referer", "ip", "resp_bytes"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors }),
      }));
      expect(res?.status).toBe(200);
      const json = await res!.json() as {
        baseline_hours: number;
        insights: { id: string; not_evaluated?: unknown }[];
        unevaluated_detectors: unknown[];
      };
      expect(json.insights.map((card) => card.id).sort()).toEqual([...detectors].sort());
      const card = (id: string) => json.insights.find((c) => c.id === id)!;
      expect(card("crawler_disparity").not_evaluated).toBeUndefined();
      expect(card("stale_browser_version").not_evaluated).toBeUndefined();
      expect(card("low_and_slow").not_evaluated).toEqual({ reason: "scan_budget", ...detail });
      expect(json.unevaluated_detectors).toEqual([{ id: "low_and_slow", reason: "scan_budget", ...detail }]);
      expect(json.baseline_hours).toBe(168);
      const projections = vi.mocked(ensureCloudRange).mock.calls.map(([, , , , options]) => options?.projection);
      expect(projections.some((projection) =>
        projection?.maxBytes === 16 * 1024 * 1024 &&
        projection.columns.includes("referer") && !projection.columns.includes("url"))).toBe(true);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("splits follow-up detectors or marks them unevaluated when DuckDB hits OOM during execution", async () => {
    const detectors = ["low_and_slow", "crawler_disparity"];
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      const cols = options?.projection?.columns ?? [];
      if (cols.includes("url")) {
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["timestamp", "ts_ms", "url", "ua", "referer", "ip", "resp_bytes"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => {
            throw new Error("Out of Memory Error: failed to allocate data of size 4.0 KiB (244.1 MiB/244.1 MiB used)");
          },
        } as unknown as DuckDBReadContext;
      }
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "url", "ua", "referer", "ip", "resp_bytes"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({
          window_size_hrs: 24,
          baseline_hours: 168,
          filters: {},
          end_time: "2026-11-06T00:00:00Z",
          detectors,
        }),
      }));
      expect(res?.status).toBe(200);
      const json = await res!.json() as {
        insights: { id: string; not_evaluated?: { reason: string } }[];
        unevaluated_detectors: { id: string; reason: string }[];
      };
      expect(json.insights.map((c) => c.id).sort()).toEqual([...detectors].sort());
      expect(json.insights.find((c) => c.id === "crawler_disparity")?.not_evaluated).toBeUndefined();
      expect(json.insights.find((c) => c.id === "low_and_slow")?.not_evaluated).toMatchObject({ reason: "scan_budget" });
      expect(json.unevaluated_detectors).toEqual([expect.objectContaining({ id: "low_and_slow", reason: "scan_budget" })]);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("shares one follow-up budget across the split scans, so the split never reads more than a single follow-up may", async () => {
    const detectors = ["low_and_slow", "stale_browser_version", "crawler_disparity"];
    const mib = 1024 * 1024;
    const budgets: number[] = [];
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      const projection = options?.projection;
      const limit = projection?.maxBytes ?? 64 * mib;
      const needed = projection?.columns.includes("url") ? 34 * mib : 10 * mib;
      budgets.push(limit);
      if (needed > limit) throw new CloudBudgetError("over", { unit: "bytes", needed, limit });
      projection?.onMeasured?.(needed);
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "url", "ua", "referer", "ip", "resp_bytes"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors }),
      }));
      expect(res?.status).toBe(200);
      const json = await res!.json() as {
        insights: { id: string; not_evaluated?: unknown }[];
        unevaluated_detectors: unknown[];
      };
      const card = (id: string) => json.insights.find((c) => c.id === id)!;
      expect(card("stale_browser_version").not_evaluated).toBeUndefined();
      expect(card("low_and_slow").not_evaluated).toEqual(
        { reason: "scan_budget", unit: "bytes", needed: 34 * mib, limit: 16 * mib });
      expect(card("crawler_disparity").not_evaluated).toEqual(
        { reason: "scan_budget", unit: "bytes", needed: 10 * mib, limit: 6 * mib });
      expect(budgets.at(-1)).toBe(6 * mib);
      expect(Math.max(...budgets)).toBe(16 * mib);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("stops splitting once the shared follow-up budget is spent", async () => {
    const detectors = ["stale_browser_version", "crawler_disparity", "asn_metro_performance"];
    const mib = 1024 * 1024;
    let splitScans = 0;
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      const projection = options?.projection;
      const limit = projection?.maxBytes ?? 64 * mib;
      const combined = Boolean(projection?.columns.includes("ua") && projection.columns.includes("asn"));
      if (!combined) splitScans += 1;
      const needed = combined ? 40 * mib : 16 * mib;
      if (needed > limit) throw new CloudBudgetError("over", { unit: "bytes", needed, limit });
      projection?.onMeasured?.(needed);
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "ua", "referer", "ip", "resp_bytes", "asn", "metro", "tcp_rtt", "country"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors }),
      }));
      const json = await res!.json() as { insights: { id: string; not_evaluated?: unknown }[] };
      const evaluated = json.insights.filter((c) => c.not_evaluated === undefined).map((c) => c.id);
      expect(evaluated).toHaveLength(1);
      expect(splitScans).toBe(1);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("pre-splits mixed windowOnly+baseline follow-ups without an un-chunked initial scan", async () => {
    const detectors = ["origin_retries", "residential_fingerprint_dispersion"];
    const calls: string[][] = [];
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      calls.push([...(options?.projection?.columns ?? [])]);
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "url", "oretries", "ip", "asn", "p_type", "ja4"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({
          window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors,
        }),
      }));
      expect(res?.status).toBe(200);
      expect(calls).toHaveLength(2);
      expect(calls[0]).toContain("oretries");
      expect(calls[0]).not.toContain("ja4");
      expect(calls[1]).toContain("ja4");
      expect(calls[1]).not.toContain("oretries");
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("sub-splits multi-detector rawChunks by ascending column count and prunes CloudBudgetError column supersets", async () => {
    const detectors = ["new_probe_urls", "payload_compression_regression", "content_discovery", "connection_abuse", "request_size_anomaly"];
    const mib = 1024 * 1024;
    const scannedColumnSets: string[][] = [];
    vi.mocked(ensureCloudRange).mockClear().mockImplementation(async (_from, _to, _signal, _datasets, options) => {
      const cols = [...(options?.projection?.columns ?? [])];
      scannedColumnSets.push(cols);
      if (cols.includes("url") || cols.includes("req_header_bytes")) {
        throw new CloudBudgetError("over", { unit: "bytes", needed: 30 * mib, limit: 16 * mib });
      }
      return getDuckDBEngine().readContext();
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(
      new Set(["timestamp", "url", "status", "resp_bytes", "resp_header_content_encoding", "ip", "conn_requests", "req_header_bytes", "req_bytes"]),
    );
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1", "x-fla-insights-followup": "1" },
        body: JSON.stringify({
          window_size_hrs: 24, baseline_hours: 168, filters: {},
          end_time: "2026-11-06T00:00:00Z", detectors,
        }),
      }));
      expect(res?.status).toBe(200);
      const json = await res!.json() as { insights: { id: string; not_evaluated?: unknown }[] };
      const card = (id: string) => json.insights.find((c) => c.id === id)!;
      expect(card("connection_abuse").not_evaluated).toBeUndefined();
      expect(card("request_size_anomaly").not_evaluated).toMatchObject({ reason: "scan_budget" });
      expect(card("new_probe_urls").not_evaluated).toMatchObject({ reason: "scan_budget" });
      expect(card("content_discovery").not_evaluated).toMatchObject({ reason: "scan_budget" });
      const contentDiscoveryProbes = scannedColumnSets.filter(
        (cols) => cols.includes("ip") && cols.includes("url") && cols.includes("status") && !cols.includes("resp_bytes"),
      );
      expect(contentDiscoveryProbes).toHaveLength(0);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
    }
  });

  it("loads /origin, /fastly-value, /assets-shield and /performance scans as their routes' column projections", async () => {
    const options = async (path: string, body?: Record<string, unknown>) => {
      vi.mocked(ensureCloudRange).mockClear();
      const res = await handleCloudAnalyticalRequest(new Request(`http://localhost${path}`, body ? {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
      } : {}));
      expect(res).not.toBeNull();
      return vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection;
    };
    const filters = { host: { mode: "include", values: ["example.com"] } };
    const summaryColumns = ORIGIN_SCAN_COLUMNS.aggregates.filter((c) => !["edge", "url", "pop", "oip"].includes(c));
    expect(await options("/api/origin/aggregates", { filters, sections: ["summary"] }))
      .toEqual({ columns: [...summaryColumns, "host"], filters: [{ field: "host", mode: "include", values: ["example.com"] }] });
    expect(await options("/api/origin/aggregates", { sections: ["slow_urls"] }))
      .toEqual({ columns: ["timestamp", "ts_ms", "_fla_source_fields_v1", "ottfb", "ttfb", "cache", "url"] });
    const team = { team: { mode: "include", values: ["a"] } };
    const overview = await options("/api/value/summary", { sections: ["overview"], custom_filters: team });
    expect(overview?.columns).toEqual(expect.arrayContaining(["cache", "elapsed", "resp_bytes", "team"]));
    expect(overview?.columns).not.toContain("url");
    expect(await options("/api/value/summary", { custom_filters: team }))
      .toEqual({ columns: [...VALUE_SCAN_COLUMNS, "team"], filters: [{ field: "team", mode: "include", values: ["a"] }] });
    expect(await options("/api/assets/aggregates", { filters: [{ column: "host", operator: "=", value: "a" }] }))
      .toEqual({ columns: [...ASSETS_SCAN_COLUMNS, "host"] });
    expect(await options("/api/origin/aggregates", { filters: [filters] })).toBeUndefined();
    expect(await options("/api/value/summary", { filters: "host" })).toBeUndefined();
    expect(await options("/api/assets/aggregates", { filters: 5 })).toBeUndefined();
    const summaryAssets = await options("/api/assets/aggregates", { filters: {}, sections: ["summary"] });
    const tables = await options("/api/assets/aggregates", { filters: {}, sections: ["large_uncompressed_assets", "low_ttl_assets"] });
    expect(summaryAssets?.columns?.toSorted()).toEqual([...ASSETS_SCAN_COLUMNS].toSorted());
    const assetsLatencyCols = new Set([
      "ttfb_ms", "ttfb", "time_to_first_byte_ns", "time_elapsed_usec", "elapsed", "origin_Whole_ms", "origin_time_ms",
    ]);
    expect(tables?.columns?.toSorted()).toEqual(
      ASSETS_SCAN_COLUMNS.filter((col) => !assetsLatencyCols.has(col)).toSorted(),
    );
    expect(await options("/api/performance/aggregates", { filters, sort_by: "p99" }))
      .toEqual({ columns: [...PERFORMANCE_SCAN_COLUMNS, "host"], filters: [{ field: "host", mode: "include", values: ["example.com"] }] });
    expect(await options("/api/performance", {})).toEqual({ columns: [...PERFORMANCE_SCAN_COLUMNS] });
    expect(await options("/api/performance/aggregates", { filters: [filters] })).toBeUndefined();
    const range = { start_time: "2026-11-05T00:00:00Z", end_time: "2026-11-06T00:00:00Z" };
    const listed = SESSIONS_SCAN_COLUMNS.filter((column) => column !== "ua" && column !== "url" && column !== "tcp_rtt");
    expect(await options("/api/sessions", range))
      .toEqual({ columns: listed, preferRanges: true });
    expect(await options("/api/sessions", { ...range, filters: { host: ["example.com"] } }))
      .toEqual({
        columns: [...listed, "host"],
        preferRanges: true,
        filters: [{ field: "host", mode: "include", values: ["example.com"] }],
      });
    expect(await options("/api/sessions", { ...range, sort_by: "unique_urls" }))
      .toEqual({
        columns: SESSIONS_SCAN_COLUMNS.filter((column) => column !== "ua" && column !== "tcp_rtt"),
        preferRanges: true,
      });
    expect(await options("/api/sessions", { ...range, sort_by: "median_rtt_ms" }))
      .toEqual({
        columns: SESSIONS_SCAN_COLUMNS.filter((column) => column !== "ua" && column !== "url"),
        preferRanges: true,
      });
    expect(await options("/api/sessions", { ...range, filters: [filters] })).toBeUndefined();
  });

  it("dispatches /api/security/* routes including /proxies/export through handleSecurityRequest", async () => {
    const aggRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/security/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sections: ["tls_fingerprints"] }),
      }),
    );
    expect(aggRes).not.toBeNull();
    expect(aggRes!.status).toBe(200);

    const tiRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/security/threat-intel", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(tiRes).not.toBeNull();
    expect(tiRes!.status).toBe(200);

    const expRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/security/proxies/export?format=fastly-acl", {
        method: "GET",
      }),
    );
    expect(expRes).not.toBeNull();
    expect(expRes!.status).toBe(200);
    const csv = await expRes!.text();
    expect(csv).toContain("ip,comment");
  });

  it("dispatches /api/network/*, /api/value/summary, and /api/assets/aggregates", async () => {
    const netRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/network/bundle", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(netRes).not.toBeNull();
    expect(netRes!.status).toBe(200);
    const netJson = await netRes!.json();
    expect(netJson).toHaveProperty("network_health");
    expect(netJson).toHaveProperty("network_quality");

    const valRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/value/summary", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(valRes).not.toBeNull();
    expect(valRes!.status).toBe(200);
    const valJson = await valRes!.json();
    expect(valJson).toHaveProperty("overview");
    expect(valJson).toHaveProperty("caching");

    const assetsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/assets/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(assetsRes).not.toBeNull();
    expect(assetsRes!.status).toBe(200);
    const assetsJson = await assetsRes!.json();
    expect(assetsJson).toHaveProperty("asset_type_breakdown");
  });

  it("dispatches /api/services/{id}/rum/* and /api/cmcd/aggregates", async () => {
    const rumRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/rum/analytics", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(rumRes).not.toBeNull();
    expect(rumRes!.status).toBe(200);
    const rumJson = await rumRes!.json();
    expect(rumJson).toHaveProperty("vitals");
    expect(rumJson).toHaveProperty("beacon_count");

    const cmcdRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/cmcd/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(cmcdRes).not.toBeNull();
    expect(cmcdRes!.status).toBe(200);
    const cmcdJson = await cmcdRes!.json();
    expect(cmcdJson).toHaveProperty("sessions_ts");
    expect(cmcdJson).toHaveProperty("session_duration_dist");
  });

  it("dispatches /api/sessions, /api/services/{id}/scoring/*, /api/presets, /api/query, and /api/insights", async () => {
    const sessRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/sessions", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-05T00:00:00Z",
          end_time: "2026-11-05T01:00:00Z",
        }),
      }),
    );
    expect(sessRes).not.toBeNull();
    expect(sessRes!.status).toBe(200);
    const sessJson = await sessRes!.json();
    expect(sessJson).toHaveProperty("sessions");

    const scoreRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/status", {
        method: "GET",
      }),
    );
    expect(scoreRes).not.toBeNull();
    expect(scoreRes!.status).toBe(200);
    expect(await scoreRes!.json()).toHaveProperty("enabled");

    const presetsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/presets", { method: "GET" }),
    );
    expect(presetsRes).not.toBeNull();
    const presetsJson = await presetsRes!.json();
    expect(Array.isArray(presetsJson)).toBe(true);
    expect(presetsJson.length).toBe(26);

    const blockedQueryRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/query", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sql: "DROP TABLE logs" }),
      }),
    );
    expect(blockedQueryRes).not.toBeNull();
    expect(blockedQueryRes!.status).toBe(403);

    const availRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/insight-availability", { method: "GET" }),
    );
    expect(availRes).not.toBeNull();
    const availJson = await availRes!.json();
    expect(availJson.insights).toHaveLength(54);

    const insightsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ window_size_hrs: 24, baseline_hours: 168 }),
      }),
    );
    expect(insightsRes).not.toBeNull();
    expect(insightsRes!.status).toBe(200);
    const insightsJson = await insightsRes!.json();
    expect(Array.isArray(insightsJson.insights)).toBe(true);
  });

  it("retries 409 credentials_pending during provision job stepping until secret propagates", async () => {
    setCloudModeRuntime(true);
    vi.useFakeTimers();
    let stepCalls = 0;
    const origFetch = globalThis.fetch;
    globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith("/api/provision/execute")) {
        return Response.json({ job: { id: "job-cred-1" } });
      }
      if (url.endsWith("/api/admin/jobs/job-cred-1/step")) {
        stepCalls += 1;
        if (stepCalls === 1) {
          return Response.json({ error: "credentials_pending", detail: "credentials_pending" }, { status: 409 });
        }
        return Response.json({ job: { id: "job-cred-1", status: "complete", step: "finalize", completed_steps: ["bucket", "finalize"] } });
      }
      return new Response("not found", { status: 404 });
    }) as typeof fetch;

    try {
      const res = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/provision/execute", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ token: "tok", service_id: "svc1", capture: "attached" }),
        }),
      );
      expect(res).not.toBeNull();
      expect(res!.status).toBe(200);
      const textPromise = res!.text();
      await vi.advanceTimersByTimeAsync(3500);
      const body = await textPromise;
      expect(stepCalls).toBe(2);
      expect(body).toContain("Waiting for Fastly secret store propagation");
      expect(body).toContain('"status":"complete"');
      expect(body).not.toContain('"type":"error"');
    } finally {
      globalThis.fetch = origFetch;
      vi.useRealTimers();
    }
  });

  it("clears settled platform bundle and compute billing caches on clearDashboardData and setDashboardCacheIdentity", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    const from = Date.parse("2026-11-10T00:00:00Z");
    const to = from + 3_600_000;
    const params = new URLSearchParams({
      start_time: new Date(from).toISOString(),
      end_time: new Date(to).toISOString(),
    });
    let allowAdmin = true;
    let platformFetches = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.includes("/api/admin/usage/compute-billing")) {
          platformFetches += 1;
          if (!allowAdmin) {
            return Response.json({ detail: "forbidden" }, { status: 403 });
          }
          return Response.json({
            services: [
              {
                role: "app",
                compute_requests: 42,
                compute_requests_buckets: [{ start_time: from / 1000, compute_requests: 42 }],
                compute_execution_time_ms: 420,
                compute_execution_time_ms_buckets: [{ start_time: from / 1000, compute_execution_time_ms: 420 }],
                compute_request_time_billed_ms: 840,
                compute_request_time_billed_ms_buckets: [
                  { start_time: from / 1000, compute_request_time_billed_ms: 840 },
                ],
                bandwidth: 0,
                kv_store_class_a_operations: 0,
                kv_store_class_b_operations: 0,
              },
            ],
          });
        }
        return new Response("not found", { status: 404 });
      }),
    );

    await setDashboardCacheIdentity("alice:admin");
    const adminRes = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/compute?${params}`),
    );
    expect(await adminRes!.json()).toMatchObject({ source: "fastly", requests: 42 });
    expect(platformFetches).toBe(1);

    // Switch identity to non-admin Bob within the 15s TTL: must NOT serve Alice's settled bundle!
    allowAdmin = false;
    await setDashboardCacheIdentity("bob:analyst");
    const bobRes = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/compute?${params}`),
    );
    expect(await bobRes!.json()).toMatchObject({ source: "unavailable" });
    expect(platformFetches).toBe(2);

    allowAdmin = true;
    await setDashboardCacheIdentity("alice:admin");
    const adminRes2 = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/compute?${params}`),
    );
    expect(await adminRes2!.json()).toMatchObject({ source: "fastly", requests: 42 });

    allowAdmin = false;
    await clearDashboardData();
    const loggedOutRes = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/compute?${params}`),
    );
    expect(await loggedOutRes!.json()).toMatchObject({ source: "unavailable" });
  });

  it("aborts multi-step handleCloudAnalyticalRequest across fetchCloudMetadata and analyticalQueue on clearDashboardData while allowing /api/bootstrap identity updates", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    const { getDuckDBEngine } = await import("./dashboard/duckdb");

    vi.stubGlobal("Worker", undefined);
    ops.resetOpsLogsClient();
    const cacheBuckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        let b = cacheBuckets.get(name);
        if (!b) {
          b = new Map();
          cacheBuckets.set(name, b);
        }
        return {
          async match(k: RequestInfo | URL) { return b!.get(String(k))?.clone(); },
          async put(k: RequestInfo | URL, v: Response) { b!.set(String(k), v.clone()); },
          async delete(k: RequestInfo | URL) { return b!.delete(String(k)); },
          async keys() { return [...b!.keys()].map((u) => new Request(u)); },
        };
      },
      async keys() { return [...cacheBuckets.keys()]; },
      async delete(name: string) { return cacheBuckets.delete(name); },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          runtime_mode: "cloud",
          user: { id: "alice", role: "admin" },
          services: [{ service_id: "svc-alice" }],
          active_service_id: "svc-alice",
          active_log_field_ids: [],
          log_fields_catalog: { fields: [] },
          views: [],
          build_sha: "baef6e7bb",
          ngwaf_configured: false,
          fastly_bots_available: false,
          settings: { needs_login: false },
          debug_state: {},
        }),
      ),
    );
    const bootRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(bootRes?.status).toBe(200);

    // 2. N3a: Request paused inside fetchCloudMetadata('/api/log-extents') across clearDashboardData()
    // (with caller request.signal still un-aborted!) must abort fetchRetrying and reject without post-logout fetches:
    let resolveExtents!: (res: Response) => void;
    let notifyExtentsStarted!: () => void;
    let extentsSignal: AbortSignal | undefined;
    let postLogoutFilesFetched = 0;
    const extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/log-extents")) {
          extentsSignal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
          notifyExtentsStarted();
          return new Promise<Response>((resolve) => {
            resolveExtents = resolve;
          });
        }
        if (url.includes("/api/files")) {
          postLogoutFilesFetched += 1;
          return Promise.resolve(Response.json({ files: [], complete: true, next_cursor: null }));
        }
        return Promise.resolve(Response.json({ fields: [] }));
      }),
    );

    const n3aPending = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/network/bundle?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    ).then(() => "RESOLVED", () => "REJECTED");

    await extentsStarted;
    await clearDashboardData();
    expect(extentsSignal?.aborted).toBe(true);
    resolveExtents(Response.json({ earliest_log_at: "2026-11-10T00:00:00Z", latest_log_at: "2026-11-10T01:00:00Z" }));
    expect(await n3aPending).toBe("REJECTED");
    expect(postLogoutFilesFetched).toBe(0);
    expect([...cacheBuckets.keys()]).toEqual([]);

    await setDashboardCacheIdentity("alice:admin");
    let notifyScan1InRange!: () => void;
    let releaseScan1Range!: () => void;
    let ensureRangeCalls = 0;
    const scan1InRange = new Promise<void>((r) => { notifyScan1InRange = r; });

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/log-fields/catalog")) {
          return Promise.resolve(Response.json({ fields: [] }));
        }
        if (url.includes("/api/services")) {
          return Promise.resolve(Response.json({ services: [{ service_id: "svc-alice" }] }));
        }
        return Promise.resolve(new Response("not found", { status: 404 }));
      }),
    );

    vi.mocked(ensureCloudRange).mockImplementation(async () => {
      ensureRangeCalls += 1;
      if (ensureRangeCalls === 1) {
        notifyScan1InRange();
        await new Promise<void>((resolve) => {
          releaseScan1Range = resolve;
        });
      }
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: () => new Set(["timestamp", "ip", "cookie_session", "url"]),
        getCustomColumnTypes: () => new Map(),
        executeSql: async () => [{ ip: "203.0.113.88", cookie_session: "ALICE_QUEUED_COOKIE_888", url: "/secret" }],
      } as unknown as DuckDBReadContext;
    });

    const scan1 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/query", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          sql: "SELECT url FROM logs LIMIT 5",
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
          service_id: "svc-alice",
        }),
      }),
    ).then(() => "RESOLVED", () => "REJECTED");

    await scan1InRange;

    const scan2 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/query", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          sql: "SELECT ip, cookie_session, url FROM logs LIMIT 5",
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
          service_id: "svc-alice",
        }),
      }),
    ).then(() => "RESOLVED", () => "REJECTED");

    await new Promise((r) => setTimeout(r, 10));
    await clearDashboardData();
    releaseScan1Range?.();

    expect(await scan1).toBe("REJECTED");
    expect(await scan2).toBe("REJECTED");
    expect(ensureRangeCalls).toBe(1);
    expect([...cacheBuckets.keys()]).toEqual([]);
    const rowsAfter = await getDuckDBEngine().readContext().executeSql("SELECT count(*) AS cnt FROM requests");
    expect(rowsAfter).toEqual([{ cnt: 0 }]);
  });

  it("allows concurrent Compare Mode POST /api/dashboard/bundle + POST /api/dashboard/aggregates + POST /api/dashboard/field-values + POST /api/web-vitals + GET /api/log-extents without aborting shared metadataCache", async () => {
    const { setDashboardCacheIdentity } = await import("./dashboard/client");
    const dashboardClient = await import("./dashboard/client");
    await setDashboardCacheIdentity("alice:admin");

    vi.spyOn(dashboardClient, "runInWorker").mockResolvedValue({
      totalRequests: 10,
      buckets: [],
      cards: {},
      stats: { rows: 10, bytes: 512, listed: 1, fetched: 0, cached: 1, cdnHits: 1 },
    } as never);
    vi.spyOn(dashboardClient, "searchFieldValuesInWorker").mockResolvedValue([
      { value: "v1", count: 4 },
    ]);

    let resolveCatalog!: (res: Response) => void;
    let resolveExtents!: (res: Response) => void;
    let notifyCatalogStarted!: () => void;
    let notifyExtentsStarted!: () => void;
    let catalogFetches = 0;
    let extentsFetches = 0;
    const catalogStarted = new Promise<void>((r) => { notifyCatalogStarted = r; });
    const extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/log-fields/catalog")) {
          catalogFetches += 1;
          notifyCatalogStarted();
          return new Promise<Response>((r) => { resolveCatalog = r; });
        }
        if (url.includes("/api/log-extents")) {
          extentsFetches += 1;
          notifyExtentsStarted();
          return new Promise<Response>((r) => { resolveExtents = r; });
        }
        if (url.includes("/api/services")) {
          return Promise.resolve(
            Response.json({
              services: [
                {
                  service_id: "svc-alice",
                  log_fields: {
                    custom_fields: [{ name: "x_tenant", sql_type: "VARCHAR" }],
                  },
                },
              ],
            }),
          );
        }
        return Promise.resolve(Response.json({ ok: true }));
      }),
    );

    const bundleReq = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/bundle?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
          custom_filters: { x_tenant: { mode: "include", values: ["acme"] } },
        }),
      }),
    );
    const extentsReq = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );

    await Promise.all([catalogStarted, extentsStarted]);

    // Fire concurrent Compare Mode aggregates, field-values, web-vitals, and ux-events while metadata is in flight:
    const compareAggsReq = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/aggregates?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-09T23:00:00Z",
          end_time: "2026-11-10T00:00:00Z",
          custom_filters: { x_tenant: { mode: "include", values: ["acme"] } },
        }),
      }),
    );
    const fieldValuesReq = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/field-values?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          field: "x_tenant",
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
        }),
      }),
    );
    const webVitalsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/web-vitals", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "LCP", value: 120 }),
      }),
    );
    const uxEventsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/ux-events", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ event: "click" }),
      }),
    );

    expect(webVitalsRes?.status).toBe(200);
    expect(await webVitalsRes?.json()).toEqual({ ok: true });
    expect(uxEventsRes?.status).toBe(200);
    expect(await uxEventsRes?.json()).toEqual({ ok: true });

    resolveCatalog(Response.json({ groups: [], fields: [] }));
    resolveExtents(
      Response.json({
        earliest_log_at: "2026-11-10T00:00:00Z",
        latest_log_at: "2026-11-10T01:00:00Z",
      }),
    );

    const [bundleRes, extentsRes, compareAggsRes, fieldValuesRes] = await Promise.all([
      bundleReq,
      extentsReq,
      compareAggsReq,
      fieldValuesReq,
    ]);
    expect(bundleRes?.status).toBe(200);
    expect(extentsRes?.status).toBe(200);
    expect(compareAggsRes?.status).toBe(200);
    expect(fieldValuesRes?.status).toBe(200);
    expect(catalogFetches).toBe(1);
    expect(extentsFetches).toBe(1);
  });

  it("fences POST /api/dashboard/bundle, POST /api/dashboard/aggregates, and POST /api/dashboard/field-values across clearDashboardData without re-populating CacheStorage", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    const dashboardClient = await import("./dashboard/client");
    await setDashboardCacheIdentity("alice:admin");

    vi.stubGlobal("Worker", undefined);
    ops.resetOpsLogsClient();
    const cacheBuckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        let b = cacheBuckets.get(name);
        if (!b) {
          b = new Map();
          cacheBuckets.set(name, b);
        }
        return {
          async match(k: RequestInfo | URL) { return b!.get(String(k))?.clone(); },
          async put(k: RequestInfo | URL, v: Response) { b!.set(String(k), v.clone()); },
          async delete(k: RequestInfo | URL) { return b!.delete(String(k)); },
          async keys() { return [...b!.keys()].map((u) => new Request(u)); },
        };
      },
      async keys() { return [...cacheBuckets.keys()]; },
      async delete(name: string) { return cacheBuckets.delete(name); },
    });

    const runSpy = vi.spyOn(dashboardClient, "runInWorker").mockImplementation(async () => {
      await caches.open("fla-parquet-v1");
      return {
        totalRequests: 1,
        buckets: [],
        cards: {},
        stats: { rows: 1, bytes: 64, listed: 1, fetched: 1, cached: 0, cdnHits: 0 },
      } as never;
    });
    const searchSpy = vi.spyOn(dashboardClient, "searchFieldValuesInWorker").mockImplementation(async () => {
      await caches.open("fla-manifest-v1");
      return [];
    });

    const makeSuspendedPost = (url: string, payload: Record<string, unknown>) => {
      let notifyCloning!: () => void;
      let releaseJson!: () => void;
      const cloning = new Promise<void>((r) => { notifyCloning = r; });
      let cloneCount = 0;
      const req = new Request(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(payload),
      });
      const origClone = req.clone.bind(req);
      vi.spyOn(req, "clone").mockImplementation(() => {
        cloneCount += 1;
        const cloned = origClone();
        // Suspend at dispatchCloudRequest's body parse (clone #2 for DASHBOARD_PATH, clone #1 for field-values)
        const targetClone = url.includes("field-values") ? 1 : 2;
        if (cloneCount === targetClone) {
          vi.spyOn(cloned, "json").mockImplementation(async () => {
            notifyCloning();
            await new Promise<void>((r) => { releaseJson = r; });
            return payload;
          });
        }
        return cloned;
      });
      return { req, cloning, release: () => releaseJson() };
    };

    const sBundle = makeSuspendedPost("http://localhost/api/dashboard/bundle", {
      start_time: "2026-11-10T00:00:00Z",
      end_time: "2026-11-10T01:00:00Z",
    });
    const sAggs = makeSuspendedPost("http://localhost/api/dashboard/aggregates", {
      start_time: "2026-11-10T00:00:00Z",
      end_time: "2026-11-10T01:00:00Z",
    });
    const sFieldVals = makeSuspendedPost("http://localhost/api/dashboard/field-values", {
      field: "url",
      start_time: "2026-11-10T00:00:00Z",
      end_time: "2026-11-10T01:00:00Z",
    });

    const pBundle = handleCloudAnalyticalRequest(sBundle.req);
    const pAggs = handleCloudAnalyticalRequest(sAggs.req);
    const pFieldVals = handleCloudAnalyticalRequest(sFieldVals.req);

    await Promise.all([sBundle.cloning, sAggs.cloning, sFieldVals.cloning]);
    await clearDashboardData();

    sBundle.release();
    sAggs.release();
    sFieldVals.release();

    await expect(pBundle).rejects.toMatchObject({ name: "AbortError" });
    await expect(pAggs).rejects.toMatchObject({ name: "AbortError" });
    await expect(pFieldVals).rejects.toMatchObject({ name: "AbortError" });
    expect(runSpy).not.toHaveBeenCalled();
    expect(searchSpy).not.toHaveBeenCalled();
    expect([...cacheBuckets.keys()]).toEqual([]);
  });

  it("scopes /api/usage/* ops caches to the signed-in bootstrap identity (never default:admin) and fences GET /api/cron-runs and GET /api/usage/prefill across clearDashboardData + clearOpsCaches", async () => {
    vi.restoreAllMocks();
    const { clearDashboardData } = await import("./dashboard/client");
    const { activeOpsUser, clearOpsCaches } = await import("./telemetry/sources");

    vi.stubGlobal("Worker", undefined);
    ops.resetOpsLogsClient();
    const cacheBuckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        let b = cacheBuckets.get(name);
        if (!b) {
          b = new Map();
          cacheBuckets.set(name, b);
        }
        return {
          async match(k: RequestInfo | URL) { return b!.get(String(k))?.clone(); },
          async put(k: RequestInfo | URL, v: Response) { b!.set(String(k), v.clone()); },
          async delete(k: RequestInfo | URL) { return b!.delete(String(k)); },
          async keys() { return [...b!.keys()].map((u) => new Request(u)); },
        };
      },
      async keys() { return [...cacheBuckets.keys()]; },
      async delete(name: string) { return cacheBuckets.delete(name); },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/bootstrap")) {
          return Response.json({
            runtime_mode: "cloud",
            user: { id: "alice", role: "admin" },
            services: [{ service_id: "svc-alice" }],
            active_service_id: "svc-alice",
            active_log_field_ids: [],
            log_fields_catalog: { fields: [] },
            views: [],
            build_sha: "796123d2e",
            ngwaf_configured: false,
            fastly_bots_available: false,
            settings: { needs_login: false },
            debug_state: {},
          });
        }
        if (url.includes("/api/admin/usage-logging")) {
          return Response.json(fixtureUsageInput.settings);
        }
        const startSec = Math.floor(Date.parse("2026-11-10T00:00:00Z") / 1000);
        if (url.includes("/api/files")) {
          return Response.json({
            files: [
              {
                key: `processed/ops/fos_usage/year=2026/month=11/day=10/hour=00/window=${startSec}-${startSec + 600}-s1-n1.parquet`,
                start: "2026-11-10T00:00:00Z",
                end: "2026-11-10T00:10:00Z",
                size: 4,
                rows: 1,
              },
            ],
            next_cursor: null,
            complete: true,
          });
        }
        if (url.includes("/api/logs") || url.includes("/api/admin/logs")) {
          return Response.json({ rows: [], next_cursor: null });
        }
        if (url.includes("/fos/pq/") || url.includes("/api/file")) {
          return new Response(new Uint8Array([80, 65, 82, 49]), {
            status: 200,
            headers: { etag: '"e1"' },
          });
        }
        if (url.includes("/api/admin/usage/platform-bundle")) {
          return Response.json({
            platform: { storage: { status: "ok", bytes: 0 }, compute: { status: "ok", requests: 0 }, ngwaf: { status: "not_configured" } },
            compute_billing: { services: [] },
          });
        }
        return Response.json({});
      }),
    );

    const boot = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(boot?.status).toBe(200);
    expect(activeOpsUser()).toBe("alice");

    await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage?start=2026-11-10T00:00:00Z&end=2026-11-10T01:00:00Z"),
    ).catch(() => null);
    expect([...cacheBuckets.keys()].some((k) => k.includes("default:admin"))).toBe(false);
    expect([...cacheBuckets.keys()]).toContain("fla-ops-parquet-v1:alice:admin");

    let notifyCronPageStarted!: () => void;
    let releaseCronPage!: (res: Response) => void;
    let notifyPrefillSettingsStarted!: () => void;
    let releasePrefillSettings!: (res: Response) => void;
    const cronPageStarted = new Promise<void>((r) => { notifyCronPageStarted = r; });
    const prefillSettingsStarted = new Promise<void>((r) => { notifyPrefillSettingsStarted = r; });

    usage.resetUsageSettingsCache();
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/cron-runs")) {
          notifyCronPageStarted();
          return new Promise<Response>((r) => { releaseCronPage = r; });
        }
        if (url.includes("/api/admin/usage-logging")) {
          notifyPrefillSettingsStarted();
          return new Promise<Response>((r) => { releasePrefillSettings = r; });
        }
        if (url.includes("/api/admin/logs/")) {
          return Promise.resolve(
            Response.json({
              live_rows: [],
              live_truncated: false,
              files: ["processed/ops/cron_runs/2026-11-10T00-00Z.parquet"],
            }),
          );
        }
        if (url.includes("/fos/pq/") || url.includes("/api/file")) {
          return Promise.resolve(
            new Response(new Uint8Array([80, 65, 82, 49]), {
              status: 200,
              headers: { etag: '"e2"' },
            }),
          );
        }
        return Promise.resolve(Response.json({ days: [], services: [] }));
      }),
    );

    const cronPending = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/cron-runs"),
    );
    const prefillPending = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/prefill"),
    );

    await Promise.all([cronPageStarted, prefillSettingsStarted]);
    await clearDashboardData();
    await clearOpsCaches();
    expect(activeOpsUser()).toBeNull();
    expect([...cacheBuckets.keys()]).toEqual([]);

    releaseCronPage?.(
      Response.json({ service_id: "svc-alice", runs: [], complete: true, next_cursor: null }),
    );
    releasePrefillSettings?.(Response.json(fixtureUsageInput.settings));

    await expect(cronPending).rejects.toMatchObject({ name: "AbortError" });
    await expect(prefillPending).rejects.toMatchObject({ name: "AbortError" });
    expect([...cacheBuckets.keys()]).toEqual([]);

    // 3. Challenge 1 polish: calling clearOpsCaches() + resetUsageSettingsCache() ALONE (without clearDashboardData())
    // must still abort in-flight GET /api/usage/prefill via the inner opsCacheEpoch / activeSettingsControllers layer:
    let notifyInnerPrefillStarted!: () => void;
    let releaseInnerPrefill!: (res: Response) => void;
    const innerPrefillStarted = new Promise<void>((r) => { notifyInnerPrefillStarted = r; });
    usage.resetUsageSettingsCache();
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/admin/usage-logging")) {
          notifyInnerPrefillStarted();
          return new Promise<Response>((r) => { releaseInnerPrefill = r; });
        }
        return Promise.resolve(Response.json({ days: [], services: [] }));
      }),
    );
    const innerPrefillPending = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/prefill"),
    );
    await innerPrefillStarted;
    await clearOpsCaches();
    usage.resetUsageSettingsCache();
    releaseInnerPrefill?.(Response.json(fixtureUsageInput.settings));
    await expect(innerPrefillPending).rejects.toMatchObject({ name: "AbortError" });
    expect([...cacheBuckets.keys()]).toEqual([]);
  });

  it("allows concurrent same-session writes and validation POSTs without aborting active metadata readers while evicting metadataCache on writes and still aborting on clearDashboardData", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    const { resetCloudMetadataCache } = await import("./metadata-cache");
    const dashboardClient = await import("./dashboard/client");
    await setDashboardCacheIdentity("alice:admin");
    resetCloudMetadataCache();

    vi.spyOn(dashboardClient, "runInWorker").mockResolvedValue({
      totalRequests: 5,
      buckets: [],
      cards: {},
      stats: { rows: 5, bytes: 256, listed: 1, fetched: 0, cached: 1, cdnHits: 1 },
    } as never);

    let resolveCatalog!: (res: Response) => void;
    let resolveExtents!: (res: Response) => void;
    let notifyCatalogStarted!: () => void;
    let notifyExtentsStarted!: () => void;
    let catalogFetches = 0;
    let extentsFetches = 0;
    let catalogStarted = new Promise<void>((r) => { notifyCatalogStarted = r; });
    let extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });

    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/log-fields/catalog")) {
          catalogFetches += 1;
          notifyCatalogStarted();
          return new Promise<Response>((r) => { resolveCatalog = r; });
        }
        if (url.includes("/api/log-extents")) {
          extentsFetches += 1;
          notifyExtentsStarted();
          return new Promise<Response>((r) => { resolveExtents = r; });
        }
        if (url.includes("/api/services") && !url.includes("/validate")) {
          return Promise.resolve(
            Response.json({
              services: [
                {
                  service_id: "svc-alice",
                  log_fields: {
                    custom_fields: [{ name: "x_tenant", sql_type: "VARCHAR" }],
                  },
                },
              ],
            }),
          );
        }
        return Promise.resolve(Response.json({ ok: true }));
      }),
    );

    // Phase A: Read-only validation & telemetry POST routes neither abort active readers nor evict metadataCache:
    const bundleReq1 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/bundle?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
          custom_filters: { x_tenant: { mode: "include", values: ["acme"] } },
        }),
      }),
    );
    const extentsReq1 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );
    await Promise.all([catalogStarted, extentsStarted]);

    for (const roPath of [
      "/api/telemetry/query",
      "/api/provision/validate",
      "/api/admin/log-fields/preview",
      "/api/admin/log-fields/custom/validate",
      "/api/services/svc-alice/scoring/exclude-regex/validate",
      "/api/services/svc-alice/custom-fields/validate-vcl",
    ]) {
      const roRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost${roPath}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({}),
        }),
      );
      expect(roRes === null || roRes.status <= 501).toBe(true);
    }

    resolveCatalog(Response.json({ groups: [], fields: [] }));
    resolveExtents(
      Response.json({
        earliest_log_at: "2026-11-10T00:00:00Z",
        latest_log_at: "2026-11-10T01:00:00Z",
      }),
    );
    const [bundleOut1, extentsOut1] = await Promise.allSettled([bundleReq1, extentsReq1]);
    expect(bundleOut1).toMatchObject({ status: "fulfilled", value: expect.objectContaining({ status: 200 }) });
    expect(extentsOut1).toMatchObject({ status: "fulfilled", value: expect.objectContaining({ status: 200 }) });
    expect(extentsFetches).toBe(1);

    // Cached follow-up read hits metadataCache without re-fetching because validation POSTs did not evict it:
    const cachedExtentsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );
    expect(cachedExtentsRes?.status).toBe(200);
    expect(extentsFetches).toBe(1);

    resetCloudMetadataCache();
    catalogStarted = new Promise<void>((r) => { notifyCatalogStarted = r; });
    extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });

    const bundleReq2 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/bundle?service_id=svc-alice", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-10T00:00:00Z",
          end_time: "2026-11-10T01:00:00Z",
          custom_filters: { x_tenant: { mode: "include", values: ["acme"] } },
        }),
      }),
    );
    const extentsReq2 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );
    await Promise.all([catalogStarted, extentsStarted]);

    const saveViewRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/views/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "Saved", service_id: "svc-alice", filters_json: "{}" }),
      }),
    );
    const patchDebugRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/admin/debug-settings", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(saveViewRes === null || saveViewRes.status <= 501).toBe(true);
    expect(patchDebugRes === null || patchDebugRes.status <= 501).toBe(true);

    resolveCatalog(Response.json({ groups: [], fields: [] }));
    resolveExtents(
      Response.json({
        earliest_log_at: "2026-11-10T00:00:00Z",
        latest_log_at: "2026-11-10T01:05:00Z",
      }),
    );
    const [bundleOut2, extentsOut2] = await Promise.allSettled([bundleReq2, extentsReq2]);
    expect(bundleOut2).toMatchObject({ status: "fulfilled", value: expect.objectContaining({ status: 200 }) });
    expect(extentsOut2).toMatchObject({ status: "fulfilled", value: expect.objectContaining({ status: 200 }) });
    expect(catalogFetches).toBe(2);
    expect(extentsFetches).toBe(2);

    // Subsequent GET /api/log-extents must re-fetch because the concurrent writes invalidated metadataCache:
    extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });
    const extentsReq3 = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );
    await extentsStarted;
    resolveExtents(
      Response.json({
        earliest_log_at: "2026-11-10T00:00:00Z",
        latest_log_at: "2026-11-10T01:10:00Z",
      }),
    );
    const extentsRes3 = await extentsReq3;
    expect(extentsRes3?.status).toBe(200);
    expect(extentsFetches).toBe(3);

    // Phase C: Hard reset via clearDashboardData() (abortActive: true) STILL immediately rejects in-flight readers with AbortError:
    resetCloudMetadataCache();
    extentsStarted = new Promise<void>((r) => { notifyExtentsStarted = r; });
    const abortedExtentsReq = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/log-extents"),
    );
    await extentsStarted;
    await clearDashboardData();
    await expect(abortedExtentsReq).rejects.toMatchObject({ name: "AbortError" });
  });

  it("uses volatile-ops scope after unauthenticated /api/bootstrap and never creates shared fla-ops-parquet-v1:anonymous:admin", async () => {
    vi.restoreAllMocks();
    const { dashboardCacheIdentity } = await import("./dashboard/sources");
    const { activeOpsUser } = await import("./telemetry/sources");

    vi.stubGlobal("Worker", undefined);
    ops.resetOpsLogsClient();
    const cacheBuckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        let b = cacheBuckets.get(name);
        if (!b) {
          b = new Map();
          cacheBuckets.set(name, b);
        }
        return {
          async match(k: RequestInfo | URL) { return b!.get(String(k))?.clone(); },
          async put(k: RequestInfo | URL, v: Response) { b!.set(String(k), v.clone()); },
          async delete(k: RequestInfo | URL) { return b!.delete(String(k)); },
          async keys() { return [...b!.keys()].map((u) => new Request(u)); },
        };
      },
      async keys() { return [...cacheBuckets.keys()]; },
      async delete(name: string) { return cacheBuckets.delete(name); },
    });

    const startSec = Math.floor(Date.parse("2026-11-10T00:00:00Z") / 1000);
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/api/bootstrap")) {
          return Response.json({
            runtime_mode: "cloud",
            user: null,
            services: [],
            active_service_id: null,
            active_log_field_ids: [],
            log_fields_catalog: { fields: [] },
            views: [],
            build_sha: "f021210b7",
            ngwaf_configured: false,
            fastly_bots_available: false,
            settings: { needs_login: true, is_remote_analyst: false },
            debug_state: {},
          });
        }
        if (url.includes("/api/admin/logs/")) {
          return Response.json({
            live_rows: [],
            live_truncated: false,
            files: [`processed/ops/audit_log/year=2026/month=11/day=10/hour=00/window=${startSec}-${startSec + 600}-s1-n1.parquet`],
          });
        }
        if (url.includes("/api/files")) {
          return Response.json({
            files: [
              {
                key: `processed/ops/fos_usage/year=2026/month=11/day=10/hour=00/window=${startSec}-${startSec + 600}-s1-n1.parquet`,
                start: "2026-11-10T00:00:00Z",
                end: "2026-11-10T00:10:00Z",
                size: 4,
                rows: 1,
              },
            ],
            next_cursor: null,
            complete: true,
          });
        }
        if (url.includes("/fos/pq/") || url.includes("/api/file")) {
          return new Response(new Uint8Array([80, 65, 82, 49]), {
            status: 200,
            headers: { etag: '"anon-e1"' },
          });
        }
        return Response.json({ rows: [], next_cursor: null });
      }),
    );

    const boot = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(boot?.status).toBe(200);
    expect(dashboardCacheIdentity()).toBe("anonymous");
    expect(activeOpsUser()).toBeNull();

    await ops
      .readLogs("fos_usage", {
        from: "2026-11-10T00:00:00Z",
        to: "2026-11-10T01:00:00Z",
      })
      .catch(() => null);

    const names = [...cacheBuckets.keys()];
    expect(names.some((k) => k.includes("anonymous"))).toBe(false);
    expect(names.some((k) => /^fla-ops-parquet-v1:volatile-ops-\d+:admin$/.test(k))).toBe(true);
  });

  it("enforces per-tab identity isolation on cross-tab localStorage demotion/switch/logout, serializes concurrent setDashboardCacheIdentity calls, and scopes current-storage deletion reads by currentOpsIdentity + epoch", async () => {
    const { clearDashboardData, setDashboardCacheIdentity } = await import("./dashboard/client");
    const { getDuckDBEngine } = await import("./dashboard/duckdb");
    const { currentStoreMetaEpoch } = await import("./dashboard/file-store");
    const { currentOpsCacheEpoch, syncOpsCacheForSession } = await import("./telemetry/sources");
    const { clearCloudSessionKeys, openSessionToken, sealSessionToken } = await import("./sessions");
    const sealedPayload = {
      ip: "198.51.100.77",
      ja4: "t13d_test",
      s: "2026-11-10T00:00:00Z",
      e: "2026-11-10T01:00:00Z",
      svc: "svc-1",
    };

    const ls = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (k: string) => ls.get(k) ?? null,
      setItem: (k: string, v: string) => {
        ls.set(k, v);
      },
      removeItem: (k: string) => {
        ls.delete(k);
      },
      clear: () => {
        ls.clear();
      },
    });
    const ss = new Map<string, string>();
    vi.stubGlobal("sessionStorage", {
      getItem: (k: string) => ss.get(k) ?? null,
      setItem: (k: string, v: string) => {
        ss.set(k, v);
      },
      removeItem: (k: string) => {
        ss.delete(k);
      },
      clear: () => {
        ss.clear();
      },
    });

    let holdCacheDelete = false;
    let releaseCacheDelete = null as (() => void) | null;
    const cacheBuckets = new Map<string, Map<string, Response>>();
    vi.stubGlobal("caches", {
      async open(name: string) {
        let b = cacheBuckets.get(name);
        if (!b) {
          b = new Map();
          cacheBuckets.set(name, b);
        }
        return {
          async match(k: RequestInfo | URL) {
            return b!.get(String(k))?.clone();
          },
          async put(k: RequestInfo | URL, v: Response) {
            b!.set(String(k), v.clone());
          },
          async delete(k: RequestInfo | URL) {
            return b!.delete(String(k));
          },
          async keys() {
            return [...b!.keys()].map((u) => new Request(u));
          },
        };
      },
      async keys() {
        return [...cacheBuckets.keys()];
      },
      async delete(name: string) {
        if (holdCacheDelete) {
          await new Promise<void>((r) => {
            releaseCacheDelete = r;
          });
        }
        return cacheBuckets.delete(name);
      },
    });

    await clearDashboardData();

    // 1. Tab 1 initializes as alice:admin, populates DuckDB raw IP rows, sessionStorage ref,
    // ops cache for alice:admin, and starts an in-flight admin metadata fetch.
    await setDashboardCacheIdentity("alice:admin");
    await syncOpsCacheForSession({ userId: "alice", role: "admin", needsLogin: false });
    const aliceOpsCache = await caches.open("fla-ops-parquet-v1:alice:admin");
    await aliceOpsCache.put("http://localhost/fos/pq/ops.parquet", new Response(new Uint8Array([1, 2, 3, 4])));
    expect(cacheBuckets.has("fla-ops-parquet-v1:alice:admin")).toBe(true);

    const engine = getDuckDBEngine();
    engine.setPresentColumnsOverride(["ip", "status"]);
    const duckdbResetSpy = vi.spyOn(engine, "reset");

    const sealedToken = sealSessionToken(sealedPayload);
    expect(openSessionToken(sealedToken)).toMatchObject(sealedPayload);

    let releaseExtentsFetch = null as (() => void) | null;
    const currentBootstrapRole = "analyst-no-pii";
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = input instanceof Request ? input.url : String(input);
        const sig = init?.signal ?? (input instanceof Request ? input.signal : undefined);
        if (url.includes("/api/log-extents")) {
          await new Promise<void>((resolve, reject) => {
            releaseExtentsFetch = resolve;
            sig?.addEventListener("abort", () => reject(sig.reason ?? new DOMException("Aborted", "AbortError")), {
              once: true,
            });
          });
          return Response.json({ earliest_log_at: "2026-11-10T00:00:00Z", latest_log_at: "2026-11-10T01:00:00Z" });
        }
        if (url.includes("/api/bootstrap")) {
          return Response.json({
            runtime_mode: "cloud",
            user: { id: "alice", role: currentBootstrapRole },
            services: [{ service_id: "svc-1", name: "Svc" }],
            active_service_id: "svc-1",
            active_log_field_ids: [],
            log_fields_catalog: { fields: [] },
            views: [],
            build_sha: "5c0f4ebbd",
            ngwaf_configured: false,
            fastly_bots_available: false,
            settings: {
              needs_login: false,
              is_remote_analyst: true,
              mask_ips: currentBootstrapRole === "analyst-no-pii",
            },
            debug_state: {},
          });
        }
        return Response.json({ services: [{ service_id: "svc-1", name: "Svc" }], fields: [] });
      }),
    );

    const inFlightBundle = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/network/bundle?service_id=svc-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    ).then(
      (r) => `STATUS:${r?.status}`,
      (e: unknown) => `ERR:${(e as Error)?.name ?? String(e)}`,
    );
    await new Promise((r) => setTimeout(r, 10));

    ls.set("fla-dashboard-cache-identity", "alice:analyst-no-pii");
    const metaEpochBefore = currentStoreMetaEpoch();
    const opsEpochBefore = currentOpsCacheEpoch();

    const bootDemoted = await handleCloudAnalyticalRequest(new Request("http://localhost/api/bootstrap"));
    expect(bootDemoted?.status).toBe(200);
    const fnExtents: (() => void) | null = releaseExtentsFetch;
    fnExtents?.();

    expect(currentStoreMetaEpoch()).toBeGreaterThan(metaEpochBefore);
    expect(currentOpsCacheEpoch()).toBeGreaterThan(opsEpochBefore);
    expect(cacheBuckets.has("fla-ops-parquet-v1:alice:admin")).toBe(false);
    expect(openSessionToken(sealedToken)).toBeNull();
    expect(duckdbResetSpy).toHaveBeenCalledTimes(1);
    expect(await inFlightBundle).toBe("ERR:AbortError");

    if (typeof window !== "undefined" && typeof window.dispatchEvent === "function") {
      const secondToken = sealSessionToken(sealedPayload);
      expect(openSessionToken(secondToken)).toMatchObject(sealedPayload);
      const epochBeforeStorage = currentStoreMetaEpoch();
      ls.delete("fla-dashboard-cache-identity");
      const storageEvt = Object.assign(new Event("storage"), {
        key: "fla-dashboard-cache-identity",
        oldValue: "alice:analyst-no-pii",
        newValue: null,
      });
      window.dispatchEvent(storageEvt);
      await new Promise((r) => setTimeout(r, 25));
      expect(currentStoreMetaEpoch()).toBeGreaterThan(epochBeforeStorage);
      expect(openSessionToken(secondToken)).toBeNull();
    }

    // 2. Concurrent setDashboardCacheIdentity("bob:admin") calls MUST coalesce & wait for full cleanup!
    const preBobCache = await caches.open("fla-parquet-v1");
    await preBobCache.put("http://localhost/__pre_bob", new Response("stale"));
    holdCacheDelete = true;
    let call1Settled = false;
    let call2ResolvedWhileCall1Pending = false;
    const p1 = setDashboardCacheIdentity("bob:admin").then(() => {
      call1Settled = true;
    });
    const p2 = setDashboardCacheIdentity("bob:admin").then(() => {
      if (!call1Settled) call2ResolvedWhileCall1Pending = true;
    });
    await new Promise((r) => setTimeout(r, 15));
    expect(call1Settled).toBe(false);
    expect(call2ResolvedWhileCall1Pending).toBe(false);
    holdCacheDelete = false;
    const fnCacheDel: (() => void) | null = releaseCacheDelete;
    fnCacheDel?.();
    await Promise.all([p1, p2]);
    expect(call2ResolvedWhileCall1Pending).toBe(false);

    // Post-switch query launched immediately after Call 2 resolves MUST succeed (200 OK, NEVER aborted by Call 1!):
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          earliest_log_at: null,
          latest_log_at: null,
          services: [{ service_id: "svc-1", name: "Svc" }],
          fields: [],
        }),
      ),
    );
    const postSwitchRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/network/bundle?service_id=svc-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(postSwitchRes?.status).toBe(200);

    await syncOpsCacheForSession({ userId: "bob", role: "admin", needsLogin: false });
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue({
      ...fixtureUsageInput.settings,
      enabled: true,
    });
    const mockSummary = usage.summarizeUsage(fixtureUsageInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...mockSummary,
      input: {
        ...fixtureUsageInput,
        settings: { ...fixtureUsageInput.settings, enabled: true },
        rows: { ...fixtureUsageInput.rows, fos_usage: [] },
        telemetryCoverage: { fos_usage: false },
      },
      summary: mockSummary,
      lines: [],
      totalUsd: 0,
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: false });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-1",
      observedAt: fixtureUsageInput.now,
      provenance: "cloud:inventory",
    });
    let seenIngestIdentity: { user: string; role: string } | null = null;
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation(async (_range, identity) => {
      seenIngestIdentity = identity;
      return { outputs: [], intervals: [], bytes: 1234, complete: true, provenance: "cloud:ingest_files" };
    });
    const storageRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage"),
    );
    expect(storageRes?.status).toBe(200);
    expect(seenIngestIdentity).toEqual({ user: "bob", role: "admin" });

    let releaseIngestDel = null as (() => void) | null;
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation(async () => {
      await new Promise<void>((r) => {
        releaseIngestDel = r;
      });
      return { outputs: [], intervals: [], bytes: 9999, complete: true, provenance: "cloud:ingest_files" };
    });
    const inFlightStorage = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage"),
    ).then(
      (r) => `STATUS:${r?.status}`,
      (e: unknown) => `ERR:${(e as Error)?.name ?? String(e)}`,
    );
    await new Promise((r) => setTimeout(r, 10));
    await clearDashboardData();
    const fnIngestDel: (() => void) | null = releaseIngestDel;
    fnIngestDel?.();
    expect(await inFlightStorage).toBe("ERR:AbortError");

    // opsCacheEpoch-only bump (via syncOpsCacheForSession role demotion WITHOUT storeMetaEpoch bump)
    // mid-storageBillingIntervals MUST ALSO abort /api/usage/current-storage via inner checkUsageEpoch()!
    await setDashboardCacheIdentity("bob:admin");
    await syncOpsCacheForSession({ userId: "bob", role: "admin", maskIps: false, needsLogin: false });
    let releaseIngestOpsOnly = null as (() => void) | null;
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockImplementation(async () => {
      await new Promise<void>((r) => {
        releaseIngestOpsOnly = r;
      });
      return { outputs: [], intervals: [], bytes: 5555, complete: true, provenance: "cloud:ingest_files" };
    });
    const metaBeforeOpsOnly = currentStoreMetaEpoch();
    const opsBeforeOpsOnly = currentOpsCacheEpoch();
    const inFlightOpsOnly = handleCloudAnalyticalRequest(
      new Request("http://localhost/api/usage/current-storage"),
    ).then(
      (r) => `STATUS:${r?.status}`,
      (e: unknown) => `ERR:${(e as Error)?.name ?? String(e)}`,
    );
    await new Promise((r) => setTimeout(r, 10));
    await syncOpsCacheForSession({ userId: "bob", role: "analyst-no-pii", maskIps: true, needsLogin: false });
    expect(currentStoreMetaEpoch()).toBe(metaBeforeOpsOnly);
    expect(currentOpsCacheEpoch()).toBeGreaterThan(opsBeforeOpsOnly);
    const fnIngestOpsOnly: (() => void) | null = releaseIngestOpsOnly;
    fnIngestOpsOnly?.();
    expect(await inFlightOpsOnly).toBe("ERR:AbortError");

    const { cloudCacheIdentity } = await import("./cache-identity");
    const { currentOpsIdentity } = await import("./telemetry/sources");
    expect(
      cloudCacheIdentity({ user: { id: "alice", role: "analyst" }, settings: { needs_login: false, mask_ips: false } }),
    ).toBe("alice:analyst");
    expect(
      cloudCacheIdentity({ user: { id: "alice", role: "analyst" }, settings: { needs_login: false, mask_ips: true } }),
    ).toBe("alice:analyst_masked");
    expect(
      cloudCacheIdentity({ user: { id: "alice", role: "admin" }, settings: { needs_login: false, mask_ips: true } }),
    ).toBe("alice:analyst_masked");
    expect(
      cloudCacheIdentity({ user: { id: "alice", role: "admin" }, settings: { needs_login: true, mask_ips: false } }),
    ).toBe("anonymous");

    await clearDashboardData();
    await syncOpsCacheForSession({ userId: "alice", role: "analyst-no-pii", maskIps: true, needsLogin: false });
    expect(currentOpsIdentity()).toEqual({ user: "alice", role: "analyst_masked" });
    await syncOpsCacheForSession({ userId: "alice", role: "admin", maskIps: true, needsLogin: false });
    expect(currentOpsIdentity()).toEqual({ user: "alice", role: "analyst_masked" });

    // 5. Mid-clear sessionRef write followed by explicit await clearDashboardData() must NOT be skipped,
    // cross-tab syncStorage:false clear must NOT clobber local syncStorage:true clear, and rejected reset() must NOT orphan cache deletes!
    holdCacheDelete = true;
    const clear1 = clearDashboardData();
    await new Promise((r) => setTimeout(r, 10));
    const midClearToken = sealSessionToken(sealedPayload);
    const clear2 = clearDashboardData();
    holdCacheDelete = false;
    (releaseCacheDelete as (() => void) | null)?.();
    await Promise.all([clear1, clear2]);
    expect(openSessionToken(midClearToken)).toBeNull();
    clearCloudSessionKeys();

    if (typeof window !== "undefined" && typeof window.dispatchEvent === "function") {
      ls.set("fla-dashboard-cache-identity", "alice:admin");
      ls.set("fla-dashboard-cache-session", "stale-session-uuid");
      holdCacheDelete = true;
      window.dispatchEvent(
        Object.assign(new Event("storage"), {
          key: "fla-dashboard-cache-identity",
          oldValue: "alice:admin",
          newValue: null,
        }),
      );
      await new Promise((r) => setTimeout(r, 5));
      const localClear = clearDashboardData();
      holdCacheDelete = false;
      (releaseCacheDelete as (() => void) | null)?.();
      await localClear;
      expect(ls.has("fla-dashboard-cache-session")).toBe(false);
      expect(ls.has("fla-dashboard-cache-identity")).toBe(false);
    }

    // Rejected reset() waits via Promise.allSettled before releasing transition lock so bob's cache survives:
    duckdbResetSpy.mockRejectedValueOnce(new Error("simulated reset failure"));
    holdCacheDelete = true;
    const failingReset = setDashboardCacheIdentity("alice:admin").catch(() => "FAILED");
    await new Promise((r) => setTimeout(r, 10));
    const bobAfterFail = setDashboardCacheIdentity("bob:admin").then(async () => {
      const bobCache = await caches.open("fla-parquet-v1");
      await bobCache.put("http://localhost/__bob_survives", new Response("bob-data"));
    });
    holdCacheDelete = false;
    (releaseCacheDelete as (() => void) | null)?.();
    expect(await failingReset).toBe("FAILED");
    await bobAfterFail;
    expect(cacheBuckets.get("fla-parquet-v1")?.has("http://localhost/__bob_survives")).toBe(true);

    const badRumRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc%ZZbad/rum/analytics", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    expect(badRumRes?.status).toBe(400);
    const badInsightsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ service_id: "svc%ZZbad" }),
      }),
    );
    expect(badInsightsRes?.status).toBe(400);
  });

  it("starts 30-day ingest_files and fos_usage reads in parallel with fetchUsageSettings and re-queries on non-default min_billed_days", async () => {
    const { syncOpsCacheForSession } = await import("./telemetry/sources");
    await syncOpsCacheForSession({ userId: "alice", role: "admin", needsLogin: false });

    const mockSummary = usage.summarizeUsage(fixtureUsageInput);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...mockSummary,
      input: {
        ...fixtureUsageInput,
        settings: { ...fixtureUsageInput.settings, enabled: true },
        rows: { ...fixtureUsageInput.rows, fos_usage: [] },
        telemetryCoverage: { fos_usage: false },
      },
      summary: mockSummary,
      lines: [],
      totalUsd: 0,
    });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [],
      complete: true,
      snapshotId: "snap-spec",
      observedAt: fixtureUsageInput.now,
      provenance: "cloud:inventory",
    });

    let releaseSettings1!: (val: typeof fixtureUsageInput.settings) => void;
    vi.spyOn(usage, "fetchUsageSettings").mockImplementation(
      () => new Promise((resolve) => { releaseSettings1 = resolve; }),
    );
    const ingestSpy = vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [],
      intervals: [],
      bytes: 0,
      complete: true,
      provenance: "cloud:ingest_files",
    });
    const fosSpy = vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({
      rows: [],
      complete: true,
    });

    const endIso = new Date(Date.now()).toISOString();
    const startIso = new Date(Date.now() - 6 * 3_600_000).toISOString();
    const storageUrl = `http://localhost/api/usage/current-storage?start=${encodeURIComponent(startIso)}&end=${encodeURIComponent(endIso)}`;

    const pDefault = handleCloudAnalyticalRequest(new Request(storageUrl));
    await new Promise((r) => setTimeout(r, 10));
    expect(ingestSpy).toHaveBeenCalledTimes(1);
    expect(fosSpy).toHaveBeenCalledTimes(1);

    releaseSettings1({ ...fixtureUsageInput.settings, enabled: true, min_billed_days: 30 });
    const resDefault = await pDefault;
    expect(resDefault?.status).toBe(200);
    expect(ingestSpy).toHaveBeenCalledTimes(1);
    expect(fosSpy).toHaveBeenCalledTimes(1);

    // 2. Non-default min_billed_days (15): speculative signal is aborted and both reads re-run with min_billed_days = 15.
    ingestSpy.mockClear();
    fosSpy.mockClear();
    const ingestSignals: Array<AbortSignal | undefined> = [];
    ingestSpy.mockImplementation(async (_range, _identity, _read, opts) => {
      ingestSignals.push(opts?.signal);
      return { outputs: [], intervals: [], bytes: 0, complete: true, provenance: "cloud:ingest_files" };
    });
    let releaseSettings2!: (val: typeof fixtureUsageInput.settings) => void;
    vi.spyOn(usage, "fetchUsageSettings").mockImplementation(
      () => new Promise((resolve) => { releaseSettings2 = resolve; }),
    );

    const pCustom = handleCloudAnalyticalRequest(new Request(storageUrl));
    await new Promise((r) => setTimeout(r, 10));
    expect(ingestSpy).toHaveBeenCalledTimes(1);
    expect(ingestSignals[0]?.aborted).toBe(false);

    releaseSettings2({ ...fixtureUsageInput.settings, enabled: true, min_billed_days: 15 });
    const resCustom = await pCustom;
    expect(resCustom?.status).toBe(200);
    expect(ingestSignals[0]?.aborted).toBe(true);
    expect(ingestSpy).toHaveBeenCalledTimes(2);
    expect(ingestSpy.mock.calls[1][3]?.minimumBilledDays).toBe(15);
    expect(fosSpy).toHaveBeenCalledTimes(2);
  });

  it("short-circuits scoring scans with zero Parquet reads when edge_score is disabled or labels lack minimum samples", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["status"]));
    for (const route of ["analytics", "threshold-preview?threshold=75", "evaluation", "evaluation/per-reason", "curves"]) {
      const res = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/scoring/${route}`),
      );
      expect(res?.status).toBe(200);
      expect(await res!.json()).toMatchObject({
        supported: false, available: false, reason: "scoring_fields_not_present",
      });
    }
    expect(ensureCloudRange).not.toHaveBeenCalled();

    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["edge_score"]));
    const prevFetch = globalThis.fetch;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (url.includes("/scoring/labels")) return Response.json({ labels: [] });
      return prevFetch(input, init);
    }));
    const evalRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/evaluation"),
    );
    expect(await evalRes!.json()).toMatchObject({ n_good: 0, n_bad: 0, has_min_samples: false, auc: null });
    const perReasonRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/evaluation/per-reason"),
    );
    expect(await perReasonRes!.json()).toMatchObject({ buckets: [], n_good: 0, n_bad: 0, has_min_samples_overall: false });
    const curvesRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/curves"),
    );
    expect(await curvesRes!.json()).toMatchObject({ has_min_samples: false, n_good: 0, n_bad: 0, auc: null });
    expect(ensureCloudRange).not.toHaveBeenCalled();

    // When analytics runs with edge_score enabled, pass-1 projects ONLY narrow scoring columns (no url/ua/ip)
    // and passes requireAnyColumns so unscored files are skipped after footer probes.
    await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/analytics?since_hours=24"),
    );
    expect(ensureCloudRange).toHaveBeenCalledTimes(1);
    const analyticsProjection = vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection;
    const projectedCols = analyticsProjection?.columns ?? [];
    for (const heavy of ["url", "ua", "ip", "status", "country"]) {
      expect(projectedCols).not.toContain(heavy);
    }
    expect(analyticsProjection?.requireAnyColumns).toEqual(["edge_score"]);
    expect(analyticsProjection?.preferWholeUpToBytes).toBe(512 * 1024);

    vi.mocked(ensureCloudRange).mockClear();
    await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/score-distribution?since_hours=24"),
    );
    expect(vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection).toMatchObject({
      columns: [...SCORING_CORE_COLUMNS],
      requireAnyColumns: ["edge_score"],
      preferWholeUpToBytes: 512 * 1024,
    });

    vi.mocked(ensureCloudRange).mockClear();
    await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/services/svc-1/scoring/sessions/sid-1/events?since_days=7"),
    );
    expect(vi.mocked(ensureCloudRange).mock.calls[0]?.[4]?.projection).toMatchObject({
      requireAnyColumns: ["edge_score", "edge_sid"],
      preferWholeUpToBytes: 512 * 1024,
    });
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set<string>());
  });

  it("omits earliest_log_at and latest_log_at when a dashboard window has zero requests so throwIfStaleAggregates does not throw StaleDashboardViewError", async () => {
    const dashboardClient = await import("./dashboard/client");
    const { throwIfStaleAggregates } = await import("@/lib/api");
    const from = "2026-11-28T18:28:00.000Z";
    const to = "2026-11-28T19:28:00.000Z";
    const runSpy = vi.spyOn(dashboardClient, "runInWorker").mockResolvedValue({
      from,
      to,
      totalRequests: 0,
      hasBytes: false,
      buckets: [],
      cards: { country: { total: 0, distinct: 0, top: [] } },
      stats: { listed: 0, fetched: 0, cached: 0, cdnHits: 0, rows: 0, bytes: 0, elapsedMs: 1 },
    } as never);
    vi.stubGlobal("fetch", vi.fn(async () => new Response(null, { status: 204 })));

    const payload = JSON.stringify({
      start_time: from,
      end_time: to,
      chart_metric: "requests",
      chart_interval: "1 minute",
    });

    const bundleRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/bundle", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: payload,
      }),
    );
    expect(bundleRes?.status).toBe(200);
    const bundleBody = await bundleRes!.json();
    expect(bundleBody.summary.total_requests).toBe(0);
    expect(bundleBody.aggregates.total_rows).toBe(0);
    expect(bundleBody.aggregates.earliest_log_at).toBeNull();
    expect(bundleBody.aggregates.latest_log_at).toBeNull();
    expect(() =>
      throwIfStaleAggregates(bundleBody.aggregates, { startTime: from, endTime: to }, false),
    ).not.toThrow();

    const aggsRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: payload,
      }),
    );
    expect(aggsRes?.status).toBe(200);
    const aggsBody = await aggsRes!.json();
    expect(aggsBody.total_rows).toBe(0);
    expect(aggsBody.earliest_log_at).toBeNull();
    expect(aggsBody.latest_log_at).toBeNull();
    expect(() =>
      throwIfStaleAggregates(aggsBody, { startTime: from, endTime: to }, false),
    ).not.toThrow();

    runSpy.mockResolvedValueOnce({
      from,
      to,
      totalRequests: 5,
      hasBytes: true,
      buckets: [{ t: Date.parse(from), requests: 5, bytes: 500, s4xx: 0, s5xx: 0, hits: 2, cacheRows: 5 }],
      cards: { country: { total: 5, distinct: 1, top: [{ value: "US", count: 5 }] } },
      stats: { listed: 1, fetched: 1, cached: 0, cdnHits: 0, rows: 5, bytes: 128, elapsedMs: 1 },
    } as never);
    const nonEmptyRes = await handleCloudAnalyticalRequest(
      new Request("http://localhost/api/dashboard/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: payload,
      }),
    );
    expect(nonEmptyRes?.status).toBe(200);
    const nonEmptyBody = await nonEmptyRes!.json();
    expect(nonEmptyBody.earliest_log_at).toBe(from);
    expect(nonEmptyBody.latest_log_at).toBe(to);
  });

  it("loads projected request logs with service_id and requireAnyColumns rid for GET /rum/request-log and rejects POST", async () => {
    const mockContext = (sqlHandler: (sql: string) => Record<string, unknown>[]) => ({
      assertCurrent: () => {},
      release: vi.fn(),
      getPresentColumns: async () => new Set<string>(),
      getCustomColumnTypes: () => new Map(),
      querySql: async (sql: string) => sqlHandler(sql),
      executeSql: async (sql: string) => sqlHandler(sql),
    }) as unknown as DuckDBReadContext;

    vi.mocked(ensureCloudRange).mockClear();
    vi.mocked(ensureCloudRange).mockImplementation(async () =>
      mockContext((sql) => {
        if (sql.includes("FROM requests") && sql.includes("WHERE rid = 'rid00001'")) {
          return [{
            ts_ms: Date.parse("2026-11-05T12:00:00.000Z"),
            rid: "rid00001",
            method: "GET",
            url: "/api/pay",
            host: "shop.example",
            status: 200,
            cache: "MISS",
            pop: "DFW",
            country: "US",
            city: "Dallas",
            region: "TX",
            asn: 15169,
            elapsed_ms: 42.5,
            ttfb_ms: 12.1,
            resp_bytes: 1024,
            client_ip: "198.51.100.7",
            ua: "Mozilla/5.0",
            proto: "HTTP/2",
            tls: "1.3",
          }];
        }
        return [];
      }),
    );

    try {
      const getRes = await handleCloudAnalyticalRequest(
        new Request(
          "http://localhost/api/services/svc-1/rum/request-log?req_id=rid00001&timestamp=2026-11-05T12:00:00Z",
        ),
      );
      expect(getRes?.status).toBe(200);
      expect(ensureCloudRange).toHaveBeenCalledTimes(1);
      const call = vi.mocked(ensureCloudRange).mock.calls[0];
      expect(call[0]).toBe("2026-11-05T10:00:00.000Z");
      expect(call[1]).toBe("2026-11-05T14:00:00.000Z");
      expect(call[3]).toEqual(["request"]);
      expect(call[4]?.projection).toMatchObject({
        requireAnyColumns: ["rid"],
      });
      expect(call[4]?.projection?.columns).toEqual(expect.arrayContaining(["rid", "service_id"]));
      expect(await getRes?.json()).toMatchObject({
        found: true,
        req_id: "rid00001",
        request: {
          rid: "rid00001",
          method: "GET",
          elapsed_ms: 42.5,
        },
      });

      const postRes = await handleCloudAnalyticalRequest(
        new Request("http://localhost/api/services/svc-1/rum/request-log?req_id=rid00001", {
          method: "POST",
        }),
      );
      expect(postRes?.status).toBe(501);
    } finally {
      vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("enriches unfiltered /rum/analytics rollups and filtered raw /rum/analytics scans with two-step request-log edge latencies", async () => {
    const rollupAnswer = await import("./rollup-answer");
    const from = "2026-11-05T11:00:00.000Z";
    const to = "2026-11-05T12:00:00.000Z";
    const t0 = Date.parse("2026-11-05T11:10:00.000Z");
    const t1 = Date.parse("2026-11-05T11:20:00.000Z");

    const runMockSql = (sql: string) => {
      if (sql.includes("LIMIT 10000") && sql.includes("FROM client_vitals")) {
        return [{ rid: "rid-url-1", ts: t1 }, { rid: "rid-url-1", ts: t0 }];
      }
      if (sql.includes("SELECT rid, AVG(TRY_CAST(elapsed AS DOUBLE)") && sql.includes("FROM requests")) {
        return [{ rid: "rid-url-1", edge_ms: 55.25, req_asn: 15169 }];
      }
      if (sql.includes("FROM ttlb_rows v LEFT JOIN req_edge r")) {
        const hasJoinedEdge = sql.includes("55.25::DOUBLE");
        if (sql.includes("v.resource_url AS url")) {
          return [{
            url: "/api/pay",
            requests: 1,
            avg_ms: 420,
            p50_ms: 420,
            p95_ms: 420,
            p99_ms: 420,
            matched_requests: hasJoinedEdge ? 1 : 0,
            edge_avg_ms: hasJoinedEdge ? 55.25 : null,
            edge_p50_ms: hasJoinedEdge ? 55.25 : null,
            edge_p95_ms: hasJoinedEdge ? 55.25 : null,
            edge_p99_ms: hasJoinedEdge ? 55.25 : null,
          }];
        }
        return [{
          asn_key: 15169,
          requests: 1,
          avg_ms: 420,
          p50_ms: 420,
          p95_ms: 420,
          p99_ms: 420,
          matched_requests: hasJoinedEdge ? 1 : 0,
          edge_avg_ms: hasJoinedEdge ? 55.25 : null,
          edge_p50_ms: hasJoinedEdge ? 55.25 : null,
          edge_p95_ms: hasJoinedEdge ? 55.25 : null,
          edge_p99_ms: hasJoinedEdge ? 55.25 : null,
        }];
      }
      return [];
    };

    vi.mocked(ensureCloudRange).mockImplementation(async () => ({
      assertCurrent: () => {},
      release: vi.fn(),
      getPresentColumns: async () => new Set<string>(),
      getCustomColumnTypes: () => new Map(),
      querySql: async (sql: string) => runMockSql(sql),
      executeSql: async (sql: string) => runMockSql(sql),
    }) as unknown as DuckDBReadContext);

    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum" && url.searchParams.get("view") === "raw") {
        return Response.json({
          files: [{
            key: "processed/rum/client_vitals/f1.parquet",
            start: from,
            end: to,
            size: 100,
          }],
          next_cursor: null,
          complete: true,
        });
      }
      if (url.pathname === "/api/services") {
        return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true } }] });
      }
      if (url.pathname === "/api/log-fields/catalog") {
        return Response.json({ groups: [], fields: [] });
      }
      return Response.json({ latest_log_at: to });
    }));

    const rollupSpy = vi.spyOn(rollupAnswer, "answerFromRollup").mockResolvedValue({
      no_data: false,
      is_mock: false,
      estimated: false,
      beacon_count: 2,
      pageview_count: 2,
      interaction_count: 0,
      error_count: 0,
      vitals: {},
      worst_pages: [],
      slowest_urls: [],
      slowest_networks: [],
      errors: [],
      trends: { timestamps: [], lcp: [], cls: [], fcp: [], ttfb: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
      environments: { browsers: {}, os: {}, devices: {} },
    });

    try {
      vi.mocked(ensureCloudRange).mockClear();
      const rollupRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`),
      );
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(rollupRes?.status).toBe(200);
      const rollupBody = await rollupRes!.json();
      expect(rollupBody.slowest_urls).toEqual([
        expect.objectContaining({ url: "/api/pay", matched_requests: 1, edge_avg: 55.25, edge_p95: 55.25 }),
      ]);
      expect(rollupBody.slowest_networks).toEqual([
        expect.objectContaining({ asn: "AS15169", matched_requests: 1, edge_avg: 55.25 }),
      ]);
      expect(vi.mocked(ensureCloudRange).mock.calls.map((c) => c[3])).toEqual([["rum"], ["request"]]);
      expect(vi.mocked(ensureCloudRange).mock.calls[0]?.[4]).toEqual({
        serviceId: "svc-1",
        rumTables: ["vitals"],
        prefetchedManifest: {
          dataset: "rum",
          from,
          to,
          manifest: {
            complete: true,
            files: [{ key: "processed/rum/client_vitals/f1.parquet", start: from, end: to, size: 100 }],
          },
        },
      });
      expect(vi.mocked(ensureCloudRange).mock.calls[1]?.[0]).toBe(new Date(t0 - 600_000).toISOString());
      expect(vi.mocked(ensureCloudRange).mock.calls[1]?.[1]).toBe(new Date(t1 + 600_000).toISOString());

      vi.mocked(ensureCloudRange).mockClear();
      const filteredRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&device_type=Desktop`),
      );
      expect(filteredRes?.status).toBe(200);
      const filteredBody = await filteredRes!.json();
      expect(filteredBody.slowest_urls).toEqual([
        expect.objectContaining({ url: "/api/pay", matched_requests: 1, edge_avg: 55.25 }),
      ]);
      expect(vi.mocked(ensureCloudRange).mock.calls.map((c) => c[3])).toEqual([["rum"], ["request"]]);

      vi.mocked(ensureCloudRange).mockClear();
      rollupSpy.mockClear();
      const deferredRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&defer_resources=1`),
      );
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(vi.mocked(ensureCloudRange)).not.toHaveBeenCalled();
      const deferredBody = await deferredRes!.json();
      expect(deferredBody.beacon_count).toBe(2);
      expect(deferredBody.slowest_urls).toEqual([]);

      const resourcesRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&resources_only=1`),
      );
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(resourcesRes?.status).toBe(200);
      const resourcesBody = await resourcesRes!.json();
      expect(resourcesBody.slowest_urls).toEqual([
        expect.objectContaining({ url: "/api/pay", matched_requests: 1, edge_avg: 55.25 }),
      ]);
      expect(resourcesBody.slowest_networks).toEqual([
        expect.objectContaining({ asn: "AS15169", matched_requests: 1, edge_avg: 55.25 }),
      ]);
    } finally {
      vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("reads newest 1h first for >1h /rum/live-events and widens only when fewer than limit events exist", async () => {
    const tEnd = Date.UTC(2027, 0, 15, 12, 0, 0);
    const tStart = tEnd - 24 * 3_600_000;
    const from = new Date(tStart).toISOString();
    const to = new Date(tEnd).toISOString();
    const oneHourAgo = new Date(tEnd - 3_600_000).toISOString();
    const fourHoursAgo = new Date(tEnd - 4 * 3_600_000).toISOString();
    const sixteenHoursAgo = new Date(tEnd - 16 * 3_600_000).toISOString();

    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/services") {
        return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true } }] });
      }
      if (url.pathname === "/api/log-fields/catalog") {
        return Response.json({ groups: [], fields: [] });
      }
      return Response.json({ latest_log_at: to });
    }));

    const mkRead = (windowStart: string, eventsForFull: number) =>
      ({
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set<string>(),
        getCustomColumnTypes: () => new Map(),
        querySql: async (sql: string) => runLiveSql(sql, windowStart, eventsForFull),
        executeSql: async (sql: string) => runLiveSql(sql, windowStart, eventsForFull),
      }) as unknown as DuckDBReadContext;

    const runLiveSql = (sql: string, windowStart: string, count: number) => {
      if (sql.includes("FROM client_vitals") && !sql.includes("metric_name = 'TTFB'") && (count === 0 || windowStart === oneHourAgo || windowStart === from)) {
        return Array.from({ length: count }, (_, idx) => ({
          event_type: "pageview",
          ts_ms: tEnd - 1_000 * (idx + 1),
          metric_name: "LCP",
          metric_value: 1200 + idx,
          page_url: "/home",
          raw_page_url: "/home",
          browser_name: "Chrome",
          os_name: "macOS",
          device_type: "Desktop",
          country: "US",
          region: "CA",
          city: "SF",
          pop: "SJC",
          tls: "TLSv1.3",
          ttfb: null,
          session_id: `s-${idx}`,
          req_id: null,
          resource_url: null,
        }));
      }
      return [];
    };

    try {
      vi.mocked(ensureCloudRange).mockImplementation(async (rangeFrom) => mkRead(rangeFrom, 2));
      vi.mocked(ensureCloudRange).mockClear();
      const fullRes = await handleCloudAnalyticalRequest(
        new Request(
          `http://localhost/api/services/svc-1/rum/live-events?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&limit=2`,
        ),
      );
      expect(fullRes?.status).toBe(200);
      expect(await fullRes!.json()).toHaveLength(2);
      expect(vi.mocked(ensureCloudRange).mock.calls.map((c) => c[0])).toEqual([oneHourAgo]);

      vi.mocked(ensureCloudRange).mockImplementation(async (rangeFrom) =>
        mkRead(rangeFrom, rangeFrom === from ? 2 : 0),
      );
      vi.mocked(ensureCloudRange).mockClear();
      const widenedRes = await handleCloudAnalyticalRequest(
        new Request(
          `http://localhost/api/services/svc-1/rum/live-events?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&limit=2`,
        ),
      );
      expect(widenedRes?.status).toBe(200);
      expect(await widenedRes!.json()).toHaveLength(2);
      expect(vi.mocked(ensureCloudRange).mock.calls.map((c) => c[0])).toEqual([
        oneHourAgo,
        fourHoursAgo,
        sixteenHoursAgo,
        from,
      ]);
    } finally {
      vi.mocked(ensureCloudRange).mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("skips DuckDB ensureCloudRange completely on /rum rollup when raw manifest has only client_errors or zero-row client_vitals", async () => {
    setCloudModeRuntime(true);
    const rollupAnswer = await import("./rollup-answer");
    const t0 = Date.parse("2026-11-10T00:00:00Z");
    const from = new Date(t0).toISOString();
    const to = new Date(t0 + 3_600_000).toISOString();
    let filesPayload: Array<Record<string, unknown>> = [
      { key: "processed/rum/client_errors/e1.parquet", start: from, end: to, size: 120, rows: 5 },
      { key: "processed/rum/client_vitals/v0.parquet", start: from, end: to, size: 64, rows: 0 },
    ];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(
        typeof input === "string" ? input : input instanceof URL ? input.href : input.url,
        "http://localhost",
      );
      if (url.pathname === "/api/files" && url.searchParams.get("dataset") === "rum" && url.searchParams.get("view") === "raw") {
        return Response.json({ files: filesPayload, next_cursor: null, complete: true });
      }
      if (url.pathname === "/api/services") {
        return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true } }] });
      }
      if (url.pathname === "/api/log-fields/catalog") {
        return Response.json({ groups: [], fields: [] });
      }
      return Response.json({ latest_log_at: to });
    }));
    const rollupSpy = vi.spyOn(rollupAnswer, "answerFromRollup").mockResolvedValue({
      no_data: false, is_mock: false, estimated: false,
      beacon_count: 1, pageview_count: 0, interaction_count: 0, error_count: 1,
      vitals: {}, worst_pages: [], slowest_urls: [], slowest_networks: [], errors: [],
      trends: { timestamps: [], lcp: [], cls: [], fcp: [], ttfb: [], error_rate: [], pageviews: [], interactions: [], errors: [] },
      environments: { browsers: {}, os: {}, devices: {} },
    });
    const prewarmSpy = vi.spyOn(getDuckDBEngine(), "prewarm");

    try {
      vi.mocked(ensureCloudRange).mockClear();
      prewarmSpy.mockClear();
      const res = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`),
      );
      expect(res?.status).toBe(200);
      expect(rollupSpy).toHaveBeenCalledTimes(1);
      expect(vi.mocked(ensureCloudRange)).not.toHaveBeenCalled();
      expect(prewarmSpy).not.toHaveBeenCalled();

      filesPayload = [];
      const emptyRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`),
      );
      expect(emptyRes?.status).toBe(200);
      expect(vi.mocked(ensureCloudRange)).not.toHaveBeenCalled();
      expect(prewarmSpy).not.toHaveBeenCalled();
    } finally {
      prewarmSpy.mockRestore();
      rollupSpy.mockRestore();
    }
  });

  it("coalesces concurrent /api/usage/* endpoint computation while keeping current-storage billing isolated", async () => {
    setCloudModeRuntime(true);
    const from = "2026-11-10T00:00:00.000Z";
    const to = "2026-11-11T00:00:00.000Z";
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue(fixtureUsageInput.settings);
    const input = { ...fixtureUsageInput, rows: { ...fixtureUsageInput.rows, fos_usage: [] } };
    const summary = usage.summarizeUsage(input);
    vi.spyOn(usage, "fetchUsageSummary").mockResolvedValue({
      ...summary, input, summary, lines: [], totalUsd: 0,
    });
    vi.spyOn(usage, "fetchUsageKindWithCoverage").mockResolvedValue({ rows: [], complete: true });
    vi.spyOn(usage, "fetchCloudStorageInventory").mockResolvedValue({
      intervals: [], complete: true, snapshotId: "snap-1", observedAt: Date.parse(from), provenance: "cloud:inventory",
    });
    vi.spyOn(usage, "fetchIngestDeletedIntervals").mockResolvedValue({
      outputs: [], intervals: [], bytes: 0, complete: true, provenance: "cloud:ingest_files",
    });
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/api/admin/usage/platform")) {
        return Response.json({
          platform: { source: "fastly", storage: { status: "ok" }, compute: { status: "ok" }, ngwaf: { status: "not_configured" } },
          compute_billing: { services: [] },
        });
      }
      if (url.includes("/api/admin/usage/compute-billing")) {
        return Response.json({ services: [], secret_store: { secrets: 0 } });
      }
      return Response.json({});
    }));

    const buildSpy = vi.spyOn(usageEndpoints, "buildCloudUsageEndpoints");
    const qs = `start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&by=hour`;
    const [opsRes, bwRes, logRes, storageRes] = await Promise.all([
      handleCloudAnalyticalRequest(new Request(`http://localhost/api/usage/operations?${qs}`)),
      handleCloudAnalyticalRequest(new Request(`http://localhost/api/usage/bandwidth?${qs}`)),
      handleCloudAnalyticalRequest(new Request(`http://localhost/api/usage/log-activity?${qs}`)),
      handleCloudAnalyticalRequest(new Request(`http://localhost/api/usage/current-storage?${qs}`)),
    ]);
    expect(opsRes?.status).toBe(200);
    expect(bwRes?.status).toBe(200);
    expect(logRes?.status).toBe(200);
    expect(storageRes?.status).toBe(200);
    expect(buildSpy).toHaveBeenCalledTimes(2);

    const opsRepeat = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/operations?${qs}`),
    );
    expect(opsRepeat?.status).toBe(200);
    expect(buildSpy).toHaveBeenCalledTimes(2);
    buildSpy.mockRestore();
  });

  it("dispatches GET /api/usage/rum-breakdown unchunked and falls back to cloudRumUsageChunked over budget", async () => {
    const from = "2026-11-10T00:00:00.000Z";
    const to = "2026-11-11T00:00:00.000Z";
    const qs = `start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`;
    vi.spyOn(usage, "fetchUsageSettings").mockResolvedValue({
      ...fixtureUsageInput.settings,
      class_a_rate_per_1k: 0.005,
    });

    const unchunkedDatasets: string[][] = [];
    const unchunkedProjections: unknown[] = [];
    const unchunkedSql: string[] = [];
    vi.mocked(ensureCloudRange).mockImplementationOnce(async (_from, _to, _signal, datasets, options) => {
      unchunkedDatasets.push([...(datasets ?? [])]);
      unchunkedProjections.push(options?.projection);
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set<string>(),
        getCustomColumnTypes: () => new Map(),
        executeSql: async (sql: string) => {
          unchunkedSql.push(sql);
          return [{ date: "2026-11-10", beacons: 1200 }];
        },
      } as unknown as DuckDBReadContext;
    });

    const unchunkedRes = await handleCloudAnalyticalRequest(
      new Request(`http://localhost/api/usage/rum-breakdown?${qs}`),
    );
    expect(unchunkedRes?.status).toBe(200);
    expect(unchunkedDatasets).toEqual([["rum"]]);
    expect(unchunkedProjections).toEqual([
      {
        columns: ["timestamp", "ts_ms", "req_id", "request_event_id", "client_id", "cid", "event_id", "metric_name", "service_id"],
      },
    ]);
    expect(unchunkedSql[0]).toContain("COUNT(DISTINCT beacon_id)");
    expect(await unchunkedRes?.json()).toMatchObject({
      data: [
        {
          date: "2026-11-10",
          beacon_count: 1200,
          estimated_class_a_ops: 1200,
          estimated_cost_usd: 0.006,
        },
      ],
      total_beacons: 1200,
      total_estimated_class_a: 1200,
      total_estimated_cost_usd: 0.006,
      class_a_rate_per_1k: 0.005,
      average_beacons_per_day: 1200,
    });

    const MiB = 1024 * 1024;
    const chunkSql: string[] = [];
    let chunkIdx = 0;
    const chunkRows = [
      [
        { date: "2026-11-10", beacon_id: "b-1" },
        { date: "2026-11-10", beacon_id: "b-2" },
      ],
      [
        { date: "2026-11-10", beacon_id: "b-2" },
        { date: "2026-11-10", beacon_id: "b-3" },
      ],
    ];
    vi.mocked(ensureCloudRange).mockImplementation(async (winFrom, winTo) => {
      if ((Date.parse(String(winTo)) - Date.parse(String(winFrom))) / 3_600_000 > 6) {
        throw new CloudBudgetError("over", { unit: "bytes", needed: 129 * MiB, limit: 64 * MiB });
      }
      const rows = chunkRows[chunkIdx++] ?? [];
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set<string>(),
        getCustomColumnTypes: () => new Map(),
        executeSql: async (sql: string) => {
          chunkSql.push(sql);
          return rows;
        },
      } as unknown as DuckDBReadContext;
    });

    try {
      const chunkedRes = await handleCloudAnalyticalRequest(
        new Request(`http://localhost/api/usage/rum-breakdown?${qs}`),
      );
      expect(chunkedRes?.status).toBe(200);
      expect(chunkSql.length).toBeGreaterThanOrEqual(4);
      expect(chunkSql[0]).toContain("SELECT DISTINCT strftime(epoch_ms(ts_ms), '%Y-%m-%d') AS date, beacon_id FROM events");
      expect(await chunkedRes?.json()).toMatchObject({
        data: [
          {
            date: "2026-11-10",
            beacon_count: 3,
            estimated_class_a_ops: 3,
            estimated_cost_usd: 0.000015,
          },
        ],
        total_beacons: 3,
        total_estimated_class_a: 3,
        total_estimated_cost_usd: 0.000015,
        class_a_rate_per_1k: 0.005,
        average_beacons_per_day: 3,
      });
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("writes terraform export ZIP bytes in insertion order with a zero DOS date", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ "logging.tf": "L1", instructions: "# R" })));
    const toHex = (bytes: Uint8Array) => Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    const provRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/provision/terraform/export", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    }));
    const svcRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/services/svc-zip-1/terraform/export"));
    const provHex = toHex(new Uint8Array(await provRes!.arrayBuffer()));
    expect(toHex(new Uint8Array(await svcRes!.arrayBuffer()))).toBe(provHex);
    expect(provHex).toMatchInlineSnapshot(`"504b030414000008000000000000cc12cb4c02000000020000000a0000006c6f6767696e672e74664c31504b030414000008000000000000d135abd5030000000300000009000000524541444d452e6d64232052504b0102140014000008000000000000cc12cb4c02000000020000000a00000000000000000000000000000000006c6f6767696e672e7466504b0102140014000008000000000000d135abd5030000000300000009000000000000000000000000002a000000524541444d452e6d64504b050600000000020002006f000000540000000000"`);
  });

  it("builds valid CRC32 stored ZIP archives for POST /api/provision/terraform/export and GET /api/services/{id}/terraform/export", async () => {
    function expectedCrc32(data: Uint8Array): number {
      let crc = 0xffffffff;
      for (let i = 0; i < data.length; i += 1) {
        crc ^= data[i];
        for (let j = 0; j < 8; j += 1) {
          crc = (crc >>> 1) ^ (crc & 1 ? 0xedb88320 : 0);
        }
      }
      return (crc ^ 0xffffffff) >>> 0;
    }

    function parseStoredZip(bytes: Uint8Array): Record<string, { content: string; localCrc: number; centralCrc: number }> {
      const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      const decoder = new TextDecoder();
      let offset = 0;
      const localEntries: Array<{ name: string; content: string; crc: number; bytes: Uint8Array }> = [];
      while (offset + 4 <= bytes.length && view.getUint32(offset, true) === 0x04034b50) {
        const crc = view.getUint32(offset + 14, true);
        const compSize = view.getUint32(offset + 18, true);
        const uncompSize = view.getUint32(offset + 22, true);
        const nameLen = view.getUint16(offset + 26, true);
        const extraLen = view.getUint16(offset + 28, true);
        expect(compSize).toBe(uncompSize);
        const name = decoder.decode(bytes.subarray(offset + 30, offset + 30 + nameLen));
        const dataStart = offset + 30 + nameLen + extraLen;
        const dataBytes = bytes.subarray(dataStart, dataStart + compSize);
        localEntries.push({ name, content: decoder.decode(dataBytes), crc, bytes: dataBytes });
        offset = dataStart + compSize;
      }

      const result: Record<string, { content: string; localCrc: number; centralCrc: number }> = {};
      for (const entry of localEntries) {
        expect(view.getUint32(offset, true)).toBe(0x02014b50);
        const centralCrc = view.getUint32(offset + 16, true);
        const nameLen = view.getUint16(offset + 28, true);
        const extraLen = view.getUint16(offset + 30, true);
        const commentLen = view.getUint16(offset + 32, true);
        const centralName = decoder.decode(bytes.subarray(offset + 46, offset + 46 + nameLen));
        expect(centralName).toBe(entry.name);
        expect(entry.crc).toBe(expectedCrc32(entry.bytes));
        expect(centralCrc).toBe(entry.crc);
        result[entry.name] = { content: entry.content, localCrc: entry.crc, centralCrc };
        offset += 46 + nameLen + extraLen + commentLen;
      }

      expect(view.getUint32(offset, true)).toBe(0x06054b50);
      expect(view.getUint16(offset + 8, true)).toBe(localEntries.length);
      expect(offset + 22).toBe(bytes.length);
      return result;
    }

    const previewFiles = {
      instructions: "# Apply to fastly_service_vcl",
      "logging_service.tf.json": '{"resource":{"fastly_service_logging_s3":{"fla":{}}}}',
      "capture_snippets/deliver.vcl": "log { ... }",
    };

    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      if (path === "/api/provision/terraform/preview" && init?.method === "POST") {
        return Response.json(previewFiles);
      }
      if (path === "/api/services/svc-zip-1/terraform/preview") {
        return Response.json(previewFiles);
      }
      if (path === "/api/services/svc-err/terraform/preview") {
        return Response.json({ detail: "not_found" }, { status: 404 });
      }
      throw new Error(`Unexpected fetch: ${path}`);
    }));

    const provRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/provision/terraform/export", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ logging_service_id: "svc-zip-1", service_only: true }),
    }));
    expect(provRes?.status).toBe(200);
    expect(provRes?.headers.get("content-type")).toBe("application/zip");
    expect(provRes?.headers.get("content-disposition")).toBe('attachment; filename="fastly-log-analysis-terraform.zip"');
    const provEntries = parseStoredZip(new Uint8Array(await provRes!.arrayBuffer()));
    expect(Object.keys(provEntries).sort()).toEqual(["README.md", "capture_snippets/deliver.vcl", "logging_service.tf.json"]);
    expect(provEntries["README.md"].content).toBe(previewFiles.instructions);
    expect(provEntries["logging_service.tf.json"].content).toBe(previewFiles["logging_service.tf.json"]);

    const svcRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/services/svc-zip-1/terraform/export"));
    expect(svcRes?.status).toBe(200);
    expect(svcRes?.headers.get("content-type")).toBe("application/zip");
    expect(svcRes?.headers.get("content-disposition")).toBe('attachment; filename="fastly-log-analysis-svc-zip-1-terraform.zip"');
    const svcEntries = parseStoredZip(new Uint8Array(await svcRes!.arrayBuffer()));
    expect(svcEntries["README.md"].content).toBe(previewFiles.instructions);
    expect(svcEntries["capture_snippets/deliver.vcl"].content).toBe(previewFiles["capture_snippets/deliver.vcl"]);

    const errRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/services/svc-err/terraform/export"));
    expect(errRes?.status).toBe(404);
  });

  it("loads the combined [min(start, baseline_start), max(end, baseline_end)] range and projects BubbleUp columns for POST /api/dashboard/bubbleup", async () => {
    const prevRole = useSessionRoleStore.getState().role;
    useSessionRoleStore.getState().setRole("analyst");
    try {
      vi.mocked(ensureCloudRange).mockClear();
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bubbleup", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-06T00:00:00Z",
          end_time: "2026-11-06T01:00:00Z",
          baseline_start_time: "2026-11-05T00:00:00Z",
          baseline_end_time: "2026-11-05T01:00:00Z",
          filters: { ja3: { mode: "include", values: ["fp-1"] } },
        }),
      }));
      expect(res?.status).toBe(200);
      expect(vi.mocked(ensureCloudRange)).toHaveBeenCalledTimes(1);
      const [from, to, _signal, kinds, options] = vi.mocked(ensureCloudRange).mock.calls[0]!;
      expect(Date.parse(from)).toBe(Date.parse("2026-11-05T00:00:00Z"));
      expect(Date.parse(to)).toBe(Date.parse("2026-11-06T01:00:00Z"));
      expect(kinds).toEqual(["request"]);
      expect(options?.projection?.columns).toEqual(expect.arrayContaining([
        "ts_ms", "status", "cache", "pop", "country", "asn", "method", "proto",
        "host", "resp_header_content_encoding", "url", "ip", "edge_sid", "ja3",
      ]));

      vi.mocked(ensureCloudRange).mockClear();
      const emptyBaselineRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bubbleup", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          start_time: "2026-11-06T00:00:00Z",
          end_time: "2026-11-06T01:00:00Z",
          baseline_start_time: "",
          baseline_end_time: "",
        }),
      }));
      expect(emptyBaselineRes?.status).toBe(200);
      const [emptyFrom, emptyTo] = vi.mocked(ensureCloudRange).mock.calls[0]!;
      expect(Date.parse(emptyFrom)).toBe(Date.parse("2026-11-06T00:00:00Z"));
      expect(Date.parse(emptyTo)).toBe(Date.parse("2026-11-06T01:00:00Z"));

      vi.mocked(ensureCloudRange).mockClear();
      const maskedRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bubbleup", {
        method: "POST",
        headers: { "content-type": "application/json", "x-mask-ips": "1" },
        body: JSON.stringify({
          start_time: "2026-11-06T00:00:00Z",
          end_time: "2026-11-06T01:00:00Z",
          filters: {
            client_ip: { mode: "include", values: ["203.0.113.1"] },
            edge_sid: { mode: "include", values: ["sid-secret"] },
            status: { mode: "include", values: ["500"] },
          },
        }),
      }));
      expect(maskedRes?.status).toBe(200);
      const [, , , , maskedOptions] = vi.mocked(ensureCloudRange).mock.calls[0]!;
      expect(maskedOptions?.projection?.columns).not.toContain("ip");
      expect(maskedOptions?.projection?.columns).not.toContain("client_ip");
      expect(maskedOptions?.projection?.columns).not.toContain("edge_sid");
      expect(maskedOptions?.projection?.columns).toContain("status");
    } finally {
      useSessionRoleStore.getState().setRole(prevRole);
    }
  });

  it("forwards maskIps to /rum/analytics and /rum/waterfall", async () => {
    const runMockSql = (sql: string) => {
      if (sql.includes("AS beacons")) {
        return [{ beacons: 3, pageviews: 3, interactions: 0, errors: 0, sampled: false }];
      }
      if (sql.includes("FROM page_w")) {
        return [{ page_url: "/checkout?ip=203.0.113.9", views: 3, errors: 0, avg_load_time: 1200, lcp_p75: 2100, cls_p75: 0.05, error_rate: 0 }];
      }
      if (sql.includes("FROM requests")) return [];
      if (sql.includes("FROM client_errors")) return [];
      if (sql.includes("SELECT sample_rate FROM client_vitals")) return [];
      if (sql.includes("FROM client_vitals") && sql.includes("metric_rating")) {
        return [{
          ts_ms: 1700000010000,
          req_id: "rid-wf-only",
          trace_id: "trace-wf-only",
          edge_sid: "sid-secret-wf",
          page_url: "/checkout?ip=203.0.113.9",
          metric_name: "LCP",
          metric_value: 2100,
          metric_rating: "good",
        }];
      }
      return [];
    };

    vi.mocked(ensureCloudRange).mockImplementation(async () => ({
      assertCurrent: () => {},
      release: vi.fn(),
      getPresentColumns: async () => new Set<string>(),
      getCustomColumnTypes: () => new Map(),
      querySql: async (sql: string) => runMockSql(sql),
      executeSql: async (sql: string) => runMockSql(sql),
    }) as unknown as DuckDBReadContext);

    try {
      const analyticsRes = await handleCloudAnalyticalRequest(new Request(
        "http://localhost/api/services/svc-1/rum/analytics?start_time=2023-11-14T22%3A00%3A00Z&end_time=2023-11-14T23%3A00%3A00Z",
        { headers: { "x-mask-ips": "1" } },
      ));
      expect(analyticsRes?.status).toBe(200);
      const analyticsBody = await analyticsRes!.json();
      expect(analyticsBody.worst_pages[0]?.path).toBe("/checkout?ip=0.0.0.0");
      expect(JSON.stringify(analyticsBody)).not.toContain("203.0.113.9");

      const waterfallRes = await handleCloudAnalyticalRequest(new Request(
        "http://localhost/api/services/svc-1/rum/waterfall?rid=rid-wf-only",
        { headers: { "x-mask-ips": "1" } },
      ));
      expect(waterfallRes?.status).toBe(200);
      const waterfallBody = await waterfallRes!.json();
      expect(waterfallBody.found).toBe(true);
      expect(waterfallBody.waterfall.edge_sid).toBe("[redacted]");
      expect(JSON.stringify(waterfallBody)).not.toContain("sid-secret-wf");
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("projects rumWaterfallColumns on /rum/waterfall and Dashboard RAW_CHART_METRICS columns on /dashboard/aggregates", async () => {
    vi.mocked(ensureCloudRange).mockClear();
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, "http://localhost");
      if (u.pathname === "/api/files") {
        return Response.json({ files: [], summary_files: [], next_cursor: null, complete: true });
      }
      return Response.json({ groups: [], fields: [], services: [{ service_id: "svc-1" }] });
    }));
    try {
      await handleCloudAnalyticalRequest(new Request(
        "http://localhost/api/services/svc-1/rum/waterfall?rid=rid-wf-proj&timestamp=2026-11-05T12:00:00Z",
      ));
      const wfCall = vi.mocked(ensureCloudRange).mock.calls.find((c) => c[3]?.includes("rum"));
      expect(wfCall?.[4]?.projection?.columns).toEqual(rumWaterfallColumns(true));

      vi.mocked(ensureCloudRange).mockClear();
      await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({
          start_time: "2026-11-05T11:00:00Z",
          end_time: "2026-11-05T12:00:00Z",
          chart_metric: "p95_latency",
          filters: { status: { mode: "include", values: ["200"] } },
        }),
      }));
      const dashCall = vi.mocked(ensureCloudRange).mock.calls[0];
      expect(dashCall?.[4]?.projection?.columns).toEqual(["timestamp", "ts_ms", "elapsed", "status"]);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("streams BubbleUp across the full target and baseline ranges without rawWindowFrom narrowing (P1-1)", async () => {
    const calls: Array<[string, string]> = [];
    vi.mocked(ensureCloudRange).mockImplementation(async (from, to) => {
      calls.push([String(from), String(to)]);
      if ((Date.parse(String(to)) - Date.parse(String(from))) / 3_600_000 > 6) {
        throw new CloudBudgetError("over", { unit: "bytes", needed: 100 * 1024 * 1024, limit: 64 * 1024 * 1024 });
      }
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set(["ts_ms", "status", "url", "country", "elapsed"]),
        getCustomColumnTypes: () => new Map(),
        executeSql: async (sql: string) => {
          if (sql.includes("AS n")) return [{ n: 10 }];
          return [];
        },
      } as unknown as DuckDBReadContext;
    });
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({ groups: [], fields: [], services: [{ service_id: "svc-1" }] })));
    try {
      const res = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/bubbleup", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({
          start_time: "2026-11-05T18:00:00Z",
          end_time: "2026-11-06T00:00:00Z",
          baseline_start_time: "2026-11-05T00:00:00Z",
          baseline_end_time: "2026-11-05T12:00:00Z",
        }),
      }));
      expect(res?.status).toBe(200);
      const body = await res!.json();
      expect(body).not.toHaveProperty("raw_window");
      expect(calls[0]).toEqual(["2026-11-05T00:00:00.000Z", "2026-11-06T00:00:00.000Z"]);
      expect(calls.some(([f, t]) => f === "2026-11-05T00:00:00.000Z" && Date.parse(t) <= Date.parse("2026-11-05T12:00:00Z"))).toBe(true);
      expect(calls.some(([, t]) => t === "2026-11-06T00:00:00.000Z")).toBe(true);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("surfaces errors and capped/partial flags instead of silently degrading (P1-4)", async () => {
    const from = "2026-11-05T11:00:00.000Z";
    const to = "2026-11-05T12:00:00.000Z";
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const u = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, "http://localhost");
      if (u.pathname === "/api/files" && u.searchParams.get("dataset") === "rum") {
        return Response.json({
          files: [{ key: "processed/rum/client_vitals/f1.parquet", start: from, end: to, size: 100 }],
          next_cursor: null,
          complete: true,
        });
      }
      if (u.pathname === "/api/services") {
        return Response.json({ services: [{ service_id: "svc-1", rum: { enabled: true }, active_log_field_ids: ["edge_score"] }] });
      }
      return Response.json({ groups: [], fields: [], latest_log_at: to });
    }));

    try {
      vi.mocked(ensureCloudRange).mockRejectedValueOnce(new Error("boom-rum-ttlb"));
      await expect(handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&resources_only=1`,
      ))).rejects.toThrow("boom-rum-ttlb");

      const manyRids = Array.from({ length: 10000 }, (_, i) => ({ rid: `rid-${i}`, ts: Date.parse(to) - i }));
      vi.mocked(ensureCloudRange).mockImplementation(async (_f, _t, _s, kinds) => ({
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set<string>(),
        getCustomColumnTypes: () => new Map(),
        executeSql: async (sql: string) => {
          if (kinds?.includes("rum") && sql.includes("LIMIT 10000")) return manyRids;
          if (kinds?.includes("request") && sql.includes("SELECT rid, AVG")) return [{ rid: "rid-0", edge_ms: 12, req_asn: 15169 }];
          return [];
        },
      }) as unknown as DuckDBReadContext);
      const cappedRes = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/rum/analytics?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}&resources_only=1`,
      ));
      expect(cappedRes?.status).toBe(200);
      expect(await cappedRes!.json()).toMatchObject({ capped: true });

      vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["edge_score"]));
      vi.mocked(ensureCloudRange).mockImplementation(async (_f, _t, _s, _k, opts) => {
        if (opts?.projection?.columns?.includes("ua")) {
          throw new CloudBudgetError("enrichment-over-budget");
        }
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "edge_score", "edge_sid", "edge_score_reason"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async (sql: string) => {
            if (sql.includes("ORDER BY edge_score DESC")) {
              return [{ timestamp: from, ts_ms: Date.parse(from), edge_sid: "sid-1", edge_score: 95, edge_score_l1: 1, edge_score_l2: 80, edge_cookie_compliance: "ok", edge_score_reason: "bad_bot" }];
            }
            return [];
          },
        } as unknown as DuckDBReadContext;
      });
      const scoringRes = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/scoring/top-flagged?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`,
      ));
      expect(scoringRes?.status).toBe(200);
      expect(await scoringRes!.json()).toMatchObject({ enrichment_partial: true });
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("blocks PII filters and field-values under analyst_masked and scrubs /rum/analytics resources_only", async () => {
    const prevRole = useSessionRoleStore.getState().role;
    useSessionRoleStore.getState().setRole("analyst_masked");
    try {
      const fvRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/field-values", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ field: "status", filters: { ip: { mode: "include", values: ["203.0.113.1"] } } }),
      }));
      expect(fvRes?.status).toBe(403);

      const aggRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/dashboard/aggregates", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          fields: [],
          include_time_series: true,
          include_map_data: false,
          filters: { client_ip: { mode: "include", values: ["203.0.113.1"] } },
        }),
      }));
      expect(aggRes?.status).toBe(403);

      const wfSidRes = await handleCloudAnalyticalRequest(new Request(
        "http://localhost/api/services/svc-1/rum/waterfall?edge_sid=esid-1",
      ));
      expect(wfSidRes?.status).toBe(403);
      expect(await wfSidRes?.json()).toEqual({
        detail: { error: "edge_sid_restricted", message: "Forbidden by PII masking policy" },
      });
    } finally {
      useSessionRoleStore.getState().setRole(prevRole);
    }
  });

  it("retries scoring top-flagged through queryCloudScoringChunked on DuckDB OOM while preserving scoringScans via copyScoringScan", async () => {
    const prevRole = useSessionRoleStore.getState().role;
    useSessionRoleStore.getState().setRole("admin");
    const from = "2026-11-10T00:00:00.000Z";
    const to = "2026-11-11T00:00:00.000Z";
    const pass1Sql: string[] = [];
    const enrichCalls: Array<{
      columns: readonly string[] | undefined;
      maxBytes: number | undefined;
      filters: unknown;
      requireAnyColumns: readonly string[] | undefined;
    }> = [];
    const chunkMaxBytes: Array<number | undefined> = [];
    let unchunkedThrown = false;
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["edge_score"]));
    vi.mocked(ensureCloudRange).mockImplementation(async (_winFrom, _winTo, _signal, _datasets, opts) => {
      const cols = opts?.projection?.columns;
      if (cols?.includes("ua")) {
        enrichCalls.push({
          columns: cols,
          maxBytes: opts?.projection?.maxBytes,
          filters: opts?.projection?.filters,
          requireAnyColumns: opts?.projection?.requireAnyColumns,
        });
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "edge_sid", "edge_score", "ip", "ua", "url", "status", "country"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => [{
            timestamp: from,
            ts_ms: Date.parse(from),
            edge_sid: "sid-oom-1",
            edge_score: 96,
            ip: "203.0.113.9",
            ua: "bot/1.0",
            url: "/login",
            status: 403,
            country: "US",
          }],
        } as unknown as DuckDBReadContext;
      }
      if (!unchunkedThrown) {
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "edge_score", "edge_sid", "edge_score_reason"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => {
            unchunkedThrown = true;
            throw new Error("Out of Memory Error: could not allocate block of size 262144");
          },
        } as unknown as DuckDBReadContext;
      }
      chunkMaxBytes.push(opts?.maxBytes);
      return {
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set(["ts_ms", "edge_score", "edge_sid", "edge_score_reason"]),
        getCustomColumnTypes: () => new Map(),
        executeSql: async (sql: string) => {
          pass1Sql.push(sql);
          return [{
            timestamp: from,
            ts_ms: Date.parse(from),
            edge_sid: "sid-oom-1",
            edge_score: 96,
            edge_score_l1: 2,
            edge_score_l2: 88,
            edge_cookie_compliance: "missing",
            edge_score_reason: "cookie-missing",
          }];
        },
      } as unknown as DuckDBReadContext;
    });
    try {
      const res = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/scoring/top-flagged?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`,
      ));
      expect(res?.status).toBe(200);
      const body = await res!.json() as { rows: Array<Record<string, unknown>> };
      expect(unchunkedThrown).toBe(true);
      expect(chunkMaxBytes.length).toBeGreaterThanOrEqual(1);
      expect(chunkMaxBytes.every((cap) => cap === 16 * 1024 * 1024)).toBe(true);
      expect(pass1Sql.length).toBeGreaterThanOrEqual(1);
      expect(pass1Sql[0]).not.toMatch(/\b(ua|ip|url|status|country)\b/);
      expect(enrichCalls.length).toBeGreaterThanOrEqual(1);
      expect(enrichCalls[0].columns).toEqual(expect.arrayContaining(["ua", "ip", "url"]));
      expect(enrichCalls[0].requireAnyColumns).toEqual(["edge_score"]);
      expect(enrichCalls[0].filters).toEqual([
        { field: "ts_ms", mode: "include", values: [String(Date.parse(from))] },
      ]);
      expect(body.rows[0]).toMatchObject({ edge_sid: "sid-oom-1", ua: "bot/1.0", ip: "203.0.113.9" });
    } finally {
      useSessionRoleStore.getState().setRole(prevRole);
      vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set<string>());
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("forwards controlRoomPrivacy masking to both cloudScoringRead and queryCloudScoringChunked", async () => {
    const prevRole = useSessionRoleStore.getState().role;
    useSessionRoleStore.getState().setRole("admin");
    const from = "2026-11-10T00:00:00.000Z";
    const to = "2026-11-11T00:00:00.000Z";
    const MiB = 1024 * 1024;
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["edge_score"]));
    try {
      const blockedEvents = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/scoring/sessions/sid-1/events?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`,
        { headers: { "x-session-role": "analyst_masked" } },
      ));
      expect(blockedEvents?.status).toBe(403);
      expect(await blockedEvents!.json()).toMatchObject({
        detail: { error: "pii_policy_violation" },
      });

      let emittedChunkRow = false;
      vi.mocked(ensureCloudRange).mockImplementation(async (winFrom, winTo) => {
        if ((Date.parse(String(winTo)) - Date.parse(String(winFrom))) / 3_600_000 > 6) {
          throw new CloudBudgetError("over", { unit: "bytes", needed: 129 * MiB, limit: 64 * MiB });
        }
        const rows = emittedChunkRow
          ? []
          : (() => {
              emittedChunkRow = true;
              return [{
                timestamp: from,
                ts_ms: Date.parse(from),
                edge_sid: "sid-secret-1",
                edge_score: 94,
                edge_score_l1: 1,
                edge_score_l2: 80,
                edge_cookie_compliance: "ok",
                edge_score_reason: "client 203.0.113.42 flagged",
                ip: "203.0.113.42",
                ua: "bot/2.0",
                url: "/checkout",
                status: 403,
                country: "US",
              }];
            })();
        return {
          assertCurrent: () => {},
          release: vi.fn(),
          getPresentColumns: async () => new Set(["ts_ms", "edge_score", "edge_sid", "edge_score_reason", "ip", "ua", "url", "status", "country"]),
          getCustomColumnTypes: () => new Map(),
          executeSql: async () => rows,
        } as unknown as DuckDBReadContext;
      });
      const maskedRes = await handleCloudAnalyticalRequest(new Request(
        `http://localhost/api/services/svc-1/scoring/top-flagged?start_time=${encodeURIComponent(from)}&end_time=${encodeURIComponent(to)}`,
        { headers: { "x-session-role": "analyst_masked" } },
      ));
      expect(maskedRes?.status).toBe(200);
      const maskedBody = await maskedRes!.json() as { rows: Array<Record<string, unknown>> };
      expect(maskedBody.rows).toHaveLength(1);
      expect(maskedBody.rows[0].edge_sid).toBe("[redacted]");
      expect(maskedBody.rows[0].ip).not.toBe("203.0.113.42");
      expect(String(maskedBody.rows[0].edge_score_reason)).not.toContain("203.0.113.42");
    } finally {
      useSessionRoleStore.getState().setRole(prevRole);
      vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set<string>());
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
    }
  });

  it("degrades primary /api/insights to scan_budget instead of leaking duckdb_memory on OOM in range load or query", async () => {
    const oom = "Out of Memory Error: could not allocate block of size 256.0 KiB (243.9 MiB/244.1 MiB used)";
    vi.mocked(insightsFromRollup).mockResolvedValue(null);
    vi.mocked(insightsBaselineFromRollup).mockResolvedValue(null);
    vi.mocked(cloudActiveLogFieldIds).mockResolvedValue(new Set(["timestamp", "url", "status"]));
    try {
      vi.mocked(ensureCloudRange).mockRejectedValueOnce(new Error(oom));
      const loadOomRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({ window_size_hrs: 4, baseline_hours: 1, filters: {}, end_time: "2026-12-19T21:00:50Z" }),
      }));
      expect(loadOomRes?.status).toBe(200);
      const loadBody = await loadOomRes!.json() as {
        insights: { id: string; not_evaluated?: { reason: string } }[];
        unevaluated_detectors: { id: string; reason: string }[];
      };
      expect(loadBody.insights.length).toBeGreaterThan(0);
      expect(loadBody.insights.every((c) => c.not_evaluated?.reason === "scan_budget")).toBe(true);
      expect(loadBody.unevaluated_detectors.length).toBe(loadBody.insights.length);

      vi.mocked(ensureCloudRange).mockResolvedValueOnce({
        assertCurrent: () => {},
        release: vi.fn(),
        getPresentColumns: async () => new Set(["timestamp", "ts_ms", "url", "status"]),
        getCustomColumnTypes: () => new Map(),
        executeSql: async () => { throw new Error(oom); },
      } as unknown as DuckDBReadContext);
      const queryOomRes = await handleCloudAnalyticalRequest(new Request("http://localhost/api/insights", {
        method: "POST",
        headers: { "content-type": "application/json", "x-service-id": "svc-1" },
        body: JSON.stringify({ window_size_hrs: 4, baseline_hours: 1, filters: {}, end_time: "2026-12-19T21:00:50Z" }),
      }));
      expect(queryOomRes?.status).toBe(200);
      const queryBody = await queryOomRes!.json() as {
        insights: { id: string; not_evaluated?: { reason: string } }[];
        unevaluated_detectors: { id: string; reason: string }[];
      };
      expect(queryBody.insights.length).toBeGreaterThan(0);
      expect(queryBody.insights.every((c) => c.not_evaluated?.reason === "scan_budget")).toBe(true);
    } finally {
      vi.mocked(ensureCloudRange).mockReset().mockImplementation(async () => getDuckDBEngine().readContext());
      vi.mocked(cloudActiveLogFieldIds).mockReset().mockImplementation(async () => new Set<string>());
      vi.mocked(insightsFromRollup).mockReset().mockResolvedValue(null);
      vi.mocked(insightsBaselineFromRollup).mockReset().mockResolvedValue(null);
    }
  });
});
