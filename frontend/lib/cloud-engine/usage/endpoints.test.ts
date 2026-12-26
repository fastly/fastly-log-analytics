import { describe, expect, it } from "vitest";
import { DEFAULT_COMPACTION, DEFAULT_INPUTS, DEFAULT_UNITS } from "./estimate";
import { fixtureUsageInput, FIXTURE_NOW } from "./fixtures";
import { summarizeUsage } from "./summary";
import { calculateStorageBilling } from "./storageBilling";
import { storageImpactBreakdown } from "./storageImpact";
import { buildCloudPrefillResponse, buildCloudUsageEndpoints } from "./endpoints";

const DAY = 86_400_000;

describe("buildCloudUsageEndpoints", () => {
  const fromMs = FIXTURE_NOW - 2 * DAY;
  const toMs = FIXTURE_NOW;

  it.each([true, false])("keeps cron estimates distinct from measured FOS operations (logging enabled=%s)", (enabled) => {
    const input = {
      ...fixtureUsageInput,
      settings: { ...fixtureUsageInput.settings, enabled },
      telemetryCoverage: { fos_usage: enabled },
      rows: {
        ...fixtureUsageInput.rows,
        fos_usage: [],
        cron_runs: [{ ...fixtureUsageInput.rows.cron_runs[2], converted_files: 4, parquet_files_written: 1 }],
      },
    };
    const ops = buildCloudUsageEndpoints({
      fromMs, toMs, by: "day", input, summary: summarizeUsage(input),
    }).operations();
    expect(ops.data.reduce((sum, p) => sum + p.class_a, 0)).toBe(enabled ? 2 : 0);
    expect(ops.data.reduce((sum, p) => sum + p.class_b, 0)).toBe(enabled ? 4 : 0);
    expect(ops).toMatchObject({
      total_class_a: enabled ? 2 : 0,
      total_class_b: enabled ? 4 : 0,
      complete: false,
      provenance: enabled ? ["cron_runs"] : ["fos_usage"],
      fos_fields_found: [],
    });
  });

  it("returns configured rates, including zero overrides, before measured prefill", () => {
    const overrides = {
      cdn_request_rate_per_10k: 0,
      compute_request_rate_per_million: 0.21,
      compute_vcpu_rate_per_million_ms: 0.09,
      compute_vcpu_free_ms_per_request: 0,
      compute_vcpu_excess_rate_per_second: 0.00009,
      compute_vcpu_rounding_ms: 8,
      kv_class_a_rate_per_million: 1.2,
      kv_class_b_rate_per_million: 0,
      secret_rate_per_month: 3,
    };
    const input = {
      ...fixtureUsageInput,
      settings: { ...fixtureUsageInput.settings, ...overrides },
    };
    const rates = buildCloudUsageEndpoints({
      fromMs, toMs, by: "day", input, summary: summarizeUsage(input),
    }).prefillRates();
    expect(rates).toMatchObject(overrides);
    expect(rates).not.toHaveProperty("enabled");
  });

  it.each([
    { complete: true, expectedBytes: 0 },
    { complete: false, expectedBytes: 123 },
  ])("uses a zero inventory instead of the old estimate only when authoritative (complete=$complete)", ({ complete, expectedBytes }) => {
    const summary = summarizeUsage(fixtureUsageInput);
    summary.storage.totalBytes = 123;
    const billing = calculateStorageBilling([], fromMs, toMs);
    if (!complete) {
      billing.complete = false;
      billing.provenance.push("cloud:inventory_incomplete");
    }
    const storage = buildCloudUsageEndpoints({
      fromMs, toMs, by: "day", input: fixtureUsageInput, summary,
      storageBilling: {
        intervals: [], summary: billing, observedAt: toMs,
        deletedBytes: 0, deletedBytesComplete: true, deletedBytesProvenance: "ingest_files_exact",
        impact: storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } }),
      },
    }).currentStorage();
    expect(storage).toMatchObject({ live_bytes: expectedBytes, live_files: 0, total_billed_bytes: expectedBytes });
    const storageLine = storage.seven_line_table?.find((line) => line.id === "storage");
    if (complete) expect(storageLine?.usd).toEqual(expect.any(Number));
    else expect(storageLine?.usd).toBeNull();
  });

  it("builds complete snake_case OpenAPI payloads without leaking internal compute requests as CDN traffic", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const intervals = [
      {
        id: "raw_request:r1.zst",
        dataset: "raw_request",
        kind: "deleted" as const,
        bytes: 1_000,
        createdAt: fromMs + 1_000,
        deletedAt: fromMs + 2_000,
        billedFrom: fromMs + 1_000,
        billedUntil: toMs,
        complete: true,
        provenance: "cloud:ingest_files",
      },
      {
        id: "pq_request:p1.parquet",
        dataset: "pq_request",
        kind: "live" as const,
        bytes: 4_000,
        createdAt: fromMs + 1_000,
        deletedAt: null,
        billedFrom: fromMs + 1_000,
        billedUntil: toMs,
        complete: true,
        provenance: "cloud:inventory",
      },
    ];
    const storageSummary = calculateStorageBilling(intervals, fromMs, toMs);
    const storageBilling = {
      intervals,
      summary: storageSummary,
      observedAt: toMs,
      deletedBytes: 1_000,
      deletedBytesComplete: true,
      deletedBytesProvenance: "ingest_files_exact",
      impact: {
        requestLogBytes: 1_000,
        rumLogBytes: 250,
        rawLogsDeleted: true,
        processedRequestBytes: 4_000,
        processedRumBytes: 500,
        processedObjects: 3,
        processedRequestObjects: 2,
        compactionDeletedBytes: 200,
        retentionDeletedBytes: 100,
      },
    };
    const kvHour = Date.UTC(2026, 9, 29, 0);
    const endpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling,
      cdnBandwidthByHour: [{ t: kvHour, bytes: 42_000 }],
      cdnRequestsByHour: [{ t: kvHour, requests: 84 }],
      billing: {
        requests: 0,
        executionTimeMs: 0,
        billedTimeMs: 0,
        coveredFrom: null,
        coveredTo: null,
        computeBandwidthBytes: 0,
        cdnRequests: null,
        kvClassA: 15,
        kvClassB: 40,
        kvByHour: [{ t: kvHour, classA: 15, classB: 40 }],
        secrets: 1,
      },
      prefillEstimate: {
        inputs: {
          ...DEFAULT_INPUTS,
          requestsPerDay: 10_000,
          edgeRequestsPerDay: 8_000,
          samplePct: 100,
          logPeriodS: 60,
          edgeOnly: true,
          deleteAfter: true,
          retentionDays: 30,
          rumLogPeriodS: 60,
          rumSamplePct: 100,
          rumRetentionDays: 30,
          rumPageviewsPerDay: 500,
          filesPerPeriod: 2,
          gzBytesPerLine: 200,
          rawBytesPerGzByte: 6,
          parquetBytesPerRow: 120,
        },
        units: DEFAULT_UNITS,
        measuredInputs: { requestsPerDay: true, edgeRequestsPerDay: true },
        measuredUnits: {},
        window: { days: 7, files: 10, lines: 1_000 },
        compaction: DEFAULT_COMPACTION,
        serviceCompaction: { mode: "off", size_target_mb: 256 },
        rumEnabled: true,
        relay: 0,
        rates: fixtureUsageInput.settings,
        usageLogging: true,
        fosRegion: "us-east-1",
      },
      estimatedBytesPerLine: 1200,
    });

    const storage = endpoints.currentStorage();
    expect(storage.quarantine_bytes).toBe(0);
    expect(storage.live_files).toBeGreaterThanOrEqual(0);
    expect(storage.total_billed_bytes).toBe(storage.live_bytes + storage.deleted_bytes);
    expect(storage.archive_bytes).toBe(4_500);
    expect(storage.archive_objects).toBe(3);
    expect(storage.total_files).toBe(storage.live_files);
    expect(storage.total_bytes).toBe(storage.live_bytes);
    expect(storage.start).toBe(new Date(fromMs).toISOString());
    expect(storage.end).toBe(new Date(toMs).toISOString());
    expect(storage.storage_intervals?.[0]).toMatchObject({
      id: "raw_request:r1.zst",
      created_at: fromMs + 1_000,
      deleted_at: fromMs + 2_000,
      billed_from: fromMs + 1_000,
      billed_until: toMs,
    });

    const compactStorage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      omitIntervals: true,
    }).currentStorage();
    expect("storage_intervals" in compactStorage).toBe(false);

    const bw = endpoints.bandwidth();
    expect(bw).toMatchObject({
      granularity: "day",
      total_log_bytes: summary.bytesRead,
    });
    expect(bw.data[0]).toHaveProperty("requests");

    const activity = endpoints.logActivity();
    expect(activity).toMatchObject({
      granularity: "day",
      total_api_requests: 84,
      total_fastly_log_records: null,
    });
    expect(activity.data.some((p) => p.api_requests === 84)).toBe(true);

    const ops = endpoints.operations();
    expect(ops.data.some((p) => p.kv_class_a === 15 && p.kv_class_b === 40)).toBe(true);

    const opsWithoutKv = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      billing: null,
    }).operations();
    expect(opsWithoutKv.data.every((p) => p.kv_class_a === undefined && p.kv_class_b === undefined)).toBe(true);

    const prefill = endpoints.prefill();
    expect(prefill).toMatchObject({
      requests_per_day: 10_000,
      edge_requests_per_day: 8_000,
      sample_rate: 100,
      edge_only: true,
      estimated_bytes_per_line: 1200,
      billing_zone: "MBZ200",
      fos_region: "us-east-1",
    });
    expect(prefill.cloud_measured).toBeDefined();
    const missingEdge = buildCloudPrefillResponse({
      prefillEstimate: { ...prefill.cloud_measured!, measuredInputs: { requestsPerDay: true } },
    });
    expect(missingEdge).toMatchObject({ requests_per_day: 10_000, edge_requests_per_day: null, edge_ratio: null });

    const rates = endpoints.prefillRates();
    expect(rates).toMatchObject({
      class_a_rate_per_1k: fixtureUsageInput.settings.class_a_rate_per_1k,
      billing_zone: "MBZ200",
    });

    const defaultZoneRates = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
    }).prefillRates();
    expect(defaultZoneRates.billing_zone).toBe("MBZ200");
  });

  it("reports a successful empty CDN stats read as complete known zero", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const bandwidth = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      cdnBandwidthByHour: [],
      cdnRequestsByHour: [],
    }).bandwidth();

    expect(bandwidth).toMatchObject({
      total_bytes: 0,
      total_requests: 0,
      complete: true,
      covered_from: Math.floor(fromMs / 1000),
      covered_to: Math.floor(toMs / 1000),
    });
    expect(bandwidth.data.every((point) => point.bandwidth_bytes === 0 && point.requests === 0)).toBe(true);
    expect(
      buildCloudUsageEndpoints({
        fromMs,
        toMs,
        by: "day",
        input: fixtureUsageInput,
        summary,
        cdnBandwidthByHour: [],
        cdnRequestsByHour: [],
      }).logActivity().total_api_requests,
    ).toBe(0);
  });

  it("preserves total_billed_gb_hours as live + deleted + minimum when storage billing is incomplete", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const storageSummary = {
      liveGbHours: 2,
      deletedGbHours: 1.5,
      minimumBilledGbHours: 3,
      totalGbHours: 6.5,
      complete: false,
      provenance: ["cloud:fos_usage"],
    };
    const storage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling: {
        intervals: [],
        summary: storageSummary,
        observedAt: toMs,
        deletedBytes: 0,
        deletedBytesComplete: false,
        deletedBytesProvenance: "fos_usage_incomplete",
        impact: storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } }),
      },
    }).currentStorage();
    expect(storage).toMatchObject({
      storage_billing_complete: false,
      live_billed_gb_hours: 2,
      deleted_billed_gb_hours: 1.5,
      minimum_billed_gb_hours: 3,
      total_billed_gb_hours: 6.5,
    });
    expect(storage.seven_line_table?.find((line) => line.id === "storage")?.usd).toBeNull();
  });

  it("does not gate operations completeness on api_telemetry or cron_runs coverage", () => {
    const input = {
      ...fixtureUsageInput,
      settings: { ...fixtureUsageInput.settings, enabled: true },
      telemetryCoverage: { fos_usage: true, api_telemetry: false, cron_runs: false },
    };
    const ops = buildCloudUsageEndpoints({
      fromMs, toMs, by: "day", input, summary: summarizeUsage(input),
    }).operations();
    expect(ops.complete).toBe(true);
    expect(ops.provenance).toEqual(["fos_usage"]);
    expect(ops.fos_fields_found).toEqual(["fos_usage.class_a", "fos_usage.class_b"]);
  });

  it("reports missing CDN stats as unavailable rather than local bandwidth", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const bandwidth = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
    }).bandwidth();

    expect(bandwidth).toMatchObject({
      data: [],
      total_bytes: 0,
      total_requests: 0,
      complete: false,
      covered_from: null,
      covered_to: null,
      reason: "platform_metrics_unavailable",
    });
  });

  it("forwards explicit CDN stats unavailable reason on bandwidth and logActivity", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const endpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      cdnStatsReason: "platform_metrics_empty",
    });

    expect(endpoints.bandwidth()).toMatchObject({
      complete: false,
      reason: "platform_metrics_empty",
    });
    expect(endpoints.logActivity()).toMatchObject({
      total_api_requests: null,
      reason: "platform_metrics_empty",
    });
  });
});
