import { describe, expect, it } from "vitest";
import { DEFAULT_COMPACTION, DEFAULT_INPUTS, DEFAULT_UNITS } from "./estimate";
import { fixtureUsageInput, FIXTURE_NOW } from "./fixtures";
import { summarizeUsage } from "./summary";
import { calculateStorageBilling } from "./storageBilling";
import { storageImpactBreakdown } from "./storageImpact";
import {
  buildCloudPrefillRatesResponse,
  buildCloudPrefillResponse,
  buildCloudRumBreakdownResponse,
  buildCloudUsageEndpoints,
  buildUsageAvailability,
  extractSafeUsageReason,
} from "./endpoints";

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
      reason: enabled ? "derived_from_cron_runs" : "usage_logging_disabled",
      provenance: enabled ? ["cron_runs"] : ["fos_usage"],
      fos_fields_found: [],
      availability: {
        status: enabled ? "partial" : "unavailable",
        complete: false,
        reason: enabled ? "derived_from_cron_runs" : "usage_logging_disabled",
        provenance: enabled ? ["cron_runs"] : ["fos_usage"],
      },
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

  it("propagates storageMeasurementUnavailableReason when incomplete", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const storage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling: {
        intervals: [],
        summary: {
          ...calculateStorageBilling([], fromMs, toMs),
          complete: false,
          provenance: ["cloud:inventory_incomplete", "cloud:fos_usage"],
        },
        observedAt: toMs,
        deletedBytes: 0,
        deletedBytesComplete: false,
        deletedBytesProvenance: "fos_usage_incomplete",
        impact: storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } }),
      },
    }).currentStorage();
    const storageLine = storage.seven_line_table?.find((line) => line.id === "storage");
    expect(storageLine?.detail).toBe("Storage measurement incomplete: inventory_incomplete,fos_usage_fallback");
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
      availability: {
        status: "partial",
        complete: false,
        reason: "platform_metrics_empty",
        provenance: ["cloud:log_activity"],
      },
    });
  });

  it("emits availability matching status === 'ok' <=> complete && reason === null across endpoints", () => {
    expect(buildUsageAvailability({ complete: true, reason: null, provenance: ["a"] })).toEqual({
      status: "ok",
      complete: true,
      reason: null,
      provenance: ["a"],
    });
    expect(buildUsageAvailability({ complete: true, reason: "partial_note", provenance: ["a"] })).toEqual({
      status: "partial",
      complete: false,
      reason: "partial_note",
      provenance: ["a"],
    });
    expect(buildUsageAvailability({ complete: false, reason: "boom", provenance: [], unavailable: true })).toEqual({
      status: "unavailable",
      complete: false,
      reason: "boom",
      provenance: [],
    });

    const summary = summarizeUsage(fixtureUsageInput);
    const kvHour = Date.UTC(2026, 9, 29, 0);
    const fullEndpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: { ...fixtureUsageInput, telemetryCoverage: { fos_usage: true } },
      summary,
      storageBilling: {
        intervals: [],
        summary: calculateStorageBilling([], fromMs, toMs),
        observedAt: toMs,
        deletedBytes: 0,
        deletedBytesComplete: true,
        deletedBytesProvenance: "ingest_files_exact",
        impact: storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } }),
      },
      cdnBandwidthByHour: [{ t: kvHour, bytes: 100 }],
      cdnRequestsByHour: [{ t: kvHour, requests: 2 }],
      billing: {
        requests: 0,
        executionTimeMs: 0,
        billedTimeMs: 0,
        coveredFrom: null,
        coveredTo: null,
        computeBandwidthBytes: 0,
        cdnRequests: 2,
        kvClassA: 1,
        kvClassB: 2,
        kvByHour: [{ t: kvHour, classA: 1, classB: 2 }],
        secrets: 0,
      },
    });

    expect(fullEndpoints.currentStorage().availability).toMatchObject({ status: "ok", complete: true, reason: null });
    expect(fullEndpoints.operations().availability).toEqual({
      status: "ok",
      complete: true,
      reason: null,
      provenance: ["fos_usage", "fastly:platform-metrics"],
    });
    expect(fullEndpoints.bandwidth().availability).toEqual({
      status: "ok",
      complete: true,
      reason: null,
      provenance: ["fastly:platform-metrics"],
    });
    expect(fullEndpoints.logActivity().availability).toEqual({
      status: "ok",
      complete: true,
      reason: null,
      provenance: ["cloud:log_activity", "fastly:platform-metrics"],
    });

    const missingEndpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: { ...fixtureUsageInput, telemetryCoverage: { fos_usage: false } },
      summary,
      storageBilling: null,
    });
    expect(missingEndpoints.currentStorage().availability).toEqual({
      status: "unavailable",
      complete: false,
      reason: "storage_billing_unavailable",
      provenance: [],
    });
    expect(missingEndpoints.operations().availability).toEqual({
      status: "partial",
      complete: false,
      reason: "fos_usage_incomplete",
      provenance: ["fos_usage"],
    });
    expect(missingEndpoints.bandwidth().availability).toEqual({
      status: "unavailable",
      complete: false,
      reason: "platform_metrics_unavailable",
      provenance: [],
    });
    expect(missingEndpoints.logActivity().availability).toEqual({
      status: "partial",
      complete: false,
      reason: "platform_metrics_unavailable",
      provenance: ["cloud:log_activity"],
    });

    const incompleteStorageSummary = {
      ...calculateStorageBilling([], fromMs, toMs),
      complete: false,
      provenance: ["cloud:inventory_incomplete", "cloud:fos_usage"],
    };
    const partialStorage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling: {
        intervals: [],
        summary: incompleteStorageSummary,
        observedAt: toMs,
        deletedBytes: 0,
        deletedBytesComplete: false,
        deletedBytesProvenance: "fos_usage_incomplete",
        impact: storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } }),
      },
    }).currentStorage();
    expect(partialStorage.availability).toEqual({
      status: "partial",
      complete: false,
      reason: "inventory_incomplete,fos_usage_fallback",
      provenance: ["cloud:inventory_incomplete", "cloud:fos_usage"],
    });

    expect(buildCloudRumBreakdownResponse({ data: [], total_beacons: 0 }).availability).toEqual({
      status: "ok",
      complete: true,
      reason: null,
      provenance: ["cloud:rum_parquet"],
    });
    expect(
      buildCloudRumBreakdownResponse(
        { data: [], total_beacons: 0 },
        { complete: false, reason: "rum_metadata_unavailable", provenance: [], unavailable: true },
      ).availability,
    ).toEqual({
      status: "unavailable",
      complete: false,
      reason: "rum_metadata_unavailable",
      provenance: [],
    });
  });

  it("extracts safe usage reasons and preserves them on prefill responses", () => {
    expect(extractSafeUsageReason(new Error("settings_unavailable"), "fallback")).toBe("settings_unavailable");
    expect(extractSafeUsageReason(new Error("Request failed (502)"), "fallback")).toBe("http_502");
    expect(extractSafeUsageReason(new Error("bad token=secret-value"), "fallback")).toBe("fallback");

    expect(buildCloudPrefillRatesResponse({ settings: fixtureUsageInput.settings, reason: "http_503" }).reason).toBe("http_503");
    expect(buildCloudPrefillRatesResponse({ settings: fixtureUsageInput.settings })).not.toHaveProperty("reason");
    expect(buildCloudPrefillResponse({ reason: "prefill_unavailable" }).reason).toBe("prefill_unavailable");
    expect(buildCloudPrefillResponse({})).not.toHaveProperty("reason");
  });

  it("exposes static_fos_usage and static_assets on currentStorage without mixing into customer storage totals", () => {
    const summary = summarizeUsage(fixtureUsageInput);
    const staticFosUsage = {
      schema_version: 1 as const,
      updated_at: "2027-01-01T12:00:00Z",
      active_bytes: 80_770_249,
      immutable_bytes: 72_548_139,
      hashed_bytes: 8_222_110,
      object_count: 654,
      retired_30d_bytes: 19_229_751,
      billed_floor_bytes: 100_000_000,
      last_deploy_class_a_ops: 655,
      cumulative_class_a_ops: 655,
      last_deploy_put_ops: 654,
      last_deploy_head_ops: 10,
      last_deploy_list_ops: 1,
      last_deploy_delete_ops: 0,
      min_billed_days: 30,
    };
    const withoutStatic = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      billing: null,
    }).currentStorage();
    expect(withoutStatic.static_fos_usage).toBeNull();
    expect(withoutStatic.static_assets).toBeNull();

    const withStatic = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      billing: {
        requests: 0,
        executionTimeMs: 0,
        billedTimeMs: 0,
        coveredFrom: null,
        coveredTo: null,
        computeBandwidthBytes: 0,
        cdnRequests: null,
        kvClassA: 0,
        kvClassB: 0,
        secrets: null,
        staticFosUsage,
      },
    }).currentStorage();
    expect(withStatic.live_bytes).toBe(withoutStatic.live_bytes);
    expect(withStatic.live_files).toBe(withoutStatic.live_files);
    expect(withStatic.total_billed_gb_hours).toBe(withoutStatic.total_billed_gb_hours);
    expect(withStatic.static_fos_usage).toEqual(staticFosUsage);
    expect(withStatic.static_assets).toMatchObject({
      billed_gb: 0.1,
      active_gb: 0.080770249,
      retired_30d_gb: 0.019229751,
      object_count: 654,
      last_deploy_class_a_ops: 655,
      last_deploy_head_ops: 10,
    });
    expect(withStatic.static_assets?.billed_gb_hours).toBeCloseTo(0.1 * 48, 10);
    expect(withStatic.static_assets?.storage_usd).toBeCloseTo(
      0.1 * (48 / 720) * fixtureUsageInput.settings.storage_rate_per_gb_month,
      10,
    );
  });
});
