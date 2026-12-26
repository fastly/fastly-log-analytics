// @vitest-environment node

import fs from "node:fs";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DuckDBReadContext } from "../dashboard/duckdb";
import { cloudRumUsage } from "../rum-wire";
import { computeUsage, resetComputeBillingCache } from "./computeUsage";
import { buildCloudUsageEndpoints } from "./endpoints";
import { fixtureUsageInput, FIXTURE_NOW } from "./fixtures";
import { calculateStorageBilling } from "./storageBilling";
import { storageImpactBreakdown } from "./storageImpact";
import { summarizeUsage, type ComputeBilling } from "./summary";

const REPO_ROOT = path.resolve(__dirname, "../../../..");
const DAY = 86_400_000;
const HOUR = 3_600_000;

interface EndpointSpec {
  availability_field: boolean;
  utc_z_fields?: string[];
  storage_sum_invariant?: boolean;
  bucket_array?: string;
  bucket_array_optional_when_unavailable?: boolean;
  bucket_timestamp_field?: string;
  daily_allows_rfc3339_z?: boolean;
  daily_date_only?: boolean;
  incomplete_requires_reason?: boolean;
  unavailable_source_requires_reason?: boolean;
}

interface UsageContractSpec {
  envelope: {
    required_boolean_fields: string[];
    forbidden_legacy_fields: string[];
  };
  timestamps: {
    rfc3339_utc_z_regex: string;
    date_utc_regex: string;
  };
  storage_billing: {
    tolerance: number;
    total_field: string;
    component_fields: string[];
  };
  availability: {
    statuses: string[];
    ok_status: string;
    incomplete_statuses: string[];
  };
  endpoints: Record<string, EndpointSpec>;
}

const SPEC = JSON.parse(
  fs.readFileSync(path.join(REPO_ROOT, "shared/usage_contract_spec.json"), "utf8"),
) as UsageContractSpec;

const UTC_Z_RE = new RegExp(SPEC.timestamps.rfc3339_utc_z_regex);
const DATE_RE = new RegExp(SPEC.timestamps.date_utc_regex);

function assertAvailability(endpoint: string, raw: unknown): void {
  expect(raw, `${endpoint}: availability must be an object`).toBeTypeOf("object");
  expect(raw, `${endpoint}: availability must not be null`).not.toBeNull();
  const avail = raw as Record<string, unknown>;
  expect(SPEC.availability.statuses, `${endpoint}: invalid availability.status`).toContain(avail.status);
  expect(typeof avail.complete, `${endpoint}: availability.complete must be boolean`).toBe("boolean");
  expect(Array.isArray(avail.provenance), `${endpoint}: availability.provenance must be an array`).toBe(true);
  for (const entry of avail.provenance as unknown[]) {
    expect(typeof entry, `${endpoint}: availability.provenance items must be strings`).toBe("string");
  }
  if (avail.status === SPEC.availability.ok_status) {
    expect(avail.complete, `${endpoint}: ok availability must be complete`).toBe(true);
    expect(avail.reason, `${endpoint}: ok availability must have null reason`).toBeNull();
  } else {
    expect(avail.complete, `${endpoint}: incomplete availability must have complete=false`).toBe(false);
    expect(typeof avail.reason, `${endpoint}: incomplete availability must include reason`).toBe("string");
    expect((avail.reason as string).length, `${endpoint}: availability.reason must be non-empty`).toBeGreaterThan(0);
  }
}

function assertContract(
  endpoint: string,
  body: Record<string, unknown>,
  options: { granularity?: "hour" | "day"; requireIsCached?: boolean } = {},
): void {
  const epSpec = SPEC.endpoints[endpoint];
  expect(epSpec, `missing spec entry for ${endpoint}`).toBeDefined();

  const requireIsCached = options.requireIsCached ?? true;
  for (const field of SPEC.envelope.required_boolean_fields) {
    if (requireIsCached || field in body) {
      expect(typeof body[field], `${endpoint}: ${field} must be boolean`).toBe("boolean");
    }
  }
  for (const legacy of SPEC.envelope.forbidden_legacy_fields) {
    expect(body, `${endpoint}: unexpected legacy key ${legacy}`).not.toHaveProperty(legacy);
  }

  if (epSpec.storage_sum_invariant) {
    const total = body[SPEC.storage_billing.total_field];
    const parts = SPEC.storage_billing.component_fields.map((f) => body[f]);
    if (typeof total === "number" && parts.every((v) => typeof v === "number")) {
      const sum = (parts as number[]).reduce((acc, v) => acc + v, 0);
      expect(Math.abs(total - sum), `${endpoint}: total=${total} != sum=${sum}`).toBeLessThanOrEqual(
        SPEC.storage_billing.tolerance,
      );
    }
  }

  for (const tsField of epSpec.utc_z_fields ?? []) {
    const value = body[tsField];
    if (value !== null && value !== undefined) {
      expect(typeof value, `${endpoint}: ${tsField} must be string`).toBe("string");
      expect(UTC_Z_RE.test(value as string), `${endpoint}: ${tsField}=${String(value)} must be UTC Z RFC3339`).toBe(
        true,
      );
    }
  }

  if (epSpec.bucket_array && epSpec.bucket_timestamp_field) {
    const rows = body[epSpec.bucket_array];
    const optionalMissing =
      epSpec.bucket_array_optional_when_unavailable &&
      body.source === "unavailable" &&
      rows === undefined;
    if (!optionalMissing) {
      expect(Array.isArray(rows), `${endpoint}: ${epSpec.bucket_array} must be an array`).toBe(true);
      const gran = options.granularity ?? (body.granularity as string | undefined);
      for (const row of rows as Array<Record<string, unknown>>) {
        const ts = row[epSpec.bucket_timestamp_field];
        expect(typeof ts, `${endpoint}: bucket ${epSpec.bucket_timestamp_field} must be string`).toBe("string");
        const str = ts as string;
        if (epSpec.daily_date_only) {
          expect(DATE_RE.test(str), `${endpoint}: ${str} must be YYYY-MM-DD`).toBe(true);
        } else if (gran === "day" && epSpec.daily_allows_rfc3339_z) {
          expect(
            DATE_RE.test(str) || UTC_Z_RE.test(str),
            `${endpoint}: daily ${str} must be YYYY-MM-DD or UTC Z RFC3339`,
          ).toBe(true);
        } else {
          expect(UTC_Z_RE.test(str), `${endpoint}: ${str} must be UTC Z RFC3339`).toBe(true);
        }
      }
    }
  }

  if (epSpec.incomplete_requires_reason && body.complete === false && "reason" in body) {
    expect(typeof body.reason, `${endpoint}: incomplete reason must be non-empty string`).toBe("string");
    expect((body.reason as string).length, `${endpoint}: incomplete reason must be non-empty`).toBeGreaterThan(0);
  }

  if (epSpec.unavailable_source_requires_reason && body.source === "unavailable") {
    expect(typeof body.reason, `${endpoint}: unavailable source must include reason`).toBe("string");
    expect((body.reason as string).length, `${endpoint}: unavailable reason must be non-empty`).toBeGreaterThan(0);
  }

  if (epSpec.availability_field && body.availability !== undefined && body.availability !== null) {
    assertAvailability(endpoint, body.availability);
  }
}

describe("Cloud /api/usage/* contract against shared/usage_contract_spec.json", () => {
  const fromMs = FIXTURE_NOW - 2 * DAY;
  const toMs = FIXTURE_NOW;

  afterEach(() => {
    resetComputeBillingCache();
  });

  it("covers all eight /api/usage/* endpoints in the shared spec", () => {
    expect(Object.keys(SPEC.endpoints).sort()).toEqual([
      "/api/usage/bandwidth",
      "/api/usage/compute",
      "/api/usage/current-storage",
      "/api/usage/log-activity",
      "/api/usage/operations",
      "/api/usage/prefill",
      "/api/usage/prefill/rates",
      "/api/usage/rum-breakdown",
    ]);
  });

  it("validates current-storage for complete and incomplete storage billing", () => {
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
    const impact = storageImpactBreakdown({ live: [], ingestDeleted: [], fosRows: [], window: { from: fromMs, to: toMs } });
    const completeStorage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling: {
        intervals,
        summary: calculateStorageBilling(intervals, fromMs, toMs),
        observedAt: toMs,
        deletedBytes: 1_000,
        deletedBytesComplete: true,
        deletedBytesProvenance: "ingest_files_exact",
        impact,
      },
    }).currentStorage() as unknown as Record<string, unknown>;
    assertContract("/api/usage/current-storage", completeStorage);

    const incompleteStorage = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary,
      storageBilling: {
        intervals: [],
        summary: {
          liveGbHours: 2.25,
          deletedGbHours: 1.5,
          minimumBilledGbHours: 3.75,
          totalGbHours: 7.5,
          complete: false,
          provenance: ["cloud:fos_usage"],
        },
        observedAt: toMs,
        deletedBytes: 0,
        deletedBytesComplete: false,
        deletedBytesProvenance: "fos_usage_incomplete",
        impact,
      },
    }).currentStorage() as unknown as Record<string, unknown>;
    assertContract("/api/usage/current-storage", incompleteStorage);
    expect(incompleteStorage.storage_billing_complete).toBe(false);
  });

  it.each(["hour", "day"] as const)("validates operations, bandwidth, and log-activity (%s)", (by) => {
    const completeInput = {
      ...fixtureUsageInput,
      settings: { ...fixtureUsageInput.settings, enabled: true },
      telemetryCoverage: { fos_usage: true },
    };
    const kvHour = fromMs;
    const endpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by,
      input: completeInput,
      summary: summarizeUsage(completeInput),
      cdnBandwidthByHour: [{ t: kvHour, bytes: 2048 }],
      cdnRequestsByHour: [{ t: kvHour, requests: 12 }],
    });
    assertContract("/api/usage/operations", endpoints.operations() as unknown as Record<string, unknown>, {
      granularity: by,
    });
    assertContract("/api/usage/bandwidth", endpoints.bandwidth() as unknown as Record<string, unknown>, {
      granularity: by,
    });
    assertContract("/api/usage/log-activity", endpoints.logActivity() as unknown as Record<string, unknown>, {
      granularity: by,
    });

    const incompleteInput = {
      ...fixtureUsageInput,
      settings: { ...fixtureUsageInput.settings, enabled: false },
      telemetryCoverage: { fos_usage: false },
    };
    const degraded = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by,
      input: incompleteInput,
      summary: summarizeUsage(incompleteInput),
      cdnStatsReason: "platform_metrics_empty",
    });
    const degradedOps = degraded.operations() as unknown as Record<string, unknown>;
    assertContract("/api/usage/operations", degradedOps, { granularity: by });
    expect(degradedOps.complete).toBe(false);

    const degradedBw = degraded.bandwidth() as unknown as Record<string, unknown>;
    assertContract("/api/usage/bandwidth", degradedBw, { granularity: by });
    expect(degradedBw.complete).toBe(false);
    expect(degradedBw.reason).toBe("platform_metrics_empty");

    assertContract("/api/usage/log-activity", degraded.logActivity() as unknown as Record<string, unknown>, {
      granularity: by,
    });
  });

  it("validates prefill and prefill/rates", () => {
    const endpoints = buildCloudUsageEndpoints({
      fromMs,
      toMs,
      by: "day",
      input: fixtureUsageInput,
      summary: summarizeUsage(fixtureUsageInput),
    });
    assertContract("/api/usage/prefill/rates", endpoints.prefillRates() as unknown as Record<string, unknown>);
    assertContract("/api/usage/prefill", endpoints.prefill() as unknown as Record<string, unknown>);
  });

  it("validates compute for fastly and unavailable outcomes", async () => {
    const fetchBilling = vi.fn(async (): Promise<ComputeBilling> => ({
      requests: 15,
      executionTimeMs: 120,
      billedTimeMs: 1_200,
      coveredFrom: fromMs,
      coveredTo: fromMs + HOUR,
      computeBandwidthBytes: 0,
      cdnRequests: 500,
      kvClassA: 1,
      kvClassB: 2,
      secrets: null,
      byRole: {
        app: { requests: 10, vcpuMs: 80 },
        worker: { requests: 5, vcpuMs: 40 },
        front: { requests: 500, vcpuMs: 0 },
      },
      computeByHour: [
        {
          t: fromMs,
          appRequests: 10,
          workerRequests: 5,
          appVcpuMs: 80,
          workerVcpuMs: 40,
          billedMs: 1_200,
        },
      ],
    }));
    const ok = (await computeUsage({ from: fromMs, to: toMs }, undefined, fetchBilling)) as unknown as Record<
      string,
      unknown
    >;
    assertContract("/api/usage/compute", ok, { granularity: "hour", requireIsCached: false });
    expect(ok.source).toBe("fastly");

    const invalid = (await computeUsage({ from: toMs, to: fromMs }, undefined, fetchBilling)) as unknown as Record<
      string,
      unknown
    >;
    assertContract("/api/usage/compute", invalid, { granularity: "hour", requireIsCached: false });
    expect(invalid.source).toBe("unavailable");

    resetComputeBillingCache();
    const failedFetch = vi.fn(async (): Promise<ComputeBilling> => {
      throw new Error("stats_down");
    });
    const failed = (await computeUsage({ from: fromMs, to: toMs }, undefined, failedFetch)) as unknown as Record<
      string,
      unknown
    >;
    assertContract("/api/usage/compute", failed, { granularity: "hour", requireIsCached: false });
    expect(failed.source).toBe("unavailable");
  });

  it("validates rum-breakdown daily bucket format and envelope", async () => {
    const fakeEngine = {
      executeSql: vi.fn(async () => [{ date: "2026-10-29", beacons: 12 }]),
    } as unknown as DuckDBReadContext;
    const body = (await cloudRumUsage(
      {
        start_time: new Date(fromMs).toISOString(),
        end_time: new Date(toMs).toISOString(),
        engine: fakeEngine,
      },
      0.0025,
    )) as unknown as Record<string, unknown>;
    assertContract("/api/usage/rum-breakdown", body, { granularity: "day", requireIsCached: false });
    expect(body.total_beacons).toBe(12);
  });
});
