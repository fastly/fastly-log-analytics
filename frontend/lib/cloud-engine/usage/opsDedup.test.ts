import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { clearOpsCaches } from "../telemetry/sources";
import { resetOpsLogsClient } from "../telemetry/client";
import { resetComputeBillingCache } from "./computeUsage";
import { fetchEstimatePrefill, resetEstimatePrefillCache } from "./estimatePrefill";
import {
  fetchCloudStorageInventory,
  fetchUsageSummary,
  resetUsageSettingsCache,
} from "./summary";

class MockWorker {
  static instances: MockWorker[] = [];
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: ((event: ErrorEvent) => void) | null = null;
  posted: Array<Record<string, unknown>> = [];

  constructor() {
    MockWorker.instances.push(this);
  }

  postMessage(message: Record<string, unknown>) {
    this.posted.push(message);
    if ("options" in message) {
      const op = message.op as string | undefined;
      if (op === "ingestLifecycle") {
        queueMicrotask(() => {
          this.onmessage?.({
            data: {
              id: message.id,
              type: "result",
              result: {
                intervals: [],
                outputs: [],
                deletedParquetKeys: [],
                bytes: 0,
                complete: true,
                provenance: "cloud:ingest_files",
                liveTruncated: false,
                convertedFiles: [],
              },
            },
          } as MessageEvent);
        });
        return;
      }
      if (op === "fosDeletions") {
        queueMicrotask(() => {
          this.onmessage?.({
            data: {
              id: message.id,
              type: "result",
              result: {
                rows: [],
                complete: true,
                liveTruncated: false,
              },
            },
          } as MessageEvent);
        });
        return;
      }
      const opts = message.options as { kind: string; from: string; to: string };
      const rows =
        opts.kind === "storage_inventory"
          ? [
              {
                snapshot_id: "snap-1",
                timestamp: Date.parse(opts.to) - 60_000,
                dataset: "request",
                key: "processed/request/p1.parquet",
                size: 1024,
                last_modified: Date.parse(opts.to) - 3_600_000,
              },
              {
                snapshot_id: "snap-1",
                timestamp: Date.parse(opts.to) - 59_000,
                completed_at: Date.parse(opts.to) - 1_000,
                complete: true,
              },
            ]
          : [];
      queueMicrotask(() => {
        this.onmessage?.({
          data: {
            id: message.id,
            type: "result",
            result: {
              kind: opts.kind,
              from: opts.from,
              to: opts.to,
              rows,
              liveTruncated: false,
            },
          },
        } as MessageEvent);
      });
    }
  }

  terminate() {}

  jobs(): Array<{ kind: string; from: string; to: string }> {
    return this.posted
      .filter((m) => "options" in m)
      .map((m) => {
        const opts = m.options as { kind?: string; from: string; to: string };
        const op = m.op as string | undefined;
        return {
          kind: op === "ingestLifecycle" ? "ingest_lifecycle" : op === "fosDeletions" ? "fos_deletions" : (opts.kind ?? "unknown"),
          from: opts.from,
          to: opts.to,
        };
      });
  }
}

const FIXED_NOW = Date.parse("2026-11-24T23:08:23.000Z");
const FLOOR_NOW = Date.parse("2026-11-24T23:08:00.000Z");

describe("Cloud /usage ops deduplication and memoization", () => {
  beforeEach(async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(FIXED_NOW);
    MockWorker.instances = [];
    vi.stubGlobal("Worker", MockWorker);
    resetOpsLogsClient();
    resetUsageSettingsCache();
    resetComputeBillingCache();
    resetEstimatePrefillCache();
    await clearOpsCaches();
  });

  afterEach(async () => {
    resetOpsLogsClient();
    resetUsageSettingsCache();
    resetComputeBillingCache();
    resetEstimatePrefillCache();
    await clearOpsCaches();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("deduplicates concurrent and repeated fetchCloudStorageInventory calls within TTL", async () => {
    const [a, b] = await Promise.all([
      fetchCloudStorageInventory({ now: FLOOR_NOW }),
      fetchCloudStorageInventory({ now: FLOOR_NOW }),
    ]);
    expect(a.snapshotId).toBe("snap-1");
    expect(b.snapshotId).toBe("snap-1");
    expect(MockWorker.instances[0].jobs()).toHaveLength(1);

    // Repeated call within 60s TTL hits the memoized inventory result.
    const c = await fetchCloudStorageInventory({ now: FLOOR_NOW });
    expect(c.snapshotId).toBe("snap-1");
    expect(MockWorker.instances[0].jobs()).toHaveLength(1);

    resetUsageSettingsCache();
    await clearOpsCaches();
    await fetchCloudStorageInventory({ now: FLOOR_NOW });
    expect(MockWorker.instances[0].jobs()).toHaveLength(2);
  });

  it.each([2, 30])("does not reuse a later inventory cutoff for a historical %i-day read", async (lookbackDays) => {
    await fetchCloudStorageInventory({ now: FIXED_NOW, lookbackDays: 30 });
    const earlier = await fetchCloudStorageInventory({ now: FLOOR_NOW, lookbackDays });
    expect(earlier).toMatchObject({ complete: true, observedAt: FLOOR_NOW - 1_000 });
  });

  it("memoizes fetchUsageSummary within TTL so sequential usage endpoints share one read", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.includes("/api/admin/usage-logging")) {
          return Response.json({ enabled: true, min_billed_days: 30 });
        }
        return Response.json({}, { status: 404 });
      }),
    );

    const from = FLOOR_NOW - 86_400_000;
    const to = FLOOR_NOW;
    const first = await fetchUsageSummary({ from, to });
    const jobsAfterFirst = MockWorker.instances[0].jobs().length;
    expect(jobsAfterFirst).toBe(3);

    const second = await fetchUsageSummary({ from, to });
    expect(second).toBe(first);
    expect(MockWorker.instances[0].jobs()).toHaveLength(jobsAfterFirst);
  });

  it("coalesces a full 24h /usage wave into one read per ops dataset and deduplicates compute-billing", async () => {
    const fetchCalls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        fetchCalls.push(url);
        if (url.includes("/api/admin/usage-logging")) {
          return Response.json({ enabled: true, min_billed_days: 30 });
        }
        if (url.includes("/api/admin/usage/logged-traffic")) {
          return Response.json({ logging: null, days: [] });
        }
        if (url.includes("/api/admin/usage/compute-billing")) {
          return Response.json({ services: [] });
        }
        return Response.json({});
      }),
    );

    const { readLogs } = await import("../telemetry/client");
    const { currentOpsIdentity } = await import("../telemetry/sources");
    const { CRON_RUN_USAGE_COLUMNS, fetchIngestDeletedIntervals } = await import("./summary");
    const dayFrom = FLOOR_NOW - 86_400_000;
    const deletionFrom = dayFrom - 30 * 86_400_000;

    // Simulate the Cloud /usage initial wave:
    // 1) prefill (7d cron_runs [T-7d, T+60s], 7d fos_usage/ingestLifecycle after settings)
    // 2) current-storage (31d fos_usage/ingestLifecycle after settings, 2d storage_inventory, 24h summary)
    // 3) useLastSync (1h cron_runs [now-1h, now])
    const prefill = fetchEstimatePrefill();
    const billingSettings = fetch("/api/admin/usage-logging").then((r) => r.json());
    const storageFos = billingSettings.then(() =>
      readLogs("fos_usage", {
        from: new Date(deletionFrom).toISOString(),
        to: new Date(FLOOR_NOW).toISOString(),
      }),
    );
    const storageIngest = billingSettings.then(() =>
      fetchIngestDeletedIntervals(
        { from: deletionFrom, to: FLOOR_NOW },
        currentOpsIdentity(),
      ),
    );
    const inventory = fetchCloudStorageInventory({ now: FLOOR_NOW });
    const summary = fetchUsageSummary({ from: dayFrom, to: FLOOR_NOW });
    const lastSync = readLogs("cron_runs", {
      from: new Date(FIXED_NOW - 3_600_000).toISOString(),
      to: new Date(FIXED_NOW).toISOString(),
    }, { columns: CRON_RUN_USAGE_COLUMNS, sort: false, slim: true });

    await Promise.all([prefill, storageFos, storageIngest, inventory, summary, lastSync]);

    const byKind = MockWorker.instances[0].jobs().reduce<Record<string, number>>((acc, job) => {
      acc[job.kind] = (acc[job.kind] ?? 0) + 1;
      return acc;
    }, {});

    expect(byKind).toEqual({
      cron_runs: 1,
      api_telemetry: 1,
      storage_inventory: 1,
      fos_usage: 1,
      ingest_lifecycle: 1,
    });

    // A second fetchEstimatePrefill() call within TTL makes zero additional ops or compute-billing calls.
    const billingCountBefore = fetchCalls.filter((u) =>
      u.includes("/api/admin/usage/compute-billing"),
    ).length;
    await fetchEstimatePrefill();
    const billingCountAfter = fetchCalls.filter((u) =>
      u.includes("/api/admin/usage/compute-billing"),
    ).length;
    expect(billingCountAfter).toBe(billingCountBefore);
    expect(MockWorker.instances[0].jobs()).toHaveLength(5);
  });

  it("covers useLastSync 1h cron_runs from 24h fetchUsageSummary without eager 7d prefill", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ enabled: true, retention_days: 30, min_billed_days: 30 })),
    );

    const { CRON_RUN_USAGE_COLUMNS } = await import("./summary");
    const { readLogs } = await import("../telemetry/client");
    const dayFrom = FLOOR_NOW - 86_400_000;
    const deletionFrom = dayFrom - 30 * 86_400_000;

    // Initial /usage wave when below-the-fold estimator prefill is deferred:
    // 1) current-storage (31d fos_usage/ingest_files after settings, 2d storage_inventory, 24h summary)
    // 2) useLastSync (1h cron_runs up to FIXED_NOW, which is 30s after FLOOR_NOW)
    const billingSettings = fetch("/api/admin/usage-logging").then((r) => r.json());
    const storageFos = billingSettings.then(() =>
      readLogs("fos_usage", {
        from: new Date(deletionFrom).toISOString(),
        to: new Date(FLOOR_NOW).toISOString(),
      }),
    );
    const storageIngest = billingSettings.then(() =>
      readLogs("ingest_files", {
        from: new Date(deletionFrom).toISOString(),
        to: new Date(FLOOR_NOW).toISOString(),
      }),
    );
    const inventory = fetchCloudStorageInventory({ now: FLOOR_NOW });
    const summary = fetchUsageSummary({ from: dayFrom, to: FLOOR_NOW });
    const lastSync = readLogs("cron_runs", {
      from: new Date(FIXED_NOW - 3_600_000).toISOString(),
      to: new Date(FIXED_NOW).toISOString(),
    }, { columns: CRON_RUN_USAGE_COLUMNS, sort: false, slim: true });

    await Promise.all([storageFos, storageIngest, inventory, summary, lastSync]);

    const jobs = MockWorker.instances[0].jobs();
    const byKind = jobs.reduce<Record<string, number>>((acc, job) => {
      acc[job.kind] = (acc[job.kind] ?? 0) + 1;
      return acc;
    }, {});

    expect(byKind).toEqual({
      cron_runs: 1,
      api_telemetry: 1,
      storage_inventory: 1,
      fos_usage: 1,
      ingest_files: 1,
    });
    const cronJob = jobs.find((job) => job.kind === "cron_runs")!;
    const cronSpanHours = (Date.parse(cronJob.to) - Date.parse(cronJob.from)) / 3_600_000;
    expect(cronSpanHours).toBeGreaterThanOrEqual(24);
    expect(cronSpanHours).toBeLessThan(25);
  });

  it("coalesces 31d storageBillingIntervals fos_usage with 24h fetchUsageSummary via real fetchUsageSettings", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          enabled: true,
          retention_days: 30,
          min_billed_days: 30,
          class_a_rate_per_1k: 0.0025,
          class_b_rate_per_10k: 0.004,
          cdn_egress_rate_per_gb: 0.12,
          storage_rate_per_gb_month: 0.02,
        }),
      ),
    );

    const { fetchUsageSettings, fetchUsageKindWithCoverage } = await import("./summary");
    const dayFrom = FLOOR_NOW - 86_400_000;
    const deletionFrom = dayFrom - 30 * 86_400_000;

    const storageBillingFos = (async () => {
      await fetchUsageSettings();
      return fetchUsageKindWithCoverage("fos_usage", {
        from: deletionFrom,
        to: FLOOR_NOW,
      });
    })();
    const summary = fetchUsageSummary({ from: dayFrom, to: FLOOR_NOW });

    await Promise.all([storageBillingFos, summary]);

    const fosJobs = MockWorker.instances[0]
      .jobs()
      .filter((job) => job.kind === "fos_usage");
    expect(fosJobs).toHaveLength(1);
    expect(Date.parse(fosJobs[0].from)).toBe(deletionFrom);
    expect(Date.parse(fosJobs[0].to)).toBe(FLOOR_NOW);

    const postedByKind = Object.fromEntries(
      MockWorker.instances[0].posted
        .filter((msg) => "options" in msg)
        .map((msg) => {
          const opts = msg.options as {
            kind: string;
            columns?: string[];
            rangeProject?: boolean;
            sort?: boolean;
            slim?: boolean;
          };
          return [opts.kind, opts];
        }),
    );
    expect(postedByKind.fos_usage.rangeProject).not.toBe(false);
    expect(postedByKind.fos_usage.sort).toBe(false);
    expect(postedByKind.api_telemetry.rangeProject).not.toBe(false);
    expect(postedByKind.api_telemetry.sort).toBe(false);
    expect(postedByKind.api_telemetry.columns).toContain("vcpu_ms");
    expect(postedByKind.api_telemetry.columns).not.toContain("details_json");
    expect(postedByKind.cron_runs.rangeProject).not.toBe(false);
    expect(postedByKind.cron_runs.sort).toBe(false);
    expect(postedByKind.cron_runs.slim).toBe(true);
    expect(postedByKind.cron_runs.columns).toContain("started_at");
    expect(postedByKind.cron_runs.columns).not.toContain("tick_event_id");
  });

  it("never reuses a slim cron_runs read for a non-slim caller needing full details_json", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ enabled: true, retention_days: 30, min_billed_days: 30 })),
    );

    const { readLogs } = await import("../telemetry/client");
    const { CRON_RUN_USAGE_COLUMNS } = await import("./summary");
    const dayFrom = FLOOR_NOW - 86_400_000;

    await fetchUsageSummary({ from: dayFrom, to: FLOOR_NOW });
    const cronJobsAfterSummary = MockWorker.instances[0]
      .jobs()
      .filter((job) => job.kind === "cron_runs");
    expect(cronJobsAfterSummary).toHaveLength(1);

    await readLogs("cron_runs", {
      from: new Date(dayFrom).toISOString(),
      to: new Date(FLOOR_NOW).toISOString(),
    }, { columns: CRON_RUN_USAGE_COLUMNS, sort: false });
    const cronJobsAfterFull = MockWorker.instances[0]
      .jobs()
      .filter((job) => job.kind === "cron_runs");
    expect(cronJobsAfterFull).toHaveLength(2);
    const fullOpts = MockWorker.instances[0].posted
      .filter((m) => "options" in m && (m.options as { kind?: string }).kind === "cron_runs")
      .map((m) => m.options as { slim?: boolean });
    expect(fullOpts).toMatchObject([{ slim: true }, {}]);
    expect(fullOpts[1].slim).toBeUndefined();
  });

  it("threads manifestTo on speculative deletionsOnly fos_usage dispatched alongside fetchUsageSummary", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({
          enabled: true,
          retention_days: 30,
          min_billed_days: 30,
          class_a_rate_per_1k: 0.0025,
          class_b_rate_per_10k: 0.004,
          cdn_egress_rate_per_gb: 0.12,
          storage_rate_per_gb_month: 0.02,
        }),
      ),
    );

    const { fetchUsageKindWithCoverage } = await import("./summary");
    const dayFrom = FLOOR_NOW - 86_400_000;
    const deletionFrom = dayFrom - 30 * 86_400_000;
    const manifestTo = new Date(FLOOR_NOW).toISOString();

    const histFos = fetchUsageKindWithCoverage(
      "fos_usage",
      { from: deletionFrom, to: dayFrom },
      undefined,
      undefined,
      undefined,
      { deletionsOnly: true, manifestTo },
    );
    const summary = fetchUsageSummary({ from: dayFrom, to: FLOOR_NOW });

    await Promise.all([histFos, summary]);

    const worker = MockWorker.instances[0];
    const jobs = worker.jobs();
    expect(jobs.map((job) => job.kind)).toEqual([
      "fos_deletions",
      "api_telemetry",
      "cron_runs",
      "fos_usage",
    ]);

    const fosDeletionMsg = worker.posted.find((msg) => msg.op === "fosDeletions");
    expect(fosDeletionMsg?.options).toMatchObject({
      from: new Date(deletionFrom).toISOString(),
      to: new Date(dayFrom).toISOString(),
      manifestTo,
    });
    const fosSummaryJob = jobs.find((job) => job.kind === "fos_usage");
    expect(fosSummaryJob).toEqual({
      kind: "fos_usage",
      from: new Date(dayFrom).toISOString(),
      to: manifestTo,
    });
  });
});
