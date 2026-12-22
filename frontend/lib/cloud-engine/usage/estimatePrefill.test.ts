import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { resetComputeBillingCache } from "./computeUsage";
import { fetchEstimatePrefill, resetEstimatePrefillCache } from "./estimatePrefill";
import { resetUsageSettingsCache, type UsageLogReader } from "./summary";

const NOW = Date.parse("2026-12-22T12:00:00.000Z");

function reader(rumLines: number): UsageLogReader {
  const reconcile = {
    cron_kind: "storage_reconcile",
    outcome: "done",
    started_at: NOW - 3_600_000,
    details_json: JSON.stringify({
      datasets: Object.fromEntries(
        ["pq_request", "raw_request", "pq_rum", "raw_rum", "pq_ops", "internal"].map(
          (name, i) => [name, { bytes: 10 ** i, objects: 1 }],
        ),
      ),
    }),
  };
  const ingest = {
    cron_kind: "rum_ingest",
    outcome: "done",
    started_at: NOW - 60_000,
    lines_read: rumLines,
    rows_written: rumLines,
    bytes_written: rumLines * 100,
  };
  return async (kind) => ({ rows: kind === "cron_runs" ? [reconcile, ingest] : [] });
}

describe("fetchEstimatePrefill fixed storage", () => {
  beforeEach(() => {
    resetUsageSettingsCache();
    resetComputeBillingCache();
    resetEstimatePrefillCache();
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ enabled: false, retention_days: 30, min_billed_days: 30 })),
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each([
    // RUM storage is modeled from measured beacons, so its stored bytes aren't fixed too.
    { rumLines: 5, fixedGb: (10_000 + 100_000) / 1e9 },
    // Nothing to model RUM from: what's stored stays in the fixed term.
    { rumLines: 0, fixedGb: (100 + 1_000 + 10_000 + 100_000) / 1e9 },
  ])("counts stored RUM bytes once with $rumLines RUM lines", async ({ rumLines, fixedGb }) => {
    const prefill = await fetchEstimatePrefill({ user: "u", role: "admin" }, reader(rumLines), undefined, NOW);
    expect(prefill.units.fixedStoredGb).toBeCloseTo(fixedGb, 12);
  });
});
