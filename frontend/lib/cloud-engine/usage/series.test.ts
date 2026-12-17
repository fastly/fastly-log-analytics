import { describe, expect, it } from "vitest";
import { fixtureUsageInput, FIXTURE_NOW } from "./fixtures";
import { bucketUsage, bucketStarts } from "./series";

const HOUR = 3_600_000;
const DAY = 86_400_000;

describe("bucketStarts", () => {
  it("lists every bucket in the range, including quiet ones", () => {
    const to = Date.UTC(2026, 9, 30, 12, 30);
    const starts = bucketStarts(to - 3 * HOUR, to, "hour");
    expect(starts).toEqual([
      Date.UTC(2026, 9, 30, 9),
      Date.UTC(2026, 9, 30, 10),
      Date.UTC(2026, 9, 30, 11),
      Date.UTC(2026, 9, 30, 12),
    ]);
  });

  it("aligns day buckets to UTC midnight", () => {
    const starts = bucketStarts(FIXTURE_NOW - 2 * DAY, FIXTURE_NOW, "day");
    expect(starts).toEqual([
      Date.UTC(2026, 9, 28),
      Date.UTC(2026, 9, 29),
      Date.UTC(2026, 9, 30),
    ]);
  });
});

describe("bucketUsage", () => {
  const from = FIXTURE_NOW - 3 * DAY;
  const series = bucketUsage(fixtureUsageInput.rows, {
    from,
    to: FIXTURE_NOW,
    by: "day",
  });

  it("zero-fills buckets without rows", () => {
    expect(series.map((p) => p.t)).toEqual([
      Date.UTC(2026, 9, 27),
      Date.UTC(2026, 9, 28),
      Date.UTC(2026, 9, 29),
      Date.UTC(2026, 9, 30),
    ]);
    expect(series[0]).toMatchObject({ classA: 0, classB: 0, usd: 0 });
  });

  it("sums Class A and B operations into the bucket holding the row", () => {
    const total = series.reduce((sum, p) => sum + p.classA + p.classB, 0);
    const expected = fixtureUsageInput.rows.fos_usage
      .filter((r) => r.timestamp >= from && r.op_class !== "CDN_HIT")
      .reduce((sum, r) => sum + r.op_count, 0);
    expect(total).toBe(expected);
    const day = Date.UTC(2026, 9, 28);
    const dayClassA = fixtureUsageInput.rows.fos_usage
      .filter(
        (r) =>
          r.op_class === "A" &&
          r.timestamp >= day &&
          r.timestamp < day + DAY,
      )
      .reduce((sum, r) => sum + r.op_count, 0);
    expect(dayClassA).toBeGreaterThan(0);
    expect(series.find((p) => p.t === day)!.classA).toBe(dayClassA);
  });

  it("keeps internal compute_api and cron execution counts out of customer CDN requests", () => {
    const computeRequests = series.reduce((sum, p) => sum + p.computeRequests, 0);
    const expected = fixtureUsageInput.rows.api_telemetry.filter(
      (r) => r.source === "compute_api" && r.timestamp >= from,
    ).length;
    expect(computeRequests).toBe(expected);
    expect(series.reduce((sum, p) => sum + p.requests, 0)).toBe(0);
  });

  it("counts a folded file-read row as computeRequests rather than CDN requests", () => {
    const folded = bucketUsage(
      {
        ...fixtureUsageInput.rows,
        api_telemetry: [
          {
            timestamp: FIXTURE_NOW - DAY,
            source: "compute_api",
            path: "/api/file",
            vcpu_ms: 35,
            files_fetched: 7,
          },
        ],
      },
      { from, to: FIXTURE_NOW, by: "day" },
    );
    expect(folded.reduce((sum, p) => sum + p.computeRequests, 0)).toBe(7);
    expect(folded.reduce((sum, p) => sum + p.requests, 0)).toBe(0);
  });

  it("populates customer CDN requests only from cdnRequestsByHour when provided", () => {
    const day = Date.UTC(2026, 9, 29);
    const withCdnReqs = bucketUsage(
      fixtureUsageInput.rows,
      { from, to: FIXTURE_NOW, by: "day" },
      undefined,
      undefined,
      undefined,
      [{ t: day + 3_600_000, requests: 12_500 }],
    );
    expect(withCdnReqs.find((p) => p.t === day)?.requests).toBe(12_500);
    expect(withCdnReqs.find((p) => p.t !== day)?.requests).toBe(0);
  });

  it.each(["hour", "day"] as const)("keeps exactly the overlapping CDN and KV hours when grouping by %s", (by) => {
    const hour = Date.UTC(2026, 9, 29, 12);
    const times = [hour - HOUR, hour, hour + HOUR, hour + 2 * HOUR];
    const points = bucketUsage(
      { fos_usage: [], api_telemetry: [] },
      { from: hour + HOUR / 2, to: hour + 2 * HOUR, by },
      times.map((t, i) => ({ t, bytes: 10 ** i })),
      times.map((t, i) => ({ t, classA: 2 * 10 ** i, classB: 3 * 10 ** i })),
      { classAPerMillion: 10, classBPerMillion: 1 },
      times.map((t, i) => ({ t, requests: 4 * 10 ** i })),
    );
    expect(points.reduce((n, p) => n + p.bytesOut, 0)).toBe(110);
    expect(points.reduce((n, p) => n + p.requests, 0)).toBe(440);
    expect(points.reduce((n, p) => n + p.kvClassA, 0)).toBe(220);
    expect(points.reduce((n, p) => n + p.kvClassB, 0)).toBe(330);
    expect(points.reduce((n, p) => n + p.kvUsd, 0)).toBeCloseTo(0.00253, 8);
  });

  it("does not count the surrounding hour for a zero-duration selection", () => {
    const t = FIXTURE_NOW + HOUR / 2;
    const points = bucketUsage(
      { fos_usage: [], api_telemetry: [] },
      { from: t, to: t, by: "hour" },
      [{ t: FIXTURE_NOW, bytes: 500 }],
    );
    expect(points.reduce((n, p) => n + p.bytesOut, 0)).toBe(0);
  });

  it("counts request and RUM ingestion but not telemetry flushes or rewrites", () => {
    const withIngest = bucketUsage(
      {
        ...fixtureUsageInput.rows,
        cron_runs: [
          { ...fixtureUsageInput.rows.cron_runs[2], rows_written: 1_250 },
          { ...fixtureUsageInput.rows.cron_runs[2], cron_kind: "rum_ingest", rows_written: 50 },
          { ...fixtureUsageInput.rows.cron_runs[1], rows_written: 400 },
          { ...fixtureUsageInput.rows.cron_runs[2], cron_kind: "summary_bundle", rows_written: 900 },
          { ...fixtureUsageInput.rows.cron_runs[2], started_at: FIXTURE_NOW + 1, rows_written: 800 },
        ],
      },
      { from, to: FIXTURE_NOW, by: "day" },
    );
    const totalIngested = withIngest.reduce(
      (sum, p) => sum + p.ingestedRows,
      0,
    );
    expect(totalIngested).toBe(1_300);
  });

  it("uses CDN bandwidth buckets for bytesOut when provided", () => {
    const day = Date.UTC(2026, 9, 29);
    const withCdnBw = bucketUsage(
      fixtureUsageInput.rows,
      { from, to: FIXTURE_NOW, by: "day" },
      [{ t: day + 3_600_000, bytes: 42_000_000 }],
    );
    expect(withCdnBw.find((p) => p.t === day)?.bytesOut).toBe(42_000_000);
  });

  it("populates kvClassA, kvClassB, and kvUsd from kvByHour across the timeline", () => {
    const day = Date.UTC(2026, 9, 29);
    const withKv = bucketUsage(
      fixtureUsageInput.rows,
      { from, to: FIXTURE_NOW, by: "day" },
      undefined,
      [{ t: day + 3_600_000, classA: 10_000, classB: 50_000 }],
      {
        classAPerMillion: fixtureUsageInput.settings.kv_class_a_rate_per_million,
        classBPerMillion: fixtureUsageInput.settings.kv_class_b_rate_per_million,
      },
    );
    const point = withKv.find((p) => p.t === day);
    expect(point?.kvClassA).toBe(10_000);
    expect(point?.kvClassB).toBe(50_000);
    expect(point?.kvUsd).toBeCloseTo(
      (10_000 / 1e6) * fixtureUsageInput.settings.kv_class_a_rate_per_million +
        (50_000 / 1e6) * fixtureUsageInput.settings.kv_class_b_rate_per_million,
    );
    const quiet = withKv.find((p) => p.t !== day);
    expect(quiet?.kvClassA).toBe(0);
    expect(quiet?.kvClassB).toBe(0);
    expect(quiet?.kvUsd).toBe(0);
  });

  it("synthesizes FOS ops, bytesOut, usd, and compute requests from cron_runs when fos_usage and api_telemetry are empty", () => {
    const day = Date.UTC(2026, 9, 29);
    const derived = bucketUsage(
      {
        fos_usage: [],
        api_telemetry: [],
        cron_runs: [
          {
            ...fixtureUsageInput.rows.cron_runs[0],
            started_at: day + 3_600_000,
            cron_kind: "request_ingest",
            outcome: "done",
            listed_files: 4,
            converted_files: 4,
            deleted_files: 4,
            parquet_files_written: 1,
            bytes_written: 160_000,
            rows_written: 2_000,
            worker_executions: 1,
            idle_ticks: 5,
          },
        ],
      },
      { from, to: FIXTURE_NOW, by: "day" },
    );
    const point = derived.find((p) => p.t === day);
    expect(point?.classA).toBe(2);
    expect(point?.classB).toBe(4);
    expect(point?.bytesOut).toBeGreaterThan(160_000);
    expect(point?.usd).toBeGreaterThan(0);
    expect(point?.requests).toBe(0);
    expect(point?.computeRequests).toBe(1 + 1 + 5);
    expect(point?.ingestedRows).toBe(2_000);
  });
});
