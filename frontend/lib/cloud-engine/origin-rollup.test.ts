// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
vi.mock("./active-log-fields", () => ({
  cloudActiveLogFieldIds: async () => new Set(["edge", "rid", "prid", "pop"]),
  cloudServiceFlags: async () => ({
    serviceId: "default",
    activeIds: new Set(["edge", "rid", "prid", "pop"]),
    edgeOnly: false,
    cmcdEnabled: false,
  }),
}));
import { parquetWriteBuffer } from "hyparquet-writer";
import { DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import type { ManifestFile } from "./dashboard/manifest";
import { Histogram } from "./dashboard/histogram";
import { decodeRollup, deserializeDecodedRollup, CACHE_V2_COLUMN, markCacheClassified, mergeRollups, serializeDecodedRollup, type Rollup, type RollupResult } from "./dashboard/rollup-query";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { fixtureSource } from "./dashboard/test-fixtures";
import { addFixtureCapture, editSummaryRows, withSummaryLayout } from "./dashboard/summary-layout-fixture";
import { handleOriginRequest, type OriginAggregatesResponse, type OriginTimeseriesPoint } from "./origin";
import { createOriginFilteredResidual } from "./origin-residual";
import { FILTERED_ORIGIN_SUMMARY_SPEC, ORIGIN_SUMMARY_SPEC, originAggregatesFromRollup, originFromRollup, originRollupEligible } from "./origin-rollup";
import { originRollupSections, originStatusFilter } from "./rollup-sections";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const { buffers: BUFFERS, files } = loadSummaryFixtures("origin-summaries");
const RAW = files("raw");
const WINDOWS = files("window");
const HOURS = files("hour").filter((f) => f.key.includes("-c4-"));
const SPANS = [[WINDOWS, 300_000], [HOURS, 300_000], [files("day"), HOUR]] as const;
const PAGE_SECTIONS = ["summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"];

beforeAll(async () => {
  const captured = ["ottfb", "ottlb", "cache", "elapsed", "obytes", "ost", "url", "edge", "pop", "oip"];
  await addFixtureCapture(BUFFERS, RAW, SPANS.flatMap(([list]) => list), captured);
}, 60_000);

async function rollupOf(list: ManifestFile[], stepMs = 300_000): Promise<RollupResult> {
  const parts = await Promise.all(list.map((f) => decodeRollup(BUFFERS[f.key], stepMs)));
  return { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: T1 };
}

const near = (actual: unknown, expected: unknown, rel = 0.1) => {
  expect(actual).not.toBeNull();
  expect(Math.abs(Number(actual) - Number(expected))).toBeLessThanOrEqual(Math.abs(Number(expected)) * rel);
};

const body = (extra: Record<string, unknown> = {}) => ({
  start_time: new Date(T0).toISOString(),
  end_time: new Date(T1).toISOString(),
  bucket_minutes: 60,
  timeseries_metric: "ttfb",
  timeseries_percentile: "p95",
  ip_health_limit: 30,
  sections: ["ip_health", "timeseries"],
  ...extra,
});

describe("origin rollup vs raw DuckDB over the same rows", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  const raw = async (extra: Record<string, unknown> = {}) => {
    const request = new Request("http://localhost/api/origin/aggregates", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body(extra)),
    });
    const response = await handleOriginRequest(request, undefined, undefined, lease.readContext());
    return await response!.json() as OriginAggregatesResponse;
  };

  beforeAll(async () => {
    for (const file of RAW) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, BUFFERS[file.key], undefined, undefined, "request", {
        deferView: true,
      });
    }
    await lease.publishView();
  }, 60_000);

  afterAll(async () => {
    lease.release();
    await engine.reset();
  });

  it("matches raw per-origin-IP request counts and error shares exactly, with approximate OTTFB", async () => {
    const want = (await raw()).ip_health;
    const got = originAggregatesFromRollup(await rollupOf(WINDOWS), body())!.ip_health;
    expect(want.has_data).toBe(true);
    expect(got.has_data).toBe(true);
    const exact = (rows: typeof want.rows) => rows.map((r) => [r.oip, r.requests, r.error_pct]).toSorted();
    expect(exact(got.rows)).toEqual(exact(want.rows));
    expect(got.rows.map((r) => r.oip)).not.toContain("-");
    const byIp = new Map(want.rows.map((r) => [r.oip, r]));
    for (const row of got.rows) {
      near(row.p50_ms, byIp.get(row.oip)!.p50_ms);
      near(row.p95_ms, byIp.get(row.oip)!.p95_ms);
    }
    expect(got.rows.map((r) => r.p95_ms)).toEqual(got.rows.map((r) => r.p95_ms).toSorted((a, b) => (b ?? -1) - (a ?? -1)));
  });

  it("matches raw TTFB miss counts exactly per 5 minutes, hour and day, with approximate percentiles, and falls back for TTLB", async () => {
    for (const [bucket, list, step] of [[60, WINDOWS, 300_000], [60, files("day"), HOUR], [5, WINDOWS, 300_000]] as const) {
      for (const percentile of ["p50", "p95", "p99"]) {
        const want = (await raw({ bucket_minutes: bucket, timeseries_percentile: percentile })).timeseries;
        const got = originAggregatesFromRollup(await rollupOf([...list], step), body({
          bucket_minutes: bucket, timeseries_percentile: percentile,
        }))!.timeseries;
        expect(got.series.map((p) => p.time)).toEqual(want.series.map((p) => p.time));
        got.series.forEach((p, i) => expect(p.miss_count).toEqual(want.series[i].miss_count));
        if (bucket > 5) got.series.forEach((p, i) => near(p.value, want.series[i].value, 0.15));
        expect(originAggregatesFromRollup(await rollupOf([...list], step), body({
          bucket_minutes: bucket, timeseries_metric: "ttlb", timeseries_percentile: percentile,
        }))).toBeNull();
      }
    }
  }, 30_000);

  it("matches raw per-minute TTFB series miss counts exactly from window summaries and hour bundles, never day bundles, and falls back for TTLB", async () => {
    for (const [list, step] of [[WINDOWS, 300_000], [HOURS, 300_000]] as const) {
      const rollup = await rollupOf([...list], step);
      for (const bucket of [1, 2, 3]) {
        for (const split of [false, true]) {
          const extra = { bucket_minutes: bucket, timeseries_metric: "ttfb", split_by_leg: split, sections: ["timeseries"] };
          const want = (await raw(extra)).timeseries;
          const got = originAggregatesFromRollup(rollup, body(extra))?.timeseries;
          const what = JSON.stringify({ list: list[0].key, ...extra });
          expect(want.series.length, what).toBeGreaterThan(20);
          const keys = (series: OriginTimeseriesPoint[]) =>
            series.map((p) => [p.time, String(p.edge)]).toSorted((x, y) => (x.join() < y.join() ? -1 : 1));
          expect(keys(got?.series ?? []), what).toEqual(keys(want.series));
          const byKey = new Map(want.series.map((p) => [`${p.time}|${String(p.edge)}`, p.miss_count]));
          for (const p of got?.series ?? []) {
            expect(p.miss_count, what).toEqual(byKey.get(`${p.time}|${String(p.edge)}`)!);
          }
          expect(originAggregatesFromRollup(rollup, body({ ...extra, timeseries_metric: "ttlb" })), what).toBeNull();
        }
      }
    }
    const day = await rollupOf(files("day"), HOUR);
    expect(originAggregatesFromRollup(day, body({ bucket_minutes: 1, sections: ["timeseries"] }))).toBeNull();
  });

  it("matches raw origin status_codes exactly for status include filters across window, hour, and day summaries", async () => {
    const unfiltered = (await raw({ sections: ["status_codes"] })).status_codes;
    expect(unfiltered.rows.length).toBeGreaterThan(0);
    const filter = (values: string[]) => ({ status: { mode: "include" as const, values } });
    const statuses = ["200", "404", "500", "503"];
    const populated: string[] = [];
    for (const code of statuses) {
      const want = (await raw({ sections: ["status_codes"], filters: filter([code]) })).status_codes;
      if (want.has_data) populated.push(code);
    }
    expect(populated.length).toBeGreaterThanOrEqual(2);
    const cases: Array<Record<string, unknown>> = [
      { sections: ["status_codes"], filters: filter([populated[0]]) },
      { sections: ["status_codes"], filters: filter([populated[0], populated[0]]) },
      { sections: ["status_codes"], filters: filter([populated[0], populated[1]]) },
      { sections: ["status_codes"], filters: filter(["418"]) },
      {
        sections: ["status_codes"],
        filters: { ...filter([populated[0]]), pop: { mode: "include", values: [] } },
        custom_filters: {},
        timeseries_metric: "ttlb",
        bucket_minutes: 7,
      },
    ];
    for (const extra of cases) {
      const want = (await raw(extra)).status_codes;
      for (const [list] of SPANS) {
        const s = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage([...list])]);
        const got = await originFromRollup("/api/origin/aggregates", body(extra), s) as OriginAggregatesResponse & {
          rollup: { approximate: string[]; lower_bound: string[] };
        };
        expect(got, JSON.stringify({ list: list[0].key, extra })).not.toBeNull();
        expect(got.status_codes.has_data).toBe(want.has_data);
        expect(got.status_codes.rows.toSorted((a, b) => a.status - b.status))
          .toEqual(want.rows.toSorted((a, b) => a.status - b.status));
        const counts = got.status_codes.rows.map((r) => r.count);
        expect(counts).toEqual(counts.toSorted((a, b) => b - a));
        expect(got.has_data).toBe(want.has_data);
        expect(got.rollup.approximate).toEqual([]);
        expect(got.rollup.lower_bound).toEqual([]);
        expect(s.log.files.some((key) => RAW.some((f) => f.key === key))).toBe(false);
        expect(s.log.files.length).toBeGreaterThan(0);
      }
    }
  });

  it("matches raw origin status code counts and shares exactly from window summaries and day bundles", async () => {
    const want = (await raw({ sections: ["status_codes"] })).status_codes;
    expect(want.rows.length).toBeGreaterThan(2);
    for (const [list, step] of [[WINDOWS, 300_000], [files("day"), HOUR]] as const) {
      const got = originAggregatesFromRollup(await rollupOf([...list], step), body({ sections: ["status_codes"] }))!;
      expect(got.status_codes.has_data).toBe(true);
      expect(got.status_codes.rows.toSorted((a, b) => a.status - b.status))
        .toEqual(want.rows.toSorted((a, b) => a.status - b.status));
      const counts = got.status_codes.rows.map((r) => r.count);
      expect(counts).toEqual(counts.toSorted((a, b) => b - a));
      expect(got.rollup.approximate).toEqual([]);
    }
  });

  it("matches the raw origin summary's MISS/PASS counts and error rate exactly, with approximate percentiles", async () => {
    const want = (await raw({ sections: ["summary"] })).summary;
    expect(want.has_data).toBe(true);
    for (const [list, step] of SPANS) {
      const got = originAggregatesFromRollup(await rollupOf([...list], step), body({ sections: ["summary"] }))!.summary;
      expect([got.has_data, got.total_misses, got.total_passes, got.origin_error_rate])
        .toEqual([true, want.total_misses, want.total_passes, want.origin_error_rate]);
      for (const key of ["ottfb_p50_ms", "ottfb_p75_ms", "ottfb_p95_ms", "ottfb_p99_ms", "ottlb_p50_ms", "ottlb_p95_ms",
        "cdn_overhead_p50_ms", "obytes_p50"] as const) near(got[key], want[key], 0.15);
    }
  });

  it("matches raw slow URLs' request counts exactly, with approximate percentiles, ranked by p50", async () => {
    for (const min of [1, 5]) {
      const extra = { sections: ["slow_urls"], slow_urls_min_requests: min, slow_urls_limit: 100 };
      const want = (await raw(extra)).slow_urls;
      if (min === 1) expect(want.rows.length).toBeGreaterThan(20);
      for (const [list, step] of SPANS) {
        const got = originAggregatesFromRollup(await rollupOf([...list], step), body(extra))!;
        const exact = (rows: typeof want.rows) => rows.map((r) => [r.url, r.requests]).toSorted();
        expect(exact(got.slow_urls.rows)).toEqual(exact(want.rows));
        const byUrl = new Map(want.rows.map((r) => [r.url, r]));
        for (const row of got.slow_urls.rows) near(row.p50_ms, byUrl.get(row.url)!.p50_ms, 0.2);
        const p50s = got.slow_urls.rows.map((r) => r.p50_ms!);
        expect(p50s).toEqual(p50s.toSorted((a, b) => b - a));
        expect(got.rollup.lower_bound).toEqual([]);
      }
    }
    const top = originAggregatesFromRollup(await rollupOf(WINDOWS), body({ sections: ["slow_urls"], slow_urls_min_requests: 1 }))!;
    expect(top.slow_urls.rows).toHaveLength(20);
    const defaultMin = originAggregatesFromRollup(await rollupOf(WINDOWS), body({ sections: ["slow_urls"] }))!;
    expect(defaultMin.slow_urls.rows).toEqual([]);
  });

  it("matches raw path-leg and POP request counts exactly, with approximate percentiles", async () => {
    const extra = { sections: ["path_breakdown", "pop_latency"], pop_latency_limit: 100 };
    const want = await raw(extra);
    expect(want.path_breakdown.rows.length).toBe(3);
    for (const [list, step] of SPANS) {
      const got = originAggregatesFromRollup(await rollupOf([...list], step), body(extra))!;
      const legs = (rows: typeof want.path_breakdown.rows) => rows.map((r) => [String(r.edge), r.requests]).toSorted();
      expect(legs(got.path_breakdown.rows)).toEqual(legs(want.path_breakdown.rows));
      expect(got.path_breakdown.shielding_detected).toBe(want.path_breakdown.shielding_detected);
      for (const row of got.path_breakdown.rows) {
        near(row.p95_ms, want.path_breakdown.rows.find((r) => r.edge === row.edge)!.p95_ms, 0.15);
      }
      const pops = (rows: typeof want.pop_latency.rows) => rows.map((r) => [r.pop, r.requests]).toSorted();
      expect(pops(got.pop_latency.rows)).toEqual(pops(want.pop_latency.rows));
      expect(got.pop_latency.requires_group_c).toBe(want.pop_latency.requires_group_c);
      near(got.pop_latency.median_p95_ms, want.pop_latency.median_p95_ms, 0.15);
      const p95s = got.pop_latency.rows.map((r) => r.p95_ms!);
      expect(p95s).toEqual(p95s.toSorted((a, b) => b - a));
    }
  });

  it("matches raw TTFB and per-leg miss counts exactly per bucket, with approximate percentiles", async () => {
    for (const [metric, split] of [["ttfb", false], ["ttfb", true]] as const) {
      for (const [list, step] of SPANS) {
        const extra = { sections: ["timeseries"], timeseries_metric: metric, split_by_leg: split };
        const want = (await raw(extra)).timeseries;
        const got = originAggregatesFromRollup(await rollupOf([...list], step), body(extra))!.timeseries;
        expect(want.series.length).toBeGreaterThan(split ? 2 : 1);
        const keys = (series: typeof want.series) => series.map((p) => [p.time, String(p.edge)]).toSorted();
        expect(keys(got.series)).toEqual(keys(want.series));
        for (const p of got.series) {
          const match = want.series.find((w) => w.time === p.time && w.edge === p.edge)!;
          expect(p.miss_count).toEqual(match.miss_count);
          near(p.value, match.value, 0.2);
        }
      }
    }
  });
});

describe("originAggregatesFromRollup", () => {
  it("withholds latency when the merged summary lacks continuous source coverage", async () => {
    const data = await rollupOf(WINDOWS);
    data.rollup.present = new Set(["origin/overall", "ins_source/cache"]);
    const result = originAggregatesFromRollup(data, body({ sections: ["summary"] }));
    expect(result?.summary.ottfb_p50_ms).toBeNull();
    expect(result?.summary.has_data).toBe(false);
  });

  it("labels histogram percentiles approximate and reports the data span", async () => {
    const result = { ...(await rollupOf(WINDOWS)), dataThroughMs: T0 + HOUR + 45 * 60_000 };
    const out = originAggregatesFromRollup(result, body())!;
    expect(out.rollup).toEqual({
      data_from: new Date(T0).toISOString(),
      data_through: new Date(T0 + HOUR + 45 * 60_000).toISOString(),
      approximate: ["ip_health.p50_ms", "ip_health.p95_ms", "timeseries.value"],
      lower_bound: [],
    });
    expect(out.has_data).toBe(true);
    expect(out.ip_health).toMatchObject({ _approx: true, _approx_note: expect.any(String) });
    expect(out.timeseries).toMatchObject({ _approx: true, _approx_note: expect.any(String) });
  });

  it("marks origin-IP counts lower bounds and their error shares approximate when the IPs were cut to a top K", async () => {
    const result = await rollupOf(WINDOWS);
    const cut: Rollup = { ...result.rollup, truncated: new Set(["dims/oip"]) };
    const meta = originAggregatesFromRollup({ ...result, rollup: cut }, body())!.rollup;
    expect(meta.lower_bound).toEqual(["ip_health.requests"]);
    expect(meta.approximate).toContain("ip_health.error_pct");
  });

  it("returns null when an origin IP's latency mixes OTTFB with client TTFB, which no histogram holds", async () => {
    const result = await rollupOf(WINDOWS);
    const oips = new Map(result.rollup.dims.get("oip"));
    const [ip, agg] = [...oips].find(([key]) => key !== "-")!;
    oips.set(ip, { ...agg, latUsCount: agg.latUsCount + 1 });
    const mixed: Rollup = { ...result.rollup, dims: new Map([...result.rollup.dims, ["oip", oips]]) };
    expect(originAggregatesFromRollup({ ...result, rollup: mixed }, body({ sections: ["ip_health"] }))).toBeNull();
  });

  it("returns null when the series bucket is not a whole number of rollup steps", async () => {
    const day = await rollupOf(files("day"), HOUR);
    expect(originAggregatesFromRollup(day, body({ bucket_minutes: 5 }))).toBeNull();
    expect(originAggregatesFromRollup(day, body({ sections: ["ip_health"], bucket_minutes: 5 }))).not.toBeNull();
  });

  it("folds origin statuses outside 100-599 into -1 and orders by count, then status", async () => {
    const result = await rollupOf(WINDOWS);
    const fields = new Map(result.rollup.fields);
    fields.set("ost", new Map([["200", 5], ["0", 1], ["999", 2], ["302", 1], ["404", 1]]));
    const out = originAggregatesFromRollup({ ...result, rollup: { ...result.rollup, fields } }, body({ sections: ["status_codes"] }))!;
    expect(out.status_codes).toEqual({
      has_data: true,
      rows: [
        { status: 200, count: 5, pct: 50 },
        { status: -1, count: 3, pct: 30 },
        { status: 302, count: 1, pct: 10 },
        { status: 404, count: 1, pct: 10 },
      ],
    });
  });

  it("returns null when origin statuses were cut to a top K", async () => {
    const result = await rollupOf(WINDOWS);
    const cut: Rollup = { ...result.rollup, truncated: new Set(["all_fields/ost"]) };
    expect(originAggregatesFromRollup({ ...result, rollup: cut }, body({ sections: ["ip_health", "status_codes"] }))).toBeNull();
    expect(originAggregatesFromRollup({ ...result, rollup: cut }, body({ sections: ["ip_health"] }))).not.toBeNull();
  });

  it("returns null for status-filtered status_codes when pivot_totals is missing, unloaded, truncated, or ost slice is truncated", async () => {
    const result = await rollupOf(WINDOWS);
    const statusParams = body({
      sections: ["status_codes"],
      filters: { status: { mode: "include", values: ["200"] } },
    });
    expect(originAggregatesFromRollup(result, statusParams)).not.toBeNull();
    expect(originAggregatesFromRollup({ ...result, rollup: { ...result.rollup, slices: undefined } }, statusParams)).toBeNull();
    const unloaded = { ...result.rollup, loaded: new Set(["all_fields", "field_totals"]) };
    Object.defineProperty(unloaded, "slices", {
      configurable: true,
      get: () => { throw new Error("slices accessed without loading pivot_totals"); },
    });
    expect(originAggregatesFromRollup({ ...result, rollup: unloaded }, statusParams)).toBeNull();
    const statusPivot = result.rollup.slices!.get("status")!;
    const truncPivot = new Map(result.rollup.slices);
    truncPivot.set("status", { ...statusPivot, truncated: true });
    expect(originAggregatesFromRollup({ ...result, rollup: { ...result.rollup, slices: truncPivot } }, statusParams)).toBeNull();
    const slice200 = statusPivot.values.get("200")!;
    const truncValues = new Map(statusPivot.values);
    truncValues.set("200", { ...slice200, truncated: new Set([...slice200.truncated, "ost"]) });
    const truncSlice = new Map(result.rollup.slices);
    truncSlice.set("status", { ...statusPivot, values: truncValues });
    expect(originAggregatesFromRollup({ ...result, rollup: { ...result.rollup, slices: truncSlice } }, statusParams)).toBeNull();
    expect(originAggregatesFromRollup(result, body({
      sections: ["status_codes", "summary"],
      filters: { status: { mode: "include", values: ["200"] } },
    }))).toBeNull();
  });

  it("folds out-of-range ost values into -1 on status-filtered slices", async () => {
    const result = await rollupOf(WINDOWS);
    const statusPivot = result.rollup.slices!.get("status")!;
    const slice200 = statusPivot.values.get("200")!;
    const values = new Map(statusPivot.values);
    values.set("200", {
      ...slice200,
      fields: new Map([["ost", new Map([["200", 5], ["0", 1], ["999", 2], ["302", 1], ["404", 1]])]]),
    });
    const slices = new Map(result.rollup.slices);
    slices.set("status", { ...statusPivot, truncated: false, values });
    const out = originAggregatesFromRollup(
      { ...result, rollup: { ...result.rollup, slices } },
      body({ sections: ["status_codes"], filters: { status: { mode: "include", values: ["200"] } } }),
    )!;
    expect(out.status_codes).toEqual({
      has_data: true,
      rows: [
        { status: 200, count: 5, pct: 50 },
        { status: -1, count: 3, pct: 30 },
        { status: 302, count: 1, pct: 10 },
        { status: 404, count: 1, pct: 10 },
      ],
    });
  });

  it("returns null when a summary predates a section's rows, so raw answers", async () => {
    const result = await rollupOf(WINDOWS);
    for (const [section, row, extra] of [
      ["summary", "origin/overall", {}],
      ["path_breakdown", "origin/edge", {}],
      ["pop_latency", "origin/pop", {}],
      ["slow_urls", "urls/url", {}],
      ["timeseries", "series5/origin", { timeseries_metric: "ttfb" }],
      ["timeseries", "series5/origin", { split_by_leg: true }],
    ] as const) {
      const present = new Set(result.rollup.present);
      expect(present.delete(row), row).toBe(true);
      const params = body({ sections: [section], ...extra });
      expect(originAggregatesFromRollup(result, params), row).not.toBeNull();
      expect(originAggregatesFromRollup({ ...result, rollup: { ...result.rollup, present } }, params), row).toBeNull();
    }
  });

  it("returns null when any merged summary predates the rows, so a mixed range scans raw", async () => {
    const parts = await Promise.all(WINDOWS.map((f) => decodeRollup(BUFFERS[f.key], 300_000)));
    const old = { ...parts[0]!, present: new Set([...parts[0]!.present!].filter((row) => !row.startsWith("origin/"))) };
    const result = { rollup: mergeRollups([old, ...parts.slice(1).map((p) => p!)]), dataFromMs: T0, dataThroughMs: T1 };
    expect(originAggregatesFromRollup(result, body({ sections: ["summary"] }))).toBeNull();
    expect(originAggregatesFromRollup(result, body({ sections: ["slow_urls"] }))).not.toBeNull();
  });

  it("returns null when the median CDN overhead falls among negative values, which a histogram can't place", async () => {
    const result = await rollupOf(WINDOWS);
    const withOverhead = (under: number, min: number): RollupResult => {
      const overall = result.rollup.groups!.get("origin")!.get("overall")!;
      const agg = overall.get("")!;
      const overhead = new Histogram();
      Object.assign(overhead, { under, min, max: 5_000 });
      overhead.buckets.set(10, 3);
      const groups = new Map(result.rollup.groups);
      groups.set("origin", new Map([...groups.get("origin")!, ["overall", new Map([["", { ...agg, hists: { ...agg.hists, overhead } }]])]]));
      return { ...result, rollup: { ...result.rollup, groups } };
    };
    const params = body({ sections: ["summary"] });
    expect(originAggregatesFromRollup(withOverhead(4, -50_000), params)).toBeNull();
    expect(originAggregatesFromRollup(withOverhead(2, -50_000), params)!.summary.cdn_overhead_p50_ms).toBeGreaterThan(0);
    expect(originAggregatesFromRollup(withOverhead(4, 20), params)!.summary.cdn_overhead_p50_ms).not.toBeNull();
  });

  it("marks slow-URL request counts lower bounds when the URLs were cut to a top K", async () => {
    const result = await rollupOf(WINDOWS);
    const cut: Rollup = { ...result.rollup, truncated: new Set(["urls/url"]) };
    const meta = originAggregatesFromRollup(
      { ...result, rollup: cut },
      body({ sections: ["slow_urls"], slow_urls_min_requests: 1 }),
    )!.rollup;
    expect(meta.lower_bound).toEqual(["slow_urls.requests"]);
    expect(meta.approximate).toEqual(["slow_urls.p50_ms", "slow_urls.p95_ms", "slow_urls.p99_ms"]);
  });

  it("leaves cache-classified sections to raw when an older producer wrote any of their rows", async () => {
    const classified = async () => {
      const result = await rollupOf(WINDOWS);
      markCacheClassified(result.rollup);
      return result;
    };
    const cases = [
      ["summary", {}, (r: Rollup) => r.groups!.get("origin")!.get("overall")!.get("")!],
      ["path_breakdown", {}, (r: Rollup) => [...r.groups!.get("origin")!.get("edge")!.values()][0]],
      ["pop_latency", {}, (r: Rollup) => [...r.groups!.get("origin")!.get("pop")!.values()][0]],
      ["slow_urls", { slow_urls_min_requests: 1 }, (r: Rollup) => [...r.groups!.get("urls")!.get("url")!.values()][0]],
      ["timeseries", { timeseries_metric: "ttfb" }, (r: Rollup) => [...[...r.series.get("origin")!.values()][0].values()][0]],
      ["timeseries", { split_by_leg: true }, (r: Rollup) => [...[...r.series.get("origin")!.values()][0].values()][0]],
    ] as const;
    for (const [section, extra, row] of cases) {
      const params = body({ sections: [section], ...extra });
      const pure = await classified();
      expect(originAggregatesFromRollup(pure, params), section).not.toBeNull();
      row(pure.rollup).cacheV2Requests -= 1;
      expect(originAggregatesFromRollup(pure, params), section).toBeNull();
    }
    const mixed = await classified();
    for (const [, , row] of cases) row(mixed.rollup).cacheV2Requests = 0;
    for (const section of ["ip_health", "status_codes"]) {
      expect(originAggregatesFromRollup(mixed, body({ sections: [section] })), section).not.toBeNull();
    }
    expect(originAggregatesFromRollup(mixed, body({ sections: ["timeseries"] }))).toBeNull();
  });

  it("reports a miss count as unknown when origin series rows lack it, and keeps zero-miss buckets that have latency rows", async () => {
    const result = await rollupOf(WINDOWS);
    const missing = new Map(result.rollup.series.get("origin")!);
    const [leg, buckets] = [...missing][0];
    const [t, agg] = [...buckets][0];
    missing.set(leg, new Map([...buckets, [t, { ...agg, missRequestsKnown: false }]]));
    const stale: Rollup = { ...result.rollup, series: new Map([...result.rollup.series, ["origin", missing]]) };
    const known = originAggregatesFromRollup(result, body({ sections: ["timeseries"] }))!.timeseries.series;
    const partly = originAggregatesFromRollup({ ...result, rollup: stale }, body({ sections: ["timeseries"] }))!.timeseries.series;
    const step = new Date(Math.floor(t / 300_000) * 300_000).toISOString();
    expect(partly).toEqual(known.map((p) => (p.time === step ? { ...p, miss_count: null } : p)));
    expect(partly.filter((p) => p.miss_count === null)).toHaveLength(1);

    const zeroMiss = new Map(result.rollup.series.get("origin")!);
    for (const [k, bs] of zeroMiss) {
      zeroMiss.set(k, new Map([...bs].map(([bt, b]) => [bt, { ...b, missRequests: 0, missRequestsKnown: true }])));
    }
    const zeroRollup: Rollup = { ...result.rollup, series: new Map([...result.rollup.series, ["origin", zeroMiss]]) };
    const zeroOut = originAggregatesFromRollup({ ...result, rollup: zeroRollup }, body({ sections: ["timeseries"] }))!;
    expect(zeroOut.timeseries.series.length).toBeGreaterThan(0);
    expect(zeroOut.timeseries.series.every((p) => p.miss_count === 0)).toBe(true);
  });

  it("answers an empty rollup with empty sections", () => {
    const empty: Rollup = { dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set() };
    const out = originAggregatesFromRollup({ rollup: empty, dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["ip_health", "status_codes"] }))!;
    expect(out.has_data).toBe(false);
    expect(out.status_codes).toEqual({ has_data: false, rows: [] });
    expect(out.ip_health).toEqual({ has_data: false, rows: [] });
    expect(out.timeseries).toEqual({ has_data: false, series: [] });
    expect(originAggregatesFromRollup({ rollup: empty, dataFromMs: T0, dataThroughMs: T1 },
      body({ sections: ["timeseries"] }))).toBeNull();
  });
});

describe("originRollupSections", () => {
  it("offers every table always and only the TTFB latency series on whole-minute steps that tile a day", () => {
    const tables = PAGE_SECTIONS.filter((s) => s !== "timeseries");
    expect(originRollupSections({ metric: "ttlb", bucketMinutes: 1 })).toEqual(tables);
    expect(originRollupSections({ metric: "ttlb", bucketMinutes: 60 })).toEqual(tables);
    expect(originRollupSections({ metric: "ttlb", bucketMinutes: 60, splitByLeg: true })).toEqual(tables);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 2, splitByLeg: true })).toContain("timeseries");
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 35 })).toEqual(tables);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 7 })).toEqual(tables);
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 0.5 })).toEqual(tables);
    expect(originRollupSections({ metric: "other", bucketMinutes: 60 })).toEqual(tables);
    for (const splitByLeg of [false, true]) {
      expect(originRollupSections({ metric: "ttfb", bucketMinutes: 60, splitByLeg }).toSorted()).toEqual(PAGE_SECTIONS.toSorted());
    }
    expect(originRollupSections({ metric: "ttfb", bucketMinutes: 1440 })).toContain("timeseries");
  });
});

describe("originFromRollup", () => {
  const source = (summaries: ManifestFile[] = WINDOWS, buffers = BUFFERS) =>
    fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(summaries)]);

  it("answers unfiltered origin IP health, status codes and TTFB series from summaries without reading raw files", async () => {
    const s = source();
    const params = body({ sections: ["ip_health", "status_codes", "timeseries"] });
    const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    const direct = originAggregatesFromRollup(await rollupOf(WINDOWS), params)!;
    expect(served.ip_health).toEqual(direct.ip_health);
    expect(served.status_codes).toEqual(direct.status_codes);
    expect(served.status_codes.has_data).toBe(true);
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
    expect(originRollupEligible("/api/origin/aggregates", body({ sections: ["timeseries"], timeseries_metric: "ttlb" }))).toBe(false);
    expect(await originFromRollup("/api/origin/aggregates", body({ sections: ["timeseries"], timeseries_metric: "ttlb" }), source())).toBeNull();
  });

  it("answers the page's full unfiltered TTFB read from summaries without reading raw files", async () => {
    const s = source();
    const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", slow_urls_min_requests: 1 });
    const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    expect(served).toEqual(originAggregatesFromRollup(await rollupOf(WINDOWS), params));
    expect([served.summary, served.timeseries, served.slow_urls, served.path_breakdown, served.pop_latency]
      .every((section) => section.has_data)).toBe(true);
    expect(s.log.files.length).toBeGreaterThan(0);
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
  });

  it.each([1, 5])("replans a day bundle at %i minutes without discarding usable hour summaries", async (bucket_minutes) => {
    const s = source([...files("day"), ...HOURS, ...WINDOWS]);
    const params = body({
      start_time: files("day")[0].start, end_time: files("day")[0].end,
      sections: PAGE_SECTIONS, timeseries_metric: "ttfb", bucket_minutes,
    });
    const served = await originFromRollup("/api/origin/aggregates", params, s);
    expect(served).toEqual(originAggregatesFromRollup(await rollupOf(HOURS), params));
    expect(s.log.files.some((key) => RAW.some((file) => file.key === key))).toBe(false);
  });

  it("answers the page's 1-minute read from window summaries and hour bundles without reading raw files", async () => {
    for (const summaries of [WINDOWS, HOURS]) {
      const s = source(summaries);
      const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", bucket_minutes: 1 });
      const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
      expect(served).toEqual(originAggregatesFromRollup(await rollupOf(summaries), params));
      expect(served.timeseries.series.length).toBeGreaterThan(60);
      expect(s.log.files.length).toBeGreaterThan(0);
      expect(s.log.files.every((key) => summaries.some((f) => f.key === key))).toBe(true);
    }
  });

  it("leaves unsupported filtered reads, raw-only sections and options and other routes to the raw scan", async () => {
    for (const params of [
      body({ filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { cache: { values: ["MISS"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["200"], mode: "exclude" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["20*"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["0200"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["-1"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["200.0"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: [200], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["200"], mode: "~" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["200"], mode: "include" }, pop: { values: ["IAD"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: { status: { values: ["200"], mode: "include" } }, custom_filters: { tier: { values: ["a"], mode: "include" } } }),
      body({ sections: ["status_codes", "summary"], filters: { status: { values: ["200", "404"], mode: "include" } } }),
      body({ sections: ["summary"], filters: { status: { values: ["200", "404"], mode: "include" } } }),
      body({ sections: ["timeseries"], filters: { status: { values: ["200"], mode: "include" }, }, timeseries_metric: "ttlb" }),
      body({ sections: ["timeseries"], filters: { status: { values: ["200"], mode: "include" } }, bucket_minutes: 1 }),
      body({ sections: ["timeseries"], filters: { status: { values: ["200"], mode: "include" } }, split_by_leg: true }),
      body({ sections: ["status_codes", "summary"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["summary"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["timeseries"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["slow_urls"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["path_breakdown"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["pop_latency"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["ip_health"], filters: { status: { values: ["200"], mode: "include" } } }),
      body({ sections: ["status_codes"], filters: [{ field: "status", values: ["200"], mode: "include" }] }),
      body({ sections: ["status_codes"], filters: JSON.stringify({ status: { values: ["200"], mode: "include" } }) }),
      body({ custom_filters: { tier: { values: ["a"], mode: "include" } } }),
      body({ sections: ["ip_health", "drilldown"] }),
      body({ sections: undefined }),
      body({ sections: [] }),
      body({ timeseries_metric: "ttfb", bucket_minutes: 7 }),
      body({ end_time: "not a time" }),
    ]) {
      expect(originRollupEligible("/api/origin/aggregates", params) &&
        await originFromRollup("/api/origin/aggregates", params, source()), JSON.stringify(params)).toBeFalsy();
    }
    expect(originRollupEligible("/api/origin/ip-health", body())).toBe(false);
    expect(originRollupEligible("/api/origin/ip-health", body({
      sections: ["status_codes"],
      filters: { status: { values: ["200"], mode: "include" } },
    }))).toBe(false);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: ["status_codes"],
      filters: { status: { values: ["200"], mode: "include" } },
    }))).toBe(true);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: PAGE_SECTIONS,
      filters: { status: { values: ["200"], mode: "include" } },
      bucket_minutes: 5,
      timeseries_metric: "ttfb",
      split_by_leg: false,
    }))).toBe(true);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: PAGE_SECTIONS,
      filters: { status: { values: ["200", "404"], mode: "include" } },
      bucket_minutes: 5,
    }))).toBe(false);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: ["status_codes"],
      filters: { status: { values: ["200", "404"], mode: "include" } },
    }))).toBe(true);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: ["timeseries"],
      filters: { status: { values: ["200"], mode: "include" } },
      bucket_minutes: 1,
    }))).toBe(false);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: ["timeseries"],
      filters: { status: { values: ["200"], mode: "include" } },
      split_by_leg: true,
    }))).toBe(false);
    expect(originRollupEligible("/api/origin/aggregates", body({
      sections: ["timeseries"],
      filters: { status: { values: ["200"], mode: "include" } },
      timeseries_metric: "ttlb",
    }))).toBe(false);
    expect(originStatusFilter({ status: { mode: "include", values: ["200"] } })).toEqual(["200"]);
    expect(originStatusFilter({ status: { mode: "include", values: ["404", "200", "200"] } })).toEqual(["200", "404"]);
    expect(originStatusFilter({ status: { mode: "include", values: ["0200"] } })).toBeNull();
    expect(await originFromRollup("/api/origin/aggregates", body({ filters: {} }), source())).not.toBeNull();
  });

  it("narrows decoded rollup groups and fields for ORIGIN_STATUS_SLICE_SPEC", async () => {
    const { decodeRollup } = await import("./dashboard/rollup-query");
    const { ORIGIN_STATUS_SLICE_SPEC } = await import("./origin-rollup");
    expect([...ORIGIN_STATUS_SLICE_SPEC.groups].sort()).toEqual([
      "dim_totals", "ins_source", "pivot_totals", "slice_fields", "slice_totals",
    ]);
    const decoded = (await decodeRollup(BUFFERS[WINDOWS[0].key], 300_000, ORIGIN_STATUS_SLICE_SPEC))!;
    expect(decoded.slices?.has("status")).toBe(true);
    for (const slice of decoded.slices!.get("status")!.values.values()) {
      expect([...slice.fields.keys()].every((field) => field === "ost")).toBe(true);
    }
  });

  it("rolls up unsummarized tails via residual for status-filtered status_codes, and returns null without reading raw files when pivot_totals, truncation, or ins_source proofs fail", async () => {
    const statusParams = body({
      sections: ["status_codes"],
      filters: { status: { mode: "include", values: ["200"] } },
    });
    const tailSource = source(WINDOWS.slice(0, 6));
    const wantTail = await originFromRollup("/api/origin/aggregates", statusParams, source(WINDOWS)) as OriginAggregatesResponse;
    const gotTail = await originFromRollup("/api/origin/aggregates", statusParams, tailSource) as OriginAggregatesResponse;
    expect(gotTail).not.toBeNull();
    expect(gotTail.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(wantTail.status_codes.rows.toSorted((a, b) => a.status - b.status));
    const summarizedEnd = Date.parse(WINDOWS[5].end);
    const rawReadKeys = tailSource.log.files.filter((key) => RAW.some((f) => f.key === key));
    expect(rawReadKeys.length).toBeGreaterThan(0);
    expect(rawReadKeys.every((key) => Date.parse(RAW.find((f) => f.key === key)!.end) > summarizedEnd)).toBe(true);

    const multiParams = body({
      sections: ["status_codes"],
      filters: { status: { mode: "include", values: ["200", "404"] } },
    });
    const multiTailSource = source(WINDOWS.slice(0, 6));
    const wantMulti = await originFromRollup("/api/origin/aggregates", multiParams, source(WINDOWS)) as OriginAggregatesResponse;
    const gotMulti = await originFromRollup("/api/origin/aggregates", multiParams, multiTailSource) as OriginAggregatesResponse;
    expect(gotMulti).not.toBeNull();
    expect(gotMulti.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(wantMulti.status_codes.rows.toSorted((a, b) => a.status - b.status));

    const mutateFirst = async (
      name: string,
      transform: (rows: Record<string, unknown>[]) => Record<string, unknown>[],
      wrapLayout = false,
    ) => {
      const buffers = { ...BUFFERS };
      buffers[WINDOWS[0].key] = await editSummaryRows(BUFFERS[WINDOWS[0].key], transform);
      if (wrapLayout) {
        const { withSummaryLayout } = await import("./dashboard/summary-layout-fixture");
        buffers[WINDOWS[0].key] = await withSummaryLayout(buffers[WINDOWS[0].key]);
      }
      const list = WINDOWS.map((file, idx) =>
        idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
      );
      const s = source(list, buffers);
      const got = await originFromRollup("/api/origin/aggregates", statusParams, s) as OriginAggregatesResponse;
      expect(got, name).not.toBeNull();
      expect(got.status_codes.rows.toSorted((a, b) => a.status - b.status), name)
        .toEqual(wantTail.status_codes.rows.toSorted((a, b) => a.status - b.status));
      const w0Start = Date.parse(WINDOWS[0].start);
      const w0End = Date.parse(WINDOWS[0].end);
      const readRaw = s.log.files.filter((key) => RAW.some((f) => f.key === key));
      expect(readRaw.length, name).toBeGreaterThan(0);
      expect(readRaw.every((key) => {
        const f = RAW.find((r) => r.key === key)!;
        return Date.parse(f.start) < w0End && Date.parse(f.end) > w0Start;
      }), name).toBe(true);
    };

    await mutateFirst("missing pivot_totals", (rows) =>
      rows.filter((row) => row.bundle !== "pivot_totals" && !String(row.bundle).startsWith("slice_")));
    await mutateFirst("truncated pivot_totals", (rows) =>
      rows.map((row) => row.bundle === "pivot_totals" && row.pivot === "status" ? { ...row, truncated: true } : row));
    await mutateFirst("truncated ost slice", (rows) =>
      rows.map((row) =>
        row.bundle === "slice_totals" && row.pivot === "status" && row.pivot_value === "200" && row.field === "ost"
          ? { ...row, truncated: true }
          : row));
    await mutateFirst("stripped ins_source proofs", (rows) => [
      ...rows.filter((row) => !(row.bundle === "dim_totals" && row.value === "ins_source" && !String(row.field).startsWith("!"))),
      { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
    ], true);
  });

  it("narrows decoded rollup groups and fields for ORIGIN_SUMMARY_SPEC", async () => {
    const { decodeRollup } = await import("./dashboard/rollup-query");
    const { ORIGIN_SUMMARY_SPEC } = await import("./origin-rollup");
    expect(ORIGIN_SUMMARY_SPEC.groups.has("filtered_rollups")).toBe(false);
    const decoded = (await decodeRollup(BUFFERS[WINDOWS[0].key], 300_000, ORIGIN_SUMMARY_SPEC))!;
    expect([...decoded.fields.keys()]).toEqual(["ost"]);
    expect([...decoded.dims.keys()]).toEqual(["oip"]);
    expect([...decoded.series.keys()].sort()).toEqual(["origin"]);
  });

  it("rolls up unsummarized tail raw files via ORIGIN_RESIDUAL to match full summaries", async () => {
    const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", slow_urls_min_requests: 1 });
    const full = await originFromRollup("/api/origin/aggregates", params, source(WINDOWS)) as OriginAggregatesResponse;
    const partial = await originFromRollup("/api/origin/aggregates", params, source(WINDOWS.slice(0, 6))) as OriginAggregatesResponse;
    expect(partial).not.toBeNull();
    expect(partial.summary).toEqual(full.summary);
    expect(partial.status_codes).toEqual(full.status_codes);
    expect(partial.ip_health).toEqual(full.ip_health);
    expect(partial.path_breakdown).toEqual(full.path_breakdown);
    expect(partial.pop_latency).toEqual(full.pop_latency);
    expect(partial.slow_urls).toEqual(full.slow_urls);
  });

  it("falls back to ORIGIN_RESIDUAL only for a legacy summary slice while keeping pure summaries", async () => {
    const buffers = { ...BUFFERS };
    const legacyWin = WINDOWS[0];
    buffers[legacyWin.key] = await editSummaryRows(BUFFERS[legacyWin.key], (rows) => rows, [CACHE_V2_COLUMN]);
    const mixedWindows = WINDOWS.map((file, idx) =>
      idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
    );
    const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", slow_urls_min_requests: 1 });
    const full = await originFromRollup("/api/origin/aggregates", params, source(WINDOWS)) as OriginAggregatesResponse;
    const s = source(mixedWindows, buffers);
    const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    expect(served).not.toBeNull();
    expect(served.summary).toEqual(full.summary);
    expect(served.status_codes).toEqual(full.status_codes);
    expect(served.path_breakdown).toEqual(full.path_breakdown);
    expect(served.pop_latency).toEqual(full.pop_latency);
    expect(served.slow_urls).toEqual(full.slow_urls);
    expect(served.timeseries).toEqual(full.timeseries);
    const legacyStart = Date.parse(legacyWin.start);
    const legacyEnd = Date.parse(legacyWin.end);
    const readRawFiles = s.log.files.filter((key) => RAW.some((f) => f.key === key));
    expect(readRawFiles.length).toBeGreaterThan(0);
    expect(readRawFiles.every((key) => {
      const f = RAW.find((r) => r.key === key)!;
      return Date.parse(f.start) < legacyEnd && Date.parse(f.end) > legacyStart;
    })).toBe(true);
  });

  it("keeps a summary slice without series miss_requests, reading no raw rows for a count no page shows", async () => {
    const buffers = { ...BUFFERS };
    const oldWin = WINDOWS[0];
    buffers[oldWin.key] = await editSummaryRows(
      buffers[oldWin.key],
      (rows) => rows.map((row) =>
        row.bundle === "series5" && row.field === "origin"
          ? { ...row, miss_requests: null }
          : row),
    );
    const mixedWindows = WINDOWS.map((file, idx) =>
      idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
    );
    const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", slow_urls_min_requests: 1 });
    const full = await originFromRollup("/api/origin/aggregates", params, source(WINDOWS)) as OriginAggregatesResponse;
    const s = source(mixedWindows, buffers);
    const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    const [from, to] = [Date.parse(oldWin.start), Date.parse(oldWin.end)];
    const old = (time: string) => Date.parse(time) >= from && Date.parse(time) < to;
    expect(served.timeseries.series).toEqual(
      full.timeseries.series.map((p) => (old(p.time) ? { ...p, miss_count: null } : p)),
    );
    expect(served.timeseries.series.some((p) => old(p.time))).toBe(true);
    expect(s.log.files.filter((key) => RAW.some((f) => f.key === key))).toEqual([]);
  });

  it("falls back to ORIGIN_RESIDUAL when a summary keeps only ! ins_source proofs and dropped field claims", async () => {
    const buffers = { ...BUFFERS };
    const strippedWin = WINDOWS[0];
    buffers[strippedWin.key] = await editSummaryRows(
      buffers[strippedWin.key],
      (rows) => [
        ...rows.filter((row) => !(row.bundle === "dim_totals" && row.value === "ins_source" && !String(row.field).startsWith("!"))),
        { ...rows[0], bundle: "dim_totals", field: "!sampling:unsampled_v2", value: "ins_source", requests: BigInt(0), truncated: false },
      ],
    );
    const { withSummaryLayout } = await import("./dashboard/summary-layout-fixture");
    buffers[strippedWin.key] = await withSummaryLayout(buffers[strippedWin.key]);
    const mixedWindows = WINDOWS.map((file, idx) =>
      idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
    );
    const params = body({ sections: PAGE_SECTIONS, timeseries_metric: "ttfb", slow_urls_min_requests: 1 });
    const full = await originFromRollup("/api/origin/aggregates", params, source(WINDOWS)) as OriginAggregatesResponse;
    const s = source(mixedWindows, buffers);
    const served = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    expect(served).not.toBeNull();
    expect(served.has_data).toBe(true);
    expect(served.summary).toEqual(full.summary);
    expect(served.status_codes).toEqual(full.status_codes);
    expect(served.path_breakdown).toEqual(full.path_breakdown);
    expect(served.pop_latency).toEqual(full.pop_latency);
    expect(served.slow_urls).toEqual(full.slow_urls);

    const strippedStart = Date.parse(strippedWin.start);
    const strippedEnd = Date.parse(strippedWin.end);
    const readRawFiles = s.log.files.filter((key) => RAW.some((f) => f.key === key));
    expect(readRawFiles.length).toBeGreaterThan(0);
    expect(readRawFiles.every((key) => {
      const f = RAW.find((r) => r.key === key)!;
      return Date.parse(f.start) < strippedEnd && Date.parse(f.end) > strippedStart;
    })).toBe(true);

    const singleWindow = await originFromRollup(
      "/api/origin/aggregates",
      body({ start_time: strippedWin.start, end_time: strippedWin.end, sections: PAGE_SECTIONS, timeseries_metric: "ttfb", bucket_minutes: 5 }),
      source(mixedWindows, buffers),
    ) as OriginAggregatesResponse;
    expect(singleWindow?.has_data).toBe(true);
  });
});

describe("filtered_origin and filtered_origin_series", () => {
  const status200 = { status: { mode: "include" as const, values: ["200"] } };
  const statusMulti = { status: { mode: "include" as const, values: ["200", "404"] } };
  const APPROX_LOWER_BOUND =
    "Percentiles are estimated from summary histograms (≈). Request counts are lower bounds (≥): summaries keep only their busiest values.";
  const FILTERED_ORIGIN_FIELDS = [
    "status:overall",
    "status:edge",
    "status:pop",
    "status:oip",
    "status:url",
    "status:ost",
  ] as const;
  const ORIGIN_SOURCE_FIELDS = ["ottfb", "ottlb", "cache", "elapsed", "ost", "obytes", "url", "edge", "pop", "oip"];
  const engine = new ParquetEngine();
  const lease = engine.lease([]);

  const rawFiltered = async (extra: Record<string, unknown> = {}) => {
    const request = new Request("http://localhost/api/origin/aggregates", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body(extra)),
    });
    const response = await handleOriginRequest(request, undefined, undefined, lease.readContext());
    return await response!.json() as OriginAggregatesResponse;
  };

  beforeAll(async () => {
    for (const file of RAW) {
      await lease.ingestFile(file.key, `${file.key}.parquet`, BUFFERS[file.key], undefined, undefined, "request", {
        deferView: true,
      });
    }
    await lease.publishView();
  }, 60_000);

  afterAll(async () => {
    lease.release();
    await engine.reset();
  });

  type SummaryRow = {
    bundle: string;
    bucket: Date;
    field: string;
    value: string;
    truncated?: boolean | null;
    requests?: number;
    cache_state_v2_requests?: number;
    count?: number;
    miss_requests?: number | null;
    pass_requests?: number;
    ost_5xx_count?: number;
    ost_total_count?: number;
    ttfb_hist?: Uint8Array | null;
    ottlb_hist?: Uint8Array | null;
    overhead_hist?: Uint8Array | null;
    obytes_hist?: Uint8Array | null;
  };

  const writeFilteredOriginParquet = async (rows: SummaryRow[], withLayout = true): Promise<ArrayBuffer> => {
    const intCol = (name: string, pick: (r: SummaryRow) => number | null | undefined) => ({
      name,
      type: "INT64" as const,
      data: rows.map((r) => {
        const v = pick(r);
        return v == null ? null : BigInt(v);
      }),
    });
    const buf = parquetWriteBuffer({
      kvMetadata: [{ key: "flp_summary", value: "3" }],
      columnData: [
        { name: "bundle", type: "STRING", data: rows.map((r) => r.bundle) },
        { name: "bucket", type: "TIMESTAMP", data: rows.map((r) => r.bucket) },
        { name: "field", type: "STRING", data: rows.map((r) => r.field) },
        { name: "value", type: "STRING", data: rows.map((r) => r.value) },
        { name: "truncated", type: "BOOLEAN", data: rows.map((r) => r.truncated ?? null) },
        intCol("requests", (r) => r.requests),
        intCol("cache_state_v2_requests", (r) => r.cache_state_v2_requests),
        intCol("count", (r) => r.count),
        intCol("miss_requests", (r) => r.miss_requests),
        intCol("pass_requests", (r) => r.pass_requests),
        intCol("ost_5xx_count", (r) => r.ost_5xx_count),
        intCol("ost_total_count", (r) => r.ost_total_count),
        { name: "ttfb_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.ttfb_hist ?? null) },
        { name: "ottlb_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.ottlb_hist ?? null) },
        { name: "overhead_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.overhead_hist ?? null) },
        { name: "obytes_hist", type: "BYTE_ARRAY", data: rows.map((r) => r.obytes_hist ?? null) },
      ],
    });
    if (!withLayout) return buf;
    return withSummaryLayout(buf, [
      ["filtered_origin"],
      ["filtered_origin_series"],
      ["ins_source"],
    ]);
  };

  const rowsFromResidual = (rollup: Rollup, bucketMs: number, options: {
    includeFilteredOrigin?: boolean;
    includeFilteredOriginSeries?: boolean;
    omitFields?: string[];
    truncatedFields?: string[];
    includeInsSource?: boolean;
    staleV2Field?: string;
    nullMissSeries?: boolean;
  } = {}): SummaryRow[] => {
    const {
      includeFilteredOrigin = true,
      includeFilteredOriginSeries = true,
      omitFields = [],
      truncatedFields = [],
      includeInsSource = true,
      staleV2Field,
      nullMissSeries = false,
    } = options;
    const omit = new Set(omitFields);
    const trunc = new Set(truncatedFields);
    const epoch = new Date(bucketMs);
    const rows: SummaryRow[] = [];

    if (includeInsSource) {
      for (const field of ORIGIN_SOURCE_FIELDS) {
        rows.push({ bundle: "dim_totals", bucket: epoch, field, value: "ins_source", truncated: false });
      }
    }
    if (includeFilteredOrigin) {
      for (const field of FILTERED_ORIGIN_FIELDS) {
        if (omit.has(`filtered_origin/${field}`)) continue;
        rows.push({
          bundle: "dim_totals",
          bucket: epoch,
          field,
          value: "filtered_origin",
          truncated: trunc.has(`filtered_origin/${field}`),
        });
        for (const [key, agg] of rollup.filteredOrigin?.get(field) ?? []) {
          rows.push({
            bundle: "filtered_origin",
            bucket: epoch,
            field,
            value: key,
            requests: agg.requests,
            cache_state_v2_requests: staleV2Field === field ? Math.max(0, agg.requests - 1) : agg.requests,
            count: field === "status:ost" ? agg.count : 0,
            miss_requests: field === "status:overall" ? agg.missRequests : undefined,
            pass_requests: field === "status:overall" ? agg.passRequests : undefined,
            ost_5xx_count: field === "status:overall" || field === "status:oip" ? agg.ost5xx : undefined,
            ost_total_count: field === "status:overall" || field === "status:oip" ? agg.ostTotal : undefined,
            ttfb_hist: agg.hists.ttfb?.toBytes() ?? null,
            ottlb_hist: field === "status:overall" ? (agg.hists.ottlb?.toBytes() ?? null) : null,
            overhead_hist: field === "status:overall" ? (agg.hists.overhead?.toBytes() ?? null) : null,
            obytes_hist: field === "status:overall" ? (agg.hists.obytes?.toBytes() ?? null) : null,
          });
        }
      }
    }
    if (includeFilteredOriginSeries && !omit.has("filtered_origin_series/status:overall")) {
      rows.push({
        bundle: "dim_totals",
        bucket: epoch,
        field: "status:overall",
        value: "filtered_origin_series",
        truncated: trunc.has("filtered_origin_series/status:overall"),
      });
      for (const [key, buckets] of rollup.filteredOriginSeries?.get("status:overall") ?? []) {
        for (const [t, agg] of buckets) {
          rows.push({
            bundle: "filtered_origin_series",
            bucket: new Date(t),
            field: "status:overall",
            value: key,
            requests: agg.requests,
            cache_state_v2_requests: staleV2Field === "series" ? Math.max(0, agg.requests - 1) : agg.requests,
            miss_requests: nullMissSeries ? null : agg.missRequests,
            ttfb_hist: agg.hists.ttfb?.toBytes() ?? null,
          });
        }
      }
    }
    return rows;
  };

  const buildSummaryFromRaw = async (
    rawFiles: readonly ManifestFile[],
    statuses: readonly string[],
    bucketMs: number,
    options: Parameters<typeof rowsFromResidual>[2] = {},
  ) => {
    const endMs = Math.max(...rawFiles.map((f) => Date.parse(f.end)));
    const startMs = Math.min(...rawFiles.map((f) => Date.parse(f.start)));
    const residuals: Rollup[] = [];
    for (const status of statuses) {
      const acc = createOriginFilteredResidual(status).accumulate(startMs, endMs);
      for (const f of rawFiles) await acc.add(BUFFERS[f.key]);
      residuals.push(markCacheClassified(acc.finish()));
    }
    const merged = mergeRollups(residuals);
    return writeFilteredOriginParquet(rowsFromResidual(merged, bucketMs, options));
  };

  const histBytes = (values: number[]) => {
    const h = new Histogram();
    for (const v of values) h.add(v);
    return h.toBytes()!;
  };

  const makeWindowSummaries = async (
    statuses: readonly string[],
    mutateIndex?: number,
    mutateOptions?: Parameters<typeof rowsFromResidual>[2],
  ) => {
    const buffers: Record<string, ArrayBuffer> = { ...BUFFERS };
    const list: ManifestFile[] = [];
    for (let i = 0; i < WINDOWS.length; i++) {
      const w = WINDOWS[i];
      const wStart = Date.parse(w.start);
      const wEnd = Date.parse(w.end);
      const covered = RAW.filter((r) => Date.parse(r.start) < wEnd && Date.parse(r.end) > wStart);
      const buf = await buildSummaryFromRaw(covered, statuses, wStart, i === mutateIndex ? mutateOptions : undefined);
      buffers[w.key] = buf;
      list.push({ ...w, size: buf.byteLength });
    }
    return { list, buffers };
  };

  const singleSummarySource = (buf: ArrayBuffer, file: ManifestFile = WINDOWS[0], rawFiles: ManifestFile[] = RAW) =>
    fixtureSource([fixturePage(rawFiles)], { ...BUFFERS, [file.key]: buf }, { json: [], files: [] }, [fixturePage([file])]);

  it("configures FILTERED_ORIGIN_SUMMARY_SPEC and keeps ORIGIN_SUMMARY_SPEC free of filtered_origin groups", () => {
    expect(ORIGIN_SUMMARY_SPEC.groups.has("filtered_origin")).toBe(false);
    expect(ORIGIN_SUMMARY_SPEC.groups.has("filtered_origin_series")).toBe(false);
    expect([...FILTERED_ORIGIN_SUMMARY_SPEC.groups].sort()).toEqual([
      "dim_totals",
      "filtered_origin",
      "filtered_origin_series",
      "ins_source",
    ]);
    expect([...(FILTERED_ORIGIN_SUMMARY_SPEC.fields?.get("filtered_origin") ?? [])].sort()).toEqual([
      "status:edge",
      "status:oip",
      "status:ost",
      "status:overall",
      "status:pop",
      "status:url",
    ]);
    expect([...(FILTERED_ORIGIN_SUMMARY_SPEC.fields?.get("filtered_origin_series") ?? [])]).toEqual([
      "status:overall",
    ]);
  });

  it("matches raw DuckDB across all 7 sections for single-value status include without reading raw files", async () => {
    const { list, buffers } = await makeWindowSummaries(["200", "404"]);
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(list)]);
    const params = body({
      sections: PAGE_SECTIONS,
      filters: status200,
      bucket_minutes: 5,
      timeseries_metric: "ttfb",
      slow_urls_min_requests: 1,
      slow_urls_limit: 100,
      pop_latency_limit: 100,
      ip_health_limit: 100,
    });
    const want = await rawFiltered(params);
    const got = await originFromRollup("/api/origin/aggregates", params, s) as OriginAggregatesResponse;
    expect(got).not.toBeNull();
    expect(s.log.files.some((key) => RAW.some((f) => f.key === key))).toBe(false);
    expect(got.has_data).toBe(want.has_data);

    // summary
    expect([got.summary.has_data, got.summary.total_misses, got.summary.total_passes, got.summary.origin_error_rate])
      .toEqual([want.summary.has_data, want.summary.total_misses, want.summary.total_passes, want.summary.origin_error_rate]);
    if (want.summary.has_data) {
      for (const k of ["ottfb_p50_ms", "ottfb_p75_ms", "ottfb_p95_ms", "ottfb_p99_ms", "ottlb_p50_ms", "ottlb_p95_ms", "obytes_p50"] as const) {
        if (want.summary[k] !== null) near(got.summary[k], want.summary[k], 0.15);
      }
    }

    // timeseries (unsplit 5m)
    expect(got.timeseries.series.map((p) => p.time)).toEqual(want.timeseries.series.map((p) => p.time));
    got.timeseries.series.forEach((p, i) => {
      expect(p.miss_count).toEqual(want.timeseries.series[i].miss_count);
      near(p.value, want.timeseries.series[i].value, 0.2);
    });

    // slow_urls
    const urlExact = (rows: typeof want.slow_urls.rows) => rows.map((r) => [r.url, r.requests]).toSorted();
    expect(urlExact(got.slow_urls.rows)).toEqual(urlExact(want.slow_urls.rows));
    const wantByUrl = new Map(want.slow_urls.rows.map((r) => [r.url, r]));
    for (const row of got.slow_urls.rows) near(row.p50_ms, wantByUrl.get(row.url)!.p50_ms, 0.2);
    const p50s = got.slow_urls.rows.map((r) => r.p50_ms!);
    expect(p50s).toEqual(p50s.toSorted((a, b) => b - a));

    // status_codes
    expect(got.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(want.status_codes.rows.toSorted((a, b) => a.status - b.status));

    // path_breakdown
    const legExact = (rows: typeof want.path_breakdown.rows) => rows.map((r) => [String(r.edge), r.requests]).toSorted();
    expect(legExact(got.path_breakdown.rows)).toEqual(legExact(want.path_breakdown.rows));
    expect(got.path_breakdown.shielding_detected).toBe(want.path_breakdown.shielding_detected);

    // pop_latency
    const popExact = (rows: typeof want.pop_latency.rows) => rows.map((r) => [r.pop, r.requests]).toSorted();
    expect(popExact(got.pop_latency.rows)).toEqual(popExact(want.pop_latency.rows));

    // ip_health
    const ipExact = (rows: typeof want.ip_health.rows) => rows.map((r) => [r.oip, r.requests, r.error_pct]).toSorted();
    expect(ipExact(got.ip_health.rows)).toEqual(ipExact(want.ip_health.rows));

    // Unmatched status returns empty rather than leaking 200/404 rows.
    const empty418 = await originFromRollup(
      "/api/origin/aggregates",
      body({ ...params, filters: { status: { mode: "include", values: ["418"] } } }),
      s,
    ) as OriginAggregatesResponse;
    expect(empty418.has_data).toBe(false);
    expect(empty418.summary.total_misses).toBe(0);
    expect(empty418.timeseries.series).toEqual([]);
    expect(empty418.slow_urls.rows).toEqual([]);
    expect(empty418.status_codes.rows).toEqual([]);
    expect(empty418.path_breakdown.rows).toEqual([]);
    expect(empty418.pop_latency.rows).toEqual([]);
    expect(empty418.ip_health.rows).toEqual([]);
  }, 30_000);

  it("serves mixed ottfb/ttfb status:oip rows from ttfb_hist under the COALESCE(ottfb, ttfb * 1e6) contract", async () => {
    const win = WINDOWS[0];
    const t0 = new Date(Date.parse(win.start));
    const mixedHist = histBytes([
      100_000, 100_000, 100_000, 100_000, 100_000,
      300_000, 300_000, 300_000, 300_000, 300_000,
    ]);
    const buf = await writeFilteredOriginParquet([
      ...ORIGIN_SOURCE_FIELDS.map((field) => ({ bundle: "dim_totals", bucket: t0, field, value: "ins_source", truncated: false })),
      { bundle: "dim_totals", bucket: t0, field: "status:oip", value: "filtered_origin", truncated: false },
      {
        bundle: "filtered_origin",
        bucket: t0,
        field: "status:oip",
        value: JSON.stringify(["200", "203.0.113.10"]),
        requests: 10,
        ost_total_count: 10,
        ost_5xx_count: 2,
        ttfb_hist: mixedHist,
      },
      {
        bundle: "filtered_origin",
        bucket: t0,
        field: "status:oip",
        value: JSON.stringify(["200", "-"]),
        requests: 20,
        ost_total_count: 20,
        ost_5xx_count: 5,
        ttfb_hist: mixedHist,
      },
    ]);
    const got = await originFromRollup(
      "/api/origin/aggregates",
      body({ start_time: win.start, end_time: win.end, sections: ["ip_health"], filters: status200 }),
      singleSummarySource(buf, win),
    ) as OriginAggregatesResponse;
    expect(got).not.toBeNull();
    expect(got.ip_health.rows).toHaveLength(1);
    expect(got.ip_health.rows[0]).toMatchObject({ oip: "203.0.113.10", requests: 10, error_pct: 20 });
    near(got.ip_health.rows[0].p50_ms, 100, 0.15);
    near(got.ip_health.rows[0].p95_ms, 300, 0.15);

    // Residual uses originLat (ottfb, else ttfb * 1e6 for origin-facing rows) so no-origin HITs do not pollute ttfb_hist.
    const rawMixed = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 12 }, () => t0) },
        { name: "status", type: "INT64", data: Array.from({ length: 12 }, () => BigInt(200)) },
        { name: "cache", type: "STRING", data: Array.from({ length: 12 }, (_, i) => (i < 5 ? "MISS" : i < 10 ? "PASS" : "HIT")) },
        { name: "oip", type: "STRING", data: Array.from({ length: 12 }, () => "203.0.113.10") },
        { name: "ost", type: "INT64", data: Array.from({ length: 12 }, (_, i) => BigInt(i < 2 ? 502 : 200)) },
        { name: "ottfb", type: "DOUBLE", data: Array.from({ length: 12 }, (_, i) => (i < 5 ? 100_000 : null)) },
        { name: "ttfb", type: "DOUBLE", data: Array.from({ length: 12 }, (_, i) => (i < 5 ? 0.9 : 0.3)) },
      ],
    });
    const acc = createOriginFilteredResidual("200").accumulate(Date.parse(win.start), Date.parse(win.end));
    await acc.add(rawMixed);
    const resRollup = markCacheClassified(acc.finish());
    const oipAgg = resRollup.filteredOrigin?.get("status:oip")?.get(JSON.stringify(["200", "203.0.113.10"]));
    expect(oipAgg?.requests).toBe(12);
    expect(oipAgg?.ostTotal).toBe(12);
    expect(oipAgg?.ost5xx).toBe(2);
    expect(oipAgg?.hists.ttfb?.count()).toBe(10);
    near(oipAgg?.hists.ttfb?.quantile(0.5), 100_000, 0.15);
    near(oipAgg?.hists.ttfb?.quantile(0.95), 300_000, 0.15);
  });

  it("sets APPROX_LOWER_BOUND_NOTE and lower_bound when status:url, status:pop, or status:oip are truncated", async () => {
    const win = WINDOWS[0];
    const t0 = new Date(Date.parse(win.start));
    const h = histBytes(Array.from({ length: 12 }, () => 50_000));
    const buf = await writeFilteredOriginParquet([
      ...ORIGIN_SOURCE_FIELDS.map((field) => ({ bundle: "dim_totals", bucket: t0, field, value: "ins_source", truncated: false })),
      { bundle: "dim_totals", bucket: t0, field: "status:url", value: "filtered_origin", truncated: true },
      { bundle: "dim_totals", bucket: t0, field: "status:pop", value: "filtered_origin", truncated: true },
      { bundle: "dim_totals", bucket: t0, field: "status:oip", value: "filtered_origin", truncated: true },
      { bundle: "filtered_origin", bucket: t0, field: "status:url", value: JSON.stringify(["200", "/a"]), requests: 12, cache_state_v2_requests: 12, ttfb_hist: h },
      { bundle: "filtered_origin", bucket: t0, field: "status:pop", value: JSON.stringify(["200", "IAD"]), requests: 12, cache_state_v2_requests: 12, ttfb_hist: h },
      { bundle: "filtered_origin", bucket: t0, field: "status:oip", value: JSON.stringify(["200", "198.51.100.1"]), requests: 12, ost_total_count: 12, ost_5xx_count: 1, ttfb_hist: h },
    ]);
    const got = await originFromRollup(
      "/api/origin/aggregates",
      body({
        start_time: win.start,
        end_time: win.end,
        sections: ["slow_urls", "pop_latency", "ip_health"],
        slow_urls_min_requests: 1,
        filters: status200,
      }),
      singleSummarySource(buf, win),
    ) as OriginAggregatesResponse & { rollup: { approximate: string[]; lower_bound: string[] } };
    expect(got).not.toBeNull();
    expect(got.slow_urls).toMatchObject({ _approx: true, _approx_note: APPROX_LOWER_BOUND });
    expect(got.pop_latency).toMatchObject({ _approx: true, _approx_note: APPROX_LOWER_BOUND });
    expect(got.ip_health).toMatchObject({ _approx: true, _approx_note: APPROX_LOWER_BOUND });
    expect(got.rollup.lower_bound.toSorted()).toEqual(["ip_health.requests", "pop_latency.requests", "slow_urls.requests"]);
    expect(got.rollup.approximate).toContain("ip_health.error_pct");
  });

  it("folds status:ost values outside 100..599 to -1 and excludes null ost", async () => {
    const win = WINDOWS[0];
    const t0 = new Date(Date.parse(win.start));
    const buf = await writeFilteredOriginParquet([
      { bundle: "dim_totals", bucket: t0, field: "ost", value: "ins_source", truncated: false },
      { bundle: "dim_totals", bucket: t0, field: "status:ost", value: "filtered_origin", truncated: false },
      { bundle: "filtered_origin", bucket: t0, field: "status:ost", value: JSON.stringify(["200", "200"]), count: 5 },
      { bundle: "filtered_origin", bucket: t0, field: "status:ost", value: JSON.stringify(["200", "-1"]), count: 3 },
      { bundle: "filtered_origin", bucket: t0, field: "status:ost", value: JSON.stringify(["200", "999"]), count: 1 },
      { bundle: "filtered_origin", bucket: t0, field: "status:ost", value: JSON.stringify(["200", "404"]), count: 1 },
      { bundle: "filtered_origin", bucket: t0, field: "status:ost", value: JSON.stringify(["404", "502"]), count: 9 },
    ]);
    const got = await originFromRollup(
      "/api/origin/aggregates",
      body({ start_time: win.start, end_time: win.end, sections: ["status_codes"], filters: status200 }),
      singleSummarySource(buf, win),
    ) as OriginAggregatesResponse;
    expect(got.status_codes).toEqual({
      has_data: true,
      rows: [
        { status: 200, count: 5, pct: 50 },
        { status: -1, count: 4, pct: 40 },
        { status: 404, count: 1, pct: 10 },
      ],
    });

    // Verify residual folds out-of-range ost to -1 and skips null ost.
    const rawOst = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: Array.from({ length: 5 }, () => t0) },
        { name: "status", type: "INT64", data: Array.from({ length: 5 }, () => BigInt(200)) },
        { name: "ost", type: "INT64", data: [BigInt(200), BigInt(0), BigInt(600), BigInt(99), null] },
      ],
    });
    const acc = createOriginFilteredResidual("200").accumulate(Date.parse(win.start), Date.parse(win.end));
    await acc.add(rawOst);
    const ostMap = acc.finish().filteredOrigin?.get("status:ost");
    expect(ostMap?.get(JSON.stringify(["200", "200"]))?.count).toBe(1);
    expect(ostMap?.get(JSON.stringify(["200", "-1"]))?.count).toBe(3);
    expect(ostMap?.size).toBe(2);
  });

  it("returns null without raw reads when dim_totals is missing, required status groups overflow, ins_source is stripped, or cache_state_v2 is stale", async () => {
    const params = body({ sections: PAGE_SECTIONS, filters: status200, bucket_minutes: 5 });

    const checkRejectAll = async (label: string, opts: Parameters<typeof rowsFromResidual>[2]) => {
      const allBuffers: Record<string, ArrayBuffer> = { ...BUFFERS };
      const allList: ManifestFile[] = [];
      for (const w of WINDOWS) {
        const wStart = Date.parse(w.start);
        const wEnd = Date.parse(w.end);
        const covered = RAW.filter((r) => Date.parse(r.start) < wEnd && Date.parse(r.end) > wStart);
        const buf = await buildSummaryFromRaw(covered, ["200"], wStart, opts);
        allBuffers[w.key] = buf;
        allList.push({ ...w, size: buf.byteLength });
      }
      const s = fixtureSource([fixturePage(RAW)], allBuffers, { json: [], files: [] }, [fixturePage(allList)]);
      expect(await originFromRollup("/api/origin/aggregates", params, s), label).toBeNull();
      expect(s.log.files.some((key) => RAW.some((f) => f.key === key)), label).toBe(false);
    };

    await checkRejectAll("missing filtered_origin", { includeFilteredOrigin: false });
    await checkRejectAll("missing filtered_origin_series", { includeFilteredOriginSeries: false });
    await checkRejectAll("missing status:url dim_totals", { omitFields: ["filtered_origin/status:url"] });
    await checkRejectAll("overflow status:overall", { truncatedFields: ["filtered_origin/status:overall"] });
    await checkRejectAll("overflow status:edge", { truncatedFields: ["filtered_origin/status:edge"] });
    await checkRejectAll("overflow status:ost", { truncatedFields: ["filtered_origin/status:ost"] });
    await checkRejectAll("overflow series", { truncatedFields: ["filtered_origin_series/status:overall"] });
    await checkRejectAll("stripped ins_source", { includeInsSource: false });
    await checkRejectAll("stale cache_state_v2 on overall", { staleV2Field: "status:overall" });
    await checkRejectAll("stale cache_state_v2 on series", { staleV2Field: "series" });
  });

  it("merges filtered_origin summaries with unsummarized tail minutes and replans only legacy windows", async () => {
    const { list, buffers } = await makeWindowSummaries(["200"]);
    const params = body({
      sections: PAGE_SECTIONS,
      filters: status200,
      bucket_minutes: 5,
      slow_urls_min_requests: 1,
      pop_latency_limit: 100,
      ip_health_limit: 100,
    });
    const full = await originFromRollup(
      "/api/origin/aggregates",
      params,
      fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(list)]),
    ) as OriginAggregatesResponse;

    // Unsummarized tail minutes use createOriginFilteredResidual.
    const tailSource = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(list.slice(0, 6))]);
    const tailGot = await originFromRollup("/api/origin/aggregates", params, tailSource) as OriginAggregatesResponse;
    expect(tailGot).not.toBeNull();
    expect(tailGot.summary).toEqual(full.summary);
    expect(tailGot.status_codes).toEqual(full.status_codes);
    expect(tailGot.path_breakdown).toEqual(full.path_breakdown);
    expect(tailGot.pop_latency).toEqual(full.pop_latency);
    expect(tailGot.ip_health).toEqual(full.ip_health);
    expect(tailGot.slow_urls).toEqual(full.slow_urls);

    // Mixed window where only window 0 lacks filtered_origin replans only window 0's raw files.
    const mixed = await makeWindowSummaries(["200"], 0, { includeFilteredOrigin: false, includeFilteredOriginSeries: false });
    const mixedSource = fixtureSource([fixturePage(RAW)], mixed.buffers, { json: [], files: [] }, [fixturePage(mixed.list)]);
    const mixedGot = await originFromRollup("/api/origin/aggregates", params, mixedSource) as OriginAggregatesResponse;
    expect(mixedGot).not.toBeNull();
    expect(mixedGot.summary).toEqual(full.summary);
    expect(mixedGot.status_codes).toEqual(full.status_codes);
    expect(mixedGot.timeseries).toEqual(full.timeseries);
    const w0Start = Date.parse(WINDOWS[0].start);
    const w0End = Date.parse(WINDOWS[0].end);
    const readRaw = mixedSource.log.files.filter((k) => RAW.some((f) => f.key === k));
    expect(readRaw.length).toBeGreaterThan(0);
    expect(readRaw.every((k) => {
      const f = RAW.find((r) => r.key === k)!;
      return Date.parse(f.start) < w0End && Date.parse(f.end) > w0Start;
    })).toBe(true);
  }, 30_000);

  it("falls back to ORIGIN_STATUS_SLICE_SPEC for status_codes when filtered_origin is missing or overflows, and handles multi-value status", async () => {
    const status200Codes = body({ sections: ["status_codes"], filters: status200 });
    const multiCodes = body({ sections: ["status_codes"], filters: statusMulti });
    const wantSingle = (await rawFiltered(status200Codes)).status_codes;
    const wantMulti = (await rawFiltered(multiCodes)).status_codes;

    // Multi-value status ["200","404"] uses R77 slices directly (and rejects non-status_codes).
    const r77Source = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]);
    const gotMulti = await originFromRollup("/api/origin/aggregates", multiCodes, r77Source) as OriginAggregatesResponse;
    expect(gotMulti.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(wantMulti.rows.toSorted((a, b) => a.status - b.status));
    expect(originRollupEligible("/api/origin/aggregates", body({ sections: ["status_codes", "summary"], filters: statusMulti }))).toBe(false);

    // Single-value status:200 status_codes falls back to slices when filtered_origin is missing.
    const gotFallbackMissing = await originFromRollup("/api/origin/aggregates", status200Codes, r77Source) as OriginAggregatesResponse;
    expect(gotFallbackMissing.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(wantSingle.rows.toSorted((a, b) => a.status - b.status));

    // Single-value status:200 status_codes falls back to slices when filtered_origin/status:ost overflows.
    const overflowBuffers = { ...BUFFERS };
    const overflowList: ManifestFile[] = [];
    for (const w of WINDOWS) {
      const wStart = Date.parse(w.start);
      const wEnd = Date.parse(w.end);
      const covered = RAW.filter((r) => Date.parse(r.start) < wEnd && Date.parse(r.end) > wStart);
      const acc = createOriginFilteredResidual("200").accumulate(wStart, wEnd);
      for (const f of covered) await acc.add(BUFFERS[f.key]);
      const extraRows = rowsFromResidual(markCacheClassified(acc.finish()), wStart, { truncatedFields: ["filtered_origin/status:ost"] });
      const toBig = (v: number | null | undefined) => (v == null ? null : BigInt(v));
      const mergedBuf = await editSummaryRows(BUFFERS[w.key], (existing) => [
        ...existing,
        ...extraRows
          .filter((r) => r.value !== "ins_source")
          .map((r) => ({
            ...r,
            requests: toBig(r.requests),
            cache_state_v2_requests: toBig(r.cache_state_v2_requests),
            count: toBig(r.count),
            miss_requests: toBig(r.miss_requests),
            pass_requests: toBig(r.pass_requests),
            ost_5xx_count: toBig(r.ost_5xx_count),
            ost_total_count: toBig(r.ost_total_count),
          })),
      ]);
      overflowBuffers[w.key] = mergedBuf;
      overflowList.push({ ...w, size: mergedBuf.byteLength });
    }
    const overflowSource = fixtureSource([fixturePage(RAW)], overflowBuffers, { json: [], files: [] }, [fixturePage(overflowList)]);
    const gotFallbackOverflow = await originFromRollup("/api/origin/aggregates", status200Codes, overflowSource) as OriginAggregatesResponse;
    expect(gotFallbackOverflow.status_codes.rows.toSorted((a, b) => a.status - b.status))
      .toEqual(wantSingle.rows.toSorted((a, b) => a.status - b.status));
    expect(overflowSource.log.files.some((k) => RAW.some((f) => f.key === k))).toBe(false);
  });

  it("round-trips filteredOrigin, filteredOriginSeries, and missRequestsKnown through serializeDecodedRollup and mergeRollups", async () => {
    const w0 = WINDOWS[0];
    const w1 = WINDOWS[1];
    const b0 = await buildSummaryFromRaw(
      RAW.filter((r) => Date.parse(r.start) < Date.parse(w0.end) && Date.parse(r.end) > Date.parse(w0.start)),
      ["200"],
      Date.parse(w0.start),
    );
    const b1 = await buildSummaryFromRaw(
      RAW.filter((r) => Date.parse(r.start) < Date.parse(w1.end) && Date.parse(r.end) > Date.parse(w1.start)),
      ["200"],
      Date.parse(w1.start),
      { nullMissSeries: true },
    );
    const d0 = (await decodeRollup(b0, 300_000, FILTERED_ORIGIN_SUMMARY_SPEC))!;
    const d1 = (await decodeRollup(b1, 300_000, FILTERED_ORIGIN_SUMMARY_SPEC))!;
    const rt0 = deserializeDecodedRollup(serializeDecodedRollup(d0), FILTERED_ORIGIN_SUMMARY_SPEC)!;
    const rt1 = deserializeDecodedRollup(serializeDecodedRollup(d1), FILTERED_ORIGIN_SUMMARY_SPEC)!;
    const merged = mergeRollups([rt0, rt1]);
    const s0 = [...(rt0.filteredOriginSeries?.get("status:overall")?.get(JSON.stringify(["200", ""]))?.values() ?? [])];
    const s1 = [...(rt1.filteredOriginSeries?.get("status:overall")?.get(JSON.stringify(["200", ""]))?.values() ?? [])];
    expect(s0.length).toBeGreaterThan(0);
    expect(s0.every((a) => a.missRequestsKnown === true)).toBe(true);
    expect(s1.length).toBeGreaterThan(0);
    expect(s1.every((a) => a.missRequestsKnown === false)).toBe(true);
    const expectedReqs =
      (rt0.filteredOrigin?.get("status:overall")?.get(JSON.stringify(["200", ""]))?.requests ?? 0) +
      (rt1.filteredOrigin?.get("status:overall")?.get(JSON.stringify(["200", ""]))?.requests ?? 0);
    expect(merged.filteredOrigin?.get("status:overall")?.get(JSON.stringify(["200", ""]))?.requests).toBe(expectedReqs);
    expect(merged.present?.has("filtered_origin/status:overall")).toBe(true);
    expect(merged.present?.has("filtered_origin_series/status:overall")).toBe(true);
  });
});

describe("round 9 origin ostTotal epsilon and sampling propagation", () => {
  it("uses epsilon tolerance for ip_health ostTotal vs requests and propagates sampling", () => {
    const ttfbHist = new Histogram();
    for (let i = 0; i < 12; i++) ttfbHist.add(50_000);
    const makeResult = (ostTotal: number, minSampleProb?: number): RollupResult => ({
      rollup: {
        dims: new Map([[
          "oip",
          new Map([[
            "203.0.113.10",
            {
              ...mergeRollups([]).dims.get("oip")?.get("") ?? {
                requests: 12, count: 0, errors: 0, status5xx: 0, cacheHits: 0, hitRequests: 0,
                respBytes: 0, latUsSum: 0, latUsCount: 12, ost5xx: 0, ostTotal,
                rttSum: 0, rttCount: 0, plossSum: 0, plossCount: 0, cwndSum: 0, cwndCount: 0,
                rttvarSum: 0, rttvarCount: 0, retransSum: 0, retrans: 0, latSum: 0, lonSum: 0,
                geoCount: 0, missRequests: 0, passRequests: 0, errorRequests: 0, cacheV2Requests: 12,
                deliverySum: 0, deliveryCount: 0, elapsedSum: 0, elapsedCount: 0, throughputSum: 0,
                throughputCount: 0, authAttempts: 0, ipTotalReqs: 0, label: null,
                hists: { ttfb: ttfbHist, elapsed: null, rtt: null, ottfb: null, ottlb: null, obytes: null, overhead: null },
                sketches: { authPath: null, notFoundPath: null },
              },
            },
          ]]),
        ]]),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map(),
        truncated: new Set(),
        present: new Set(["ins_source/oip", "ins_source/ost", "ins_source/ottfb"]),
        ...(minSampleProb !== undefined ? { minSampleProb } : {}),
      },
      dataFromMs: T0,
      dataThroughMs: T1,
    });
    const req = {
      start_time: new Date(T0).toISOString(),
      end_time: new Date(T1).toISOString(),
      sections: ["ip_health"],
    };
    const within = originAggregatesFromRollup(makeResult(12 - 5e-10, 0.25), req)!;
    expect(within.ip_health.rows).toHaveLength(1);
    expect(within.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    expect(originAggregatesFromRollup(makeResult(11), req)).toBeNull();

    const unsampled = originAggregatesFromRollup(makeResult(12), req)!;
    expect(unsampled.sampling).toBeUndefined();
  });
});
