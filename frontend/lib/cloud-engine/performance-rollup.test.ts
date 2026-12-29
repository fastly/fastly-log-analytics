// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { parquetWriteBuffer } from "hyparquet-writer";
import { DuckDBAnalyticalEngine as ParquetEngine } from "./dashboard/duckdb";
import type { ManifestFile } from "./dashboard/manifest";
import {
  CACHE_V2_COLUMN,
  DEFAULT_RESIDUAL_MAX_BYTES,
  decodeRollup,
  markCacheClassified,
  mergeRollups,
  planSummaryFirstRollup,
  rollupGroup,
  type Rollup,
  type RollupResult,
  type RollupTelemetry,
} from "./dashboard/rollup-query";
import { FIXTURE_START, fixturePage, loadSummaryFixtures } from "./dashboard/summary-fixtures";
import { editSummaryRows } from "./dashboard/summary-layout-fixture";
import { fixtureSource } from "./dashboard/test-fixtures";
import { executePerformanceAggregates, type PerfTopAsnItem, type PerfTopUrlItem } from "./performance";
import {
  FILTERED_PERFORMANCE_SUMMARY_SPEC,
  PERFORMANCE_SUMMARY_SPEC,
  performanceAggregatesFromRollup,
  performanceFromRollup,
  performanceRollupEligible,
} from "./performance-rollup";
import { createPerformanceFilteredResidual, PERFORMANCE_RESIDUAL } from "./performance-residual";

const HOUR = 3_600_000;
const T0 = FIXTURE_START * 1000;
const T1 = T0 + 2 * HOUR;
const { buffers: BUFFERS, files } = loadSummaryFixtures("origin-summaries");
const RAW = files("raw");
const WINDOWS = files("window");
const HOURS = files("hour").filter((f) => f.key.includes("-c4-"));
const TOPS = ["top_urls", "top_asns"];

const near = (actual: number, expected: number, rel = 0.15) =>
  expect(Math.abs(actual - expected), `${actual} vs ${expected}`).toBeLessThanOrEqual(Math.abs(expected) * rel + 0.5);

async function rollupOf(list: ManifestFile[], stepMs = 300_000, drop: readonly string[] = []): Promise<RollupResult> {
  const parts = await Promise.all(list.map(async (f) => decodeRollup(
    drop.length ? await editSummaryRows(BUFFERS[f.key], (rows) => rows, drop) : BUFFERS[f.key], stepMs,
  )));
  return { rollup: mergeRollups(parts.map((p) => p!)), dataFromMs: T0, dataThroughMs: T1 };
}

/** The columns summaries from producers before the shared cache-state classifier lack. */
const LEGACY_DROPPED = [CACHE_V2_COLUMN, "waterfall_first_byte_count", "waterfall_last_byte_count"];
/** The sample column summaries from producers before OTTFB sampling lack. */
const PRE_OTTFB_DROPPED = ["ottfb_us"];

const body = (extra: Record<string, unknown> = {}) => ({
  start_time: new Date(T0).toISOString(),
  end_time: new Date(T1).toISOString(),
  sections: ["ttl_dist", "waterfall"],
  ...extra,
});

describe("performance residual timing coverage", () => {
  it("counts captured zero and HIT without origin but not a missing MISS", async () => {
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1000), new Date(2000), new Date(3000)] },
        { name: "cache", type: "STRING", data: ["MISS", "HIT", "MISS"] },
        { name: "elapsed", type: "INT64", data: [BigInt(100000), BigInt(100000), BigInt(100000)] },
        { name: "ttfb", type: "DOUBLE", data: [0.075, 0.075, 0.075] },
        { name: "ottfb", type: "INT64", data: [BigInt(0), null, null] },
        { name: "ottlb", type: "INT64", data: [BigInt(60000), null, null] },
      ],
    });
    const accumulator = PERFORMANCE_RESIDUAL.accumulate(0, 4000);
    await accumulator.add(raw);
    expect(accumulator.finish().waterfall).toMatchObject({
      count: 3, firstByteCount: 2, lastByteCount: 2, originWait: 0, originDownload: 60,
    });
  });

  it("classifies clustered, synthetic and refreshed states like the raw scan", async () => {
    const states = ["MISS-CLUSTER", "MISS", "HIT-CLUSTER", "HIT-SYNTH", "MISS", "HIT-REFRESH"];
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: states.map((_, i) => new Date(1000 + i)) },
        { name: "cache", type: "STRING", data: states },
        { name: "elapsed", type: "INT64", data: states.map(() => BigInt(100000)) },
        { name: "ttfb", type: "DOUBLE", data: [0.075, 0.075, 0.025, 0.005, 0.075, 0.03] },
        { name: "ottfb", type: "INT64", data: [null, BigInt(10000), null, null, BigInt(20000), null] },
        { name: "ottlb", type: "INT64", data: [null, BigInt(60000), null, null, null, null] },
      ],
    });
    const accumulator = PERFORMANCE_RESIDUAL.accumulate(0, 4000);
    await accumulator.add(raw);
    const waterfall = markCacheClassified(accumulator.finish()).waterfall!;
    expect(waterfall).toEqual({
      requests: 6, cacheV2Requests: 6, count: 6, firstByteCount: 4, lastByteCount: 3, edgeProcessing: 150, originWait: 30,
      originDownload: 50, clientDownload: 195,
    });
    const empty: Rollup = { dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set() };
    expect(performanceAggregatesFromRollup(
      { rollup: { ...empty, waterfall }, dataFromMs: T0, dataThroughMs: T1 }, body({ sections: ["waterfall"] }),
    )!.waterfall).toEqual({
      avg: { edge_processing: 37.5, origin_wait: 7.5, origin_download: 16.67, client_download: 65 },
      total_requests: 6, first_byte_requests: 4, last_byte_requests: 3, timeseries: [],
    });
  });
});

describe("performance residual skips scatter samples", () => {
  it("does not populate scatter samples from residual raw rows", async () => {
    const raw = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(1700000000000)] },
        { name: "url", type: "STRING", data: ["/a"] },
        { name: "ttfb", type: "DOUBLE", data: [0.05] },
      ],
    });
    const accumulator = PERFORMANCE_RESIDUAL.accumulate(0, Number.MAX_SAFE_INTEGER);
    await accumulator.add(raw);
    expect(accumulator.finish().samples).toBeUndefined();
  });
});

describe("performance rollup vs raw DuckDB over the same rows", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);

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

  it("leaves the waterfall and TTL buckets to raw over summaries from older producers", async () => {
    const hours = files("hour").filter((f) => f.key.includes("-c4-"));
    expect(hours).toHaveLength(2);
    for (const [list, step] of [[WINDOWS, 300_000], [hours, 300_000], [files("day"), HOUR]] as const) {
      const legacy = await rollupOf([...list], step, LEGACY_DROPPED);
      expect(performanceAggregatesFromRollup(legacy, body({ sections: ["waterfall"] }))).toBeNull();
      expect(performanceAggregatesFromRollup(legacy, body({ sections: ["ttl_dist"] }))).toBeNull();
    }
  });

  it.each([false, true])("does not trust old waterfall sums when source coverage is %s", async (captured) => {
    const result = await rollupOf(WINDOWS, 300_000, LEGACY_DROPPED);
    const present = new Set(
      [...result.rollup.present ?? []].filter((key) => !key.startsWith("ins_source/")),
    );
    if (captured) {
      for (const field of ["cache", "ttfb", "ottfb", "ottlb", "elapsed"]) present.add(`ins_source/${field}`);
    }
    const out = performanceAggregatesFromRollup(
      { ...result, rollup: { ...result.rollup, present } },
      body({ sections: ["waterfall"] }),
    );
    expect(out === null || out.waterfall?.avg === null || out.waterfall?.avg?.origin_wait === null).toBe(true);
  });

  it("ranks URLs, networks and TTL buckets only from urls rows every request of which was classified", async () => {
    const page = body({ sections: ["ttl_dist", ...TOPS] });
    expect(performanceAggregatesFromRollup(await rollupOf(WINDOWS, 300_000, LEGACY_DROPPED), page)).toBeNull();
    const pure = await rollupOf(WINDOWS, 300_000, LEGACY_DROPPED);
    markCacheClassified(pure.rollup);
    const served = performanceAggregatesFromRollup(pure, page)!;
    expect(served.top_urls!.length).toBeGreaterThan(0);
    expect(served.ttl_dist!.length).toBeGreaterThan(0);
    const [, firstUrl] = [...rollupGroup(pure.rollup, "urls", "url")!][0];
    firstUrl.cacheV2Requests -= 1;
    expect(performanceAggregatesFromRollup(pure, body({ sections: ["top_urls"] }))).toBeNull();
    expect(performanceAggregatesFromRollup(pure, body({ sections: ["top_asns"] }))).not.toBeNull();
  });

  it("averages classified sums over their known rows, and leaves a mix with older summaries to raw", async () => {
    const legacy = (await rollupOf(WINDOWS, 300_000, LEGACY_DROPPED)).rollup;
    expect(legacy.waterfall!.cacheV2Requests).toBeLessThan(legacy.waterfall!.requests);
    const corrected: Rollup = {
      ...legacy,
      waterfall: { requests: 3, cacheV2Requests: 3, count: 2, firstByteCount: 1, lastByteCount: 1, edgeProcessing: 75,
        originWait: 0, originDownload: 60, clientDownload: 25 },
    };
    const response = (rollup: Rollup) => performanceAggregatesFromRollup(
      { rollup, dataFromMs: T0, dataThroughMs: T1 }, body({ sections: ["waterfall"] }),
    );
    expect(response(corrected)!.waterfall).toEqual({
      avg: { edge_processing: 75, origin_wait: 0, origin_download: 60, client_download: 25 },
      total_requests: 2,
      first_byte_requests: 1,
      last_byte_requests: 1,
      timeseries: expect.any(Array),
    });
    expect(response(mergeRollups([legacy, corrected]))).toBeNull();
    expect(response({ ...corrected, waterfall: { ...corrected.waterfall!, lastByteCount: 0 } })!.waterfall!.avg).toEqual({
      edge_processing: 75, origin_wait: 0, origin_download: null, client_download: null,
    });
  });

  const rawTops = (sort_by: string) => executePerformanceAggregates(
    { start_time: body().start_time, end_time: body().end_time, sections: TOPS, sort_by } as never,
    lease.readContext(),
  );

  it("ranks URLs and networks by average latency exactly like raw, from windows, hour and day bundles", async () => {
    const want = await rawTops("avg");
    expect(want.top_urls).toHaveLength(20);
    expect(want.top_asns!.length).toBeGreaterThan(2);
    for (const [list, step] of [[WINDOWS, 300_000], [HOURS, 300_000], [files("day"), HOUR]] as const) {
      const got = performanceAggregatesFromRollup(await rollupOf([...list], step), body({ sections: TOPS, sort_by: "avg" }))!;
      const exact = (rows: (PerfTopUrlItem | PerfTopAsnItem)[] | undefined) =>
        rows!.map((r) => ["url" in r ? r.url : `${r.asn} ${r.label}`, r.requests, r.avg]);
      expect(exact(got.top_urls)).toEqual(exact(want.top_urls));
      expect(exact(got.top_asns)).toEqual(exact(want.top_asns));
      const rawUrls = new Map(want.top_urls!.map((r) => [r.url, r]));
      for (const row of got.top_urls!) {
        for (const q of ["p50", "p95", "p99"] as const) near(row[q], rawUrls.get(row.url)![q]);
      }
      expect(got._approx).toBe(true);
    }
  });

  it("ranks by approximate p50 by default, keeping raw's slowest URLs and their exact counts", async () => {
    const want = await rawTops("p50");
    const got = performanceAggregatesFromRollup(await rollupOf(WINDOWS), body({ sections: TOPS }))!;
    const p50s = got.top_urls!.map((r) => r.p50);
    expect(p50s).toEqual(p50s.toSorted((a, b) => b - a));
    const rawUrls = new Map(want.top_urls!.map((r) => [r.url, r]));
    const shared = got.top_urls!.filter((r) => rawUrls.has(r.url));
    expect(shared.length).toBeGreaterThanOrEqual(15);
    for (const row of shared) {
      expect([row.requests, row.avg]).toEqual([rawUrls.get(row.url)!.requests, rawUrls.get(row.url)!.avg]);
      near(row.p50, rawUrls.get(row.url)!.p50);
    }
    expect(got.top_asns!.map((r) => r.asn).toSorted()).toEqual(want.top_asns!.map((r) => r.asn).toSorted());
  });

  it("returns empty scatter without falling back on legacy summary samples that predate OTTFB", async () => {
    for (const file of WINDOWS) {
      expect(performanceAggregatesFromRollup(
        await rollupOf([file], 300_000, PRE_OTTFB_DROPPED),
        body({ sections: ["scatter"] }),
      )?.scatter).toEqual([]);
    }
  });

  it("returns empty scatter on legacy window, hour, and day samples that predate OTTFB", async () => {
    const page = body({ sections: ["scatter"] });
    for (const [list, step] of [[HOURS, 300_000], [files("day"), HOUR]] as const) {
      expect(performanceAggregatesFromRollup(await rollupOf([...list], step, PRE_OTTFB_DROPPED), page)?.scatter).toEqual([]);
    }
    expect(performanceAggregatesFromRollup(await rollupOf(WINDOWS, 300_000, PRE_OTTFB_DROPPED), page)?.scatter).toEqual([]);
  });
});

describe("performanceAggregatesFromRollup", () => {
  it("breaks equal ranking metrics by avg desc, requests desc, and key order (numeric for ASNs)", async () => {
    const result = await rollupOf(WINDOWS);
    const urls = rollupGroup(result.rollup, "urls", "url")!;
    const template = urls.values().next().value!;
    const slowerAvgSameP50 = {
      ...template,
      requests: template.requests,
      cacheV2Requests: template.requests,
      elapsedCount: template.elapsedCount,
      elapsedSum: template.elapsedSum + template.elapsedCount * 500_000,
    };
    const higherReqSameP50Avg = {
      ...template,
      requests: template.requests + 50,
      cacheV2Requests: template.requests + 50,
      elapsedCount: template.elapsedCount + 50,
      elapsedSum: (template.elapsedSum / template.elapsedCount) * (template.elapsedCount + 50),
    };
    urls.clear();
    urls.set("/zulu", template);
    urls.set("/alpha", template);
    urls.set("/more-reqs", higherReqSameP50Avg);
    urls.set("/higher-avg", slowerAvgSameP50);
    const out = performanceAggregatesFromRollup(result, body({ sections: ["top_urls"], sort_by: "p50" }))!;
    expect(out.top_urls?.map((row) => row.url)).toEqual(["/higher-avg", "/more-reqs", "/alpha", "/zulu"]);

    const asns = rollupGroup(result.rollup, "urls", "asn")!;
    asns.clear();
    asns.set("15169", template);
    asns.set("7922", template);
    const asnOut = performanceAggregatesFromRollup(result, body({ sections: ["top_asns"], sort_by: "p50" }))!;
    expect(asnOut.top_asns?.map((row) => row.asn)).toEqual([7922, 15169]);
  });

  it("reports the data span and nothing approximate when no TTL was cut", async () => {
    const out = performanceAggregatesFromRollup(await rollupOf(WINDOWS), body())!;
    expect(out.rollup).toEqual({
      data_from: new Date(T0).toISOString(),
      data_through: new Date(T1).toISOString(),
      approximate: [],
      lower_bound: [],
    });
    expect(out._approx).toBe(false);
  });

  it("labels ranking percentiles approximate and counts lower bounds when URLs or networks were cut to a top K", async () => {
    const result = await rollupOf(WINDOWS);
    expect(performanceAggregatesFromRollup(result, body({ sections: TOPS }))!.rollup).toMatchObject({
      approximate: ["top_urls.p50", "top_urls.p95", "top_urls.p99", "top_asns.p50", "top_asns.p95", "top_asns.p99"],
      lower_bound: [],
    });
    const cut: Rollup = { ...result.rollup, truncated: new Set(["urls/url", "urls/asn"]) };
    expect(performanceAggregatesFromRollup({ ...result, rollup: cut }, body({ sections: TOPS }))!.rollup.lower_bound)
      .toEqual(["top_urls.requests", "top_asns.requests"]);
  });

  it("returns null for the rankings when a summary predates the URL rows, so raw answers", async () => {
    const result = await rollupOf(WINDOWS);
    for (const row of ["urls/url", "urls/asn"]) {
      const present = new Set(result.rollup.present);
      present.delete(row);
      expect(performanceAggregatesFromRollup({ ...result, rollup: { ...result.rollup, present } }, body({ sections: TOPS })), row)
        .toBeNull();
    }
    const present = new Set(result.rollup.present);
    present.delete("urls/url");
    expect(performanceAggregatesFromRollup({ ...result, rollup: { ...result.rollup, present } }, body())).not.toBeNull();
  });

  it("marks TTL buckets lower bounds when a summary cut TTL values to its top K", async () => {
    const result = await rollupOf(WINDOWS);
    const urlsGroup = new Map(result.rollup.groups?.get("urls"));
    urlsGroup.delete("ttl_bucket");
    const groups = new Map(result.rollup.groups);
    groups.set("urls", urlsGroup);
    const present = new Set(result.rollup.present);
    present.delete("urls/ttl_bucket");
    const cut: Rollup = { ...result.rollup, groups, present, truncated: new Set(["all_fields/ttl"]) };
    expect(performanceAggregatesFromRollup({ ...result, rollup: cut }, body())!.rollup.lower_bound).toEqual(["ttl_dist"]);
  });

  it("prefers exact pre-bucketed urls/ttl_bucket without lower_bound even when all_fields/ttl is truncated", async () => {
    const result = await rollupOf(WINDOWS);
    const ttlBuckets = new Map([
      ["> 1d", { requests: 400, cacheV2Requests: 400 } as never],
      ["< 60s", { requests: 120, cacheV2Requests: 120 } as never],
      ["1h - 1d", { requests: 300, cacheV2Requests: 300 } as never],
      ["1m - 1h", { requests: 200, cacheV2Requests: 200 } as never],
    ]);
    const urlsGroup = new Map(result.rollup.groups?.get("urls"));
    urlsGroup.set("ttl_bucket", ttlBuckets);
    const groups = new Map(result.rollup.groups);
    groups.set("urls", urlsGroup);
    const present = new Set(result.rollup.present);
    present.add("urls/ttl_bucket");
    const exactRollup: Rollup = {
      ...result.rollup,
      groups,
      present,
      truncated: new Set(["all_fields/ttl"]),
    };
    const out = performanceAggregatesFromRollup({ ...result, rollup: exactRollup }, body({ sections: ["ttl_dist"] }))!;
    expect(out.ttl_dist).toEqual([
      { bucket: "< 60s", count: 120 },
      { bucket: "1m - 1h", count: 200 },
      { bucket: "1h - 1d", count: 300 },
      { bucket: "> 1d", count: 400 },
    ]);
    expect(out.rollup.lower_bound).toEqual([]);
  });

  it("filters invalid and negative-edge scatter samples before slicing to 300", () => {
    const samples = [
      ...Array.from({ length: 40 }, (_, i) => ({
        key: BigInt(i),
        tsMs: T0 + i,
        cache: "MISS",
        ttfbS: 0.1,
        ottfbUs: null,
        elapsedUs: null,
        rttUs: 1000,
      })),
      ...Array.from({ length: 40 }, (_, i) => ({
        key: BigInt(40 + i),
        tsMs: T0 + 40 + i,
        cache: "MISS",
        ttfbS: 0.5,
        ottfbUs: 600_000,
        elapsedUs: 100_000,
        rttUs: 1000,
      })),
      ...Array.from({ length: 320 }, (_, i) => ({
        key: BigInt(80 + i),
        tsMs: T0 + 80 + i,
        cache: "HIT",
        ttfbS: 0.01,
        ottfbUs: 5_000,
        elapsedUs: 50_000 + i * 100,
        rttUs: 1000,
      })),
    ];
    const rollup: Rollup = {
      dims: new Map(),
      series: new Map(),
      seriesStepMs: 300_000,
      fields: new Map(),
      truncated: new Set(),
      present: new Set(["sample/ottfb_us"]),
      samples,
    };
    const out = performanceAggregatesFromRollup({ rollup, dataFromMs: T0, dataThroughMs: T1 }, body({ sections: ["scatter"] }))!;
    expect(out.scatter).toEqual([]);
  });

  it("answers only the requested sections, and an empty rollup with no waterfall and no buckets", () => {
    const empty: Rollup = { dims: new Map(), series: new Map(), seriesStepMs: 300_000, fields: new Map(), truncated: new Set() };
    const result = { rollup: empty, dataFromMs: T0, dataThroughMs: T1 };
    const out = performanceAggregatesFromRollup(result, body());
    expect(out!.waterfall).toEqual({
      avg: null, total_requests: 0, first_byte_requests: 0, last_byte_requests: 0, timeseries: [],
    });
    expect(out!.ttl_dist).toEqual([]);
    const tops = performanceAggregatesFromRollup(
      { ...result, rollup: { ...empty, present: new Set(["urls/url", "urls/asn"]) } }, body({ sections: TOPS }),
    );
    expect([tops!.top_urls, tops!.top_asns]).toEqual([[], []]);
    const ttlOnly = performanceAggregatesFromRollup(result, body({ sections: ["ttl_dist"] }));
    expect("waterfall" in ttlOnly!).toBe(false);
    expect(performanceAggregatesFromRollup(result, body({ sections: ["scatter"] }))!.scatter).toEqual([]);
    expect("scatter" in ttlOnly!).toBe(false);
  });
});

describe("performanceFromRollup", () => {
  const source = () => fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]);

  it("answers unfiltered waterfall and TTL reads from summaries without reading raw files", async () => {
    const s = source();
    const served = await performanceFromRollup("/api/performance/aggregates", body(), s);
    expect(served).toEqual(performanceAggregatesFromRollup(await rollupOf(WINDOWS), body()));
    expect(s.log.files.every((key) => WINDOWS.some((f) => f.key === key))).toBe(true);
    expect(await performanceFromRollup("/api/performance", body(), source())).not.toBeNull();
    const page = body({ sections: ["ttl_dist", "waterfall", ...TOPS, "scatter"], sort_by: "p95" });
    expect(await performanceFromRollup("/api/performance/aggregates", page, s))
      .toEqual(performanceAggregatesFromRollup(await rollupOf(WINDOWS), page));
    expect(await performanceFromRollup("/api/performance/aggregates", body({ filters: { pop: { values: [] } } }), source()))
      .not.toBeNull();
  });

  it("treats omitted or empty sections as PERFORMANCE_ROLLUP_SECTIONS", async () => {
    const expected = performanceAggregatesFromRollup(
      await rollupOf(WINDOWS),
      body({ sections: ["ttl_dist", "waterfall", ...TOPS, "scatter"] }),
    );
    for (const sections of [undefined, []]) {
      expect(performanceRollupEligible("/api/performance/aggregates", body({ sections }))).toBe(true);
      expect(await performanceFromRollup("/api/performance/aggregates", body({ sections }), source())).toEqual(expected);
    }
  });

  it("leaves filtered reads, unknown sections, missing start_time and other routes to the raw scan", async () => {
    for (const params of [
      body({ custom_filters: { response_1: { values: ["vip"], mode: "include" } } }),
      body({ filters: { pop: { values: ["IAD"], mode: "include" } } }),
      body({ filters: { pop: ["IAD"] } }),
      body({ sections: ["waterfall", "nope"] }),
      body({ filters: { pop: { values: ["IAD"], mode: "include" } }, sections: ["scatter"] }),
      body({ start_time: undefined }),
    ]) {
      expect(performanceRollupEligible("/api/performance/aggregates", params) &&
        await performanceFromRollup("/api/performance/aggregates", params, source()), JSON.stringify(params)).toBeFalsy();
    }
    expect(performanceRollupEligible("/api/performance/other", body())).toBe(false);
    expect(performanceRollupEligible("/api/performance/aggregates", body({
      start_time: Math.floor(T0 / 3_600_000) * 3_600_000,
      end_time: Math.floor(T0 / 3_600_000) * 3_600_000 + 3_600_000,
      sections: ["waterfall"],
      filters: { status: { mode: "include", values: ["200"] } },
    }))).toBe(true);
    for (const bad of [
      { status: { mode: "include", values: ["200", "404"] } },
      { status: { mode: "exclude", values: ["200"] } },
      { status: { mode: "include", values: ["2*"] } },
      { status: { mode: "include", values: ["ok"] } },
      { status: { mode: "include", values: ["200"] }, pop: { mode: "include", values: ["IAD"] } },
    ]) {
      expect(performanceRollupEligible("/api/performance/aggregates", body({
        sections: ["waterfall"],
        filters: bad,
      })), JSON.stringify(bad)).toBe(false);
    }
    expect(performanceRollupEligible("/api/performance/aggregates", body({
      sections: ["waterfall"],
      filters: { status: { mode: "include", values: ["200"] } },
      custom_filters: { response_1: { mode: "include", values: ["vip"] } },
    }))).toBe(false);
  });

  it("scopes FILTERED_PERFORMANCE_SUMMARY_SPEC to isolated filtered_perf groups with 512 KiB wholeBelowBytes", () => {
    expect(FILTERED_PERFORMANCE_SUMMARY_SPEC.wholeBelowBytes).toBe(512 * 1024);
    expect([...FILTERED_PERFORMANCE_SUMMARY_SPEC.groups].sort()).toEqual([
      "dim_totals",
      "filtered_perf",
      "filtered_perf_series",
    ]);
    expect([...(FILTERED_PERFORMANCE_SUMMARY_SPEC.only.get("elapsed_hist") ?? [])]).toEqual(["filtered_perf"]);
    expect([...(FILTERED_PERFORMANCE_SUMMARY_SPEC.only.get("waterfall_count") ?? [])].sort()).toEqual([
      "filtered_perf",
      "filtered_perf_series",
    ]);
    expect(FILTERED_PERFORMANCE_SUMMARY_SPEC.columns.has("sample_key")).toBe(false);
    expect(FILTERED_PERFORMANCE_SUMMARY_SPEC.columns.has("ottfb_us")).toBe(false);
  });

  it("scopes heavy summary columns to only their owning row groups and omits sample", () => {
    expect([...(PERFORMANCE_SUMMARY_SPEC.only.get("elapsed_hist") ?? [])]).toEqual(["urls"]);
    expect([...(PERFORMANCE_SUMMARY_SPEC.only.get("waterfall_count") ?? [])]).toEqual(["overview"]);
    expect(PERFORMANCE_SUMMARY_SPEC.groups.has("sample")).toBe(false);
    expect(PERFORMANCE_SUMMARY_SPEC.columns.has("sample_key")).toBe(false);
    expect(PERFORMANCE_SUMMARY_SPEC.columns.has("ottfb_us")).toBe(false);
    expect([...(PERFORMANCE_SUMMARY_SPEC.only.get("count") ?? [])]).toEqual(["all_fields"]);
  });

  it("does not fall back when a merged range includes legacy samples without OTTFB", async () => {
    const partialWindows = WINDOWS.slice(0, -1);
    const buffers = { ...BUFFERS };
    for (const file of partialWindows) {
      buffers[file.key] = await editSummaryRows(BUFFERS[file.key], (rows) => rows, PRE_OTTFB_DROPPED);
    }
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(partialWindows)]);
    const page = body({ sections: ["ttl_dist", "waterfall", ...TOPS, "scatter"], sort_by: "avg" });
    const got = await performanceFromRollup("/api/performance/aggregates", page, s);
    expect(got).not.toBeNull();
    expect(got!.scatter).toEqual([]);
  });

  it("preserves legacy all_fields/ttl counts when merging pre-ttl_bucket summaries with residual raw files", async () => {
    const buffers = { ...BUFFERS };
    const partialWindows = await Promise.all(WINDOWS.slice(0, -1).map(async (file) => {
      buffers[file.key] = await editSummaryRows(BUFFERS[file.key], (rows) => rows.filter(
        (row) => !(row.bundle === "urls" && row.field === "ttl_bucket")
          && !(row.bundle === "dim_totals" && row.field === "ttl_bucket" && row.value === "urls"),
      ));
      return { ...file, size: buffers[file.key].byteLength };
    }));
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(partialWindows)]);
    const got = await performanceFromRollup("/api/performance/aggregates", body({ sections: ["ttl_dist"] }), s);
    expect(got).not.toBeNull();
    const want = performanceAggregatesFromRollup(await rollupOf(WINDOWS), body({ sections: ["ttl_dist"] }))!;
    expect(got!.ttl_dist).toEqual(want.ttl_dist);
  });

  it("falls back to residual raw files only for a legacy summary slice without re-scanning pure slices", async () => {
    const buffers = { ...BUFFERS };
    const legacyWin = WINDOWS[0];
    buffers[legacyWin.key] = await editSummaryRows(BUFFERS[legacyWin.key], (rows) => rows, LEGACY_DROPPED);
    const mixedWindows = WINDOWS.map((file, idx) =>
      idx === 0 ? { ...file, size: buffers[file.key].byteLength } : file,
    );
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(mixedWindows)]);
    const page = body({ sections: ["ttl_dist", "waterfall", ...TOPS] });
    const got = await performanceFromRollup("/api/performance/aggregates", page, s);
    expect(got).not.toBeNull();
    const want = performanceAggregatesFromRollup(await rollupOf(WINDOWS), page)!;
    expect(got!.waterfall).toMatchObject({
      avg: want.waterfall!.avg,
      total_requests: want.waterfall!.total_requests,
      first_byte_requests: want.waterfall!.first_byte_requests,
      last_byte_requests: want.waterfall!.last_byte_requests,
    });
    expect(got!.waterfall!.timeseries!.reduce((sum, pt) => sum + pt.total_requests, 0)).toBe(want.waterfall!.total_requests);
    expect(got!.ttl_dist).toEqual(want.ttl_dist);
    expect(got!.top_urls).toEqual(want.top_urls);
    expect(got!.top_asns).toEqual(want.top_asns);
    const legacyStart = Date.parse(legacyWin.start);
    const legacyEnd = Date.parse(legacyWin.end);
    const readRawFiles = s.log.files.filter((key) => RAW.some((f) => f.key === key));
    expect(readRawFiles.length).toBeGreaterThan(0);
    expect(readRawFiles.every((key) => {
      const f = RAW.find((r) => r.key === key)!;
      return Date.parse(f.start) < legacyEnd && Date.parse(f.end) > legacyStart;
    })).toBe(true);
  });
});

async function appendFilteredPerfRows(
  buffer: ArrayBuffer,
  rollup: Rollup,
  bucketMs: number,
  options?: { drop?: boolean; truncate?: readonly string[]; staleCache?: boolean },
): Promise<ArrayBuffer> {
  if (options?.drop) return buffer;
  const extras: Record<string, unknown>[] = [];
  const stale = options?.staleCache === true;
  const truncSet = new Set(options?.truncate ?? []);
  const pushTotal = (bundle: string, field: string, requests: number) => {
    extras.push({
      bundle: "dim_totals",
      bucket: new Date(bucketMs),
      field,
      value: bundle,
      requests: BigInt(requests),
      truncated: truncSet.has(`${bundle}/${field}`),
    });
  };
  for (const field of ["status:url", "status:asn", "status:ttl_bucket"] as const) {
    const entries = [...(rollup.filteredPerf?.get(field) ?? [])];
    let total = 0;
    for (const [key, agg] of entries) {
      total += agg.requests;
      const cacheV2 = stale ? Math.max(0, agg.requests - 1) : agg.requests;
      extras.push({
        bundle: "filtered_perf",
        bucket: new Date(bucketMs),
        field,
        value: key,
        requests: BigInt(agg.requests),
        cache_state_v2_requests: BigInt(cacheV2),
        ...(field === "status:ttl_bucket"
          ? {}
          : {
              elapsed_sum: agg.elapsedSum,
              elapsed_count: BigInt(agg.elapsedCount),
              ...(agg.hists.elapsed ? { elapsed_hist: agg.hists.elapsed.toBytes() } : {}),
            }),
      });
    }
    pushTotal("filtered_perf", field, total);
  }
  let wfTotal = 0;
  for (const [key, wf] of rollup.filteredPerfWaterfall ?? []) {
    wfTotal += wf.count;
    extras.push({
      bundle: "filtered_perf",
      bucket: new Date(bucketMs),
      field: "status:waterfall",
      value: key,
      requests: BigInt(wf.requests),
      cache_state_v2_requests: BigInt(stale ? Math.max(0, wf.requests - 1) : wf.requests),
      waterfall_count: BigInt(wf.count),
      waterfall_first_byte_count: BigInt(wf.firstByteCount),
      waterfall_last_byte_count: BigInt(wf.lastByteCount),
      edge_processing_sum: wf.edgeProcessing,
      origin_wait_sum: wf.originWait,
      origin_download_sum: wf.originDownload,
      client_download_sum: wf.clientDownload,
    });
  }
  pushTotal("filtered_perf", "status:waterfall", wfTotal);
  let seriesTotal = 0;
  for (const [key, buckets] of rollup.filteredPerfSeries ?? []) {
    for (const [t, wf] of buckets) {
      seriesTotal += wf.count;
      extras.push({
        bundle: "filtered_perf_series",
        bucket: new Date(t),
        field: "status:waterfall",
        value: key,
        requests: BigInt(wf.requests),
        cache_state_v2_requests: BigInt(stale ? Math.max(0, wf.requests - 1) : wf.requests),
        waterfall_count: BigInt(wf.count),
        waterfall_first_byte_count: BigInt(wf.firstByteCount),
        waterfall_last_byte_count: BigInt(wf.lastByteCount),
        edge_processing_sum: wf.edgeProcessing,
        origin_wait_sum: wf.originWait,
        origin_download_sum: wf.originDownload,
        client_download_sum: wf.clientDownload,
      });
    }
  }
  pushTotal("filtered_perf_series", "status:waterfall", seriesTotal);
  return editSummaryRows(buffer, (rows) => [...rows, ...extras]);
}

describe("filtered_perf status rollup vs raw DuckDB", () => {
  const engine = new ParquetEngine();
  const lease = engine.lease([]);
  const status200 = { status: { mode: "include", values: ["200"] } };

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

  async function buildFilteredWindows(
    perWindow?: (idx: number) => { drop?: boolean; truncate?: readonly string[]; staleCache?: boolean } | undefined,
  ) {
    const buffers = { ...BUFFERS };
    const winFiles: ManifestFile[] = [];
    for (let idx = 0; idx < WINDOWS.length; idx++) {
      const win = WINDOWS[idx];
      const wStart = Date.parse(win.start);
      const wEnd = Date.parse(win.end);
      const acc = createPerformanceFilteredResidual("200").accumulate(wStart, wEnd);
      for (const raw of RAW) {
        if (Date.parse(raw.start) < wEnd && Date.parse(raw.end) > wStart) {
          await acc.add(BUFFERS[raw.key]);
        }
      }
      const next = await appendFilteredPerfRows(BUFFERS[win.key], acc.finish(), wStart, perWindow?.(idx));
      buffers[win.key] = next;
      winFiles.push({ ...win, size: next.byteLength });
    }
    return { buffers, winFiles };
  }

  it("matches raw DuckDB exactly for counts, averages, TTL buckets, waterfall, and scatter: []", async () => {
    const sections = ["top_urls", "top_asns", "ttl_dist", "waterfall", "scatter"] as const;
    const reqBody = body({ sections: [...sections], sort_by: "avg", filters: status200 });
    const want = await executePerformanceAggregates(reqBody as never, lease.readContext());
    const { buffers, winFiles } = await buildFilteredWindows();
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(winFiles)]);
    const got = await performanceFromRollup("/api/performance/aggregates", reqBody, s);
    expect(got).not.toBeNull();
    expect(s.log.files.every((key) => winFiles.some((f) => f.key === key))).toBe(true);
    expect(got!.scatter).toEqual([]);
    expect(got!.ttl_dist).toEqual(want.ttl_dist);
    expect(got!.waterfall).toMatchObject({
      avg: want.waterfall!.avg,
      total_requests: want.waterfall!.total_requests,
      first_byte_requests: want.waterfall!.first_byte_requests,
      last_byte_requests: want.waterfall!.last_byte_requests,
    });
    expect(got!.waterfall!.timeseries!.reduce((sum, pt) => sum + pt.total_requests, 0)).toBe(want.waterfall!.total_requests);
    expect(got!.top_urls!.map((r) => [r.url, r.requests, r.avg])).toEqual(
      want.top_urls!.map((r) => [r.url, r.requests, r.avg]),
    );
    expect(got!.top_asns!.map((r) => [r.asn, r.requests, r.avg])).toEqual(
      want.top_asns!.map((r) => [r.asn, r.requests, r.avg]),
    );
    const rawUrls = new Map(want.top_urls!.map((r) => [r.url, r]));
    for (const row of got!.top_urls!) {
      for (const q of ["p50", "p95", "p99"] as const) near(row[q], rawUrls.get(row.url)![q]);
    }
    expect(got!._approx).toBe(true);
    expect(got!.rollup.lower_bound).toEqual([]);
  });

  it("returns null when no summary has filtered_perf, and falls back to residual only for one missing slice", async () => {
    const reqBody = body({ sections: ["top_urls", "top_asns", "ttl_dist", "waterfall"], sort_by: "avg", filters: status200 });
    const missingAll = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]);
    expect(await performanceFromRollup("/api/performance/aggregates", reqBody, missingAll)).toBeNull();

    const { buffers, winFiles } = await buildFilteredWindows((idx) => (idx === 0 ? { drop: true } : undefined));
    const s = fixtureSource([fixturePage(RAW)], buffers, { json: [], files: [] }, [fixturePage(winFiles)]);
    const got = await performanceFromRollup("/api/performance/aggregates", reqBody, s);
    expect(got).not.toBeNull();
    const want = await executePerformanceAggregates(reqBody as never, lease.readContext());
    expect(got!.ttl_dist).toEqual(want.ttl_dist);
    expect(got!.waterfall!.total_requests).toBe(want.waterfall!.total_requests);
    expect(got!.top_urls!.map((r) => [r.url, r.requests, r.avg])).toEqual(
      want.top_urls!.map((r) => [r.url, r.requests, r.avg]),
    );
    const missStart = Date.parse(winFiles[0].start);
    const missEnd = Date.parse(winFiles[0].end);
    const readRaw = s.log.files.filter((key) => RAW.some((f) => f.key === key));
    expect(readRaw.length).toBeGreaterThan(0);
    expect(readRaw.every((key) => {
      const f = RAW.find((r) => r.key === key)!;
      return Date.parse(f.start) < missEnd && Date.parse(f.end) > missStart;
    })).toBe(true);
  });

  it("rejects status overflow and stale cache rows, while marking URL/ASN truncation as lower_bound", async () => {
    const wfReq = body({ sections: ["waterfall", "ttl_dist"], filters: status200 });
    const overflowWf = await buildFilteredWindows(() => ({ truncate: ["filtered_perf/status:waterfall"] }));
    const sOverflow = fixtureSource([fixturePage(RAW)], overflowWf.buffers, { json: [], files: [] }, [fixturePage(overflowWf.winFiles)]);
    expect(await performanceFromRollup("/api/performance/aggregates", wfReq, sOverflow)).toBeNull();

    const stale = await buildFilteredWindows(() => ({ staleCache: true }));
    const sStale = fixtureSource([fixturePage(RAW)], stale.buffers, { json: [], files: [] }, [fixturePage(stale.winFiles)]);
    expect(await performanceFromRollup("/api/performance/aggregates", wfReq, sStale)).toBeNull();

    const topTrunc = await buildFilteredWindows(() => ({ truncate: ["filtered_perf/status:url", "filtered_perf/status:asn"] }));
    const sTopTrunc = fixtureSource([fixturePage(RAW)], topTrunc.buffers, { json: [], files: [] }, [fixturePage(topTrunc.winFiles)]);
    const got = await performanceFromRollup(
      "/api/performance/aggregates",
      body({ sections: ["top_urls", "top_asns", "waterfall"], filters: status200 }),
      sTopTrunc,
    );
    expect(got).not.toBeNull();
    expect(got!.rollup.lower_bound).toEqual(["top_urls.requests", "top_asns.requests"]);

    const urlOnlyOverflow = await buildFilteredWindows(() => ({
      truncate: ["filtered_perf/status:url", "filtered_perf/status:waterfall"],
    }));
    const sUrlOverflow = fixtureSource([fixturePage(RAW)], urlOnlyOverflow.buffers, { json: [], files: [] }, [fixturePage(urlOnlyOverflow.winFiles)]);
    expect(await performanceFromRollup(
      "/api/performance/aggregates",
      body({ sections: ["top_urls"], filters: status200 }),
      sUrlOverflow,
    )).toBeNull();
  });

  it("logs redacted filtered_perf rejection reasons deduplicated across distinct failure causes", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const mixed = await buildFilteredWindows((idx) => (
        idx === 0
          ? { drop: true }
          : { truncate: ["filtered_perf/status:waterfall", "filtered_perf_series/status:waterfall"] }
      ));
      const sMixed = {
        ...fixtureSource([fixturePage(RAW)], mixed.buffers, { json: [], files: [] }, [fixturePage(mixed.winFiles)]),
        cacheScope: "filtered-perf-warn-mixed",
      };
      expect(await performanceFromRollup(
        "/api/performance/aggregates",
        body({ sections: ["top_urls", "waterfall"], filters: status200 }),
        sMixed,
      )).toBeNull();
      const msgs = warnSpy.mock.calls.map((args) => String(args[0]));
      expect(msgs.some((m) => m === "fla: filtered_perf rejected part path=/api/performance/aggregates reasons=present")).toBe(true);
      expect(msgs.some((m) => m.includes("truncated:filtered_perf/status:waterfall") && m.includes("truncated:filtered_perf_series/status:waterfall"))).toBe(true);
      for (const m of msgs) {
        expect(m).not.toContain("200");
        for (const f of mixed.winFiles) expect(m).not.toContain(f.key);
      }
      expect(msgs.length).toBeLessThanOrEqual(5);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("answers scatter-only filtered requests with empty scatter without scanning raw", async () => {
    const s = fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]);
    const got = await performanceFromRollup(
      "/api/performance/aggregates",
      body({ sections: ["scatter"], filters: status200 }),
      s,
    );
    expect(got?.scatter).toEqual([]);
    expect(s.log.files.filter((key) => RAW.some((f) => f.key === key))).toEqual([]);
  });

  it("declares requiredGroups filtered_perf and skips rowGroup 0 reads on pre-R3 bundles", async () => {
    expect(FILTERED_PERFORMANCE_SUMMARY_SPEC.requiredGroups).toEqual(new Set(["filtered_perf"]));

    const buildLargeBundle = (groups: readonly string[]) => parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: groups.map((g) => [g]) }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: groups.slice() },
        { name: "bucket", type: "TIMESTAMP", data: groups.map(() => new Date(T0)) },
        { name: "field", type: "STRING", data: groups.map(() => "") },
        { name: "value", type: "STRING", data: groups.map(() => "") },
        { name: "truncated", type: "BOOLEAN", data: groups.map(() => false) },
        { name: "requests", type: "INT64", data: groups.map(() => BigInt(1)) },
        { name: "payload", type: "STRING", data: groups.map((_, i) => (i === 0 ? "p".repeat(600 * 1024) : "q")) },
      ],
    });

    const preR3 = buildLargeBundle(["overview", "dims", "dim_totals"]);
    expect(preR3.byteLength).toBeGreaterThan(512 * 1024);
    const preR3Key = "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h0.parquet";
    const startMs = Date.UTC(2027, 0, 15, 8, 0, 0);
    const endMs = startMs + HOUR;
    const bundleFile: ManifestFile = {
      key: preR3Key,
      start: new Date(startMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: preR3.byteLength,
      rows: 3,
      etag: '"pre-r3"',
      kind: "hour",
    };
    const ranges: [number, number][] = [];
    const wholeCalls: string[] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const res = await performanceFromRollup(
      "/api/performance/aggregates",
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sections: ["top_urls", "waterfall"],
        filters: status200,
      },
      {
        cacheScope: "perf-req-groups-test",
        fetchJson: async () => ({ files: [], summary_files: [bundleFile], next_cursor: null, complete: true }),
        fetchFile: async (key) => {
          wholeCalls.push(key);
          return { bytes: preR3.slice(0), cached: false };
        },
        hasFile: async () => false,
        fetchRange: async (_file, start, end) => {
          ranges.push([start, end]);
          return preR3.slice(start, end);
        },
        readDerivedFile: async (key, identity) => {
          const hit = derived.get(`${key}|${identity}`);
          return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
        },
        writeDerivedFile: async (key, identity, bytes, meta) => {
          derived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
        },
      },
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: { files: [], complete: true },
          summaries: { files: [bundleFile], complete: true },
          summaryFirst: true,
        },
      },
    );
    expect(res).toBeNull();
    expect(wholeCalls).toEqual([]);
    // Only the footer probe should have been read; rowGroup 0 (600 KiB starting at byte 0) must never be fetched.
    expect(ranges.length).toBeGreaterThanOrEqual(1);
    expect(ranges.every(([start]) => start > 0)).toBe(true);
  });

  it("falls back only for a pre-R3 hour lacking filtered_perf while keeping healthy R3+ slices", async () => {
    const startMs = Date.UTC(2027, 0, 16, 8, 0, 0);
    const midMs = startMs + HOUR;
    const endMs = midMs + HOUR;
    const rawKey = "processed/request/year=2027/month=01/day=16/window=08-09.parquet";
    const rawBuf = parquetWriteBuffer({
      columnData: [
        { name: "timestamp", type: "TIMESTAMP", data: [new Date(startMs + 60_000)] },
        { name: "status", type: "INT64", data: [BigInt(200)] },
        { name: "url", type: "STRING", data: ["/pre"] },
        { name: "asn", type: "INT64", data: [BigInt(64500)] },
        { name: "ttl", type: "INT64", data: [BigInt(30)] },
        { name: "cache", type: "STRING", data: ["MISS"] },
        { name: "elapsed", type: "INT64", data: [BigInt(100_000)] },
        { name: "ttfb", type: "DOUBLE", data: [0.05] },
        { name: "ottfb", type: "INT64", data: [BigInt(10_000)] },
        { name: "ottlb", type: "INT64", data: [BigInt(40_000)] },
      ],
    });
    const rawFile: ManifestFile = {
      key: rawKey,
      start: new Date(startMs).toISOString(),
      end: new Date(midMs).toISOString(),
      size: rawBuf.byteLength,
      rows: 1,
      etag: '"raw-08"',
    };
    const preR3Buf = parquetWriteBuffer({
      codec: "UNCOMPRESSED",
      rowGroupSize: 1,
      kvMetadata: [
        { key: "flp_summary", value: "3" },
        { key: "flp_summary_layout", value: JSON.stringify({ v: 1, rg: [["overview"], ["dim_totals"]] }) },
      ],
      columnData: [
        { name: "bundle", type: "STRING", data: ["overview", "dim_totals"] },
        { name: "bucket", type: "TIMESTAMP", data: [new Date(startMs), new Date(startMs)] },
        { name: "field", type: "STRING", data: ["", ""] },
        { name: "value", type: "STRING", data: ["", ""] },
        { name: "truncated", type: "BOOLEAN", data: [false, false] },
        { name: "requests", type: "INT64", data: [BigInt(1), BigInt(1)] },
        { name: "payload", type: "STRING", data: ["p".repeat(600 * 1024), "q"] },
      ],
    });
    const preR3File: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=08-c1-n1-h0.parquet",
      start: new Date(startMs).toISOString(),
      end: new Date(midMs).toISOString(),
      size: preR3Buf.byteLength,
      rows: 1,
      etag: '"pre-08"',
      kind: "hour",
    };
    const r3Acc = createPerformanceFilteredResidual("200").accumulate(midMs, endMs);
    await r3Acc.add(
      parquetWriteBuffer({
        columnData: [
          { name: "timestamp", type: "TIMESTAMP", data: [new Date(midMs + 60_000)] },
          { name: "status", type: "INT64", data: [BigInt(200)] },
          { name: "url", type: "STRING", data: ["/r3"] },
          { name: "asn", type: "INT64", data: [BigInt(64501)] },
          { name: "ttl", type: "INT64", data: [BigInt(120)] },
          { name: "cache", type: "STRING", data: ["HIT"] },
          { name: "elapsed", type: "INT64", data: [BigInt(20_000)] },
          { name: "ttfb", type: "DOUBLE", data: [0.01] },
          { name: "ottfb", type: "INT64", data: [null] },
          { name: "ottlb", type: "INT64", data: [null] },
        ],
      }),
    );
    const r3Buf = await appendFilteredPerfRows(BUFFERS[WINDOWS[0].key], r3Acc.finish(), midMs);
    const r3File: ManifestFile = {
      key: "processed/summary_bundle/request/year=2027/month=01/day=16/hour_bundle=09-c1-n1-h1.parquet",
      start: new Date(midMs).toISOString(),
      end: new Date(endMs).toISOString(),
      size: r3Buf.byteLength,
      rows: 1,
      etag: '"r3-09"',
      kind: "hour",
    };
    const bufs: Record<string, ArrayBuffer> = {
      [rawKey]: rawBuf,
      [preR3File.key]: preR3Buf,
      [r3File.key]: r3Buf,
    };
    const preRanges: [number, number][] = [];
    const fetchedKeys: string[] = [];
    const derived = new Map<string, { bytes: ArrayBuffer; meta: string }>();
    const res = await performanceFromRollup(
      "/api/performance/aggregates",
      {
        start_time: new Date(startMs).toISOString(),
        end_time: new Date(endMs).toISOString(),
        sections: ["ttl_dist", "waterfall"],
        filters: status200,
      },
      {
        cacheScope: "perf-req-groups-mixed",
        fetchJson: async (url) => {
          const parsed = new URL(url, "http://localhost");
          if (parsed.searchParams.get("view") === "summary") {
            return { files: [preR3File, r3File], next_cursor: null, complete: true };
          }
          return { files: [rawFile], next_cursor: null, complete: true };
        },
        fetchFile: async (key) => {
          fetchedKeys.push(key);
          return { bytes: bufs[key].slice(0), cached: false };
        },
        hasFile: async () => false,
        fetchRange: async (file, start, end) => {
          if (file.key === preR3File.key) preRanges.push([start, end]);
          return bufs[file.key].slice(start, end);
        },
        readDerivedFile: async (key, identity) => {
          const hit = derived.get(`${key}|${identity}`);
          return hit ? { byteLength: hit.bytes.byteLength, meta: hit.meta, bytes: async () => hit.bytes.slice(0) } : null;
        },
        writeDerivedFile: async (key, identity, bytes, meta) => {
          derived.set(`${key}|${identity}`, { bytes: bytes.slice(0), meta });
        },
      },
      undefined,
      undefined,
      {
        rollupManifest: {
          raw: { files: [], complete: true },
          summaries: { files: [preR3File, r3File], complete: true },
          summaryFirst: true,
          allowRawRecovery: true,
        },
      },
    );
    expect(res).not.toBeNull();
    expect(res!.waterfall!.total_requests).toBe(2);
    expect(res!.ttl_dist).toEqual([
      { bucket: "< 60s", count: 1 },
      { bucket: "1m - 1h", count: 1 },
    ]);
    expect(preRanges.length).toBeGreaterThanOrEqual(1);
    expect(preRanges.every(([start]) => start > 0)).toBe(true);
    expect(fetchedKeys).toContain(r3File.key);
  });
});

describe("round 9 performance sampling propagation", () => {
  it("sets _approx: true and sampling when minSampleProb < 1 (unfiltered and filtered)", async () => {
    const base = await rollupOf(WINDOWS);
    const unsampled = performanceAggregatesFromRollup(base, {
      start_time: new Date(T0).toISOString(),
      end_time: new Date(T1).toISOString(),
      sections: ["waterfall"],
    })!;
    expect(unsampled._approx).toBe(false);
    expect(unsampled.sampling).toBeUndefined();

    const sampled = performanceAggregatesFromRollup(
      { ...base, rollup: { ...base.rollup, minSampleProb: 0.25 } },
      {
        start_time: new Date(T0).toISOString(),
        end_time: new Date(T1).toISOString(),
        sections: ["waterfall"],
      },
    )!;
    expect(sampled._approx).toBe(true);
    expect(sampled.sampling).toEqual({ weighted: true, min_sample_prob: 0.25 });

    const wfKey = JSON.stringify(["200", ""]);
    const filteredRollup: RollupResult = {
      rollup: {
        dims: new Map(),
        series: new Map(),
        seriesStepMs: 300_000,
        fields: new Map(),
        truncated: new Set(),
        present: new Set(["filtered_perf/status:waterfall", "filtered_perf_series/status:waterfall"]),
        filteredPerfWaterfall: new Map([[wfKey, { count: 10, firstByteCount: 10, lastByteCount: 10, edgeProcessing: 1, originWait: 2, originDownload: 3, clientDownload: 4, requests: 10, cacheV2Requests: 10 }]]),
        filteredPerfSeries: new Map(),
        minSampleProb: 0.5,
      },
      dataFromMs: T0,
      dataThroughMs: T1,
    };
    const filtered = performanceAggregatesFromRollup(filteredRollup, {
      start_time: new Date(T0).toISOString(),
      end_time: new Date(T1).toISOString(),
      sections: ["waterfall"],
      filters: { status: { mode: "include", values: ["200"] } },
    })!;
    expect(filtered._approx).toBe(true);
    expect(filtered.sampling).toEqual({ weighted: true, min_sample_prob: 0.5 });
  });
});

describe("r18 filtered_perf telemetry, residual budget, and unfiltered rejection reason", () => {
  const status200 = { status: { mode: "include", values: ["200"] } };

  it("populates rejectedReason missing_parts on filtered and unfiltered rejections", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    try {
      const filteredTelemetry: RollupTelemetry[] = [];
      const missingAllSource = {
        ...fixtureSource([fixturePage(RAW)], BUFFERS, { json: [], files: [] }, [fixturePage(WINDOWS)]),
        cacheScope: "r18-filtered-perf-reject-all",
        onRollupTelemetry: (sample: RollupTelemetry) => filteredTelemetry.push(sample),
      };
      expect(await performanceFromRollup(
        "/api/performance/aggregates",
        body({ sections: ["top_urls", "waterfall"], filters: status200 }),
        missingAllSource,
      )).toBeNull();
      expect(filteredTelemetry.some((s) => (
        s.rejectedCount > 0 &&
        s.rejectedReason === "missing_parts" &&
        (s.rejectedCounts?.missing_parts ?? 0) === s.rejectedCount
      ))).toBe(true);

      const unfilteredBuffers = { ...BUFFERS };
      const legacyWin = WINDOWS[0];
      unfilteredBuffers[legacyWin.key] = await editSummaryRows(BUFFERS[legacyWin.key], (rows) => rows, LEGACY_DROPPED);
      const mixedWindows = WINDOWS.map((file, idx) =>
        idx === 0 ? { ...file, size: unfilteredBuffers[file.key].byteLength } : file,
      );
      const unfilteredTelemetry: RollupTelemetry[] = [];
      const unfilteredSource = {
        ...fixtureSource([fixturePage(RAW)], unfilteredBuffers, { json: [], files: [] }, [fixturePage(mixedWindows)]),
        cacheScope: "r18-unfiltered-perf-reject",
        onRollupTelemetry: (sample: RollupTelemetry) => unfilteredTelemetry.push(sample),
      };
      expect(await performanceFromRollup(
        "/api/performance/aggregates",
        body({ sections: ["ttl_dist", "waterfall"] }),
        unfilteredSource,
      )).not.toBeNull();
      expect(unfilteredTelemetry.some((s) => (
        s.rejectedCount >= 1 &&
        s.rejectedReason === "missing_parts" &&
        (s.rejectedCounts?.missing_parts ?? 0) === s.rejectedCount
      ))).toBe(true);
    } finally {
      warnSpy.mockRestore();
    }
  });

  it("uses DEFAULT_RESIDUAL_MAX_BYTES (256 MiB) for filtered residual plans between 64 MiB and 256 MiB", async () => {
    const residual = createPerformanceFilteredResidual("200");
    expect(residual.maxBytes).toBe(DEFAULT_RESIDUAL_MAX_BYTES);
    expect(residual.maxBytes).toBe(256 * 1024 * 1024);

    const startMs = Date.UTC(2027, 0, 20, 0, 0, 0);
    const healthyCount = 2;
    const gapCount = 6;
    const endMs = startMs + (healthyCount + gapCount) * HOUR;
    const sumFiles: ManifestFile[] = Array.from({ length: healthyCount }, (_, idx) => {
      const hStart = startMs + idx * HOUR;
      return {
        key: `processed/summary_bundle/request/year=2027/month=01/day=20/hour_bundle=${String(idx).padStart(2, "0")}-c1-n1-ok.parquet`,
        start: new Date(hStart).toISOString(),
        end: new Date(hStart + HOUR).toISOString(),
        size: 1024,
        rows: 1,
        kind: "hour" as const,
      };
    });
    const gapRawFiles: ManifestFile[] = Array.from({ length: gapCount }, (_, idx) => {
      const hStart = startMs + (healthyCount + idx) * HOUR;
      return {
        key: `processed/request/year=2027/month=01/day=20/compact_${idx}.parquet`,
        start: new Date(hStart).toISOString(),
        end: new Date(hStart + HOUR).toISOString(),
        size: 20 * 1024 * 1024,
        rows: 100,
      };
    });
    const plan = planSummaryFirstRollup(gapRawFiles, sumFiles, startMs, endMs, {
      residualBytes: residual.maxBytes,
    });
    expect(plan).not.toBeNull();
    expect(plan!.files).toHaveLength(healthyCount);
    expect(plan!.residual).toHaveLength(gapCount);
  });
});
